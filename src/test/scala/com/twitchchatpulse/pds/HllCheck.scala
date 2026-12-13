package com.twitchchatpulse.pds

import com.twitchchatpulse.pds.HllBenchmark.{hllBytes, lgConfigK, relativeError, trueRsd}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

import java.nio.charset.StandardCharsets
import java.nio.file.Files
import scala.jdk.CollectionConverters._

/**
 * Checks of HllBenchmark and BenchmarkIO on small data with known answers, without a test library,
 * Kafka or MongoDB. Run with:
 *   sbt "Test/runMain com.twitchchatpulse.pds.HllCheck"
 */
object HllCheck {

  private val Rsd = 0.05                    // Spark's default, used by the bot-risk job

  private var passed = 0
  private var failed = 0

  private def check(name: String, actual: Any, expected: Any): Unit =
    if (actual == expected) passed += 1
    else {
      failed += 1
      println(s"FAILED: $name\n  expected: $expected\n  actual:   $actual")
    }

  /** The estimate is within the given relative error of the exact value. */
  private def within(name: String, estimate: Long, exact: Long, limit: Double): Unit =
    check(f"$name ($estimate for $exact, error ${relativeError(estimate, exact) * 100}%.2f%%, limit ${limit * 100}%.2f%%)",
      relativeError(estimate, exact) <= limit, true)

  def main(args: Array[String]): Unit = {
    checkSketchSizes()

    val spark = SparkSession.builder()
      .appName("TwitchChatPulse HLL Check")
      .master("local[2]")
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.ui.enabled", "false")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try {
      checkMessageFilter(spark)
      checkCounts(spark)
      checkMerging(spark)
      checkWindowStarts(spark)
    } finally spark.stop()

    println(s"$passed checks passed, $failed failed")
    if (failed > 0) sys.exit(1)
  }

  // ---------- Checks without Spark ----------

  private def checkSketchSizes(): Unit = {
    // Spark's sizes against the formula: p = ceil(2 * log2(1.106 / rsd)), 2^p registers, 10 per 8-byte word
    Seq(0.01 -> 13112L, 0.02 -> 3280L, 0.05 -> 416L, 0.1 -> 104L).foreach { case (rsd, bytes) =>
      check(s"approx_count_distinct sketch bytes for rsd $rsd", hllBytes(rsd), bytes)
      val p = math.ceil(2 * math.log(1.106 / rsd) / math.log(2)).toInt
      check(s"formula for rsd $rsd", ((1L << p) / 10 + 1) * 8, bytes)
      // Spark rounds the registers up, so the real error is never above the one asked for
      check(s"true rsd for $rsd is at most $rsd", trueRsd(rsd) <= rsd, true)
    }

    Seq(0.01 -> 14, 0.02 -> 12, 0.05 -> 9, 0.1 -> 7, 0.25 -> 5, 0.001 -> 21).foreach { case (rsd, lgK) =>
      check(s"lgConfigK for rsd $rsd", lgConfigK(rsd), lgK)
    }

    check("relative error above", relativeError(110, 100), 0.1)
    check("relative error below", relativeError(90, 100), 0.1)
  }

  // ---------- Checks with Spark ----------

  /** requireText = false keeps messages without text (like bot-risk); true drops them (like the spam jobs). */
  private def checkMessageFilter(spark: SparkSession): Unit = {
    val folder = Files.createTempDirectory("hll-check")
    val file = folder.resolve("chat_messages.jsonl")
    Files.write(file, Seq(
      """{"type": "message", "channel": "c", "ts_ms": 1796931900000, "user_id": "u1", "text": "hi"}""",
      """{"type": "message", "channel": "c", "ts_ms": 1796931900001, "user_id": "u2", "text": null}""",
      """{"type": "notice", "channel": "c", "ts_ms": 1796931900002, "user_id": "u3", "text": "sub"}""",
      """{"type": "message", "channel": "c", "ts_ms": 1796931900003, "user_id": null, "text": "x"}""",
      """{"type": "message", "channel": null, "ts_ms": 1796931900004, "user_id": "u4", "text": "x"}""",
      """{"type": "message", "channel": "c", "ts_ms": null, "user_id": "u5", "text": "x"}"""
    ).asJava, StandardCharsets.UTF_8)

    def users(requireText: Boolean): Set[String] = {
      val messages = BenchmarkIO.readMessages(spark, folder.toString, requireText)
      val ids = messages.select("user_id").collect().map(_.getString(0)).toSet
      messages.unpersist()
      ids
    }
    check("bot-risk filter keeps a message without text", users(requireText = false), Set("u1", "u2"))
    check("spam filter drops a message without text", users(requireText = true), Set("u1"))

    Files.delete(file)
    Files.delete(folder)
  }

  /** Every user writes 3 times in its window; windows of 10, 1000 and 100000 distinct users. */
  private def windows(spark: SparkSession): DataFrame =
    Seq(10, 1000, 100000).map { n =>
      spark.range(3L * n).select(lit(s"w$n").as("window"), (col("id") % n).cast("string").as("user_id"))
    }.reduce(_ union _)

  private def checkCounts(spark: SparkSession): Unit = {
    val counts = windows(spark).groupBy("window")
      .agg(count_distinct(col("user_id")).as("exact"), approx_count_distinct(col("user_id"), Rsd).as("approx"))
      .collect().map(r => r.getString(0) -> (r.getLong(1), r.getLong(2))).toMap

    Seq(10, 1000, 100000).foreach { n =>
      val (exact, approx) = counts(s"w$n")
      check(s"exact count of window w$n", exact, n.toLong)
      // 3 standard errors: a wrong result here is very unlikely to be chance
      within(s"approx_count_distinct of window w$n", approx, n, 3 * trueRsd(Rsd))
    }
  }

  /** Two minutes with 60000 users each, 20000 of them in both: 100000 distinct users. */
  private def checkMerging(spark: SparkSession): Unit = {
    val lgK = lgConfigK(Rsd)
    val minutes = spark.range(0, 60000).select(lit(1).as("minute"), col("id").cast("string").as("user_id"))
      .union(spark.range(40000, 100000).select(lit(2).as("minute"), col("id").cast("string").as("user_id")))
    val perMinute = minutes.groupBy("minute")
      .agg(count_distinct(col("user_id")).as("exact"), hll_sketch_agg(col("user_id"), lgK).as("sketch"))
      .cache()

    val sumOfCounts = perMinute.agg(sum("exact")).head().getLong(0)
    check("sum of per-minute counts counts the 20000 shared users twice", sumOfCounts, 120000L)

    val merged = perMinute.agg(hll_sketch_estimate(hll_union_agg(col("sketch")))).head().getLong(0)
    within("merged sketches estimate the 100000 distinct users", merged, 100000L, 3 * 1.04 / math.sqrt(1 << lgK))

    // A merge keeps the larger value of every register, so sketches merged again change nothing.
    // Both sides merge two or more sketches: then DataSketches estimates from the registers alone.
    // (A union of a single sketch keeps that sketch's HIP estimate, which can differ by about one standard error.)
    val sketches = perMinute.select("sketch")
    def mergedEstimate(parts: DataFrame): Long = parts.agg(hll_sketch_estimate(hll_union_agg(col("sketch")))).head().getLong(0)
    val once = mergedEstimate(sketches)
    val repeated = mergedEstimate(sketches.union(sketches))
    check("merging the same minutes again gives the same estimate", repeated, once)

    perMinute.unpersist()
  }

  /** HllBenchmark.scopeKey assumes Spark's windows start at multiples of their length since 1970. */
  private def checkWindowStarts(spark: SparkSession): Unit = {
    val times = Seq(1796931900000L, 1796935499999L, 1796935500000L, 1796939123456L)
    val starts = spark.createDataFrame(times.map(Tuple1(_))).toDF("ts_ms")
      .select(col("ts_ms"), window(timestamp_millis(col("ts_ms")), "60 minutes").getField("start").as("start"))
      .collect().map(r => r.getLong(0) -> r.getTimestamp(1).getTime).toMap
    times.foreach { ts =>
      check(s"hour window start of $ts", starts(ts), Math.floorDiv(ts, 3600000L) * 3600000L)
    }
  }
}
