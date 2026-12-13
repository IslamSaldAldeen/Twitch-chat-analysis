package com.twitchchatpulse.pds

import com.twitchchatpulse.common.Schemas
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{coalesce, col, count, count_if, expr, lit, not, udf}
import org.apache.spark.util.SizeEstimator

import java.io.File
import java.sql.Timestamp
import java.time.Instant
import java.util.Locale
import scala.collection.immutable.HashSet

/** The "params" object of a pds_benchmarks document. */
case class BloomParams(fpp: Double, expected_items: Long)

/** One pds_benchmarks document (see "Data contracts" in the README). */
case class BloomBenchmark(
    structure: String,
    experiment: String,
    dataset: String,
    params: BloomParams,
    n_items: Long,
    error_metric: String,
    error: Double,
    memory_bytes_approx: Long,
    memory_bytes_exact: Long,
    time_ms_approx: Long,
    time_ms_exact: Long,
    run_at: Timestamp
)

/**
 * Bloom filter benchmark (batch job).
 *
 * Problem: when a user writes in chat, is this chatter returning (seen before) or new?
 * The exact answer needs the set of every user_id seen so far, and that set grows with the
 * number and length of the ids.
 *
 * Why a Bloom filter fits:
 *  - Fixed memory: its size is set when it is created, by the expected number of users and the
 *    false positive probability (fpp). The ids themselves are never stored.
 *  - No false negatives: a returning chatter is never called new. The only possible mistake is
 *    calling a new chatter returning, with a probability close to the chosen fpp.
 *
 * The recording is split in time at the median ts_ms: the first half is the history, the second
 * half is "now". The filter is built on the history and checked with the users of the second half,
 * then compared with an exact HashSet (error, memory, time). Users are matched across all channels.
 * One document per fpp is inserted into the MongoDB collection "pds_benchmarks".
 *
 * Settings:
 *  - first program argument: input JSONL file (default C:\Users\islam\Desktop\live_chat_test.jsonl)
 *  - MONGODB_URI env var (default mongodb://localhost:27017)
 *  - MONGODB_DATABASE env var (default twitch_chat_pulse)
 */
object BloomFilterBenchmark {

  private val defaultInputPath = "C:\\Users\\islam\\Desktop\\live_chat_test.jsonl"
  private val defaultMongoUri = "mongodb://localhost:27017"
  private val defaultMongoDatabase = "twitch_chat_pulse"
  private val benchmarksCollection = "pds_benchmarks"

  private val fppTargets = Seq(0.1, 0.01, 0.001)
  private val timedRuns = 3

  /** Result of one lookup pass: new users called returning, and returning users called new. */
  private case class LookupErrors(falsePositives: Long, falseNegatives: Long)

  /** Result of one run: the lookup errors, the filter size (0 for the exact run) and the time. */
  private case class RunResult(errors: LookupErrors, filterBytes: Long, timeMs: Long)

  def main(args: Array[String]): Unit = {

    // ===== 1. Settings =====
    val inputPath = args.headOption.getOrElse(defaultInputPath)
    val mongoUri = sys.env.getOrElse("MONGODB_URI", defaultMongoUri)
    val mongoDatabase = sys.env.getOrElse("MONGODB_DATABASE", defaultMongoDatabase)
    val dataset = new File(inputPath).getName

    // ===== 2. Spark session =====
    val spark = SparkSession.builder()
      .appName("TwitchChatPulse Bloom Filter Benchmark")
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    import spark.implicits._

    // ===== 3. Read chat messages =====
    val messages = spark.read.schema(Schemas.chatEvent).json(inputPath)
      .filter(col("type") === "message" && col("user_id").isNotNull && col("ts_ms").isNotNull)
      .select("user_id", "ts_ms")
      .cache()

    val messageCount = messages.count()
    require(messageCount > 0, s"No chat messages with a user_id in $inputPath")

    // ===== 4. Split in time: history and now =====
    val medianTsMs = messages.select(expr("percentile(ts_ms, 0.5)")).as[Double].head()

    // Cached and counted here, so reading the file is not part of the measured times
    val historyUsers = messages.filter(col("ts_ms") < medianTsMs)
      .select("user_id").distinct().cache()
    val historyCount = historyUsers.count()
    require(historyCount > 0, "The first half of the recording has no users")

    // ===== 5. Exact answer: returning or new =====
    val nowUsers = messages.filter(col("ts_ms") >= medianTsMs)
      .select("user_id").distinct()
      .join(historyUsers.withColumn("seen", lit(true)), Seq("user_id"), "left")
      .select(col("user_id"), coalesce(col("seen"), lit(false)).as("is_returning"))
      .cache()

    val (nowCount, returningCount) = nowUsers
      .select(count(lit(1)), count_if(col("is_returning")))
      .as[(Long, Long)].head()
    val newCount = nowCount - returningCount
    require(newCount > 0, "The second half of the recording has no new users")

    val exactBytes = SizeEstimator.estimate(HashSet.from(historyUsers.as[String].collect()))

    // ===== 6. Benchmark each fpp =====
    // One run of each that is not measured, so the first fpp does not pay for JVM warm-up
    runBloom(spark, historyUsers, nowUsers, historyCount, fppTargets.head)
    runExact(spark, historyUsers, nowUsers)

    val results = fppTargets.map { fpp =>
      val bloomRuns = Seq.fill(timedRuns)(runBloom(spark, historyUsers, nowUsers, historyCount, fpp))
      val exactRuns = Seq.fill(timedRuns)(runExact(spark, historyUsers, nowUsers))

      // The HashSet must agree with the exact answer of step 5
      require(exactRuns.forall(_.errors == LookupErrors(0, 0)), "The HashSet lookup gave a wrong answer")

      // Hashing is deterministic: every run of the same fpp gives the same errors and size
      val bloom = bloomRuns.head
      val document = BloomBenchmark(
        structure = "bloom",
        experiment = "returning chatters (seen in first half)",
        dataset = dataset,
        params = BloomParams(fpp, historyCount),
        n_items = historyCount,
        error_metric = "false positive rate",
        error = bloom.errors.falsePositives.toDouble / newCount,
        memory_bytes_approx = bloom.filterBytes,
        memory_bytes_exact = exactBytes,
        time_ms_approx = median(bloomRuns.map(_.timeMs)),
        time_ms_exact = median(exactRuns.map(_.timeMs)),
        run_at = Timestamp.from(Instant.now())
      )
      (document, bloom.errors)
    }

    // ===== 7. Write to MongoDB =====
    results.map(_._1).toDF().coalesce(1).write
      .format("mongodb")
      .mode("append")
      .option("spark.mongodb.connection.uri", mongoUri)
      .option("spark.mongodb.database", mongoDatabase)
      .option("spark.mongodb.collection", benchmarksCollection)
      // Every run is a new document (see docs/mongodb_writes.md)
      .option("operationType", "insert")
      .save()

    // ===== 8. Print the results =====
    println("================================")
    println(s"Dataset:             $dataset ($messageCount messages)")
    println(s"History users (H):   $historyCount")
    println(s"Now users:           $nowCount")
    println(s"  returning:         $returningCount")
    println(s"  new:               $newCount")
    println("================================")

    val rowFormat = "%-10s %12s %10s %10s %12s %12s %13s %9s %9s"
    println(rowFormat.format("fpp target", "measured FPR", "false pos", "false neg",
      "Bloom bytes", "exact bytes", "exact / Bloom", "Bloom ms", "exact ms"))
    results.foreach { case (document, errors) =>
      val memoryRatio = document.memory_bytes_exact.toDouble / document.memory_bytes_approx
      println(rowFormat.format(
        document.params.fpp.toString,
        "%.5f".formatLocal(Locale.ROOT, document.error),
        errors.falsePositives,
        errors.falseNegatives,
        document.memory_bytes_approx,
        document.memory_bytes_exact,
        "%.1fx".formatLocal(Locale.ROOT, memoryRatio),
        document.time_ms_approx,
        document.time_ms_exact
      ))
    }
    println(s"Inserted ${results.size} documents into $mongoDatabase.$benchmarksCollection")

    spark.stop()
  }

  /** Builds the Bloom filter on the history, then checks every "now" user with it. */
  private def runBloom(spark: SparkSession, historyUsers: DataFrame, nowUsers: DataFrame,
                       expectedItems: Long, fpp: Double): RunResult = {
    val start = System.nanoTime()

    val filter = historyUsers.stat.bloomFilter("user_id", expectedItems, fpp)
    val broadcastFilter = spark.sparkContext.broadcast(filter)
    val errors = lookup(nowUsers, userId => broadcastFilter.value.mightContain(userId))

    val timeMs = elapsedMs(start)
    broadcastFilter.destroy()
    RunResult(errors, filter.bitSize() / 8, timeMs)
  }

  /** Same steps as runBloom with an exact HashSet, so both times include the same Spark work. */
  private def runExact(spark: SparkSession, historyUsers: DataFrame, nowUsers: DataFrame): RunResult = {
    import spark.implicits._

    val start = System.nanoTime()

    val userIds = HashSet.from(historyUsers.as[String].collect())
    val broadcastIds = spark.sparkContext.broadcast(userIds)
    val errors = lookup(nowUsers, userId => broadcastIds.value.contains(userId))

    val timeMs = elapsedMs(start)
    broadcastIds.destroy()
    RunResult(errors, 0L, timeMs)
  }

  /** Asks `isKnown` for every "now" user and counts the answers that differ from the exact one. */
  private def lookup(nowUsers: DataFrame, isKnown: String => Boolean): LookupErrors = {
    val isKnownUdf = udf(isKnown)

    val row = nowUsers
      .withColumn("predicted", isKnownUdf(col("user_id")))
      .select(
        count_if(col("predicted") && not(col("is_returning"))),
        count_if(not(col("predicted")) && col("is_returning"))
      )
      .head()

    LookupErrors(row.getLong(0), row.getLong(1))
  }

  private def elapsedMs(startNanos: Long): Long = (System.nanoTime() - startNanos) / 1000000

  private def median(values: Seq[Long]): Long = values.sorted.apply(values.size / 2)
}
