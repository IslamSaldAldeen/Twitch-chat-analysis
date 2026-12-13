package com.twitchchatpulse.pds

import com.twitchchatpulse.pds.BenchmarkIO.{readMessages, saveRows, timed, withWindows, writeToMongo}
import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.util.HyperLogLogPlusPlusHelper
import org.apache.spark.sql.functions._
import org.apache.spark.util.SizeEstimator

import java.nio.file.Paths
import java.sql.Timestamp
import java.time.Instant
import scala.collection.mutable
import scala.jdk.CollectionConverters._

/**
 * The "params" object of a pds_benchmarks document.
 * method: approx_count_distinct, hll_sketch_agg or "sum of per-minute counts".
 * rsd: the relative standard deviation asked for (none for the sum of counts).
 * lg_config_k: only for hll_sketch_agg. scope: "per channel" or "all channels".
 * window_minutes: 0 means the whole recording.
 */
case class HllParams(method: String, rsd: Option[Double], lg_config_k: Option[Int], scope: String, window_minutes: Int)

/** One pds_benchmarks document (see "Data contracts" in the README). */
case class HllBenchmark(
    structure: String,
    experiment: String,
    dataset: String,
    params: HllParams,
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
 * HyperLogLog benchmark for distinct chatters (batch job, reads files only).
 *
 * The messages are filtered like the bot-risk job does (type "message" with a channel and a
 * user_id), which counts chatters_hll = approx_count_distinct(user_id) per channel per minute.
 * For every recording folder (chat_messages.jsonl):
 *  1. Accuracy: exact count_distinct against approx_count_distinct with every rsd, in 1-minute
 *     windows per channel: mean, p95 and max relative error, the share of windows within rsd and
 *     within 2 * rsd, time and memory. rsd is one standard deviation, so about 68% of the windows
 *     are expected within rsd and about 95% within 2 * rsd.
 *  2. Scaling: the same over growing scopes: windows of 1, 5, 15 and 60 minutes per channel, the
 *     whole recording per channel, and all channels over the whole recording. Windows longer than
 *     the recording are skipped. Memory is that of the largest window (most chatters): its exact
 *     id set against one sketch, to show that exact grows with the chatters and HLL does not.
 *  3. Merging: per-minute sketches (hll_sketch_agg) merged with hll_union_agg into hourly,
 *     whole-recording and all-channel estimates, against the exact count and against the wrong
 *     "sum of per-minute counts", which counts a chatter once for every minute they write in.
 *     approx_count_distinct cannot be used here: Spark does not let its sketch be stored or merged.
 *     hll_sketch_agg is the DataSketches HLL; its lgConfigK is chosen to match each rsd.
 *
 * Relative error of a window: |estimate - exact| / exact.
 *
 * Timing: every method starts from the same cached messages and ends with a collect of the counts.
 * One untimed warm-up first, then one run per setting, so times can vary between runs.
 *
 * Memory:
 *  - approx_count_distinct: the register words of Spark's HLL++ for that rsd (taken from Spark),
 *    the same for every window however many chatters it has.
 *  - hll_sketch_agg: the real size of the stored per-minute sketches (octet_length).
 *  - exact: the distinct id sets (java.util.HashSet), estimated with SizeEstimator.
 *  - sum of per-minute counts: one long per minute and channel.
 *
 * Usage: HllBenchmark <recording folder>... [options]
 *   --rsd 0.01,0.02,0.05,0.1            rsd values (0.05 is Spark's default, used by bot-risk)
 *   --scaling-minutes 1,5,15,60         window lengths per channel in the scaling experiment
 *   --no-write                          print only, insert nothing into pds_benchmarks
 * The rows are always saved to target/hll-benchmark/rows-<run time>.jsonl first, also with --no-write.
 * Environment variables: MONGODB_URI, MONGODB_DATABASE
 */
object HllBenchmark {

  private val Structure = "hll"
  private val BotRiskMinutes = 1          // the window length of the bot-risk job
  private val HourMinutes = 60
  private val WholeRecording = 0          // window_minutes of a scope that is the whole recording
  private val AllChannels = "all"
  private val MinuteCountBytes = 8L       // one stored long per minute and channel
  private val RowsFolder = Paths.get("target", "hll-benchmark")
  private val Keys = Seq(col("channel"), col("window_start"))

  private case class Options(folders: Seq[String], rsds: Seq[Double], scalingMinutes: Seq[Int], write: Boolean)

  /** Where chatters are counted: windows of windowMinutes (0 = whole recording), per channel or all together. */
  private case class Scope(windowMinutes: Int, allChannels: Boolean) {
    def channels: String = if (allChannels) "all channels" else "per channel"
    def name: String = channels + ", " + (if (windowMinutes == WholeRecording) "whole recording" else s"$windowMinutes min")
  }

  /** One window of a scope: exact distinct chatters, the estimate per rsd, and the size of the exact id set. */
  private case class WindowCount(channel: String, startMs: Long, exact: Long, estimates: Map[Double, Long], setBytes: Long)

  /** All windows of one scope, with the time of the exact and of every approx run. */
  private case class ScopeResult(scope: Scope, messages: Long, windows: Seq[WindowCount], exactMs: Long,
                                 approxMs: Map[Double, Long]) {
    def largest: WindowCount = windows.maxBy(_.exact)
    def errors(estimateOf: WindowCount => Long): Seq[Double] = windows.map(w => relativeError(estimateOf(w), w.exact))
  }

  private case class ErrorStats(mean: Double, p95: Double, max: Double)

  /** Makes the rows of one recording and run. */
  private case class Rows(dataset: String, runAt: Timestamp) {
    def apply(experiment: String, params: HllParams, nItems: Long, metric: String, error: Double,
              memoryApprox: Long, memoryExact: Long, timeApprox: Long, timeExact: Long): HllBenchmark =
      HllBenchmark(Structure, experiment, dataset, params, nItems, metric, error,
        memoryApprox, memoryExact, timeApprox, timeExact, runAt)
  }

  def main(args: Array[String]): Unit = {
    val options = parseOptions(args)
    val runAt = Timestamp.from(Instant.now())

    val spark = SparkSession.builder()
      .appName("TwitchChatPulse HLL Benchmark")
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "8")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    val recordings = options.folders.map(folder => folder -> readMessages(spark, folder, requireText = false))
    warmUp(recordings.minBy(_._2.count())._2, options.rsds)

    val rows = recordings.flatMap { case (folder, messages) =>
      val dataset = Paths.get(folder).getFileName.toString
      println(s"\n========== $dataset ==========")
      val rows = benchmarkRecording(messages, options, Rows(dataset, runAt))
      messages.unpersist()
      rows
    }

    // Saved first, so that a failed insert does not lose the results
    val saved = saveRows(spark, rows, RowsFolder, runAt)
    println(s"\n${rows.size} rows saved to $saved")
    if (options.write) {
      writeToMongo(spark, rows)
      println(s"\n${rows.size} rows inserted into pds_benchmarks")
    } else
      println(s"\n--no-write: ${rows.size} rows not inserted")
    spark.stop()
  }

  // ---------- One recording ----------

  private def benchmarkRecording(messages: DataFrame, options: Options, rows: Rows): Seq[HllBenchmark] = {
    val bounds = messages.agg(min("ts_ms"), max("ts_ms")).head()
    val recordingMinutes = (bounds.getLong(1) - bounds.getLong(0)) / 60000.0
    val (windowLengths, skipped) = options.scalingMinutes.distinct.sorted.partition(_ <= recordingMinutes)
    if (skipped.nonEmpty)
      println(f"recording is $recordingMinutes%.0f minutes long: skipping windows of ${skipped.mkString(", ")} minutes")

    // Every scope is measured once and shared by the experiments that use it
    val results = mutable.HashMap.empty[Scope, ScopeResult]
    def result(scope: Scope): ScopeResult = results.getOrElseUpdate(scope, measureScope(messages, scope, options.rsds))
    val wholeScopes = Seq(Scope(WholeRecording, allChannels = false), Scope(WholeRecording, allChannels = true))

    val minutes = result(Scope(BotRiskMinutes, allChannels = false))
    val accuracyRows = accuracy(minutes, options.rsds, rows)

    val scalingScopes = windowLengths.map(Scope(_, allChannels = false)) ++ wholeScopes
    val scalingRows = scaling(scalingScopes.map(result), options.rsds, rows)

    val hourly =
      if (recordingMinutes >= HourMinutes) Seq(Scope(HourMinutes, allChannels = false))
      else { println("\nrecording shorter than an hour: no hourly merge"); Seq.empty }
    val mergeRows = merging(messages, minutes, (hourly ++ wholeScopes).map(result), options.rsds, rows)

    accuracyRows ++ scalingRows ++ mergeRows
  }

  /** Exact and approx counts of every window of a scope, timed, plus the exact id sets. */
  private def measureScope(messages: DataFrame, scope: Scope, rsds: Seq[Double]): ScopeResult = {
    val data = keyed(messages, scope).cache()
    val n = data.count()

    // Timed: each method alone, from the same cached data, ending with a collect of the counts
    val (_, exactMs) = timed(data.groupBy(Keys: _*).agg(count_distinct(col("user_id"))).collect())
    val approxMs = rsds.map { rsd =>
      rsd -> timed(data.groupBy(Keys: _*).agg(approx_count_distinct(col("user_id"), rsd)).collect())._2
    }.toMap

    // Not timed: all counts and the id sets in one pass, for the errors and the exact memory
    val estimates = rsds.indices.map(i => approx_count_distinct(col("user_id"), rsds(i)).as(s"approx_$i"))
    val windows = data.groupBy(Keys: _*)
      .agg(count_distinct(col("user_id")).as("exact"), (collect_set(col("user_id")).as("ids") +: estimates): _*)
      .collect().toSeq
      .map { r =>
        val ids = new java.util.HashSet[String](r.getSeq[String](3).asJava)
        WindowCount(r.getString(0), r.getTimestamp(1).getTime, r.getLong(2),
          rsds.indices.map(i => rsds(i) -> r.getLong(4 + i)).toMap, SizeEstimator.estimate(ids))
      }
    data.unpersist()
    ScopeResult(scope, n, windows, exactMs, approxMs)
  }

  // ---------- Experiment 1: accuracy per rsd ----------

  private def accuracy(result: ScopeResult, rsds: Seq[Double], rows: Rows): Seq[HllBenchmark] = {
    val experiment = "distinct chatters per minute, accuracy"
    val exactBytes = result.windows.map(_.setBytes).sum
    val chatters = result.windows.map(_.exact).sorted
    println(s"\nexperiment 1: ${result.scope.name}, ${result.windows.size} windows, ${result.messages} messages, " +
      s"chatters per window: median ${chatters(chatters.size / 2)}, max ${chatters.last}")
    println("   rsd  true rsd  sketch B   mean err    p95 err    max err  within rsd  within 2rsd  " +
      "approx ms  exact ms  approx KB  exact KB")

    rsds.flatMap { rsd =>
      val errors = result.errors(_.estimates(rsd))
      val s = stats(errors)
      val within = shareWithin(errors, rsd)
      val within2 = shareWithin(errors, 2 * rsd)
      val approxBytes = result.windows.size * hllBytes(rsd)
      println(f"$rsd%6.3f ${trueRsd(rsd)}%9.4f ${hllBytes(rsd)}%9d ${pct(s.mean)} ${pct(s.p95)} ${pct(s.max)} " +
        f"${within * 100}%10.1f%% ${within2 * 100}%11.1f%% ${result.approxMs(rsd)}%10d ${result.exactMs}%9d " +
        f"${approxBytes / 1e3}%10.1f ${exactBytes / 1e3}%9.1f")

      val params = HllParams("approx_count_distinct", Some(rsd), None, result.scope.channels, result.scope.windowMinutes)
      Seq("mean relative error" -> s.mean, "p95 relative error" -> s.p95, "max relative error" -> s.max,
          "share within rsd" -> within, "share within 2 rsd" -> within2).map { case (metric, value) =>
        rows(experiment, params, result.messages, metric, value, approxBytes, exactBytes,
          result.approxMs(rsd), result.exactMs)
      }
    }
  }

  // ---------- Experiment 2: scaling ----------

  private def scaling(results: Seq[ScopeResult], rsds: Seq[Double], rows: Rows): Seq[HllBenchmark] = {
    val experiment = "distinct chatters, scaling"
    println("\nexperiment 2: scope                          windows  largest window chatters  exact KB (largest)  " +
      "exact KB (all) |    rsd  sketch B   mean err    max err  approx ms  exact ms")

    results.flatMap { result =>
      val largest = result.largest
      val allBytes = result.windows.map(_.setBytes).sum
      rsds.flatMap { rsd =>
        val s = stats(result.errors(_.estimates(rsd)))
        println(f"              ${result.scope.name}%-32s ${result.windows.size}%7d ${largest.exact}%24d " +
          f"${largest.setBytes / 1e3}%19.1f ${allBytes / 1e3}%15.1f | $rsd%6.3f ${hllBytes(rsd)}%9d " +
          f"${pct(s.mean)} ${pct(s.max)} ${result.approxMs(rsd)}%10d ${result.exactMs}%9d")

        val params = HllParams("approx_count_distinct", Some(rsd), None, result.scope.channels, result.scope.windowMinutes)
        Seq("mean relative error" -> s.mean, "max relative error" -> s.max).map { case (metric, value) =>
          rows(experiment, params, largest.exact, metric, value, hllBytes(rsd), largest.setBytes,
            result.approxMs(rsd), result.exactMs)
        }
      }
    }
  }

  // ---------- Experiment 3: merging per-minute sketches ----------

  private def merging(messages: DataFrame, minutes: ScopeResult, results: Seq[ScopeResult], rsds: Seq[Double],
                      rows: Rows): Seq[HllBenchmark] = {
    val experiment = "distinct chatters, merged per-minute sketches"
    // An exact merge would need the per-minute id sets themselves
    val minuteSetBytes = minutes.windows.map(_.setBytes).sum
    println(s"\nexperiment 3: ${minutes.windows.size} per-minute windows merged; " +
      f"exact per-minute id sets ${minuteSetBytes / 1e3}%.1f KB")
    println("   method                          scope                             mean err    max err  " +
      "approx KB  merge ms  exact ms")

    def line(method: String, result: ScopeResult, s: ErrorStats, bytes: Long, ms: Long): Unit =
      println(f"   $method%-31s ${result.scope.name}%-32s ${pct(s.mean)} ${pct(s.max)} ${bytes / 1e3}%10.1f " +
        f"$ms%9d ${result.exactMs}%9d")

    // The wrong merge: adding the exact per-minute counts
    val sumBytes = minutes.windows.size * MinuteCountBytes
    val sumRows = results.flatMap { result =>
      val (sums, ms) = timed(minutes.windows.groupBy(w => scopeKey(w.channel, w.startMs, result.scope))
        .map { case (key, ws) => key -> ws.map(_.exact).sum })
      val s = stats(result.errors(w => sums((w.channel, w.startMs))))
      line("sum of per-minute counts", result, s, sumBytes, ms)
      val params = HllParams("sum of per-minute counts", None, None, result.scope.channels, result.scope.windowMinutes)
      Seq("mean relative error" -> s.mean, "max relative error" -> s.max).map { case (metric, value) =>
        rows(experiment, params, result.messages, metric, value, sumBytes, minuteSetBytes, ms, result.exactMs)
      }
    }

    val minuteData = keyed(messages, minutes.scope).cache()
    minuteData.count()
    val sketchRows = rsds.flatMap { rsd =>
      val lgK = lgConfigK(rsd)
      val (sketches, buildMs) = timed {
        val sketches = minuteData.groupBy(Keys: _*).agg(hll_sketch_agg(col("user_id"), lgK).as("sketch")).cache()
        sketches.count()
        sketches
      }
      val sketchBytes = sketches.agg(sum(octet_length(col("sketch")))).head().getLong(0)
      println(f"   hll_sketch_agg lgConfigK $lgK (rsd $rsd): per-minute sketches built in $buildMs ms, " +
        f"${sketchBytes / 1e3}%.1f KB stored")

      val scopeRows = results.flatMap { result =>
        val (estimates, ms) = timed {
          regroup(sketches, result.scope).groupBy(Keys: _*)
            .agg(hll_sketch_estimate(hll_union_agg(col("sketch"))).as("estimate"))
            .collect()
            .map(r => (r.getString(0), r.getTimestamp(1).getTime) -> r.getLong(2)).toMap
        }
        val s = stats(result.errors(w => estimates((w.channel, w.startMs))))
        line(s"hll_sketch_agg, lgConfigK $lgK", result, s, sketchBytes, ms)
        val params = HllParams("hll_sketch_agg", Some(rsd), Some(lgK), result.scope.channels, result.scope.windowMinutes)
        Seq("mean relative error" -> s.mean, "max relative error" -> s.max).map { case (metric, value) =>
          rows(experiment, params, result.messages, metric, value, sketchBytes, minuteSetBytes, ms, result.exactMs)
        }
      }
      sketches.unpersist()
      scopeRows
    }
    minuteData.unpersist()
    sumRows ++ sketchRows
  }

  // ---------- Scopes ----------

  /** channel, window_start and user_id of every message, keyed by the windows of the scope. */
  private def keyed(messages: DataFrame, scope: Scope): DataFrame = {
    val windowed =
      if (scope.windowMinutes == WholeRecording) messages.withColumn("window_start", wholeRecordingStart)
      else withWindows(messages, scope.windowMinutes)
    val channels = if (scope.allChannels) windowed.withColumn("channel", lit(AllChannels)) else windowed
    channels.select("channel", "window_start", "user_id")
  }

  /** Moves per-minute rows (channel, window_start) to the windows of a larger scope. */
  private def regroup(perMinute: DataFrame, scope: Scope): DataFrame = {
    val windowed =
      if (scope.windowMinutes == WholeRecording) perMinute.withColumn("window_start", wholeRecordingStart)
      else perMinute.withColumn("window_start", window(col("window_start"), s"${scope.windowMinutes} minutes").getField("start"))
    if (scope.allChannels) windowed.withColumn("channel", lit(AllChannels)) else windowed
  }

  /** The same key as keyed and regroup, on the driver. Spark's windows start at multiples of their length. */
  private def scopeKey(channel: String, startMs: Long, scope: Scope): (String, Long) = {
    val windowMs = scope.windowMinutes * 60000L
    val start = if (scope.windowMinutes == WholeRecording) 0L else Math.floorDiv(startMs, windowMs) * windowMs
    (if (scope.allChannels) AllChannels else channel, start)
  }

  /** window_start of a whole-recording scope: one fixed value, so the same grouping code works. */
  private def wholeRecordingStart: Column = timestamp_millis(lit(0L))

  // ---------- Sketch sizes ----------

  /** Bytes of one approx_count_distinct sketch: Spark's HLL++ registers, packed into 64-bit words. */
  def hllBytes(rsd: Double): Long = new HyperLogLogPlusPlusHelper(rsd).numWords.toLong * 8

  /** The standard error Spark really gets for an rsd (it rounds the number of registers up). */
  def trueRsd(rsd: Double): Double = new HyperLogLogPlusPlusHelper(rsd).trueRsd

  /** lgConfigK of hll_sketch_agg with at most the error of rsd: 1.04 / sqrt(2^lgK) <= rsd, within 4..21. */
  def lgConfigK(rsd: Double): Int =
    math.min(21, math.max(4, math.ceil(2 * math.log(1.04 / rsd) / math.log(2)).toInt))

  // ---------- Helpers ----------

  def relativeError(estimate: Long, exact: Long): Double = math.abs(estimate - exact).toDouble / exact

  private def stats(errors: Seq[Double]): ErrorStats = {
    val sorted = errors.sorted.toIndexedSeq
    val p95 = sorted(math.max(0, math.ceil(0.95 * sorted.size).toInt - 1))
    ErrorStats(sorted.sum / sorted.size, p95, sorted.last)
  }

  private def shareWithin(errors: Seq[Double], limit: Double): Double =
    errors.count(_ <= limit).toDouble / errors.size

  private def pct(value: Double): String = f"${value * 100}%9.3f%%"

  /** Runs every method once on the smallest recording, so that start-up costs are not timed. */
  private def warmUp(messages: DataFrame, rsds: Seq[Double]): Unit = {
    val data = keyed(messages, Scope(BotRiskMinutes, allChannels = false))
    data.groupBy(Keys: _*).agg(count_distinct(col("user_id")), collect_set(col("user_id"))).collect()
    rsds.foreach(rsd => data.groupBy(Keys: _*).agg(approx_count_distinct(col("user_id"), rsd)).collect())
    data.groupBy(Keys: _*).agg(hll_sketch_agg(col("user_id"), lgConfigK(rsds.head)).as("sketch"))
      .groupBy(col("channel")).agg(hll_sketch_estimate(hll_union_agg(col("sketch")))).collect()
  }

  private def parseOptions(args: Array[String]): Options = {
    val usage = "Usage: HllBenchmark <recording folder>... [--rsd 0.01,0.02,0.05,0.1] " +
      "[--scaling-minutes 1,5,15,60] [--no-write]"

    @annotation.tailrec
    def loop(rest: List[String], options: Options): Options = rest match {
      case Nil => options
      case "--no-write" :: tail => loop(tail, options.copy(write = false))
      case "--rsd" :: value :: tail => loop(tail, options.copy(rsds = value.split(",").map(_.trim.toDouble).toSeq))
      case "--scaling-minutes" :: value :: tail =>
        loop(tail, options.copy(scalingMinutes = value.split(",").map(_.trim.toInt).toSeq))
      case option :: _ if option.startsWith("--") =>
        throw new IllegalArgumentException(s"Unknown option or missing value: $option. $usage")
      case folder :: tail => loop(tail, options.copy(folders = options.folders :+ folder))
    }

    val options = loop(args.toList, Options(Seq.empty, Seq(0.01, 0.02, 0.05, 0.1), Seq(1, 5, 15, 60), write = true))
    require(options.folders.nonEmpty, usage)
    require(options.rsds.nonEmpty, s"Give at least one rsd. $usage")
    // Spark needs at least 2^4 registers (rsd <= about 0.27); below 0.001 lgConfigK would pass 21
    require(options.rsds.forall(rsd => rsd >= 0.001 && rsd <= 0.25), s"rsd must be between 0.001 and 0.25. $usage")
    require(options.scalingMinutes.forall(_ > 0), s"Window lengths must be positive. $usage")
    options.copy(rsds = options.rsds.distinct.sorted)
  }
}
