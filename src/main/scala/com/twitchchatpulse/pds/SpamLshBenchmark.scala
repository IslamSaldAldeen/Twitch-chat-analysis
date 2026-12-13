package com.twitchchatpulse.pds

import com.twitchchatpulse.common.Schemas
import com.twitchchatpulse.pds.SpamClusters.{Settings, SpamCluster, TextPair, TextPosts, WindowKey}
import org.apache.spark.ml.functions.vector_to_array
import org.apache.spark.ml.linalg.{Vector, Vectors}
import org.apache.spark.sql.{DataFrame, Dataset, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.util.SizeEstimator

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.sql.Timestamp
import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter
import scala.collection.mutable
import scala.jdk.CollectionConverters._

/** The "params" object of a pds_benchmarks document. pairs: which pairs the numbers belong to. */
case class LshParams(num_hash_tables: Int, threshold: Double, window_minutes: Int, pairs: String)

/** One pds_benchmarks document (see "Data contracts" in the README). */
case class LshBenchmark(
    structure: String,
    experiment: String,
    dataset: String,
    params: LshParams,
    n_items: Long,
    error_metric: String,
    error: Double,
    memory_bytes_approx: Long,
    memory_bytes_exact: Long,
    time_ms_approx: Long,
    time_ms_exact: Long,
    run_at: Timestamp
)

/** A text with the block of its window it belongs to, sent to one pair of blocks (low, high). */
case class BlockText(channel: String, window_start: Timestamp, window_end: Timestamp,
                     low: Int, high: Int, block: Int, norm: String)

/**
 * MinHash LSH benchmark for near-duplicate spam detection (batch job, reads files only).
 *
 * For every recording folder (chat_messages.jsonl, and ground_truth.json if present):
 *  1. Hash tables: exact all-pairs Jaccard against LSH with 1, 3, 5 and 10 hash tables in
 *     5-minute windows per channel: pair recall, time and estimated memory.
 *  2. Scaling: exact against LSH (5 hash tables) with growing windows, per channel and with all
 *     channels in one window (bots that spam several channels at once). Windows longer than the
 *     recording are skipped. For each mode the growth of both times is fitted as
 *     time = c * pairs^b, and the point where the two lines meet is printed if they do.
 *  3. Detection: the clusters and the "suspicious" rule of the streaming job, compared with the
 *     injected bots in ground_truth.json: account precision, recall and F1, and flagged minutes.
 *     Done once with the LSH pairs and once with the exact pairs.
 *
 * Exact baseline: every pair of texts in a window is compared (3-grams numbered and sorted, then
 * merged). Large windows are split into blocks of about BlockSize texts and every pair of blocks
 * is its own task, so a large window uses all cores like LSH does.
 *
 * Candidate share: the pairs LSH has to check (texts that share a bucket, counted per hash table)
 * divided by the exact pairs. LSH only saves time if this share is small enough to make up for
 * its higher cost per checked pair.
 *
 * Timing: both methods start from the same cached distinct texts and end with a count of the
 * pairs. One untimed warm-up first, then one run per setting, so times can vary between runs.
 *
 * Memory (estimated with SizeEstimator on the driver):
 *  - exact: the 3-gram sets of all texts, which the comparison needs.
 *  - approx: the MinHash values (one vector per hash table and text) that LSH buckets on. LSH
 *    also reads the 3-gram vectors to check the candidate pairs, which this number leaves out.
 *
 * Usage: SpamLshBenchmark <recording folder>... [options]
 *   --hash-tables 1,3,5,10                  hash tables in the first experiment
 *   --scaling-minutes 1,5,15,30,60,120      window lengths per channel
 *   --cross-channel-minutes 1,5,15,30,60    window lengths with all channels together, or none.
 *                                           120 is left out by default: its exact and LSH runs
 *                                           together took more than 15 minutes on a laptop.
 *   --no-write                              print only, insert nothing into pds_benchmarks
 * The defaults take about 50 minutes on a laptop; give shorter lists to run a part of it.
 * The rows are always saved to target/lsh-benchmark/rows-<run time>.jsonl first, also with --no-write.
 * Environment variables: MONGODB_URI, MONGODB_DATABASE
 */
object SpamLshBenchmark {

  private val Structure = "lsh"
  private val DetectionMinutes = 5        // the window length of the streaming job
  private val DefaultHashTables = Settings().numHashTables
  private val BlockSize = 2000
  private val AllChannels = "all"
  private val MinFitPoints = 3
  private val RowsFolder = Paths.get("target", "lsh-benchmark")

  private case class Options(folders: Seq[String], hashTables: Seq[Int], scalingMinutes: Seq[Int],
                             crossChannelMinutes: Seq[Int], write: Boolean)

  /** The injected spam of one channel, from ground_truth.json. */
  private case class Spam(channel: String, startMs: Long, endMs: Long, bots: Set[String])

  /** The pairs of one method, with time and memory. */
  private case class PairRun(pairs: Dataset[TextPair], count: Long, timeMs: Long, memoryBytes: Long)

  /** One LSH run compared with the exact run of the same windows. */
  private case class Measurement(crossChannel: Boolean, windowMinutes: Int, hashTables: Int, texts: Long,
                                 exactPairCount: Long,   // all pairs exact compares, not only the similar ones
                                 exact: PairRun, lsh: PairRun, recall: Double, candidates: Long) {
    def mode: String = if (crossChannel) "all channels" else "per channel"
    def candidateShare: Double = if (exactPairCount == 0) 0.0 else candidates.toDouble / exactPairCount
  }

  def main(args: Array[String]): Unit = {
    val options = parseOptions(args)
    val settings = Settings()
    val runAt = Timestamp.from(Instant.now())

    val spark = SparkSession.builder()
      .appName("TwitchChatPulse LSH Benchmark")
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "8")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    val recordings = options.folders.map(folder => folder -> readMessages(spark, folder))
    warmUp(recordings.minBy(_._2.count())._2, settings)

    val rows = recordings.flatMap { case (folder, messages) =>
      val dataset = Paths.get(folder).getFileName.toString
      println(s"\n========== $dataset ==========")
      val rows = benchmarkRecording(dataset, messages, readSpam(spark, folder), options, settings, runAt)
      messages.unpersist()
      rows
    }

    // Saved first, so that a failed insert does not lose the results of a long run
    val saved = saveRows(spark, rows, runAt)
    println(s"\n${rows.size} rows saved to $saved")
    if (options.write) {
      writeToMongo(spark, rows)
      println(s"\n${rows.size} rows inserted into pds_benchmarks")
    } else
      println(s"\n--no-write: ${rows.size} rows not inserted")
    spark.stop()
  }

  // ---------- One recording ----------

  private def benchmarkRecording(dataset: String, messages: DataFrame, spam: Seq[Spam], options: Options,
                                 settings: Settings, runAt: Timestamp): Seq[LshBenchmark] = {
    val bounds = messages.agg(min("ts_ms"), max("ts_ms")).head()
    val recordingMinutes = (bounds.getLong(1) - bounds.getLong(0)) / 60000.0

    // (all channels together?, window minutes); the detection always needs 5 minutes per channel
    val wanted = ((options.scalingMinutes :+ DetectionMinutes).distinct.sorted.map(false -> _) ++
      options.crossChannelMinutes.distinct.sorted.map(true -> _))
    val (settingsToRun, skipped) = wanted.partition { case (cross, minutes) =>
      (!cross && minutes == DetectionMinutes) || minutes <= recordingMinutes }
    if (skipped.nonEmpty)
      println(f"recording is $recordingMinutes%.0f minutes long: skipping windows of " +
        skipped.map { case (cross, m) => if (cross) s"$m (all channels)" else s"$m" }.mkString(", ") + " minutes")

    def row(experiment: String, params: LshParams, nItems: Long, metric: String, error: Double,
            lsh: PairRun, exact: PairRun) =
      LshBenchmark(Structure, experiment, dataset, params, nItems, metric, error,
        lsh.memoryBytes, exact.memoryBytes, lsh.timeMs, exact.timeMs, runAt)

    println("\nmode          window   texts  compared pairs  similar  exact ms  exact MB | tables  LSH pairs  " +
      "recall  LSH ms  LSH MB  candidates  share  exact/LSH time")
    val measurements = mutable.ArrayBuffer.empty[Measurement]
    val detectionLines = mutable.ArrayBuffer.empty[String]

    val rows = settingsToRun.flatMap { case (crossChannel, windowMinutes) =>
      val windowed = withWindows(messages, windowMinutes)
      val texts = SpamClusters.distinctTexts(
        if (crossChannel) windowed.withColumn("channel", lit(AllChannels)) else windowed).cache()
      val nTexts = texts.count()
      val windowSizes = texts.groupByKey(_.key)(org.apache.spark.sql.Encoders.product[WindowKey])
        .count().collect().toMap
      val comparedPairs = windowSizes.values.map(n => n * (n - 1) / 2).sum
      val gramSets = texts.collect().map(text => SpamClusters.grams(text.norm).toArray)
      val exact = exactRun(texts, settings, gramSets, windowSizes)

      val perChannel5 = !crossChannel && windowMinutes == DetectionMinutes
      val scalingList = if (crossChannel) options.crossChannelMinutes else options.scalingMinutes
      val tables = (if (perChannel5) options.hashTables :+ DefaultHashTables else Seq(DefaultHashTables)).distinct.sorted
      val runs = tables.map { k =>
        val lsh = lshRun(texts, k, settings, nTexts)
        val found = lsh.pairs.join(exact.pairs, Seq("channel", "window_start", "a", "b")).count()
        val recall = if (exact.count == 0) 1.0 else found.toDouble / exact.count
        val m = Measurement(crossChannel, windowMinutes, k, nTexts, comparedPairs, exact, lsh, recall,
          candidateChecks(texts, k))
        printMeasurement(m)
        measurements += m
        m
      }

      val pairRows = runs.flatMap { m =>
        val params = LshParams(m.hashTables, settings.threshold, windowMinutes, "lsh vs exact")
        val hashTableRow =
          if (perChannel5 && options.hashTables.contains(m.hashTables))
            Seq(row("near-duplicate pairs, hash tables", params, nTexts, "pair recall", m.recall, m.lsh, exact))
          else Seq.empty
        val scalingRows =
          if (m.hashTables == DefaultHashTables && scalingList.contains(windowMinutes)) {
            val experiment = "near-duplicate pairs, scaling" + (if (crossChannel) ", all channels" else "")
            Seq(row(experiment, params, nTexts, "pair recall", m.recall, m.lsh, exact),
                row(experiment, params, comparedPairs, "lsh candidate share", m.candidateShare, m.lsh, exact))
          } else Seq.empty
        hashTableRow ++ scalingRows
      }

      val detectionRows =
        if (!perChannel5) Seq.empty
        else if (spam.isEmpty) { detectionLines += "no ground_truth.json with chat spam: detection skipped"; Seq.empty }
        else {
          val lsh = runs.find(_.hashTables == DefaultHashTables).get.lsh
          Seq("lsh" -> lsh, "exact" -> exact).flatMap { case (name, run) =>
            val clusters = SpamClusters.findClusters(texts, run.pairs, settings).collect().toSeq
            val params = LshParams(DefaultHashTables, settings.threshold, windowMinutes, name)
            val (lines, metrics) = detection(name, clusters, spam, windowMinutes)
            detectionLines ++= lines
            metrics.map { case (metric, value) =>
              row("spam detection against ground truth", params, nTexts, metric, value, lsh, exact)
            }
          }
        }

      (exact +: runs.map(_.lsh)).foreach(_.pairs.unpersist())
      texts.unpersist()
      pairRows ++ detectionRows
    }

    printGrowth(measurements.toSeq.filter(_.hashTables == DefaultHashTables))
    detectionLines.foreach(println)
    rows
  }

  private def printMeasurement(m: Measurement): Unit = {
    def mb(bytes: Long) = bytes / 1e6
    println(f"${m.mode}%-12s ${m.windowMinutes}%5d m ${m.texts}%7d ${m.exactPairCount}%15d ${m.exact.count}%8d " +
      f"${m.exact.timeMs}%9d ${mb(m.exact.memoryBytes)}%9.1f | ${m.hashTables}%6d ${m.lsh.count}%10d " +
      f"${m.recall}%7.4f ${m.lsh.timeMs}%7d ${mb(m.lsh.memoryBytes)}%7.1f ${m.candidates}%11d " +
      f"${m.candidateShare * 100}%5.1f%% ${m.exact.timeMs.toDouble / m.lsh.timeMs}%10.2fx")
  }

  /** Fits time = c * pairs^b for both methods in every mode and prints where the lines meet. */
  private def printGrowth(measurements: Seq[Measurement]): Unit = {
    println("\ngrowth with the number of compared pairs (time = c * pairs^b, fitted on a log-log scale):")
    measurements.groupBy(_.mode).toSeq.sortBy(_._1).foreach { case (mode, points) =>
      val usable = points.filter(m => m.exactPairCount > 0 && m.exact.timeMs > 0 && m.lsh.timeMs > 0)
      // A line through two points always fits perfectly, so it would say nothing about the trend
      if (usable.map(_.exactPairCount).distinct.size < MinFitPoints)
        println(s"  $mode: fewer than $MinFitPoints window lengths, no fit")
      else {
        val x = usable.map(m => math.log(m.exactPairCount.toDouble))
        val (bExact, cExact) = fit(x, usable.map(m => math.log(m.exact.timeMs.toDouble)))
        val (bLsh, cLsh) = fit(x, usable.map(m => math.log(m.lsh.timeMs.toDouble)))
        println(f"  $mode: exact b = $bExact%.2f, LSH b = $bLsh%.2f (${usable.size} window lengths)")
        // c_e * p^b_e = c_l * p^b_l  =>  log p = (log c_l - log c_e) / (b_e - b_l)
        val largest = usable.map(_.exactPairCount).max
        if (bExact > bLsh) {
          val crossing = math.exp((cLsh - cExact) / (bExact - bLsh))
          val where = if (crossing <= largest) "inside the measured range" else "beyond the measured range (extrapolated)"
          println(f"    the lines meet at about ${crossing / 1e6}%.0f million compared pairs, $where; " +
            f"largest measured: ${largest / 1e6}%.0f million")
        } else
          println("    exact does not grow faster than LSH here, so the lines do not meet")
      }
    }
  }

  /** Least squares line y = b * x + a; returns (b, a). */
  private def fit(x: Seq[Double], y: Seq[Double]): (Double, Double) = {
    val mx = x.sum / x.size
    val my = y.sum / y.size
    val b = x.zip(y).map { case (xi, yi) => (xi - mx) * (yi - my) }.sum / x.map(xi => (xi - mx) * (xi - mx)).sum
    (b, my - b * mx)
  }

  // ---------- Pairs ----------

  private def exactRun(texts: Dataset[TextPosts], settings: Settings, gramSets: Array[Array[String]],
                       windowSizes: Map[WindowKey, Long]): PairRun = {
    val (pairs, timeMs) = timed {
      val pairs = exactPairs(texts, settings.threshold, windowSizes).cache()
      pairs.count()
      pairs
    }
    PairRun(pairs, pairs.count(), timeMs, SizeEstimator.estimate(gramSets))
  }

  private def lshRun(texts: Dataset[TextPosts], numHashTables: Int, settings: Settings, nTexts: Long): PairRun = {
    val (pairs, timeMs) = timed {
      val pairs = SpamClusters.similarPairs(texts, numHashTables, settings.threshold).cache()
      pairs.count()
      pairs
    }
    // Spark keeps one vector per hash table for every text
    val oneText: Array[Vector] = Array.fill(numHashTables)(Vectors.dense(0.0))
    PairRun(pairs, pairs.count(), timeMs, SizeEstimator.estimate(oneText) * nTexts)
  }

  /**
   * The pairs the LSH join has to check: texts with the same value in the same hash table,
   * counted once per table. Not timed.
   */
  private def candidateChecks(texts: Dataset[TextPosts], numHashTables: Int): Long = {
    val (model, features) = SpamClusters.lshFeatures(texts, numHashTables)
    val buckets = model.transform(features)
      .select(posexplode(col("hashes")).as(Seq("table", "hash")))
      .groupBy(col("table"), vector_to_array(col("hash")).getItem(0).as("value"))
      .count()
    buckets.agg(sum(col("count") * (col("count") - 1) / 2)).head().getDouble(0).toLong
  }

  /**
   * Every pair of texts in a window with Jaccard >= threshold, a < b as in similarPairs.
   * windowSizes: number of texts per window, to split large windows into blocks.
   */
  def exactPairs(texts: Dataset[TextPosts], threshold: Double, windowSizes: Map[WindowKey, Long]): Dataset[TextPair] = {
    val spark = texts.sparkSession
    import spark.implicits._

    val blocksOf = windowSizes.map { case (key, n) => key -> math.max(1, math.ceil(n.toDouble / BlockSize).toInt) }
    // Every text goes to all block pairs that contain its block
    val sent = texts.flatMap { text =>
      val blocks = blocksOf(text.key)
      val block = Math.floorMod(text.norm.hashCode, blocks)
      (0 until blocks).map { other =>
        BlockText(text.channel, text.window_start, text.window_end,
          math.min(block, other), math.max(block, other), block, text.norm)
      }
    }

    sent.groupByKey(t => (t.channel, t.window_start, t.window_end, t.low, t.high)).flatMapGroups {
      (key: (String, Timestamp, Timestamp, Int, Int), group: Iterator[BlockText]) =>
        val (channel, start, end, low, high) = key
        val members = group.toArray
        val numbers = mutable.HashMap.empty[String, Int]
        def gramIds(norms: Array[String]) = norms.map(norm =>
          SpamClusters.grams(norm).toArray.map(gram => numbers.getOrElseUpdate(gram, numbers.size)).sorted)
        def pair(a: String, b: String, similarity: Double) =
          if (a < b) TextPair(channel, start, end, a, b, similarity) else TextPair(channel, start, end, b, a, similarity)

        if (low == high) {
          val norms = members.map(_.norm)
          val ids = gramIds(norms)
          for {
            i <- Iterator.range(0, norms.length)
            j <- Iterator.range(i + 1, norms.length)
            similarity = jaccard(ids(i), ids(j))
            if similarity >= threshold - 1e-9
          } yield pair(norms(i), norms(j), similarity)
        } else {
          val (lowTexts, highTexts) = members.partition(_.block == low)
          val lowNorms = lowTexts.map(_.norm)
          val highNorms = highTexts.map(_.norm)
          val lowIds = gramIds(lowNorms)
          val highIds = gramIds(highNorms)
          for {
            i <- Iterator.range(0, lowNorms.length)
            j <- Iterator.range(0, highNorms.length)
            similarity = jaccard(lowIds(i), highIds(j))
            if similarity >= threshold - 1e-9
          } yield pair(lowNorms(i), highNorms(j), similarity)
        }
    }
  }

  /** Jaccard similarity of two sorted arrays without duplicates. */
  def jaccard(a: Array[Int], b: Array[Int]): Double = {
    var i = 0
    var j = 0
    var shared = 0
    while (i < a.length && j < b.length) {
      if (a(i) == b(j)) { shared += 1; i += 1; j += 1 }
      else if (a(i) < b(j)) i += 1
      else j += 1
    }
    val total = a.length + b.length - shared
    if (total == 0) 0.0 else shared.toDouble / total
  }

  // ---------- Detection against the ground truth ----------

  /** Account precision, recall and F1, and the flagged minutes inside and outside the spam. */
  private def detection(pairsName: String, clusters: Seq[SpamCluster], spam: Seq[Spam],
                        windowMinutes: Int): (Seq[String], Seq[(String, Double)]) = {
    val suspicious = clusters.filter(_.kind == "suspicious")
    val flagged = suspicious.flatMap(_.user_ids).toSet
    val bots = spam.flatMap(_.bots).toSet
    val hits = (flagged intersect bots).size
    val precision = if (flagged.isEmpty) 0.0 else hits.toDouble / flagged.size
    val recall = if (bots.isEmpty) 0.0 else hits.toDouble / bots.size
    val f1 = if (precision + recall == 0) 0.0 else 2 * precision * recall / (precision + recall)

    // Suspicious windows; overlapping spam of the same channel counts as inside
    val windows = suspicious.map(c => (c.channel, c.window_start.getTime, c.window_end.getTime)).distinct
    def overlap(channel: String, start: Long, end: Long): Long =
      spam.filter(_.channel == channel).map(s => math.max(0L, math.min(end, s.endMs) - math.max(start, s.startMs))).sum
    val insideMs = windows.map { case (channel, start, end) => overlap(channel, start, end) }.sum
    val outsideMs = windows.map { case (_, start, end) => end - start }.sum - insideMs
    val spamMs = spam.map(s => s.endMs - s.startMs).sum
    val covered = if (spamMs == 0) 0.0 else insideMs.toDouble / spamMs

    val lines = Seq(
      f"\ndetection with $pairsName pairs ($windowMinutes-minute windows): ${clusters.size} clusters, " +
        f"${suspicious.size} suspicious in ${windows.size} windows",
      f"  accounts: ${flagged.size} flagged, $hits of ${bots.size} bots, precision $precision%.3f, " +
        f"recall $recall%.3f, F1 $f1%.3f",
      f"  time: ${covered * 100}%.0f%% of the spam minutes flagged, ${outsideMs / 60000.0}%.1f flagged " +
        "minutes outside the spam")
    val metrics = Seq(
      "account precision" -> precision,
      "account recall" -> recall,
      "account f1" -> f1,
      "spam minutes covered" -> covered,
      "flagged minutes outside spam" -> outsideMs / 60000.0
    )
    (lines, metrics)
  }

  // ---------- Input ----------

  private def readMessages(spark: SparkSession, folder: String): DataFrame = {
    val file = Paths.get(folder, "chat_messages.jsonl")
    require(Files.exists(file), s"Not found: $file")
    SpamClusters.chatMessages(spark.read.schema(Schemas.chatEvent).json(file.toString)).cache()
  }

  private def withWindows(messages: DataFrame, windowMinutes: Int): DataFrame =
    messages
      .withColumn("window", window(col("event_time"), s"$windowMinutes minutes"))
      .withColumn("window_start", col("window.start"))
      .withColumn("window_end", col("window.end"))
      .drop("window")

  /** The chat_spam injections of ground_truth.json; empty if the file is missing. */
  private def readSpam(spark: SparkSession, folder: String): Seq[Spam] = {
    val file = Paths.get(folder, "ground_truth.json")
    if (!Files.exists(file)) Seq.empty
    else
      spark.read.option("multiLine", "true").json(file.toString)
        .select(explode(col("injections")).as("injection"))
        .filter(col("injection.kind") === "chat_spam")
        .select("injection.channel", "injection.start_ts_ms", "injection.end_ts_ms", "injection.bot_user_ids")
        .collect().toSeq
        .map(r => Spam(r.getString(0), r.getLong(1), r.getLong(2), r.getSeq[String](3).toSet))
  }

  // ---------- Helpers ----------

  /** Runs both methods once on the smallest recording, so that start-up costs are not timed. */
  private def warmUp(messages: DataFrame, settings: Settings): Unit = {
    val texts = SpamClusters.distinctTexts(withWindows(messages, DetectionMinutes)).cache()
    if (texts.count() > 0) {
      val sizes = texts.groupByKey(_.key)(org.apache.spark.sql.Encoders.product[WindowKey]).count().collect().toMap
      exactPairs(texts, settings.threshold, sizes).count()
      SpamClusters.similarPairs(texts, DefaultHashTables, settings.threshold).count()
    }
    texts.unpersist()
  }

  private def timed[A](block: => A): (A, Long) = {
    val start = System.nanoTime()
    val result = block
    (result, (System.nanoTime() - start) / 1000000)
  }

  /** Writes the rows as JSON lines to target/lsh-benchmark/rows-<run time>.jsonl; returns the file. */
  private def saveRows(spark: SparkSession, rows: Seq[LshBenchmark], runAt: Timestamp): Path = {
    import spark.implicits._
    val stamp = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss").withZone(ZoneOffset.UTC).format(runAt.toInstant)
    val file = RowsFolder.resolve(s"rows-$stamp.jsonl")
    Files.createDirectories(RowsFolder)
    Files.write(file, rows.toDS().toJSON.collect().toSeq.asJava, StandardCharsets.UTF_8)
    file
  }

  private def writeToMongo(spark: SparkSession, rows: Seq[LshBenchmark]): Unit = {
    import spark.implicits._
    rows.toDS().write
      .format("mongodb")
      .mode("append")
      .option("spark.mongodb.connection.uri", sys.env.getOrElse("MONGODB_URI", "mongodb://localhost:27017"))
      .option("spark.mongodb.database", sys.env.getOrElse("MONGODB_DATABASE", "twitch_chat_pulse"))
      .option("spark.mongodb.collection", "pds_benchmarks")
      // Lowercase on purpose: mixed-case names make Spark log "Converting duplicated key"
      .option("operationtype", "insert")
      .save()
  }

  private def parseOptions(args: Array[String]): Options = {
    val usage = "Usage: SpamLshBenchmark <recording folder>... [--hash-tables 1,3,5,10] " +
      "[--scaling-minutes 1,5,15,30,60,120] [--cross-channel-minutes 1,5,15,30,60 | none] [--no-write]"
    def numbers(value: String) =
      if (value == "none") Seq.empty[Int] else value.split(",").map(_.trim.toInt).toSeq

    @annotation.tailrec
    def loop(rest: List[String], options: Options): Options = rest match {
      case Nil => options
      case "--no-write" :: tail => loop(tail, options.copy(write = false))
      case "--hash-tables" :: value :: tail => loop(tail, options.copy(hashTables = numbers(value)))
      case "--scaling-minutes" :: value :: tail => loop(tail, options.copy(scalingMinutes = numbers(value)))
      case "--cross-channel-minutes" :: value :: tail => loop(tail, options.copy(crossChannelMinutes = numbers(value)))
      case option :: _ if option.startsWith("--") =>
        throw new IllegalArgumentException(s"Unknown option or missing value: $option. $usage")
      case folder :: tail => loop(tail, options.copy(folders = options.folders :+ folder))
    }

    val options = loop(args.toList,
      Options(Seq.empty, Seq(1, 3, 5, 10), Seq(1, 5, 15, 30, 60, 120), Seq(1, 5, 15, 30, 60), write = true))
    require(options.folders.nonEmpty, usage)
    require((options.hashTables ++ options.scalingMinutes ++ options.crossChannelMinutes).forall(_ > 0),
      s"Numbers must be positive. $usage")
    options
  }
}
