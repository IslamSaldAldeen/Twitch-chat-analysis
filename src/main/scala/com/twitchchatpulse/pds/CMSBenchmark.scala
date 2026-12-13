
package com.twitchchatpulse.pds

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.util.sketch.CountMinSketch
import org.apache.spark.util.SizeEstimator

import java.sql.Timestamp
import java.time.Instant

object CMSBenchmark {

  private val InputPath =
    "data/recordings/live2h_bots/chat_messages.jsonl"

  private val MongoUri =
    sys.env.getOrElse("MONGODB_URI", "mongodb://127.0.0.1:27017/")

  private val MongoDatabase =
    sys.env.getOrElse("MONGODB_DATABASE", "twitch_chat_pulse")

  private val MongoCollection =
    "pds_benchmarks"

  private val DatasetName =
    "live2h_bots"

  private val Seed = 42

  private val BenchmarkRuns = 3

  private val Configurations = Seq(
    (0.01, 0.99),
    (0.001, 0.99),
    (0.0001, 0.99)
  )

  case class BenchmarkResult(
                              structure: String,
                              experiment: String,
                              dataset: String,
                              params: Map[String, Double],
                              n_items: Long,
                              error_metric: String,
                              error: Double,
                              memory_bytes_approx: Long,
                              memory_bytes_exact: Long,
                              time_ms_approx: Long,
                              time_ms_exact: Long,
                              run_at: Timestamp
                            )

  def main(args: Array[String]): Unit = {

    val inputPath = args.headOption.getOrElse(InputPath)

    val spark = SparkSession.builder()
      .appName("CMSBenchmark")
      .master("local[2]")
      .config("spark.sql.shuffle.partitions", "4")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {

      println("========== CMS BENCHMARK ==========")
      println(s"Input: $inputPath")

      val messages = spark.read
        .option("multiLine", "false")
        .json(inputPath)
        .filter(col("type") === "message")
        .filter(col("user_id").isNotNull)
        .cache()

      val messageCount = messages.count()

      println(s"Valid messages: $messageCount")

      val tokenItems = messages
        .select(
          explode(
            split(
              lower(
                regexp_replace(
                  coalesce(col("text"), lit("")),
                  "[^\\p{L}\\p{N}_]+",
                  " "
                )
              ),
              "\\s+"
            )
          ).as("item")
        )
        .filter(length(col("item")) > 0)
        .cache()

      val chatterItems = messages
        .filter(col("channel").isNotNull)
        .select(
          concat_ws(
            ":",
            col("channel"),
            col("user_id")
          ).as("item")
        )
        .cache()

      println(s"Token occurrences: ${tokenItems.count()}")
      println(s"Channel-user messages: ${chatterItems.count()}")

      val tokenResults =
        runExperiment(tokenItems, "token_frequencies")

      val chatterResults =
        runExperiment(chatterItems, "top_chatters")

      val allResults = tokenResults ++ chatterResults

      println("========== BENCHMARK SUMMARY ==========")

      allResults.foreach { result =>
        println(
          s"${result.experiment} | " +
            s"eps=${result.params("eps")} | " +
            s"confidence=${result.params("confidence")} | " +
            s"items=${result.n_items} | " +
            s"error=${result.error} | " +
            s"CMS memory=${result.memory_bytes_approx} bytes | " +
            s"Exact memory=${result.memory_bytes_exact} bytes | " +
            s"CMS median time=${result.time_ms_approx} ms | " +
            s"Exact median time=${result.time_ms_exact} ms"
        )
      }

      import spark.implicits._

      val output = allResults.toDS()

      output.write
        .format("mongodb")
        .mode("append")
        .option("connection.uri", MongoUri)
        .option("database", MongoDatabase)
        .option("collection", MongoCollection)
        .save()

      println(
        s"Saved ${allResults.size} benchmark results " +
          s"to $MongoDatabase.$MongoCollection"
      )

      tokenItems.unpersist()
      chatterItems.unpersist()
      messages.unpersist()

    } finally {
      spark.stop()
    }
  }

  private def runExperiment(
                             items: DataFrame,
                             experimentName: String
                           ): Seq[BenchmarkResult] = {

    println(s"\n========== $experimentName ==========")

    val preparedItems = items
      .select(col("item").cast("string").as("item"))
      .filter(col("item").isNotNull)
      .cache()

    try {

      val totalItems = preparedItems.count()

      println(s"Total occurrences: $totalItems")

      val warmupExact = preparedItems
        .groupBy(col("item"))
        .count()
        .collect()
        .map(row => row.getString(0) -> row.getLong(1))
        .toMap

      val exactMeasurements = (1 to BenchmarkRuns).map { run =>

        val start = System.nanoTime()

        val exactRows = preparedItems
          .groupBy(col("item"))
          .count()
          .collect()

        val exactCounts = exactRows.map { row =>
          row.getString(0) -> row.getLong(1)
        }.toMap

        val elapsed =
          (System.nanoTime() - start) / 1000000L

        println(s"Exact run $run: $elapsed ms")

        (elapsed, exactCounts)
      }

      val exactTimeMs =
        median(exactMeasurements.map(_._1))

      val exactCounts =
        exactMeasurements.last._2

      val exactMemoryBytes =
        SizeEstimator.estimate(exactCounts)

      println(s"Distinct items: ${exactCounts.size}")
      println(s"Exact median time: $exactTimeMs ms")

      val results = Configurations.map {
        case (epsilon, confidence) =>

          preparedItems.stat.countMinSketch(
            col("item"),
            epsilon,
            confidence,
            Seed
          )

          val cmsMeasurements = (1 to BenchmarkRuns).map { run =>

            val start = System.nanoTime()

            val sketch: CountMinSketch =
              preparedItems.stat.countMinSketch(
                col("item"),
                epsilon,
                confidence,
                Seed
              )

            val elapsed =
              (System.nanoTime() - start) / 1000000L

            println(
              s"CMS run $run | eps=$epsilon: $elapsed ms"
            )

            (elapsed, sketch)
          }

          val approximateTimeMs =
            median(cmsMeasurements.map(_._1))

          val sketch =
            cmsMeasurements.last._2

          var totalOverestimation = 0.0
          var maxAdditiveError = 0L
          var underestimationCount = 0L

          exactCounts.foreach {
            case (item, actualCount) =>

              val estimatedCount =
                sketch.estimateCount(item)

              val difference =
                estimatedCount - actualCount

              if (difference < 0) {
                underestimationCount += 1
              }

              val positiveDifference =
                math.max(0L, difference)

              totalOverestimation +=
                positiveDifference.toDouble

              maxAdditiveError =
                math.max(maxAdditiveError, positiveDifference)
          }

          require(
            underestimationCount == 0,
            s"CMS underestimated $underestimationCount items"
          )

          val meanAdditiveErrorRatio =
            if (exactCounts.isEmpty || totalItems == 0) 0.0
            else {
              (totalOverestimation / exactCounts.size) /
                totalItems.toDouble
            }

          val maxAdditiveErrorRatio =
            if (totalItems == 0) 0.0
            else maxAdditiveError.toDouble / totalItems.toDouble

          val theoreticalErrorLimit =
            epsilon * totalItems.toDouble

          val cmsMemoryBytes =
            sketch.toByteArray.length.toLong

          println(s"\nConfiguration: epsilon=$epsilon, confidence=$confidence")
          println(s"Mean additive error ratio: $meanAdditiveErrorRatio")
          println(s"Maximum additive error: $maxAdditiveError")
          println(s"Maximum additive error ratio: $maxAdditiveErrorRatio")
          println(s"Theoretical additive error limit: $theoreticalErrorLimit")
          println(s"CMS memory: $cmsMemoryBytes bytes")
          println(s"CMS median construction time: $approximateTimeMs ms")

          BenchmarkResult(
            structure = "cms",
            experiment = experimentName,
            dataset = DatasetName,
            params = Map(
              "eps" -> epsilon,
              "confidence" -> confidence
            ),
            n_items = totalItems,
            error_metric = "mean additive error ratio",
            error = meanAdditiveErrorRatio,
            memory_bytes_approx = cmsMemoryBytes,
            memory_bytes_exact = exactMemoryBytes,
            time_ms_approx = approximateTimeMs,
            time_ms_exact = exactTimeMs,
            run_at = Timestamp.from(Instant.now())
          )
      }

      results

    } finally {
      preparedItems.unpersist()
    }
  }

  private def median(values: Seq[Long]): Long = {

    require(values.nonEmpty, "Cannot calculate median of empty values")

    val sorted = values.sorted

    sorted(sorted.length / 2)
  }
}
