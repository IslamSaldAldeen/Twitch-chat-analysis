package com.twitchchatpulse.toxicity

import com.twitchchatpulse.common.Schemas
import com.twitchchatpulse.toxicity.ToxicityPipeline.{addIsToxic, buildPipelineModel, filterChatMessages, modelLabel}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, date_format, lit, monotonically_increasing_id, rand, timestamp_millis}

import java.io.File
import java.nio.file.{Files, Path, Paths, StandardCopyOption}
import java.util.Comparator
import scala.jdk.CollectionConverters._

/**
 * Toxicity label export (batch job).
 *
 * Reads a JSONL file of chat events, scores every real chat message with the same filter
 * and model pipeline as the streaming job (see ToxicityPipeline), and marks messages that
 * were followed by a timeout or ban of the same user in the same channel within 60 seconds.
 *
 * Writes three single CSV files to the output folder:
 *  - all_scored.csv:   every scored message with is_toxic and timed_out_after
 *  - to_label.csv:     100 random flagged + 200 random not-flagged messages, shuffled,
 *                      with an empty label column and no model output (blind labelling)
 *  - to_label_key.csv: msg_id, is_toxic and timed_out_after for the same 300 messages
 *
 * Arguments:
 *  - first: input JSONL path (default C:\Users\islam\Desktop\live_chat_test.jsonl)
 *  - second: output folder (default C:\Users\islam\Desktop\toxicity_eval)
 */
object ToxicityLabelExport {

  private val defaultInputPath = "C:\\Users\\islam\\Desktop\\live_chat_test.jsonl"
  private val defaultOutputDir = "C:\\Users\\islam\\Desktop\\toxicity_eval"

  // A message counts as timed out if a timeout_ban for the same user and channel
  // happens between 0 and this many milliseconds after it
  private val timeoutWindowMs = 60000L

  private val flaggedSampleSize = 100
  private val notFlaggedSampleSize = 200
  private val seed = 42L

  def main(args: Array[String]): Unit = {

    // ===== 1. Settings =====
    val inputPath = args.lift(0).getOrElse(defaultInputPath)
    val outputDir = args.lift(1).getOrElse(defaultOutputDir)

    // ===== 2. Spark session =====
    val spark = SparkSession.builder()
      .appName("TwitchChatPulse Toxicity Label Export")
      .master("local[*]")
      // Spark NLP recommends Kryo with a large buffer for its model weights
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .config("spark.kryoserializer.buffer.max", "2000M")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    println("================================")
    println(s"Input:  $inputPath")
    println(s"Output: $outputDir")
    println(s"Model:  $modelLabel")
    println("================================")

    // ===== 3. Toxicity model =====
    val loadStart = System.nanoTime()
    val pipelineModel = buildPipelineModel(spark)
    println(f"Model load time: ${(System.nanoTime() - loadStart) / 1e9}%.1f s")

    // ===== 4. Read events =====
    val events = spark.read.schema(Schemas.chatEvent).json(inputPath)

    // ===== 5. Filter and score =====
    // row_id is a stable key for the timeout join, in case a msg_id is missing
    val messages = filterChatMessages(events)
      .select("msg_id", "channel", "user_id", "username", "text", "ts_ms")
      .withColumn("row_id", monotonically_increasing_id())

    val scored = addIsToxic(pipelineModel, messages)
      .drop("document", "token", "prediction")
      .cache()

    // count() runs the model on every message once; later steps reuse the cached result
    val scoreStart = System.nanoTime()
    val totalMessages = scored.count()
    val scoreSeconds = (System.nanoTime() - scoreStart) / 1e9

    // ===== 6. Timed out after the message =====
    val timeouts = events
      .filter(col("type") === "timeout_ban")
      .select(
        col("channel").as("t_channel"),
        col("user_id").as("t_user_id"),
        col("ts_ms").as("t_ts_ms")
      )

    // left_semi keeps each message at most once, even if several timeouts match
    val timedOutIds = scored.join(
        timeouts,
        col("channel") === col("t_channel") &&
          col("user_id") === col("t_user_id") &&
          col("t_ts_ms") >= col("ts_ms") &&
          col("t_ts_ms") <= col("ts_ms") + timeoutWindowMs,
        "left_semi"
      )
      .select(col("row_id"), lit(true).as("timed_out_after"))

    val result = scored
      .join(timedOutIds, Seq("row_id"), "left")
      .na.fill(false, Seq("timed_out_after"))
      .withColumn("ts", date_format(timestamp_millis(col("ts_ms")), "yyyy-MM-dd HH:mm:ss"))
      .cache()

    // ===== 7. all_scored.csv =====
    val allScored = result
      .orderBy("ts_ms", "row_id")
      .select("msg_id", "channel", "user_id", "username", "text", "ts", "is_toxic", "timed_out_after")
    writeSingleCsv(allScored, outputDir, "all_scored.csv")

    // ===== 8. Labelling sample =====
    val flaggedSample = result.filter(col("is_toxic"))
      .orderBy(rand(seed)).limit(flaggedSampleSize)
    val notFlaggedSample = result.filter(!col("is_toxic"))
      .orderBy(rand(seed)).limit(notFlaggedSampleSize)

    // Cached so that to_label.csv and to_label_key.csv contain exactly the same rows in the same order
    val sample = flaggedSample.union(notFlaggedSample)
      .withColumn("shuffle", rand(seed))
      .orderBy("shuffle")
      .cache()

    val toLabel = sample.select(
      col("msg_id"), col("channel"), col("username"), col("text"), lit("").as("label")
    )
    writeSingleCsv(toLabel, outputDir, "to_label.csv")

    val toLabelKey = sample.select("msg_id", "is_toxic", "timed_out_after")
    writeSingleCsv(toLabelKey, outputDir, "to_label_key.csv")

    // ===== 9. Summary =====
    val flagged = result.filter(col("is_toxic")).count()
    val timedOut = result.filter(col("timed_out_after")).count()
    val timedOutFlagged = result.filter(col("timed_out_after") && col("is_toxic")).count()
    val sampleRows = sample.count()
    val flaggedShare = if (totalMessages > 0) 100.0 * flagged / totalMessages else 0.0
    val timedOutFlaggedShare = if (timedOut > 0) 100.0 * timedOutFlagged / timedOut else 0.0
    val perSecond = if (scoreSeconds > 0) totalMessages / scoreSeconds else 0.0

    println("================================")
    println(s"Messages scored:        $totalMessages")
    println(f"Flagged toxic:          $flagged ($flaggedShare%.2f%%)")
    println(s"Timed out within 60 s:  $timedOut")
    println(f"Timed out and flagged:  $timedOutFlagged ($timedOutFlaggedShare%.1f%% of timed out)")
    println(f"Scoring time:           $scoreSeconds%.1f s ($perSecond%.1f messages/s)")
    println(s"Labelling sample:       $sampleRows rows")
    println(s"Files written to:       $outputDir")
    println("================================")

    spark.stop()
  }

  /**
   * Writes a DataFrame as one CSV file named fileName in outputDir:
   * UTF-8, header, every field quoted, quotes escaped by doubling them.
   * Spark writes a folder with a part file, so the part file is moved out and the folder deleted.
   */
  private def writeSingleCsv(df: DataFrame, outputDir: String, fileName: String): Unit = {
    val outDir = Paths.get(outputDir)
    Files.createDirectories(outDir)
    val tempDir = outDir.resolve(s"_tmp_$fileName")
    deleteRecursively(tempDir)

    df.coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .option("quoteAll", "true")
      .option("escape", "\"")
      .option("encoding", "UTF-8")
      .csv(tempDir.toString)

    val partFile = Files.list(tempDir).iterator().asScala
      .find(p => p.getFileName.toString.startsWith("part-") && p.getFileName.toString.endsWith(".csv"))
      .getOrElse(throw new IllegalStateException(s"No part file written in $tempDir"))

    Files.move(partFile, outDir.resolve(fileName), StandardCopyOption.REPLACE_EXISTING)
    deleteRecursively(tempDir)
    println(s"Wrote ${outDir.resolve(fileName)}")
  }

  private def deleteRecursively(path: Path): Unit = {
    if (Files.exists(path)) {
      val walk = Files.walk(path)
      try walk.sorted(Comparator.reverseOrder[Path]()).iterator().asScala.foreach(p => new File(p.toString).delete())
      finally walk.close()
    }
  }
}
