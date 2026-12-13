package com.twitchchatpulse.pds

import com.twitchchatpulse.common.Schemas
import org.apache.spark.sql.{DataFrame, Encoders, SparkSession}
import org.apache.spark.sql.functions._

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.sql.Timestamp
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter
import scala.jdk.CollectionConverters._
import scala.reflect.runtime.universe.TypeTag

/**
 * Shared code of the benchmark jobs (SpamLshBenchmark, HllBenchmark): reading a recording,
 * windows, timing, and saving the pds_benchmarks rows to a file and to MongoDB.
 */
object BenchmarkIO {

  /**
   * The chat messages of a recording folder (chat_messages.jsonl), with event_time, cached.
   * requireText = true:  the filter of the spam jobs (SpamClusters.chatMessages, text must be present).
   * requireText = false: the filter of the bot-risk job: messages with a channel and a user_id.
   */
  def readMessages(spark: SparkSession, folder: String, requireText: Boolean = true): DataFrame = {
    val file = Paths.get(folder, "chat_messages.jsonl")
    require(Files.exists(file), s"Not found: $file")
    val events = spark.read.schema(Schemas.chatEvent).json(file.toString)
    val messages =
      if (requireText) SpamClusters.chatMessages(events)
      else events
        .filter(col("type") === "message" && col("channel").isNotNull && col("user_id").isNotNull &&
          col("ts_ms").isNotNull)
        .withColumn("event_time", timestamp_millis(col("ts_ms")))
    messages.cache()
  }

  /** Adds window_start and window_end of tumbling windows of the given length. */
  def withWindows(messages: DataFrame, windowMinutes: Int): DataFrame =
    messages
      .withColumn("window", window(col("event_time"), s"$windowMinutes minutes"))
      .withColumn("window_start", col("window.start"))
      .withColumn("window_end", col("window.end"))
      .drop("window")

  /** Runs the block and returns its result and the time it took in milliseconds. */
  def timed[A](block: => A): (A, Long) = {
    val start = System.nanoTime()
    val result = block
    (result, (System.nanoTime() - start) / 1000000)
  }

  /** Writes the rows as JSON lines to <folder>/rows-<run time>.jsonl; returns the file. */
  def saveRows[T <: Product : TypeTag](spark: SparkSession, rows: Seq[T], folder: Path, runAt: Timestamp): Path = {
    val stamp = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss").withZone(ZoneOffset.UTC).format(runAt.toInstant)
    val file = folder.resolve(s"rows-$stamp.jsonl")
    Files.createDirectories(folder)
    val json = spark.createDataset(rows)(Encoders.product[T]).toJSON.collect().toSeq
    Files.write(file, json.asJava, StandardCharsets.UTF_8)
    file
  }

  /** Inserts the rows into pds_benchmarks. */
  def writeToMongo[T <: Product : TypeTag](spark: SparkSession, rows: Seq[T]): Unit =
    spark.createDataset(rows)(Encoders.product[T]).write
      .format("mongodb")
      .mode("append")
      .option("spark.mongodb.connection.uri", sys.env.getOrElse("MONGODB_URI", "mongodb://localhost:27017"))
      .option("spark.mongodb.database", sys.env.getOrElse("MONGODB_DATABASE", "twitch_chat_pulse"))
      .option("spark.mongodb.collection", "pds_benchmarks")
      // Lowercase on purpose: mixed-case names make Spark log "Converting duplicated key"
      .option("operationtype", "insert")
      .save()
}
