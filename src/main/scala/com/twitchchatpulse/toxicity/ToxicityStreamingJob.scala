package com.twitchchatpulse.toxicity

import com.twitchchatpulse.common.Schemas
import com.twitchchatpulse.toxicity.ToxicityPipeline.{addIsToxic, buildPipelineModel, filterChatMessages, modelLabel}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{approx_count_distinct, col, count, from_json, least, lit, rand, sum, timestamp_millis, when, window}
import org.apache.spark.sql.streaming.StreamingQueryListener

import java.time.LocalTime
import java.time.format.DateTimeFormatter

/**
 * Toxicity streaming job.
 *
 * Reads chat events from the Kafka topic "chat-messages", keeps real user chat messages
 * (no service bots, no !commands), takes a random sample of them and scores each message
 * with the toxicity model. The scored messages are counted per channel in 5-minute windows
 * (toxic share, distinct toxic users, alert flag) and upserted into the MongoDB collection
 * "toxicity", one document per channel and window (see docs/mongodb_writes.md).
 *
 * Settings:
 *  - KAFKA_BOOTSTRAP_SERVERS env var (default localhost:9092)
 *  - MONGODB_URI env var (default mongodb://localhost:27017)
 *  - MONGODB_DATABASE env var (default twitch_chat_pulse)
 *  - TOXICITY_SAMPLE_RATE env var, share of messages to keep between 0.0 and 1.0 (default 1.0)
 *  - TOXICITY_ALERT_SHARE env var, toxic share that raises an alert (default 0.10)
 *  - TOXICITY_ALERT_MIN_MESSAGES env var, minimum messages in a window before an alert (default 50)
 *  - TOXICITY_MAX_OFFSETS_PER_TRIGGER env var, most Kafka events read per micro-batch (default 3000)
 *  - TOXICITY_STARTING_OFFSETS env var, where a new checkpoint starts reading: earliest or latest (default earliest)
 *  - TOXICITY_WATERMARK_DELAY env var, how late a message may arrive and still be counted (default 30 minutes)
 *  - first program argument: checkpoint folder (default checkpoints/toxicity-stream)
 */
object ToxicityStreamingJob {

  private val defaultBootstrapServers = "localhost:9092"
  private val defaultSampleRate = 1.0
  private val defaultAlertShare = 0.10
  private val defaultAlertMinMessages = 50
  private val defaultMaxOffsetsPerTrigger = 3000L
  private val defaultStartingOffsets = "earliest"
  private val defaultWatermarkDelay = "30 minutes"
  private val defaultCheckpointLocation = "checkpoints/toxicity-stream"
  private val chatTopic = "chat-messages"
  private val defaultMongoUri = "mongodb://localhost:27017"
  private val defaultMongoDatabase = "twitch_chat_pulse"

  // MongoDB collection and its unique key (used to upsert, see docs/mongodb_writes.md)
  private val toxicityCollection = "toxicity"
  private val toxicityKeyFields = "channel,window_start"

  // The model name and label, service bot list, message filter and model pipeline are
  // shared with the batch label export (see ToxicityPipeline). modelLabel goes into the "model" field.

  def main(args: Array[String]): Unit = {

    // ===== 1. Settings =====
    val bootstrapServers = sys.env.getOrElse("KAFKA_BOOTSTRAP_SERVERS", defaultBootstrapServers)
    val sampleRate = sys.env.get("TOXICITY_SAMPLE_RATE").map(_.toDouble).getOrElse(defaultSampleRate)
    val alertShare = sys.env.get("TOXICITY_ALERT_SHARE").map(_.toDouble).getOrElse(defaultAlertShare)
    val alertMinMessages = sys.env.get("TOXICITY_ALERT_MIN_MESSAGES").map(_.toInt).getOrElse(defaultAlertMinMessages)
    val maxOffsetsPerTrigger = sys.env.get("TOXICITY_MAX_OFFSETS_PER_TRIGGER").map(_.toLong).getOrElse(defaultMaxOffsetsPerTrigger)
    val startingOffsets = sys.env.getOrElse("TOXICITY_STARTING_OFFSETS", defaultStartingOffsets)
    val watermarkDelay = sys.env.getOrElse("TOXICITY_WATERMARK_DELAY", defaultWatermarkDelay)
    val mongoUri = sys.env.getOrElse("MONGODB_URI", defaultMongoUri)
    val mongoDatabase = sys.env.getOrElse("MONGODB_DATABASE", defaultMongoDatabase)
    val checkpointLocation = args.headOption.getOrElse(defaultCheckpointLocation)

    // ===== 2. Spark session =====
    val spark = SparkSession.builder()
      .appName("TwitchChatPulse Toxicity Streaming Job")
      .master("local[*]")
      // Spark NLP recommends Kryo with a large buffer for its model weights
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .config("spark.kryoserializer.buffer.max", "2000M")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    println("================================")
    println(s"Kafka servers: $bootstrapServers")
    println(s"Sample rate:   $sampleRate")
    println(s"Alert share:   $alertShare")
    println(s"Alert min:     $alertMinMessages messages")
    println(s"MongoDB:       $mongoUri, database $mongoDatabase, collection $toxicityCollection")
    println(s"Checkpoint:    $checkpointLocation")
    println(s"Start offsets: $startingOffsets (only used by a new checkpoint)")
    println(s"Max per batch: $maxOffsetsPerTrigger Kafka events")
    println(s"Watermark:     $watermarkDelay")
    println(s"Model:         $modelLabel")
    println("================================")

    // ===== 3. Toxicity model (built once at startup) =====
    val loadStart = System.nanoTime()

    val pipelineModel = buildPipelineModel(spark)

    val loadSeconds = (System.nanoTime() - loadStart) / 1e9
    println(f"Model load time: $loadSeconds%.1f s")

    // ===== 4. Read Kafka =====
    val kafkaStream = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", bootstrapServers)
      .option("subscribe", chatTopic)
      // Only used when the checkpoint is new; otherwise Spark resumes from the checkpoint's offsets
      .option("startingOffsets", startingOffsets)
      // Caps each micro-batch, so a large backlog is read in several small batches
      .option("maxOffsetsPerTrigger", maxOffsetsPerTrigger)
      .load()

    // ===== 5. Parse JSON =====
    val events = kafkaStream
      .select(from_json(col("value").cast("string"), Schemas.chatEvent).as("event"))
      .select("event.*")
      .withColumn("event_time", timestamp_millis(col("ts_ms")))

    // ===== 6. Filter =====
    // Real user chat messages only: no service bots, no !commands, no empty text
    val chatMessages = filterChatMessages(events)

    // ===== 7. Sample =====
    // rand() is uniform in [0, 1), so a rate of 1.0 keeps every message
    val sampled = chatMessages.filter(rand() < sampleRate)

    // ===== 8. Score toxicity =====
    // Adds is_toxic from each message's predicted label
    val scored = addIsToxic(pipelineModel, sampled)

    // ===== 9. Windowed aggregation =====
    // The watermark is the newest event time seen in any Kafka partition minus the delay.
    // Messages older than it are dropped, and a window's state is removed once the watermark
    // passes its end. When a backlog is read, partitions with busy channels fall behind the
    // others in event time, so the delay must cover that gap or their messages are dropped
    // (with a 2 minute delay most hasanabi messages were lost; 30 minutes kept all of them).
    val windowed = scored
      .withWatermark("event_time", watermarkDelay)
      .groupBy(window(col("event_time"), "5 minutes"), col("channel"))
      .agg(
        count(lit(1)).cast("int").as("messages"),
        sum(when(col("is_toxic"), 1).otherwise(0)).cast("int").as("toxic_messages"),
        // when() without otherwise() gives null for non-toxic rows, and nulls are not counted
        approx_count_distinct(when(col("is_toxic"), col("user_id"))).as("toxic_users_hll")
      )
      // HLL is an estimate and can slightly overcount on small numbers,
      // so distinct toxic users is capped at the number of toxic messages
      .withColumn("toxic_users_hll", least(col("toxic_users_hll"), col("toxic_messages").cast("long")))
      .withColumn("toxic_share", col("toxic_messages").cast("double") / col("messages"))
      .withColumn("alert", col("toxic_share") >= alertShare && col("messages") >= alertMinMessages)
      .select(
        col("channel"),
        col("window.start").as("window_start"),
        col("window.end").as("window_end"),
        col("messages"),
        col("toxic_messages"),
        col("toxic_share"),
        col("toxic_users_hll"),
        col("alert"),
        lit(modelLabel).as("model")
      )

    // ===== 10. MongoDB sink =====
    // Each micro-batch is written as a normal batch write. With operationType "replace" and
    // idFieldList set to the key, a row replaces the document with the same channel and
    // window_start, or is inserted if there is none (upsert). mode("append") is required:
    // "overwrite" would drop the whole collection.
    // Declared with explicit types because foreachBatch also has a Java overload
    val writeBatch: (DataFrame, Long) => Unit = (batchDf, batchId) => {
      // persist so that count() and the write do not compute the batch twice
      batchDf.persist()
      val rows = batchDf.count()
      if (rows > 0) {
        batchDf.write
          .format("mongodb")
          .mode("append")
          .option("spark.mongodb.connection.uri", mongoUri)
          .option("spark.mongodb.database", mongoDatabase)
          .option("spark.mongodb.collection", toxicityCollection)
          .option("operationType", "replace")
          .option("idFieldList", toxicityKeyFields)
          .option("upsertDocument", "true")
          .save()
      }
      println(s"Batch $batchId: wrote $rows rows to $toxicityCollection")
      batchDf.unpersist()
    }

    // ===== 11. Progress log =====
    // One line per micro-batch: how many Kafka events it read and how fast they were processed
    val timeFormat = DateTimeFormatter.ofPattern("HH:mm:ss")
    spark.streams.addListener(new StreamingQueryListener {
      override def onQueryStarted(event: StreamingQueryListener.QueryStartedEvent): Unit = ()

      override def onQueryProgress(event: StreamingQueryListener.QueryProgressEvent): Unit = {
        val p = event.progress
        val durationS = p.durationMs.getOrDefault("triggerExecution", 0L) / 1000.0
        println(f"Progress ${LocalTime.now.format(timeFormat)} | batch ${p.batchId} | " +
          f"input rows ${p.numInputRows} | input ${p.inputRowsPerSecond}%.1f rows/s | " +
          f"processed ${p.processedRowsPerSecond}%.1f rows/s | duration $durationS%.1f s")
      }

      override def onQueryTerminated(event: StreamingQueryListener.QueryTerminatedEvent): Unit = ()
    })

    // "update" emits every window that changed in this batch, so a window can be written
    // several times with growing counts; the upsert simply overwrites the older document
    val query = windowed
      .writeStream
      .foreachBatch(writeBatch)
      .outputMode("update")
      .option("checkpointLocation", checkpointLocation)
      .start()

    query.awaitTermination()
  }
}
