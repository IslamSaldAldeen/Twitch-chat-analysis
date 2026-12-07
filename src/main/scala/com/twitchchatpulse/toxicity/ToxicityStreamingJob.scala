package com.twitchchatpulse.toxicity

import com.johnsnowlabs.nlp.{DocumentAssembler, SparkNLP}
import com.johnsnowlabs.nlp.annotators.Tokenizer
import com.johnsnowlabs.nlp.annotators.classifier.dl.RoBertaForSequenceClassification
import com.twitchchatpulse.common.Schemas
import org.apache.spark.ml.Pipeline
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{approx_count_distinct, coalesce, col, count, expr, from_json, least, lit, lower, ltrim, rand, sum, timestamp_millis, trim, when, window}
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
 *  - first program argument: checkpoint folder (default checkpoints/toxicity-stream)
 */
object ToxicityStreamingJob {

  private val defaultBootstrapServers = "localhost:9092"
  private val defaultSampleRate = 1.0
  private val defaultAlertShare = 0.10
  private val defaultAlertMinMessages = 50
  private val defaultMaxOffsetsPerTrigger = 3000L
  private val defaultStartingOffsets = "earliest"
  private val defaultCheckpointLocation = "checkpoints/toxicity-stream"
  private val chatTopic = "chat-messages"
  private val defaultMongoUri = "mongodb://localhost:27017"
  private val defaultMongoDatabase = "twitch_chat_pulse"

  // MongoDB collection and its unique key (used to upsert, see docs/mongodb_writes.md)
  private val toxicityCollection = "toxicity"
  private val toxicityKeyFields = "channel,window_start"

  // Toxicity model name, used to load the model
  val toxicityModelName = "roberta_toxicity_classifier_s_nlp"

  // Model name plus Spark NLP version, stored in the "model" field,
  // e.g. "roberta_toxicity_classifier_s_nlp (spark-nlp 7.0.1)"
  val modelLabel = s"$toxicityModelName (spark-nlp ${SparkNLP.currentVersion})"

  // The model has two labels: "toxic" and "neutral"
  private val toxicLabel = "toxic"

  // Known service bots (lowercase). Their messages are not real chat, so they are dropped.
  val serviceBots: Seq[String] = Seq(
    "streamelements", "nightbot", "moobot", "fossabot",
    "streamlabs", "wizebot", "soundalerts", "sery_bot"
  )

  def main(args: Array[String]): Unit = {

    // ===== 1. Settings =====
    val bootstrapServers = sys.env.getOrElse("KAFKA_BOOTSTRAP_SERVERS", defaultBootstrapServers)
    val sampleRate = sys.env.get("TOXICITY_SAMPLE_RATE").map(_.toDouble).getOrElse(defaultSampleRate)
    val alertShare = sys.env.get("TOXICITY_ALERT_SHARE").map(_.toDouble).getOrElse(defaultAlertShare)
    val alertMinMessages = sys.env.get("TOXICITY_ALERT_MIN_MESSAGES").map(_.toInt).getOrElse(defaultAlertMinMessages)
    val maxOffsetsPerTrigger = sys.env.get("TOXICITY_MAX_OFFSETS_PER_TRIGGER").map(_.toLong).getOrElse(defaultMaxOffsetsPerTrigger)
    val startingOffsets = sys.env.getOrElse("TOXICITY_STARTING_OFFSETS", defaultStartingOffsets)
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

    import spark.implicits._

    println("================================")
    println(s"Kafka servers: $bootstrapServers")
    println(s"Sample rate:   $sampleRate")
    println(s"Alert share:   $alertShare")
    println(s"Alert min:     $alertMinMessages messages")
    println(s"MongoDB:       $mongoUri, database $mongoDatabase, collection $toxicityCollection")
    println(s"Checkpoint:    $checkpointLocation")
    println(s"Start offsets: $startingOffsets (only used by a new checkpoint)")
    println(s"Max per batch: $maxOffsetsPerTrigger Kafka events")
    println(s"Model:         $modelLabel")
    println("================================")

    // ===== 3. Toxicity model (built once at startup) =====
    val loadStart = System.nanoTime()

    val documentAssembler = new DocumentAssembler()
      .setInputCol("text")
      .setOutputCol("document")

    val tokenizer = new Tokenizer()
      .setInputCols("document")
      .setOutputCol("token")

    // pretrained() downloads to ~/cache_pretrained on the first run, later runs only load from disk
    val classifier = RoBertaForSequenceClassification.pretrained(toxicityModelName, "en")
      .setInputCols("document", "token")
      .setOutputCol("prediction")
      // Larger batches gave the same message different scores depending on its neighbours
      .setBatchSize(1)

    // The Tokenizer must be fitted, so we fit once on an empty DataFrame with a "text" column
    val pipelineModel = new Pipeline()
      .setStages(Array(documentAssembler, tokenizer, classifier))
      .fit(Seq.empty[String].toDF("text"))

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
    // coalesce turns a null username into "" so the bot check is false instead of null (null would drop the row)
    val chatMessages = events
      .filter(col("type") === "message")
      .filter(trim(col("text")) =!= "")
      .filter(!coalesce(lower(col("username")), lit("")).isin(serviceBots: _*))
      .filter(!ltrim(col("text")).startsWith("!"))

    // ===== 7. Sample =====
    // rand() is uniform in [0, 1), so a rate of 1.0 keeps every message
    val sampled = chatMessages.filter(rand() < sampleRate)

    // ===== 8. Score toxicity =====
    // Each message is one document, so prediction.result[0] is its label
    val scored = pipelineModel.transform(sampled)
      .withColumn("is_toxic", expr("prediction.result[0]") === toxicLabel)

    // ===== 9. Windowed aggregation =====
    // The watermark lets Spark drop a window's state once the newest event time
    // is more than 2 minutes past that window's end; later messages are ignored.
    val windowed = scored
      .withWatermark("event_time", "2 minutes")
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
