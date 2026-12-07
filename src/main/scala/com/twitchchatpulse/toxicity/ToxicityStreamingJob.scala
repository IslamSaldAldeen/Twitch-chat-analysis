package com.twitchchatpulse.toxicity

import com.johnsnowlabs.nlp.DocumentAssembler
import com.johnsnowlabs.nlp.annotators.Tokenizer
import com.johnsnowlabs.nlp.annotators.classifier.dl.RoBertaForSequenceClassification
import com.twitchchatpulse.common.Schemas
import org.apache.spark.ml.Pipeline
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.{coalesce, col, expr, from_json, lit, lower, ltrim, rand, timestamp_millis, trim}

/**
 * Toxicity streaming job.
 *
 * Reads chat events from the Kafka topic "chat-messages", keeps real user chat messages
 * (no service bots, no !commands), takes a random sample of them, scores each message
 * with the toxicity model and writes the result to the console.
 *
 * Settings:
 *  - KAFKA_BOOTSTRAP_SERVERS env var (default localhost:9092)
 *  - TOXICITY_SAMPLE_RATE env var, share of messages to keep between 0.0 and 1.0 (default 1.0)
 *  - first program argument: checkpoint folder (default checkpoints/toxicity-stream)
 */
object ToxicityStreamingJob {

  private val defaultBootstrapServers = "localhost:9092"
  private val defaultSampleRate = 1.0
  private val defaultCheckpointLocation = "checkpoints/toxicity-stream"
  private val chatTopic = "chat-messages"

  // Toxicity model name. It will also be stored in the "model" field in MongoDB.
  val toxicityModelName = "roberta_toxicity_classifier_s_nlp"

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
    println(s"Checkpoint:    $checkpointLocation")
    println(s"Model:         $toxicityModelName")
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
      .option("startingOffsets", "earliest")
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

    // ===== 9. Console sink =====
    val query = scored
      .select("channel", "username", "text", "is_toxic", "event_time")
      .writeStream
      .format("console")
      .outputMode("append")
      .option("truncate", "false")
      // The console sink shows only 20 rows per batch by default
      .option("numRows", 1000)
      .option("checkpointLocation", checkpointLocation)
      .start()

    query.awaitTermination()
  }
}
