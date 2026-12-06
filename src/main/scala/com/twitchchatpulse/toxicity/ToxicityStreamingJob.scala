package com.twitchchatpulse.toxicity

import com.twitchchatpulse.common.Schemas
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.{coalesce, col, from_json, lit, lower, ltrim, rand, timestamp_millis, trim}

/**
 * Toxicity streaming job.
 *
 * Reads chat events from the Kafka topic "chat-messages", keeps real user chat messages
 * (no service bots, no !commands), takes a random sample of them and writes the result
 * to the console. Later steps will score these messages with the toxicity model.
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
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    println("================================")
    println(s"Kafka servers: $bootstrapServers")
    println(s"Sample rate:   $sampleRate")
    println(s"Checkpoint:    $checkpointLocation")
    println("================================")

    // ===== 3. Read Kafka =====
    val kafkaStream = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", bootstrapServers)
      .option("subscribe", chatTopic)
      .option("startingOffsets", "earliest")
      .load()

    // ===== 4. Parse JSON =====
    val events = kafkaStream
      .select(from_json(col("value").cast("string"), Schemas.chatEvent).as("event"))
      .select("event.*")
      .withColumn("event_time", timestamp_millis(col("ts_ms")))

    // ===== 5. Filter =====
    // coalesce turns a null username into "" so the bot check is false instead of null (null would drop the row)
    val chatMessages = events
      .filter(col("type") === "message")
      .filter(trim(col("text")) =!= "")
      .filter(!coalesce(lower(col("username")), lit("")).isin(serviceBots: _*))
      .filter(!ltrim(col("text")).startsWith("!"))

    // ===== 6. Sample =====
    // rand() is uniform in [0, 1), so a rate of 1.0 keeps every message
    val sampled = chatMessages.filter(rand() < sampleRate)

    // ===== 7. Console sink =====
    val query = sampled
      .select("channel", "username", "user_id", "text", "event_time")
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
