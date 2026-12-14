
package com.twitchchatpulse.streaming

import com.twitchchatpulse.common.Schemas
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

object ChatHighlightsStreaming {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("TwitchChatPulse Chat Highlights")
      .master("local[4]")
      .config("spark.sql.shuffle.partitions", "8")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val kafkaBootstrapServers =
      sys.env.getOrElse("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

    val mongoUri =
      sys.env.getOrElse("MONGODB_URI", "mongodb://localhost:27017/")

    val mongoDatabase =
      sys.env.getOrElse("MONGODB_DATABASE", "twitch_chat_pulse")

    val knownBots = Seq(
      "streamelements",
      "nightbot",
      "moobot",
      "fossabot",
      "streamlabs",
      "wizebot",
      "soundalerts",
      "sery_bot",
      "kaimafiabot"
    )

    val stopWords = Seq(
      "a", "an", "the", "and", "or", "but",
      "if", "then", "else", "when",
      "at", "by", "for", "from", "in", "into",
      "of", "on", "onto", "to", "with", "without",
      "is", "am", "are", "was", "were",
      "be", "been", "being",
      "do", "does", "did",
      "have", "has", "had",
      "can", "could", "would", "should", "will",
      "just", "this", "that", "these", "those",
      "it", "its", "i", "me", "my",
      "we", "our", "us",
      "you", "your",
      "he", "she", "they", "them", "their",
      "what", "which", "who", "whom",
      "where", "why", "how", "as", "so"
    )

    val minTokenCount = 10L
    val minMessageCount = 10L
    val spikeThreshold = 3.0
    val highThreshold = 5.0
    val tokenBaselineFloor = 1.0
    val messageBaselineFloor = 1.0

    val chatMessages = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", kafkaBootstrapServers)
      .option("subscribe", "chat-messages")
      .option("startingOffsets", "latest")
      .load()
      .selectExpr("CAST(value AS STRING) AS message")
      .select(from_json(col("message"), Schemas.chatEvent).as("data"))
      .select("data.*")
      .withColumn("event_time", expr("timestamp_millis(ts_ms)"))
      .filter(col("event_time").isNotNull)
      .withWatermark("event_time", "2 minutes")

    val viewerCounts = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", kafkaBootstrapServers)
      .option("subscribe", "viewer-counts")
      .option("startingOffsets", "latest")
      .load()
      .selectExpr("CAST(value AS STRING) AS message")
      .select(from_json(col("message"), Schemas.viewerEvent).as("data"))
      .select("data.*")
      .withColumn("event_time", expr("timestamp_millis(ts_ms)"))
      .filter(col("event_time").isNotNull)
      .withWatermark("event_time", "2 minutes")

    val validMessages = chatMessages
      .filter(col("type") === "message")
      .filter(
        col("channel").isNotNull &&
          col("user_id").isNotNull &&
          col("text").isNotNull
      )
      .filter(length(trim(col("text"))) > 0)
      .filter(!trim(col("text")).startsWith("!"))
      .filter(
        !lower(coalesce(col("username"), lit("")))
          .isin(knownBots: _*)
      )
      .filter(
        !lower(coalesce(col("badges"), lit("")))
          .contains("bot-badge/")
      )

    val tokenizedMessages = validMessages
      .withColumn(
        "clean_text",
        regexp_replace(
          col("text"),
          "(?i)https?://\\S+|www\\.\\S+|@\\S+",
          " "
        )
      )
      .withColumn(
        "raw_tokens",
        split(trim(col("clean_text")), "\\s+")
      )
      .withColumn(
        "tokens",
        transform(
          col("raw_tokens"),
          token =>
            lower(
              regexp_replace(
                token,
                "^[^\\p{L}\\p{N}_]+|[^\\p{L}\\p{N}_]+$",
                ""
              )
            )
        )
      )
      .withColumn("tokens", array_distinct(col("tokens")))
      .withColumn(
        "tokens",
        filter(
          col("tokens"),
          token =>
            length(token) >= 2 &&
              !token.isin(stopWords: _*)
        )
      )
      .withColumn(
        "tokens",
        when(
          size(col("tokens")) === 0,
          array(lit("__no_valid_token__"))
        ).otherwise(col("tokens"))
      )
      .withColumn("token", explode(col("tokens")))
      .drop("clean_text", "raw_tokens", "tokens")

    val messageCounts = validMessages
      .groupBy(
        window(col("event_time"), "10 seconds", "10 seconds").as("window"),
        col("channel")
      )
      .agg(
        count("*").as("message_count")
      )

    val tokenCounts = tokenizedMessages
      .groupBy(
        window(col("event_time"), "10 seconds", "10 seconds").as("window"),
        col("channel"),
        col("token")
      )
      .agg(
        count("*").as("token_count")
      )

    val windowCounts = messageCounts.as("m")
      .join(
        tokenCounts.as("t"),
        col("m.channel") === col("t.channel") &&
          col("m.window.start") === col("t.window.start") &&
          col("m.window.end") === col("t.window.end"),
        "inner"
      )
      .select(
        col("m.channel").as("channel"),
        col("m.window.start").as("window_start"),
        col("m.window.end").as("window_end"),
        col("m.message_count").as("message_count"),
        col("t.token").as("token"),
        col("t.token_count").as("token_count")
      )

    val rollingMessageCounts = validMessages
      .groupBy(
        window(
          col("event_time"),
          "5 minutes 10 seconds",
          "10 seconds"
        ).as("rolling_window"),
        col("channel")
      )
      .agg(
        count("*").as("rolling_message_count"),
        min(col("event_time")).as("first_event_time")
      )

    val rollingTokenCounts = tokenizedMessages
      .groupBy(
        window(
          col("event_time"),
          "5 minutes 10 seconds",
          "10 seconds"
        ).as("rolling_window"),
        col("channel"),
        col("token")
      )
      .agg(
        count("*").as("rolling_token_count")
      )

    val tokenBaselines = windowCounts.as("current")
      .join(
        rollingTokenCounts.as("rolling"),
        col("current.channel") === col("rolling.channel") &&
          col("current.token") === col("rolling.token") &&
          col("current.window_end") === col("rolling.rolling_window.end"),
        "inner"
      )
      .select(
        col("current.channel").as("channel"),
        col("current.window_start").as("window_start"),
        col("current.window_end").as("window_end"),
        col("current.message_count").as("message_count"),
        col("current.token").as("token"),
        col("current.token_count").as("token_count"),
        (
          (
            col("rolling.rolling_token_count") -
              col("current.token_count")
            ).cast("double") / lit(30.0)
          ).as("baseline_count")
      )

    val highlightMetrics = tokenBaselines.as("tokens")
      .join(
        rollingMessageCounts.as("messages"),
        col("tokens.channel") === col("messages.channel") &&
          col("tokens.window_end") === col("messages.rolling_window.end"),
        "inner"
      )
      .filter(
        col("messages.first_event_time") <=
          col("messages.rolling_window.start") +
            expr("INTERVAL 10 SECONDS")
      )
      .select(
        col("tokens.channel").as("channel"),
        col("tokens.window_start").as("window_start"),
        col("tokens.window_end").as("window_end"),
        col("tokens.message_count").as("message_count"),
        col("tokens.token").as("token"),
        col("tokens.token_count").as("token_count"),
        col("tokens.baseline_count").as("baseline_count"),
        (
          (
            col("messages.rolling_message_count") -
              col("tokens.message_count")
            ).cast("double") / lit(30.0)
          ).as("baseline_message_count")
      )
      .withColumn(
        "token_rate_ratio",
        col("token_count") /
          greatest(col("baseline_count"), lit(tokenBaselineFloor))
      )
      .withColumn(
        "msg_rate_ratio",
        col("message_count") /
          greatest(
            col("baseline_message_count"),
            lit(messageBaselineFloor)
          )
      )
      .withColumn(
        "token_spike",
        col("token") =!= "__no_valid_token__" &&
          col("token_count") >= minTokenCount &&
          col("token_rate_ratio") >= spikeThreshold
      )
      .withColumn(
        "message_spike",
        col("message_count") >= minMessageCount &&
          col("msg_rate_ratio") >= spikeThreshold
      )

    val highlightCandidates = highlightMetrics
      .filter(col("token_spike") || col("message_spike"))
      .withColumn(
        "trigger_type",
        when(
          col("token_spike") && col("message_spike"),
          lit("both")
        )
          .when(
            col("token_spike"),
            lit("token_spike")
          )
          .otherwise(lit("message_rate"))
      )
      .withColumn(
        "strength",
        when(
          (
            col("token_spike") &&
              col("token_rate_ratio") >= highThreshold &&
              col("token_count") >= 10
            ) || (
            col("message_spike") &&
              col("msg_rate_ratio") >= highThreshold &&
              col("message_count") >= 20
            ),
          lit("high")
        ).otherwise(lit("medium"))
      )

    val viewerHistory = viewerCounts
      .filter(
        col("channel").isNotNull &&
          col("stream_id").isNotNull &&
          col("started_at").isNotNull
      )
      .groupBy(
        window(
          col("event_time"),
          "2 minutes",
          "10 seconds"
        ).as("viewer_window"),
        col("channel")
      )
      .agg(
        max_by(col("stream_id"), col("event_time")).as("stream_id"),
        max_by(col("started_at"), col("event_time")).as("started_at")
      )

    val highlightsWithStream = highlightCandidates.as("highlights")
      .join(
        viewerHistory.as("viewers"),
        col("highlights.channel") === col("viewers.channel") &&
          col("viewers.viewer_window.end") === col("highlights.window_start"),
        "inner"
      )
      .select(
        col("highlights.channel").as("channel"),
        col("viewers.stream_id").as("stream_id"),
        col("highlights.window_start").as("window_start"),
        col("highlights.window_end").as("window_end"),
        when(
          col("highlights.token_spike"),
          col("highlights.token")
        ).otherwise(lit(null).cast("string")).as("trigger_token"),
        col("highlights.trigger_type").as("trigger_type"),
        col("highlights.token_count").cast("long").as("token_count"),
        col("highlights.baseline_count").as("baseline_count"),
        col("highlights.msg_rate_ratio").as("msg_rate_ratio"),
        col("highlights.token_rate_ratio").as("token_rate_ratio"),
        col("highlights.token_spike").as("token_spike"),
        col("highlights.strength").as("strength"),
        col("viewers.started_at").as("started_at")
      )
      .withColumn(
        "offset_s",
        (
          unix_timestamp(col("window_start")) -
            unix_timestamp(
              to_timestamp(
                col("started_at"),
                "yyyy-MM-dd'T'HH:mm:ssX"
              )
            )
          ).cast("int")
      )
      .filter(col("offset_s") >= 0)
      .drop("started_at")


    highlightsWithStream.writeStream
      .outputMode("append")
      .foreachBatch { (batchDF: DataFrame, batchId: Long) =>

        val batchRankingWindow = Window
          .partitionBy("channel", "window_start")
          .orderBy(
            col("token_spike").desc,
            greatest(
              col("token_rate_ratio"),
              col("msg_rate_ratio")
            ).desc,
            col("token_rate_ratio").desc,
            col("token_count").desc
          )

        val batchHighlights = batchDF
          .withColumn(
            "rank",
            row_number().over(batchRankingWindow)
          )
          .filter(col("rank") === 1)
          .drop("rank", "token_rate_ratio", "token_spike")
          .withColumn("matched_clip", lit(false))
          .withColumn("clip_url", lit(null).cast("string"))
          .select(
            col("channel"),
            col("stream_id"),
            col("window_start"),
            col("window_end"),
            col("offset_s"),
            col("trigger_token"),
            col("trigger_type"),
            col("token_count"),
            col("baseline_count"),
            col("msg_rate_ratio"),
            col("strength"),
            col("matched_clip"),
            col("clip_url")
          )

        batchHighlights.write
          .format("mongodb")
          .mode("append")
          .option("connection.uri", mongoUri)
          .option("database", mongoDatabase)
          .option("collection", "highlights")
          .option("operationType", "update")
          .option("upsertDocument", "true")
          .option("idFieldList", "channel,window_start")
          .save()
      }
      .option("checkpointLocation", "checkpoints/task6-highlights-v12")
      .start()

    spark.streams.awaitAnyTermination()
  }
}
