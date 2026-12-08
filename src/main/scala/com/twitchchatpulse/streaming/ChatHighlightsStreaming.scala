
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
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val knownBots = Seq(
      "streamelements",
      "nightbot",
      "moobot",
      "fossabot",
      "streamlabs",
      "wizebot",
      "soundalerts",
      "sery_bot"
    )

    val chatMessages = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("subscribe", "chat-messages")
      .option("startingOffsets", "earliest")
      .load()
      .selectExpr("CAST(value AS STRING) AS message")
      .select(
        from_json(col("message"), Schemas.chatEvent).as("data")
      )
      .select("data.*")
      .withColumn("event_time", expr("timestamp_millis(ts_ms)"))
      .filter(col("event_time").isNotNull)
      .withWatermark("event_time", "2 minutes")

    val viewerCounts = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("subscribe", "viewer-counts")
      .option("startingOffsets", "earliest")
      .load()
      .selectExpr("CAST(value AS STRING) AS message")
      .select(
        from_json(col("message"), Schemas.viewerEvent).as("data")
      )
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
      .filter(!trim(col("text")).startsWith("!"))
      .filter(
        !lower(coalesce(col("username"), lit(""))).isin(knownBots: _*)
      )

    val tokenizedMessages = validMessages
      .withColumn(
        "tokens",
        array_distinct(
          split(trim(col("text")), "\\s+")
        )
      )
      .withColumn("token", explode(col("tokens")))
      .filter(length(col("token")) > 0)

    val messageCounts = validMessages
      .groupBy(
        window(col("event_time"), "10 seconds").as("window"),
        col("channel")
      )
      .agg(
        count("*").as("message_count")
      )

    val tokenCounts = tokenizedMessages
      .groupBy(
        window(col("event_time"), "10 seconds").as("window"),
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
          col("m.window") === col("t.window"),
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
        count("*").as("rolling_message_count")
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
          col("rolling.rolling_token_count") - col("current.token_count")
          ).cast("double")./(lit(30.0)).as("baseline_count")
      )

    val highlightMetrics = tokenBaselines.as("tokens")
      .join(
        rollingMessageCounts.as("messages"),
        col("tokens.channel") === col("messages.channel") &&
          col("tokens.window_end") === col("messages.rolling_window.end"),
        "inner"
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
          col("messages.rolling_message_count") -
            col("tokens.message_count")
          ).cast("double")./(lit(30.0)).as("baseline_message_count")
      )
      .withColumn(
        "token_rate_ratio",
        col("token_count") /
          greatest(col("baseline_count"), lit(1.0))
      )
      .withColumn(
        "msg_rate_ratio",
        col("message_count") /
          greatest(col("baseline_message_count"), lit(1.0))
      )

    val highlightCandidates = highlightMetrics
      .filter(
        col("token_rate_ratio") >= 3 ||
          col("msg_rate_ratio") >= 3
      )
      .withColumn(
        "strength",
        when(
          greatest(
            col("token_rate_ratio"),
            col("msg_rate_ratio")
          ) >= 5,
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
          col("viewers.viewer_window.end") ===
            col("highlights.window_start"),
        "inner"
      )
      .select(
        col("highlights.channel").as("channel"),
        col("viewers.stream_id").as("stream_id"),
        col("highlights.window_start").as("window_start"),
        col("highlights.window_end").as("window_end"),
        col("highlights.token").as("trigger_token"),
        col("highlights.token_count").cast("long").as("token_count"),
        col("highlights.baseline_count").as("baseline_count"),
        col("highlights.msg_rate_ratio").as("msg_rate_ratio"),
        col("highlights.token_rate_ratio").as("token_rate_ratio"),
        col("highlights.strength").as("strength"),
        col("viewers.started_at").as("started_at")
      )
      .withColumn(
        "offset_s",
        (
          unix_timestamp(col("window_start")) -
            unix_timestamp(to_timestamp(col("started_at")))
          ).cast("int")
      )
      .filter(col("offset_s") >= 0)
      .drop("started_at")

    val query = highlightsWithStream

    query.writeStream
      .outputMode("append")
      .foreachBatch { (batchDF: DataFrame, batchId: Long) =>

        val batchRankingWindow = Window
          .partitionBy("channel", "window_start")
          .orderBy(
            col("token_rate_ratio").desc,
            col("token_count").desc
          )

        val batchHighlights = batchDF
          .withColumn(
            "rank",
            row_number().over(batchRankingWindow)
          )
          .filter(col("rank") === 1)
          .drop("rank", "token_rate_ratio")
          .withColumn("matched_clip", lit(false))
          .withColumn("clip_url", lit(null).cast("string"))
          .select(
            col("channel"),
            col("stream_id"),
            col("window_start"),
            col("window_end"),
            col("offset_s"),
            col("trigger_token"),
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
          .option("connection.uri", "mongodb://localhost:27017/")
          .option("database", "twitch_chat_pulse")
          .option("collection", "highlights")
          .option("operationType", "replace")
          .option("upsertDocument", "true")
          .option("idFieldList", "channel,window_start")
          .save()
      }
      .option("checkpointLocation", "checkpoints/task6-highlights")
      .start()

    spark.streams.awaitAnyTermination()
  }
}
