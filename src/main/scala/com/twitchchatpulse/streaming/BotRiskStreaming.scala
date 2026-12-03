
package com.twitchchatpulse.streaming

import com.twitchchatpulse.common.Schemas
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.from_json
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.functions.expr
import org.apache.spark.sql.functions.window
import org.apache.spark.sql.functions.count
import org.apache.spark.sql.functions.approx_count_distinct
import org.apache.spark.sql.functions.avg

object BotRiskStreaming {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("TwitchChatPulse Bot Risk Streaming")
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val chatMessages = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("subscribe", "chat-messages")
      .option("startingOffsets", "earliest")
      .load()
      .selectExpr("CAST(value AS STRING) AS message")
      .select(
        from_json(col("message"), Schemas.chatMessageSchema).as("data")
      )
      .select("data.*")
      .withColumn("event_time", expr("timestamp_millis(ts_ms)"))
      .withWatermark("event_time", "2 minutes")

    val viewerCounts = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("subscribe", "viewer-counts")
      .option("startingOffsets", "earliest")
      .load()
      .selectExpr("CAST(value AS STRING) AS message")
      .select(
        from_json(col("message"), Schemas.viewerCountSchema).as("data")
      )
      .select("data.*")
      .withColumn("event_time", expr("timestamp_millis(ts_ms)"))
      .withWatermark("event_time", "2 minutes")


    val chatAggregates = chatMessages
      .filter(col("type") === "message")
      .filter(col("channel").isNotNull && col("user_id").isNotNull)
      .groupBy(
        window(col("event_time"), "1 minute"),
        col("channel")
      )
      .agg(
        count("*").as("message_count"),
        approx_count_distinct(col("user_id")).as("unique_chatters")
      )

    val viewerAggregates = viewerCounts
      .filter(col("viewer_count").isNotNull && col("viewer_count") > 0)
      .groupBy(
        window(col("event_time"), "1 minute"),
        col("channel")
      )
      .agg(
        avg(col("viewer_count")).as("avg_viewers")
      )

    val joinedData = chatAggregates.alias("chat")
      .join(
        viewerAggregates.alias("viewers"),
        col("chat.channel") === col("viewers.channel") &&
          col("chat.window") === col("viewers.window"),
        "inner"
      )
      .select(
        col("chat.channel").as("channel"),
        col("chat.window.start").as("window_start"),
        col("chat.window.end").as("window_end"),
        col("chat.message_count"),
        col("chat.unique_chatters"),
        col("viewers.avg_viewers")
      )

    val chatQuery = joinedData.writeStream
      .format("console")
      .outputMode("append")
      .option("truncate", "false")
      .start()

    val viewerQuery = viewerCounts.writeStream
      .format("console")
      .outputMode("append")
      .option("truncate", "false")
      .start()

    spark.streams.awaitAnyTermination()
  }
}
