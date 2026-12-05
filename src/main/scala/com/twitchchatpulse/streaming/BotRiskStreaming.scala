
package com.twitchchatpulse.streaming

import com.twitchchatpulse.common.Schemas
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object BotRiskStreaming {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("TwitchChatPulse Bot Risk Streaming")
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val baselineDF = spark.read
      .format("mongodb")
      .option("connection.uri", "mongodb://localhost:27017/")
      .option("database", "twitch_chat_pulse")
      .option("collection", "baselines")
      .load()
      .select(
        col("category"),
        col("size_bucket"),
        col("chatters_per_1k_low").cast("double").as("baseline_low"),
        col("chatters_per_1k_median").cast("double").as("baseline_median"),
        col("chatters_per_1k_high").cast("double").as("baseline_high")
      )
      .cache()

    if (baselineDF.count() == 0) {
      throw new IllegalStateException(
        "The baselines collection is empty."
      )
    }

    val fallbackRows = baselineDF
      .filter(
        col("category") === "__all__" &&
          col("size_bucket") === "__all__"
      )
      .limit(2)
      .collect()

    if (fallbackRows.length != 1) {
      throw new IllegalStateException(
        "The baselines collection must contain exactly one general baseline."
      )
    }

    if (
      fallbackRows.head.isNullAt(2) ||
        fallbackRows.head.isNullAt(3) ||
        fallbackRows.head.isNullAt(4)
    ) {
      throw new IllegalStateException(
        "The general baseline must contain low, median and high values."
      )
    }

    val fallbackLow =
      fallbackRows.head.getAs[Double]("baseline_low")

    val fallbackMedian =
      fallbackRows.head.getAs[Double]("baseline_median")

    val fallbackHigh =
      fallbackRows.head.getAs[Double]("baseline_high")

    val specificBaseline = baselineDF
      .filter(
        !(
          col("category") === "__all__" &&
            col("size_bucket") === "__all__"
          )
      )
      .select(
        col("category").as("baseline_category"),
        col("size_bucket").as("baseline_size_bucket"),
        col("baseline_low").as("specific_low"),
        col("baseline_median").as("specific_median"),
        col("baseline_high").as("specific_high")
      )

    val duplicateBaselineKeys = specificBaseline
      .groupBy("baseline_category", "baseline_size_bucket")
      .count()
      .filter(col("count") > 1)
      .limit(1)
      .count()

    if (duplicateBaselineKeys > 0) {
      throw new IllegalStateException(
        "Duplicate category and size_bucket combinations exist in baselines."
      )
    }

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
        col("channel"),
        col("category")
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
        col("viewers.avg_viewers"),
        col("viewers.category").as("category")
      )

    val riskMetrics = joinedData
      .withColumn(
        "chatters_per_1000_viewers",
        (col("unique_chatters") / col("avg_viewers")) * 1000
      )

    val riskWithSizeBucket = riskMetrics
      .withColumn(
        "size_bucket",
        when(col("avg_viewers") < 1000, lit("<1k"))
          .when(col("avg_viewers") < 10000, lit("1k-10k"))
          .when(col("avg_viewers") < 50000, lit("10k-50k"))
          .otherwise(lit("50k+"))
      )

    val matchedBaseline = riskWithSizeBucket.alias("risk")
      .join(
        specificBaseline.alias("baseline"),
        col("risk.category") === col("baseline.baseline_category") &&
          col("risk.size_bucket") === col("baseline.baseline_size_bucket"),
        "left_outer"
      )

    val results = matchedBaseline
      .withColumn(
        "baseline_low",
        coalesce(col("specific_low"), lit(fallbackLow))
      )
      .withColumn(
        "baseline_median",
        coalesce(col("specific_median"), lit(fallbackMedian))
      )
      .withColumn(
        "baseline_high",
        coalesce(col("specific_high"), lit(fallbackHigh))
      )
      .withColumn(
        "risk_level",
        when(
          col("chatters_per_1000_viewers") < col("baseline_low") * 0.5,
          lit("high")
        )
          .when(
            col("chatters_per_1000_viewers") < col("baseline_low"),
            lit("medium")
          )
          .otherwise(lit("low"))
      )
      .drop(
        "baseline_category",
        "baseline_size_bucket",
        "specific_low",
        "specific_median",
        "specific_high"
      )

    val chatQuery = results.writeStream
      .outputMode("append")
      .foreachBatch { (batchDF: DataFrame, batchId: Long) =>

        batchDF.write
          .format("mongodb")
          .mode("append")
          .option("connection.uri", "mongodb://localhost:27017/")
          .option("database", "twitch_chat_pulse")
          .option("collection", "bot_risk")
          .option("operationType", "replace")
          .option("upsertDocument", "true")
          .option("idFieldList", "channel,window_start")
          .save()
      }
      .option("checkpointLocation", "checkpoints/task5-bot-risk")
      .start()

    spark.streams.awaitAnyTermination()
  }
}
