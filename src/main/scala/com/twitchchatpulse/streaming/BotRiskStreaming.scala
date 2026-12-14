
package com.twitchchatpulse.streaming

import com.twitchchatpulse.common.Schemas
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

object BotRiskStreaming {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("TwitchChatPulse Bot Risk Streaming")
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "8")

    val kafkaBootstrapServers =
      sys.env.getOrElse("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

    val mongoUri =
      sys.env.getOrElse("MONGODB_URI", "mongodb://127.0.0.1:27017/")

    val mongoDatabase =
      sys.env.getOrElse("MONGODB_DATABASE", "twitch_chat_pulse")

    // Fixed schema: the columns exist even when the collection is empty.
    val baselineSchema = StructType(Seq(
      StructField("category", StringType, nullable = true),
      StructField("size_bucket", StringType, nullable = true),
      StructField("chatters_per_1k_low", DoubleType, nullable = true),
      StructField("chatters_per_1k_high", DoubleType, nullable = true)
    ))

    val baselineDF = spark.read
      .format("mongodb")
      .option("connection.uri", mongoUri)
      .option("database", mongoDatabase)
      .option("collection", "baselines")
      .schema(baselineSchema)
      .load()
      .select(
        col("category"),
        col("size_bucket"),
        col("chatters_per_1k_low").cast("double").as("baseline_low"),
        col("chatters_per_1k_high").cast("double").as("baseline_high")
      )
      .cache()

    val fallbackRows = baselineDF
      .filter(
        col("category") === "__all__" &&
          col("size_bucket") === "__all__"
      )
      .limit(2)
      .collect()

    if (fallbackRows.length > 1) {
      throw new IllegalStateException(
        "The baselines collection must contain exactly one general baseline."
      )
    }

    if (
      fallbackRows.length == 1 && (
        fallbackRows.head.isNullAt(2) ||
          fallbackRows.head.isNullAt(3)
        )
    ) {
      throw new IllegalStateException(
        "The general baseline must contain low and high values."
      )
    }

    if (fallbackRows.isEmpty) {
      println(
        "WARN: No general (__all__) baseline found in baselines; " +
          "windows without a specific baseline are written with " +
          "baseline_low, baseline_high and risk_level = null."
      )
    }

    val fallbackLow =
      if (fallbackRows.length == 1)
        lit(fallbackRows.head.getAs[Double]("baseline_low"))
      else
        lit(null).cast("double")

    val fallbackHigh =
      if (fallbackRows.length == 1)
        lit(fallbackRows.head.getAs[Double]("baseline_high"))
      else
        lit(null).cast("double")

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
      .option("kafka.bootstrap.servers", kafkaBootstrapServers)
      .option("subscribe", "chat-messages")
      .option("startingOffsets", "earliest")
      .load()
      .selectExpr("CAST(value AS STRING) AS message")
      .select(
        from_json(col("message"), Schemas.chatEvent).as("data")
      )
      .select("data.*")
      .withColumn("event_time", expr("timestamp_millis(ts_ms)"))
      .withWatermark("event_time", "2 minutes")

    val viewerCounts = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", kafkaBootstrapServers)
      .option("subscribe", "viewer-counts")
      .option("startingOffsets", "earliest")
      .load()
      .selectExpr("CAST(value AS STRING) AS message")
      .select(
        from_json(col("message"), Schemas.viewerEvent).as("data")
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
        count("*").as("messages"),
        approx_count_distinct(col("user_id"), 0.05).as("chatters_hll"),
        approx_count_distinct(
          when(col("is_first_msg") === true, col("user_id")),
          0.05
        ).as("first_time_chatters")
      )

    val viewerAggregates = viewerCounts
      .filter(col("viewer_count").isNotNull && col("viewer_count") > 0)
      .groupBy(
        window(col("event_time"), "1 minute"),
        col("channel")
      )
      .agg(
        max_by(col("viewer_count"), col("event_time")).as("viewers"),
        max_by(col("category"), col("event_time")).as("category")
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
        col("viewers.category").as("category"),
        col("chat.window.start").as("window_start"),
        col("chat.window.end").as("window_end"),
        col("chat.messages"),
        col("chat.chatters_hll"),
        col("chat.first_time_chatters"),
        col("viewers.viewers")
      )

    val riskMetrics = joinedData
      .withColumn(
        "chatters_per_1k",
        (col("chatters_hll").cast("double") / col("viewers")) * 1000.0
      )
      .withColumn(
        "first_time_share",
        when(
          col("chatters_hll") > 0,
          least(
            lit(1.0),
            col("first_time_chatters").cast("double") /
              col("chatters_hll")
          )
        ).otherwise(lit(0.0))
      )

    val riskWithSizeBucket = riskMetrics
      .withColumn(
        "size_bucket",
        when(col("viewers") < 1000, lit("<1k"))
          .when(col("viewers") < 10000, lit("1k-10k"))
          .when(col("viewers") < 50000, lit("10k-50k"))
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
        coalesce(col("specific_low"), fallbackLow)
      )
      .withColumn(
        "baseline_high",
        coalesce(col("specific_high"), fallbackHigh)
      )
      .withColumn(
        "risk_level",
        when(
          col("baseline_low").isNull,
          lit(null).cast("string")
        )
          .when(
            col("chatters_per_1k") < col("baseline_low") * 0.5,
            lit("high")
          )
          .when(
            col("chatters_per_1k") < col("baseline_low"),
            lit("medium")
          )
          .otherwise(lit("low"))
      )
      .withColumn("messages", col("messages").cast("int"))
      .withColumn("viewers", col("viewers").cast("int"))
      .withColumn("chatters_hll", col("chatters_hll").cast("long"))
      .select(
        col("channel"),
        col("category"),
        col("window_start"),
        col("window_end"),
        col("messages"),
        col("chatters_hll"),
        col("viewers"),
        col("chatters_per_1k"),
        col("baseline_low"),
        col("baseline_high"),
        col("first_time_share"),
        col("risk_level")
      )

    val chatQuery = results.writeStream
      .outputMode("append")
      .foreachBatch { (batchDF: DataFrame, batchId: Long) =>

        batchDF.persist()

        try {
          val rows = batchDF.count()

          println(s"========== TASK 5 BATCH $batchId ==========")
          println(s"Joined results count: $rows")
          batchDF.show(10, false)

          if (rows > 0) {

            println("Channels in this batch:")
            batchDF.select("channel").distinct().show(false)

            batchDF.write
              .format("mongodb")
              .mode("append")
              .option("connection.uri", mongoUri)
              .option("database", mongoDatabase)
              .option("collection", "bot_risk")
              .option("operationType", "replace")
              .option("idFieldList", "channel,window_start")
              .option("upsertDocument", "true")
              .save()

            println(
              s"Batch $batchId successfully written to MongoDB using Spark Connector."
            )
          }

        } finally {
          batchDF.unpersist()
        }
      }
      .option("checkpointLocation", "checkpoints/task5-bot-risk-v9")
      .start()

    spark.streams.awaitAnyTermination()
  }
}
