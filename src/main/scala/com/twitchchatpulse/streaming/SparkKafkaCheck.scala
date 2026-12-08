package com.twitchchatpulse.streaming

import org.apache.spark.sql.SparkSession

object SparkKafkaCheck {

  def main(args: Array[String]): Unit = {

    // Checkpoint folder: first program argument, or a default folder inside the project (git-ignored)
    val checkpointLocation = args.headOption.getOrElse("checkpoints/spark-kafka-check")

    val spark = SparkSession.builder()
      .appName("TwitchChatPulse Spark Kafka Check")
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val messages = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("subscribe", "chat-messages")
      .option("startingOffsets", "earliest")
      .load()
      .selectExpr("CAST(value AS STRING) AS message")

    val query = messages.writeStream
      .format("console")
      .outputMode("append")
      .option("truncate", "false")
      .option("checkpointLocation", checkpointLocation)
      .start()

    query.awaitTermination()
  }
}