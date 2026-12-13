
  package com.twitchchatpulse.common

  import org.apache.spark.sql.types._

  // Shared schemas for the Kafka JSON events (see "Data contracts" in the README).
  // Every job must read Kafka JSON with these schemas, e.g. from_json(col("value").cast("string"), Schemas.chatEvent).
  // All fields are nullable: fields that don't apply to an event type are null.

  object Schemas {
    // Topic: chat-messages
    val chatEvent: StructType = StructType(Seq(
      StructField("type", StringType, nullable = true),
      StructField("channel", StringType, nullable = true),
      StructField("ts_ms", LongType, nullable = true),
      StructField("msg_id", StringType, nullable = true),
      StructField("user_id", StringType, nullable = true),
      StructField("username", StringType, nullable = true),
      StructField("text", StringType, nullable = true),
      StructField("badges", StringType, nullable = true),
      StructField("emotes", StringType, nullable = true),
      StructField("bits", IntegerType, nullable = true),
      StructField("is_first_msg", BooleanType, nullable = true),
      StructField("notice", StringType, nullable = true)
    ))
    // Topic: viewer-counts
    val viewerEvent: StructType = StructType(Seq(
      StructField("channel", StringType, nullable = true),
      StructField("viewer_count", IntegerType, nullable = true),
      StructField("category", StringType, nullable = true),
      StructField("ts_ms", LongType, nullable = true),
      StructField("stream_id", StringType, nullable = true),
      StructField("started_at", StringType, nullable = true)
    ))
  }

