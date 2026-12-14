
package com.twitchchatpulse.streaming

import com.twitchchatpulse.common.Schemas
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions._
import org.apache.spark.util.sketch.CountMinSketch

import java.sql.Timestamp
import scala.collection.mutable

object TopChattersStreaming {

  private val Epsilon = 0.001
  private val Confidence = 0.99
  private val Seed = 1

  private val TopK = 100
  private val CandidateCapacity = 500

  private val MinimumMessagesForSpamCheck = 10
  private val DistinctTextRatioThreshold = 0.3

  private val knownBots = Seq(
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

  private case class StreamKey(
                                channel: String,
                                streamId: String
                              )

  private case class Candidate(
                                username: String,
                                counter: Long
                              )

  private case class UserTextStats(
                                    totalMessages: Long,
                                    textCounts: mutable.Map[String, Long]
                                  )

  private case class StreamState(
                                  sketch: CountMinSketch,
                                  candidates: mutable.Map[String, Candidate],
                                  userTextStats: mutable.Map[String, UserTextStats]
                                )

  private val states =
    mutable.Map[StreamKey, StreamState]()

  private val outputSchema = StructType(Seq(
    StructField("channel", StringType, nullable = false),
    StructField("stream_id", StringType, nullable = false),
    StructField("user_id", StringType, nullable = false),
    StructField("username", StringType, nullable = true),
    StructField("messages_est", LongType, nullable = false),
    StructField("rank", IntegerType, nullable = false),
    StructField("toxic_messages", IntegerType, nullable = false),
    StructField("label", StringType, nullable = false),
    StructField("source", StringType, nullable = false),
    StructField("updated_at", TimestampType, nullable = false)
  ))

  private def updateCandidate(
                               candidates: mutable.Map[String, Candidate],
                               userId: String,
                               username: String,
                               increment: Long
                             ): Unit = {

    candidates.get(userId) match {

      case Some(existing) =>
        candidates.update(
          userId,
          Candidate(username, existing.counter + increment)
        )

      case None if candidates.size < CandidateCapacity =>
        candidates.put(
          userId,
          Candidate(username, increment)
        )

      case None =>
        val (minimumUserId, minimumCandidate) =
          candidates.minBy(_._2.counter)

        candidates.remove(minimumUserId)

        candidates.put(
          userId,
          Candidate(
            username,
            minimumCandidate.counter + increment
          )
        )
    }
  }

  private def updateUserTextStats(
                                   userTextStats: mutable.Map[String, UserTextStats],
                                   userId: String,
                                   normalizedText: String,
                                   increment: Long
                                 ): Unit = {

    userTextStats.get(userId) match {

      case Some(existing) =>
        val updatedTextCount =
          existing.textCounts.getOrElse(normalizedText, 0L) + increment

        existing.textCounts.update(normalizedText, updatedTextCount)

        userTextStats.update(
          userId,
          existing.copy(
            totalMessages = existing.totalMessages + increment
          )
        )

      case None =>
        val textCounts = mutable.Map[String, Long](
          normalizedText -> increment
        )

        userTextStats.put(
          userId,
          UserTextStats(
            increment,
            textCounts
          )
        )
    }
  }

  private def classifyUser(
                            stats: Option[UserTextStats]
                          ): String = {

    stats match {

      case Some(userStats)
        if userStats.totalMessages >= MinimumMessagesForSpamCheck =>

        val distinctRatio =
          userStats.textCounts.size.toDouble /
            userStats.totalMessages

        if (distinctRatio < DistinctTextRatioThreshold) {
          "spammy"
        } else {
          "engaged"
        }

      case _ =>
        "engaged"
    }
  }

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("TwitchChatPulse Top Chatters")
      .master("local[4]")
      .config("spark.sql.shuffle.partitions", "8")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val chatMessages = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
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
      .option("kafka.bootstrap.servers", "localhost:9092")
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
      .withColumn(
        "normalized_text",
        lower(
          trim(
            regexp_replace(col("text"), "\\s+", " ")
          )
        )
      )

    val chatWithWindow = validMessages
      .withColumn(
        "chat_window",
        window(col("event_time"), "10 seconds", "10 seconds")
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
        max_by(col("stream_id"), col("event_time")).as("stream_id")
      )

    val messagesWithStream = chatWithWindow.as("chat")
      .join(
        viewerHistory.as("viewers"),
        col("chat.channel") === col("viewers.channel") &&
          col("chat.chat_window.start") ===
            col("viewers.viewer_window.end"),
        "inner"
      )
      .select(
        col("chat.channel").as("channel"),
        col("viewers.stream_id").as("stream_id"),
        col("chat.user_id").as("user_id"),
        col("chat.username").as("username"),
        col("chat.normalized_text").as("normalized_text")
      )

    messagesWithStream.writeStream
      .outputMode("append")
      .foreachBatch { (batchDF: DataFrame, batchId: Long) =>

        if (!batchDF.isEmpty) {

          val streamKeys = batchDF
            .select("channel", "stream_id")
            .distinct()
            .collect()

          streamKeys.foreach { keyRow =>

            val channel = keyRow.getAs[String]("channel")
            val streamId = keyRow.getAs[String]("stream_id")

            val streamKey = StreamKey(channel, streamId)

            val streamBatch = batchDF
              .filter(
                col("channel") === lit(channel) &&
                  col("stream_id") === lit(streamId)
              )
              .filter(
                col("user_id").isNotNull &&
                  col("normalized_text").isNotNull
              )

            val batchSketch = streamBatch.stat.countMinSketch(
              "user_id",
              Epsilon,
              Confidence,
              Seed
            )

            val state = states.get(streamKey) match {

              case Some(existingState) =>
                existingState.sketch.mergeInPlace(batchSketch)
                existingState

              case None =>
                val newState = StreamState(
                  batchSketch,
                  mutable.Map[String, Candidate](),
                  mutable.Map[String, UserTextStats]()
                )

                states.put(streamKey, newState)
                newState
            }

            val batchCandidates = streamBatch
              .groupBy("user_id")
              .agg(
                max("username").as("username"),
                count("*").as("batch_messages")
              )
              .collect()

            batchCandidates.foreach { candidate =>

              val userId = candidate.getAs[String]("user_id")

              val username = Option(
                candidate.getAs[String]("username")
              ).getOrElse(userId)

              val increment =
                candidate.getAs[Long]("batch_messages")

              updateCandidate(
                state.candidates,
                userId,
                username,
                increment
              )
            }

            val batchTextStats = streamBatch
              .groupBy("user_id", "normalized_text")
              .agg(
                count("*").as("text_count")
              )
              .collect()

            batchTextStats.foreach { textRow =>

              val userId = textRow.getAs[String]("user_id")

              val normalizedText =
                textRow.getAs[String]("normalized_text")

              val increment =
                textRow.getAs[Long]("text_count")

              updateUserTextStats(
                state.userTextStats,
                userId,
                normalizedText,
                increment
              )
            }

            val rankedCandidates = state.candidates.toSeq
              .map { case (userId, candidate) =>
                (
                  userId,
                  candidate.username,
                  state.sketch.estimateCount(userId)
                )
              }
              .sortBy(candidate => -candidate._3)
              .take(TopK)

            val updatedAt = new Timestamp(
              System.currentTimeMillis()
            )

            val resultRows = rankedCandidates.zipWithIndex.map {
              case ((userId, username, estimatedCount), index) =>

                val label = classifyUser(
                  state.userTextStats.get(userId)
                )

                Row(
                  channel,
                  streamId,
                  userId,
                  username,
                  estimatedCount,
                  index + 1,
                  0,
                  label,
                  "task7_cms",
                  updatedAt
                )
            }

            if (resultRows.nonEmpty) {

              val resultDF = spark.createDataFrame(
                spark.sparkContext.parallelize(resultRows),
                outputSchema
              )

              resultDF.write
                .format("mongodb")
                .mode("append")
                .option(
                  "connection.uri",
                  "mongodb://localhost:27017/"
                )
                .option("database", "twitch_chat_pulse")
                .option("collection", "top_chatters")
                .option("operationType", "replace")
                .option("upsertDocument", "true")
                .option(
                  "idFieldList",
                  "channel,stream_id,user_id"
                )
                .save()
            }

            val spammyCount = rankedCandidates.count {
              case (userId, _, _) =>
                classifyUser(state.userTextStats.get(userId)) == "spammy"
            }

            println(
              s"Batch $batchId | Channel: $channel | " +
                s"Stream: $streamId | " +
                s"Candidates: ${state.candidates.size} | " +
                s"Top Chatters: ${rankedCandidates.size} | " +
                s"Spammy: $spammyCount"
            )
          }
        }
      }
      .option(
        "checkpointLocation",
        "checkpoints/task7-top-chatters-spam-v1"
      )
      .start()

    spark.streams.awaitAnyTermination()
  }
}
