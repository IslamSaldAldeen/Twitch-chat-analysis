package com.twitchchatpulse.streaming

import com.twitchchatpulse.common.Schemas
import com.twitchchatpulse.pds.SpamClusters
import com.twitchchatpulse.pds.SpamClusters.{Settings, SpamCluster}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{StreamingQueryListener, Trigger}
import org.apache.spark.sql.streaming.StreamingQueryListener._

import java.nio.file.{Files, Paths}

/**
 * Near-duplicate spam detection (streaming job).
 *
 * Reads chat-messages from Kafka, collects the messages of every channel in 5-minute windows and
 * writes the spam clusters of each finished window to the MongoDB collection "spam_clusters".
 *
 * Options, all with a default:
 *   --checkpoint <folder>            checkpoints/spam-clusters
 *   --starting-offsets <position>    latest (or earliest); used only with a new checkpoint
 *   --hash-tables <number>           5
 *   --min-accounts <number>          3
 * Environment variables: KAFKA_BOOTSTRAP_SERVERS, MONGODB_URI, MONGODB_DATABASE
 *
 * A checkpoint remembers the time that was reached. To replay the same recording again, use a
 * new checkpoint folder, otherwise all its messages are too late and are dropped.
 */
object SpamClustersStreaming {

  private val Watermark = "30 seconds"

  private val defaults = Map(
    "checkpoint" -> "checkpoints/spam-clusters",
    "starting-offsets" -> "latest",
    "hash-tables" -> Settings().numHashTables.toString,
    "min-accounts" -> Settings().minAccounts.toString
  )

  def main(args: Array[String]): Unit = {
    val options = parseOptions(args)
    val checkpoint = options("checkpoint")
    val settings = Settings(
      numHashTables = options("hash-tables").toInt,
      minAccounts = options("min-accounts").toInt
    )

    val spark = SparkSession.builder()
      .appName("TwitchChatPulse Spam Clusters")
      .master("local[*]")
      // The default of 200 would start 200 tiny tasks per step
      .config("spark.sql.shuffle.partitions", "8")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    reportLateMessages(spark)

    val events = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", sys.env.getOrElse("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
      .option("subscribe", "chat-messages")
      .option("startingOffsets", options("starting-offsets"))
      .load()
      .select(from_json(col("value").cast("string"), Schemas.chatEvent).as("event"))
      .select("event.*")

    val position =
      if (Files.exists(Paths.get(checkpoint, "offsets"))) "continuing where it stopped"
      else s"new, starting at ${options("starting-offsets")}"
    println(s"[spam] checkpoint $checkpoint: $position")
    println(s"[spam] $settings")

    val query = collectWindows(events).writeStream
      .outputMode("append")
      .option("checkpointLocation", checkpoint)
      .trigger(Trigger.ProcessingTime("5 seconds"))
      .foreachBatch { (windows: DataFrame, _: Long) =>
        processBatch(windows, settings, writeToMongo)
      }
      .start()

    query.awaitTermination()
  }

  private[streaming] def parseOptions(args: Array[String]): Map[String, String] = {
    val usage = s"Options: ${defaults.map { case (name, value) => s"--$name (default $value)" }.mkString(", ")}"
    require(args.length % 2 == 0, s"Every option needs a value. $usage")
    val chosen = args.grouped(2).map(option => option(0).stripPrefix("--") -> option(1)).toMap
    val unknown = chosen.keySet -- defaults.keySet
    require(unknown.isEmpty, s"Unknown option: ${unknown.mkString(", ")}. $usage")
    defaults ++ chosen
  }

  /** One row per channel and window, with all its messages. Append mode emits it once, when finished. */
  private[streaming] def collectWindows(events: DataFrame): DataFrame =
    SpamClusters.chatMessages(events)
      .withWatermark("event_time", Watermark)
      .groupBy(window(col("event_time"), SpamClusters.WindowLength), col("channel"))
      .agg(collect_list(struct("user_id", "username", "text", "badges", "is_first_msg", "msg_id")).as("messages"))
      .select(
        col("channel"),
        col("window.start").as("window_start"),
        col("window.end").as("window_end"),
        col("messages"))

  /** Finds the clusters of the finished windows and passes them to `write`. */
  private[streaming] def processBatch(windows: DataFrame, settings: Settings, write: DataFrame => Unit): Unit = {
    val spark = windows.sparkSession
    import spark.implicits._

    val messages = windows
      .select(col("channel"), col("window_start"), col("window_end"), explode(col("messages")).as("message"))
      .select("channel", "window_start", "window_end", "message.*")

    // Cached: the steps below read the texts several times, but the stream may be read only once
    val texts = SpamClusters.distinctTexts(messages).persist()
    try {
      // count() and not isEmpty: it reads all partitions, so the stream is always read completely
      if (texts.count() > 0) {
        val pairs = SpamClusters.similarPairs(texts, settings.numHashTables, settings.threshold)
        val clusters = SpamClusters.findClusters(texts, pairs, settings).persist()
        try {
          write(SpamClusters.toDocuments(clusters))
          val ends = texts.select("window_end").distinct().as[java.sql.Timestamp].collect().sortBy(_.getTime)
          printSummary(ends.mkString(", "), clusters.collect().toSeq)
        } finally clusters.unpersist()
      }
    } finally texts.unpersist()
  }

  /** Writes with upserts, so that repeating a batch never creates duplicates (docs/mongodb_writes.md). */
  private def writeToMongo(documents: DataFrame): Unit =
    documents.write
      .format("mongodb")
      .mode("append")
      .option("spark.mongodb.connection.uri", sys.env.getOrElse("MONGODB_URI", "mongodb://localhost:27017"))
      .option("spark.mongodb.database", sys.env.getOrElse("MONGODB_DATABASE", "twitch_chat_pulse"))
      .option("spark.mongodb.collection", "spam_clusters")
      // Lowercase on purpose: option names are case-insensitive, and mixed-case names make
      // Spark log "Converting duplicated key" on every write.
      .option("operationtype", "replace")
      .option("idfieldlist", "channel,window_start,cluster_id")
      .option("upsertdocument", "true")
      .save()

  private def printSummary(windowEnds: String, clusters: Seq[SpamCluster]): Unit = {
    val suspicious = clusters.filter(_.kind == "suspicious")
    println(s"[spam] windows until $windowEnds: ${clusters.size} clusters, ${suspicious.size} suspicious")
    suspicious.foreach { cluster =>
      println(s"[spam]   SUSPICIOUS ${cluster.channel} from ${cluster.window_start}: ${cluster.accounts} accounts, " +
        s"${cluster.messages} messages, '${cluster.sample_text.take(60)}'")
    }
  }

  /** Dropped messages are easy to miss, because the job just finds nothing. */
  private def reportLateMessages(spark: SparkSession): Unit =
    spark.streams.addListener(new StreamingQueryListener {
      override def onQueryStarted(event: QueryStartedEvent): Unit = ()
      override def onQueryTerminated(event: QueryTerminatedEvent): Unit = ()
      override def onQueryProgress(event: QueryProgressEvent): Unit = {
        val dropped = event.progress.stateOperators.map(_.numRowsDroppedByWatermark).sum
        if (dropped > 0)
          println(s"[spam] warning: late messages dropped ($dropped rows). Replaying old data? Use a new --checkpoint")
      }
    })
}
