package com.twitchchatpulse.batch

import com.twitchchatpulse.common.Schemas
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

import java.io.File

/** Batch job: writes one summary document per finished stream to stream_reports.
  *
  * The list of streams comes from the viewer events: each has the stream id and start time.
  * Twitch sends no "stream ended" event, so a stream counts as finished when its polls stopped
  * or when its channel already has a newer stream. Running the job again replaces the reports.
  *
  * bot_risk and toxicity have no stream_id, so their windows are matched by channel and time.
  * Every source is first reduced to one row per stream and only then joined: joining the raw
  * rows of several sources would multiply them and make every sum too high.
  *
  * Program arguments (optional):
  *   1. data mode:
  *      - `real` (default): use only documents without a source field, and the Kafka events
  *      - `fake`: use only documents with source = "fake". There are no fake Kafka events, so
  *        the streams come from the fake stream_reports and the message and viewer numbers from
  *        bot_risk. distinct_chatters stays null: it cannot be added up from 1-minute windows.
  *   2. a recording folder, e.g. data/recordings/evening1 (real mode only): read the events from
  *      these files instead of Kafka, which deletes events after 7 days
  */
object StreamReportsJob {

  /** A stream without viewer events for this long is finished (polls come every minute). */
  val FinishedAfterMinutes = 10

  /** With this many high-risk minutes the whole stream is high risk. */
  val HighRiskMinutes = 5

  /** With this share of medium or high minutes the stream is medium risk. It must be well above
    * 0.25: medium starts below the 25th percentile, so a normal stream has about 25% of them.
    */
  val MediumRiskShare = 0.5

  /** Toxicity windows with fewer messages cannot be the peak: in a quiet window one toxic message
    * can already be a large share. Same value as the alert minimum of the toxicity job.
    */
  val PeakMinMessages = 50

  val TopChatters = 10

  private val ChatTopic = "chat-messages"
  private val ViewerTopic = "viewer-counts"

  // File names of a recording, and of the sample files in data/sample
  private val ChatFiles = Seq("chat_messages.jsonl", "chat_sample.jsonl")
  private val ViewerFiles = Seq("viewer_counts.jsonl", "viewer_counts_sample.jsonl")

  // Only the fields this job needs.
  private val botRiskSchema = StructType(Seq(
    StructField("channel", StringType),
    StructField("window_start", TimestampType),
    StructField("window_end", TimestampType),
    StructField("messages", IntegerType),
    StructField("viewers", IntegerType),
    StructField("risk_level", StringType),
    StructField("source", StringType)
  ))

  private val toxicitySchema = StructType(Seq(
    StructField("channel", StringType),
    StructField("window_start", TimestampType),
    StructField("window_end", TimestampType),
    StructField("messages", IntegerType),
    StructField("toxic_messages", IntegerType),
    StructField("toxic_share", DoubleType),
    StructField("source", StringType)
  ))

  private val highlightSchema = StructType(Seq(
    StructField("channel", StringType),
    StructField("stream_id", StringType),
    StructField("window_start", TimestampType),
    StructField("offset_s", IntegerType),
    StructField("trigger_token", StringType),
    StructField("strength", StringType),
    StructField("source", StringType)
  ))

  private val clipSchema = StructType(Seq(
    StructField("clip_id", StringType),
    StructField("channel", StringType),
    StructField("stream_id", StringType),
    StructField("created_at", TimestampType),
    StructField("vod_offset_s", IntegerType),
    StructField("duration_s", DoubleType),
    StructField("url", StringType),
    StructField("source", StringType)
  ))

  private val topChatterSchema = StructType(Seq(
    StructField("channel", StringType),
    StructField("stream_id", StringType),
    StructField("username", StringType),
    StructField("messages_est", LongType),
    StructField("rank", IntegerType),
    StructField("label", StringType),
    StructField("source", StringType)
  ))

  private val fakeStreamSchema = StructType(Seq(
    StructField("channel", StringType),
    StructField("stream_id", StringType),
    StructField("category", StringType),
    StructField("started_at", TimestampType),
    StructField("ended_at", TimestampType),
    StructField("source", StringType)
  ))

  def main(args: Array[String]): Unit = {

    // ===== 1. Settings =====

    val mode = MongoHelper.dataMode(args)
    val recordingFolder = args.lift(1)
    require(mode == "real" || recordingFolder.isEmpty, "A recording folder needs data mode real")

    val spark = MongoHelper.createSession("TwitchChatPulse Stream Reports")

    // ===== 2. Read the collections =====

    def readMode(collection: String, schema: StructType): DataFrame =
      MongoHelper.read(spark, collection, schema).filter(MongoHelper.sourceFilter(mode))

    readMode("bot_risk", botRiskSchema).createOrReplaceTempView("bot_risk")
    readMode("toxicity", toxicitySchema).createOrReplaceTempView("toxicity")
    readMode("top_chatters", topChatterSchema).createOrReplaceTempView("top_chatters")

    // ===== 3. Finished streams =====

    val streams =
      if (mode == "fake") fakeStreams(spark, readMode("stream_reports", fakeStreamSchema))
      else {
        val viewerEvents = readEvents(spark, recordingFolder, ViewerTopic, ViewerFiles)
        finishedStreams(spark, parseJson(viewerEvents, Schemas.viewerEvent))
      }

    // Cached: the "finished" check uses the current time, so it must run only once.
    streams.cache().createOrReplaceTempView("streams")

    // ===== 4. One row per stream from every source =====

    val messages =
      if (mode == "fake") fakeMessageStats(spark)
      else {
        val chatEvents = readEvents(spark, recordingFolder, ChatTopic, ChatFiles)
        messageStats(spark, parseJson(chatEvents, Schemas.chatEvent))
      }
    messages.createOrReplaceTempView("message_stats")

    riskStats(spark).createOrReplaceTempView("risk_stats")
    suspiciousPeriods(spark).createOrReplaceTempView("suspicious_periods")
    toxicityStats(spark).createOrReplaceTempView("toxicity_stats")
    topChatters(spark).createOrReplaceTempView("top_chatter_lists")

    // Matched here too, so the report does not depend on HighlightClipMatchJob running first.
    val matching = HighlightClipMatching.matchClips(spark,
      readMode("highlights", highlightSchema), readMode("clips", clipSchema))
    highlightLists(spark, matching.highlights).createOrReplaceTempView("highlight_lists")
    matching.streams.createOrReplaceTempView("highlight_scores")

    // ===== 5. Build the reports =====

    // Without any clip there is no answer key, so precision is null and not 0.
    // No bot_risk or toxicity windows: those fields are null, because nothing was measured.
    val reports = spark.sql(
      """SELECT s.channel, s.stream_id, s.category, s.started_at, s.ended_at,
        |       CAST(unix_seconds(s.ended_at) - unix_seconds(s.started_at) AS INT) AS duration_s,
        |       m.total_messages,
        |       m.distinct_chatters,
        |       s.avg_viewers,
        |       s.peak_viewers,
        |       r.bot_risk_level,
        |       CASE WHEN r.stream_id IS NOT NULL
        |            THEN COALESCE(p.suspicious_periods, CAST(ARRAY() AS
        |                   ARRAY<STRUCT<start_offset_s: INT, end_offset_s: INT, reason: STRING>>))
        |       END AS suspicious_periods,
        |       COALESCE(h.highlights, CAST(ARRAY() AS
        |         ARRAY<STRUCT<offset_s: INT, trigger_token: STRING, strength: STRING,
        |                      matched_clip: BOOLEAN>>)) AS highlights,
        |       CASE WHEN hs.clips > 0 THEN hs.precision END AS highlight_precision,
        |       hs.recall AS highlight_recall,
        |       t.toxic_share,
        |       t.toxicity_peak,
        |       COALESCE(tc.top_chatters, CAST(ARRAY() AS
        |         ARRAY<STRUCT<username: STRING, messages_est: BIGINT, label: STRING>>))
        |         AS top_chatters,
        |       current_timestamp() AS generated_at
        |FROM streams s
        |LEFT JOIN message_stats m       ON s.stream_id = m.stream_id
        |LEFT JOIN risk_stats r          ON s.stream_id = r.stream_id
        |LEFT JOIN suspicious_periods p  ON s.stream_id = p.stream_id
        |LEFT JOIN toxicity_stats t      ON s.stream_id = t.stream_id
        |LEFT JOIN highlight_lists h     ON s.channel = h.channel AND s.stream_id = h.stream_id
        |LEFT JOIN highlight_scores hs   ON s.channel = hs.channel AND s.stream_id = hs.stream_id
        |LEFT JOIN top_chatter_lists tc  ON s.stream_id = tc.stream_id
        |""".stripMargin)

    val results = if (mode == "fake") reports.withColumn("source", lit("fake")) else reports

    // ===== 6. Write to MongoDB =====

    // Cached, so the table printed below is exactly what was written.
    results.cache()
    MongoHelper.write(results, "stream_reports", "replace", "stream_id")

    // ===== 7. Results =====

    println(s"Stream reports written (data mode: $mode): ${results.count()}")
    results
      .select(
        col("channel"), col("stream_id"), col("duration_s"), col("total_messages"),
        col("distinct_chatters"), col("avg_viewers"), col("peak_viewers"), col("bot_risk_level"),
        size(col("suspicious_periods")).as("periods"),
        size(col("highlights")).as("highlights"),
        round(col("highlight_precision"), 3).as("precision"),
        round(col("highlight_recall"), 3).as("recall"),
        round(col("toxic_share"), 4).as("toxic_share"),
        size(col("top_chatters")).as("top_chatters"))
      .orderBy("channel", "stream_id")
      .show(100, truncate = false)

    spark.stop()
  }

  /** The raw JSON events, one string column "value", from Kafka or from a recording file. */
  private def readEvents(spark: SparkSession, recordingFolder: Option[String], topic: String,
                         fileNames: Seq[String]): DataFrame =
    recordingFolder match {
      case Some(folder) =>
        val file = fileNames.map(new File(folder, _)).find(_.isFile)
        require(file.isDefined, s"None of these files is in $folder: ${fileNames.mkString(", ")}")
        spark.read.text(file.get.getPath)

      case None =>
        spark.read
          .format("kafka")
          .option("kafka.bootstrap.servers",
            sys.env.getOrElse("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
          .option("subscribe", topic)
          .option("startingOffsets", "earliest")
          .option("endingOffsets", "latest")
          .load()
          .selectExpr("CAST(value AS STRING) AS value")
    }

  private def parseJson(events: DataFrame, schema: StructType): DataFrame =
    events.select(from_json(col("value"), schema).as("data")).select("data.*")

  /** Finished streams from the viewer events, with viewer numbers. */
  private def finishedStreams(spark: SparkSession, viewerEvents: DataFrame): DataFrame = {
    viewerEvents.createOrReplaceTempView("viewer_events")

    // DISTINCT: a recording that was replayed twice is in the topic twice.
    // A replay with shifted times repeats a stream_id with another started_at: keep the newest.
    spark.sql(
      s"""WITH polls AS (
         |  SELECT DISTINCT channel, stream_id, category, viewer_count,
         |         timestamp_millis(ts_ms)      AS polled_at,
         |         try_to_timestamp(started_at) AS started_at
         |  FROM viewer_events
         |  WHERE channel IS NOT NULL AND stream_id IS NOT NULL AND ts_ms IS NOT NULL
         |    AND try_to_timestamp(started_at) IS NOT NULL
         |),
         |latest AS (
         |  SELECT *, MAX(started_at) OVER (PARTITION BY channel, stream_id) AS latest_start
         |  FROM polls
         |),
         |per_stream AS (
         |  SELECT channel, stream_id, started_at,
         |         MODE(category)                        AS category,
         |         MAX(polled_at)                        AS last_poll,
         |         MAX(polled_at) + INTERVAL 60 SECONDS  AS ended_at,
         |         CAST(AVG(viewer_count) AS INT)        AS avg_viewers,
         |         MAX(viewer_count)                     AS peak_viewers
         |  FROM latest
         |  WHERE started_at = latest_start
         |  GROUP BY channel, stream_id, started_at
         |),
         |with_next AS (
         |  SELECT *, LEAD(stream_id) OVER (PARTITION BY channel ORDER BY started_at) AS next_stream
         |  FROM per_stream
         |)
         |SELECT channel, stream_id, category, started_at, ended_at, avg_viewers, peak_viewers
         |FROM with_next
         |WHERE next_stream IS NOT NULL
         |   OR last_poll < current_timestamp() - INTERVAL $FinishedAfterMinutes MINUTES
         |""".stripMargin)
  }

  /** The streams of the fake data; the viewer numbers come from bot_risk. */
  private def fakeStreams(spark: SparkSession, reports: DataFrame): DataFrame = {
    reports.createOrReplaceTempView("fake_streams")

    spark.sql(
      """SELECT s.channel, s.stream_id, s.category, s.started_at, s.ended_at,
        |       CAST(AVG(b.viewers) AS INT) AS avg_viewers,
        |       MAX(b.viewers)              AS peak_viewers
        |FROM fake_streams s
        |LEFT JOIN bot_risk b
        |  ON  s.channel = b.channel
        |  AND b.window_end > s.started_at AND b.window_start < s.ended_at
        |GROUP BY s.channel, s.stream_id, s.category, s.started_at, s.ended_at
        |""".stripMargin)
  }

  /** Messages and distinct chatters. Distinct msg_id: replayed messages are counted once. */
  private def messageStats(spark: SparkSession, chatEvents: DataFrame): DataFrame = {
    chatEvents
      .filter(col("type") === "message")
      .withColumn("sent_at", timestamp_millis(col("ts_ms")))
      .createOrReplaceTempView("chat_messages")

    spark.sql(
      """SELECT s.stream_id,
        |       COUNT(DISTINCT c.msg_id)  AS total_messages,
        |       COUNT(DISTINCT c.user_id) AS distinct_chatters
        |FROM streams s
        |LEFT JOIN chat_messages c
        |  ON  s.channel = c.channel
        |  AND c.sent_at >= s.started_at AND c.sent_at < s.ended_at
        |GROUP BY s.stream_id
        |""".stripMargin)
  }

  private def fakeMessageStats(spark: SparkSession): DataFrame =
    spark.sql(
      """SELECT s.stream_id,
        |       SUM(b.messages)      AS total_messages,
        |       CAST(NULL AS BIGINT) AS distinct_chatters
        |FROM streams s
        |JOIN bot_risk b
        |  ON  s.channel = b.channel
        |  AND b.window_end > s.started_at AND b.window_start < s.ended_at
        |GROUP BY s.stream_id
        |""".stripMargin)

  /** The overall bot risk of each stream, from the risk levels of its minutes. */
  private def riskStats(spark: SparkSession): DataFrame =
    spark.sql(
      s"""SELECT s.stream_id,
         |       CASE WHEN COUNT_IF(b.risk_level = 'high') >= $HighRiskMinutes THEN 'high'
         |            WHEN COUNT_IF(b.risk_level IN ('medium', 'high'))
         |                 >= $MediumRiskShare * COUNT(*) THEN 'medium'
         |            ELSE 'low'
         |       END AS bot_risk_level
         |FROM streams s
         |JOIN bot_risk b
         |  ON  s.channel = b.channel
         |  AND b.window_end > s.started_at AND b.window_start < s.ended_at
         |GROUP BY s.stream_id
         |""".stripMargin)

  /** Consecutive high-risk minutes, merged into periods. */
  private def suspiciousPeriods(spark: SparkSession): DataFrame =
    // Minutes in a row: the time and the row number grow together, so their difference is the
    // same for the whole period and changes after a gap.
    spark.sql(
      """WITH high_minutes AS (
        |  SELECT s.stream_id, s.started_at, s.ended_at, b.window_start, b.window_end,
        |         unix_seconds(b.window_start)
        |           - 60 * ROW_NUMBER() OVER (PARTITION BY s.stream_id ORDER BY b.window_start)
        |           AS period
        |  FROM streams s
        |  JOIN bot_risk b
        |    ON  s.channel = b.channel
        |    AND b.window_end > s.started_at AND b.window_start < s.ended_at
        |  WHERE b.risk_level = 'high'
        |),
        |periods AS (
        |  SELECT stream_id,
        |         CAST(GREATEST(MIN(unix_seconds(window_start) - unix_seconds(started_at)), 0)
        |           AS INT) AS start_offset_s,
        |         CAST(MAX(unix_seconds(LEAST(window_end, ended_at)) - unix_seconds(started_at))
        |           AS INT) AS end_offset_s
        |  FROM high_minutes
        |  GROUP BY stream_id, period
        |)
        |SELECT stream_id,
        |       SORT_ARRAY(COLLECT_LIST(NAMED_STRUCT(
        |         'start_offset_s', start_offset_s,
        |         'end_offset_s', end_offset_s,
        |         'reason', 'chatters per 1k viewers far below baseline'))) AS suspicious_periods
        |FROM periods
        |GROUP BY stream_id
        |""".stripMargin)

  /** The toxic share of the whole stream, and its most toxic window (the first one on a tie).
    * The peak is null if no window has enough messages.
    */
  private def toxicityStats(spark: SparkSession): DataFrame =
    spark.sql(
      s"""SELECT s.stream_id,
         |       SUM(t.toxic_messages) / NULLIF(SUM(t.messages), 0) AS toxic_share,
         |       MAX_BY(
         |         NAMED_STRUCT(
         |           'offset_s', CAST(GREATEST(unix_seconds(t.window_start)
         |                                     - unix_seconds(s.started_at), 0) AS INT),
         |           'toxic_share', t.toxic_share),
         |         STRUCT(t.toxic_share, -unix_seconds(t.window_start)))
         |         FILTER (WHERE t.messages >= $PeakMinMessages) AS toxicity_peak
         |FROM streams s
         |JOIN toxicity t
         |  ON  s.channel = t.channel
         |  AND t.window_end > s.started_at AND t.window_start < s.ended_at
         |GROUP BY s.stream_id
         |""".stripMargin)

  private def topChatters(spark: SparkSession): DataFrame =
    // The rank comes first in the struct, so the list is sorted by it; then it is removed.
    spark.sql(
      s"""SELECT s.stream_id,
         |       TRANSFORM(
         |         SORT_ARRAY(COLLECT_LIST(STRUCT(c.rank, c.username, c.messages_est, c.label))),
         |         x -> NAMED_STRUCT('username', x.username, 'messages_est', x.messages_est,
         |                           'label', x.label)) AS top_chatters
         |FROM streams s
         |JOIN top_chatters c ON s.channel = c.channel AND s.stream_id = c.stream_id
         |WHERE c.rank <= $TopChatters
         |GROUP BY s.stream_id
         |""".stripMargin)

  /** The highlights of each stream as a list, in time order. */
  private def highlightLists(spark: SparkSession, highlights: DataFrame): DataFrame = {
    highlights.createOrReplaceTempView("report_highlights")

    spark.sql(
      """SELECT channel, stream_id,
        |       SORT_ARRAY(COLLECT_LIST(
        |         STRUCT(offset_s, trigger_token, strength, matched_clip))) AS highlights
        |FROM report_highlights
        |GROUP BY channel, stream_id
        |""".stripMargin)
  }
}
