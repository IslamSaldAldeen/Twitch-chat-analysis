package com.twitchchatpulse.batch

import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

/** Batch job: fills matched_clip and clip_url in the highlights collection.
  *
  * A highlight is matched when a viewer made a clip of the same moment (the rule is in
  * [[HighlightClipMatching]]). The job also prints how good the highlight detection is:
  * precision and recall against the viewer clips.
  *
  * Program argument (optional):
  *   - `real` (default): use only documents without a source field
  *   - `fake`: use only documents with source = "fake"
  */
object HighlightClipMatchJob {

  // Only the fields this job needs.
  private val highlightSchema = StructType(Seq(
    StructField("channel", StringType),
    StructField("stream_id", StringType),
    StructField("window_start", TimestampType),
    StructField("offset_s", IntegerType),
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

  def main(args: Array[String]): Unit = {

    // ===== 1. Settings =====

    val mode = MongoHelper.dataMode(args)
    val spark = MongoHelper.createSession("TwitchChatPulse Highlight Clip Matching")

    // ===== 2. Read highlights and clips =====

    val sourceFilter = MongoHelper.sourceFilter(mode)
    val highlights = MongoHelper.read(spark, "highlights", highlightSchema).filter(sourceFilter)
    val clips = MongoHelper.read(spark, "clips", clipSchema).filter(sourceFilter)

    // ===== 3. Match =====

    val result = HighlightClipMatching.matchClips(spark, highlights, clips)

    // ===== 4. Write to MongoDB =====

    // Only the key and the two computed fields: "update" keeps every other field of the
    // document. Without upsert, the job can never create a new highlight.
    val updates = result.highlights.select("channel", "window_start", "matched_clip", "clip_url")
    MongoHelper.write(updates, "highlights", "update", "channel,window_start", upsert = false)

    // ===== 5. Results =====

    val streams = result.streams.cache()

    println(s"Highlights matched with viewer clips (data mode: $mode)")
    streams
      .withColumn("precision", round(col("precision"), 3))
      .withColumn("recall", round(col("recall"), 3))
      .orderBy("channel", "stream_id")
      .show(100, truncate = false)

    // From the total counts, so a stream with many highlights weighs more than one with few.
    println("All streams together:")
    streams
      .agg(
        sum("highlights").as("highlights"),
        sum("matched_highlights").as("matched_highlights"),
        sum("clips").as("clips"),
        sum("matched_clips").as("matched_clips"))
      .withColumn("precision", round(expr("matched_highlights / NULLIF(highlights, 0)"), 3))
      .withColumn("recall", round(expr("matched_clips / NULLIF(clips, 0)"), 3))
      .show(truncate = false)

    spark.stop()
  }
}
