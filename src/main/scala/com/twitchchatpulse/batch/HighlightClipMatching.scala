package com.twitchchatpulse.batch

import org.apache.spark.sql.{DataFrame, SparkSession}

/** Matches detected highlights with viewer-made clips.
  *
  * Clips are the answer key: if a viewer clipped a moment, it was probably a real highlight.
  *   - precision: share of our highlights that a viewer also clipped
  *   - recall: share of the viewer clips that we detected as a highlight
  */
object HighlightClipMatching {

  /** A highlight matches a clip up to this many seconds before its start or after its end. */
  val MatchSeconds = 30

  /** @param highlights one row per highlight: the input columns, plus matched_clip and clip_url
    * @param streams    one row per stream: highlights, matched_highlights, clips, matched_clips,
    *                   precision and recall (null when there is nothing to divide by)
    */
  case class Result(highlights: DataFrame, streams: DataFrame)

  /** @param highlights needs channel, stream_id, window_start, offset_s (other columns are kept)
    * @param clips      needs clip_id, channel, stream_id, created_at, vod_offset_s, duration_s, url
    */
  def matchClips(spark: SparkSession, highlights: DataFrame, clips: DataFrame): Result = {

    // ===== 1. Pair every highlight with the clips near it =====

    // These two columns are computed again below.
    highlights.drop("matched_clip", "clip_url").createOrReplaceTempView("highlights")
    clips.createOrReplaceTempView("clips")

    // A clip covers [clip_start, clip_start + duration_s]. clip_start is vod_offset_s, in seconds
    // from the stream start. If that is missing, clip_start is about created_at - duration_s, in
    // clock time, and the highlight's position is then its window_start instead of its offset_s.
    // Both cases use the same rule: a highlight matches if it is inside the clip or at most
    // MatchSeconds before its start or after its end. The distance is 0 inside the clip, and
    // otherwise the distance to the nearest edge.
    // Highlights without a clip stay in the result (left join), with a null clip.
    val pairs = spark.sql(
      s"""WITH clip_starts AS (
         |  SELECT clip_id, channel, stream_id, url,
         |         vod_offset_s IS NOT NULL AS has_offset,
         |         COALESCE(duration_s, 0)  AS duration_s,
         |         COALESCE(vod_offset_s,
         |                  unix_millis(created_at) / 1000D - COALESCE(duration_s, 0)) AS clip_start
         |  FROM clips
         |),
         |clip_spans AS (
         |  SELECT *, clip_start + duration_s AS clip_end
         |  FROM clip_starts
         |),
         |positions AS (
         |  SELECT *, unix_millis(window_start) / 1000D AS clock_s
         |  FROM highlights
         |)
         |SELECT h.*,
         |       c.clip_id AS near_clip_id,
         |       c.url     AS near_clip_url,
         |       GREATEST(c.clip_start - IF(c.has_offset, h.offset_s, h.clock_s),
         |                IF(c.has_offset, h.offset_s, h.clock_s) - c.clip_end,
         |                0) AS distance_s
         |FROM positions h
         |LEFT JOIN clip_spans c
         |  ON  h.channel = c.channel
         |  AND h.stream_id = c.stream_id
         |  AND IF(c.has_offset, h.offset_s, h.clock_s)
         |      BETWEEN c.clip_start - $MatchSeconds AND c.clip_end + $MatchSeconds
         |""".stripMargin)
      .drop("clock_s")

    pairs.explain()
    pairs.createOrReplaceTempView("highlight_clip_pairs")

    // ===== 2. Keep the nearest clip of each highlight =====

    val matchedHighlights = spark.sql(
      """SELECT *,
        |       near_clip_id IS NOT NULL AS matched_clip,
        |       near_clip_url            AS clip_url
        |FROM (
        |  SELECT *,
        |         ROW_NUMBER() OVER (PARTITION BY channel, window_start
        |                            ORDER BY distance_s, near_clip_id) AS nearest
        |  FROM highlight_clip_pairs
        |)
        |WHERE nearest = 1
        |""".stripMargin)
      .drop("near_clip_id", "near_clip_url", "distance_s", "nearest")

    matchedHighlights.createOrReplaceTempView("matched_highlights")

    // ===== 3. Precision and recall per stream =====

    // Full join: a stream with only highlights or only clips is still counted.
    val streams = spark.sql(
      """WITH highlight_counts AS (
        |  SELECT channel, stream_id,
        |         COUNT(*)               AS highlights,
        |         COUNT_IF(matched_clip) AS matched_highlights
        |  FROM matched_highlights
        |  GROUP BY channel, stream_id
        |),
        |clip_counts AS (
        |  SELECT c.channel, c.stream_id,
        |         COUNT(*)              AS clips,
        |         COUNT(m.near_clip_id) AS matched_clips
        |  FROM clips c
        |  LEFT JOIN (SELECT DISTINCT near_clip_id FROM highlight_clip_pairs) m
        |    ON c.clip_id = m.near_clip_id
        |  GROUP BY c.channel, c.stream_id
        |),
        |counts AS (
        |  SELECT channel, stream_id,
        |         COALESCE(highlights, 0)         AS highlights,
        |         COALESCE(matched_highlights, 0) AS matched_highlights,
        |         COALESCE(clips, 0)              AS clips,
        |         COALESCE(matched_clips, 0)      AS matched_clips
        |  FROM highlight_counts
        |  FULL OUTER JOIN clip_counts USING (channel, stream_id)
        |)
        |SELECT *,
        |       matched_highlights / NULLIF(highlights, 0) AS precision,
        |       matched_clips / NULLIF(clips, 0)           AS recall
        |FROM counts
        |""".stripMargin)

    Result(matchedHighlights, streams)
  }
}
