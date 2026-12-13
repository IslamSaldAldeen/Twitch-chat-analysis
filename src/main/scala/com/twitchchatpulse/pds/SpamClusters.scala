package com.twitchchatpulse.pds

import org.apache.spark.ml.feature.{HashingTF, MinHashLSH, MinHashLSHModel}
import org.apache.spark.sql.{DataFrame, Dataset}
import org.apache.spark.sql.functions._

import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.sql.Timestamp
import java.util.Locale
import scala.collection.mutable

/**
 * Finds groups of accounts that post nearly the same text (near-duplicate spam).
 * Shared by the streaming job and the benchmark, so both always work in the same way.
 *
 * Steps: chatMessages -> distinctTexts -> similarPairs (MinHash LSH) -> findClusters
 */
object SpamClusters {

  /** Same length as in the spam_clusters data contract. */
  val WindowLength = "5 minutes"

  /** Texts are compared by their character 3-grams: "hello" -> "hel", "ell", "llo". */
  val GramSize = 3

  /** The spam_clusters contract stores at most this many accounts per cluster. */
  val MaxUserIds = 50

  private val HashSeed = 42L
  // Large, so that two different 3-grams rarely get the same number. The vectors are sparse,
  // so this costs no memory.
  private val NumFeatures = 1 << 24

  /** The parameters of the detection. */
  case class Settings(
      numHashTables: Int = 5,
      threshold: Double = 0.7,             // smallest Jaccard similarity of a near-duplicate
      minAccounts: Int = 3,                // smaller clusters are dropped
      suspiciousAccounts: Int = 5,
      suspiciousNewShare: Double = 0.7,
      suspiciousTextLength: Int = 15       // viewers often post the same short reaction
  )

  case class WindowKey(channel: String, window_start: Timestamp, window_end: Timestamp)

  /** One message. is_new: the account's first message in the channel, or no badges. */
  case class Post(user_id: String, text: String, is_new: Boolean)

  /** All messages of one window that have the same normalized text. */
  case class TextPosts(channel: String, window_start: Timestamp, window_end: Timestamp,
                       norm: String, posts: Seq[Post]) {
    def key: WindowKey = WindowKey(channel, window_start, window_end)
  }

  /** Two different normalized texts of one window that are similar. */
  case class TextPair(channel: String, window_start: Timestamp, window_end: Timestamp,
                      a: String, b: String, jaccard: Double) {
    def key: WindowKey = WindowKey(channel, window_start, window_end)
  }

  /** One spam_clusters document, but user_ids still has all accounts (see toDocuments). */
  case class SpamCluster(
      channel: String,
      window_start: Timestamp,
      window_end: Timestamp,
      cluster_id: String,
      accounts: Int,
      messages: Int,
      sample_text: String,
      user_ids: Seq[String],
      new_account_share: Double,
      avg_jaccard: Double,
      kind: String
  )

  // ---------- Text ----------

  def normalize(text: String): String =
    text.toLowerCase(Locale.ROOT).replaceAll("(?U)\\s+", " ").trim

  def grams(norm: String): Set[String] =
    if (norm.length < GramSize) Set.empty else norm.sliding(GramSize).toSet

  def jaccard(a: Set[String], b: Set[String]): Double = {
    val shared = a.count(b.contains)
    val total = a.size + b.size - shared
    if (total == 0) 0.0 else shared.toDouble / total
  }

  // ---------- Spark steps ----------

  /** Keeps the normal chat messages and adds event_time. Works on a stream and on a file. */
  def chatMessages(events: DataFrame): DataFrame =
    events
      .filter(col("type") === "message" && col("channel").isNotNull && col("user_id").isNotNull &&
        col("text").isNotNull && col("ts_ms").isNotNull)
      .withColumn("event_time", timestamp_millis(col("ts_ms")))

  /**
   * Groups messages with the same normalized text, so that each text is compared only once.
   * Needs channel, window_start, window_end, user_id, text, badges and is_first_msg.
   */
  def distinctTexts(messages: DataFrame): Dataset[TextPosts] = {
    val spark = messages.sparkSession
    import spark.implicits._

    val normalizeUdf = udf(normalize _)
    val isNew = coalesce(col("is_first_msg"), lit(false)) || coalesce(col("badges"), lit("")) === ""

    messages
      .withColumn("norm", normalizeUdf(col("text")))
      .filter(length(col("norm")) >= GramSize)   // shorter texts have no 3-grams
      .groupBy("channel", "window_start", "window_end", "norm")
      .agg(collect_list(struct(col("user_id"), col("text"), isNew.as("is_new"))).as("posts"))
      .as[TextPosts]
  }

  /**
   * Finds similar texts inside each channel and window with MinHash LSH.
   * The texts are read more than once, so cache them first. They must not be empty.
   */
  def similarPairs(texts: Dataset[TextPosts], numHashTables: Int, threshold: Double): Dataset[TextPair] = {
    val spark = texts.sparkSession
    import spark.implicits._

    val (model, features) = lshFeatures(texts, numHashTables)
    // The join keeps distances strictly below its limit; the small extra also keeps "equal"
    val maxDistance = 1 - threshold + 1e-9
    model.approxSimilarityJoin(features, features, maxDistance, "distance")
      .filter(col("datasetA.channel") === col("datasetB.channel") &&
        col("datasetA.window_start") === col("datasetB.window_start") &&
        col("datasetA.norm") < col("datasetB.norm"))   // every pair once, no text with itself
      .select(
        col("datasetA.channel").as("channel"),
        col("datasetA.window_start").as("window_start"),
        col("datasetA.window_end").as("window_end"),
        col("datasetA.norm").as("a"),
        col("datasetB.norm").as("b"),
        (lit(1.0) - col("distance")).as("jaccard"))
      .as[TextPair]
  }

  /** The 3-gram vectors of the texts and the fitted MinHash model (also used by the benchmark). */
  def lshFeatures(texts: Dataset[TextPosts], numHashTables: Int): (MinHashLSHModel, DataFrame) = {
    // The join in similarPairs compares all rows with each other. With the channel and window inside
    // every 3-gram, texts of different windows have nothing in common and are not compared.
    val taggedGrams = udf { (channel: String, start: Timestamp, norm: String) =>
      grams(norm).toSeq.map(gram => s"$channel|${start.getTime}|$gram")
    }
    val features = new HashingTF()
      .setInputCol("grams").setOutputCol("features")
      .setBinary(true).setNumFeatures(NumFeatures)
      .transform(texts.select(col("channel"), col("window_start"), col("window_end"), col("norm"),
        taggedGrams(col("channel"), col("window_start"), col("norm")).as("grams")))
      .drop("grams")

    val model = new MinHashLSH()
      .setInputCol("features").setOutputCol("hashes")
      .setNumHashTables(numHashTables).setSeed(HashSeed)
      .fit(features)
    (model, features)
  }

  /** Builds the clusters of every window from its texts and the similar pairs. */
  def findClusters(texts: Dataset[TextPosts], pairs: Dataset[TextPair],
                   settings: Settings): Dataset[SpamCluster] = {
    val spark = texts.sparkSession
    import spark.implicits._

    texts.groupByKey(_.key).cogroup(pairs.groupByKey(_.key)) { (key, windowTexts, windowPairs) =>
      clusterWindow(key, windowTexts.toSeq, windowPairs.toSeq, settings)
    }
  }

  /** The rows for the spam_clusters collection. */
  def toDocuments(clusters: Dataset[SpamCluster]): DataFrame =
    clusters.withColumn("user_ids", slice(col("user_ids"), 1, MaxUserIds))

  // ---------- Clusters of one window (no Spark) ----------

  def clusterWindow(key: WindowKey, texts: Seq[TextPosts], pairs: Seq[TextPair],
                    settings: Settings): Seq[SpamCluster] = {
    val postsOf = texts.map(text => text.norm -> text.posts).toMap
    // Two texts are linked only if different accounts posted them
    val links = pairs.filter(pair => crossPairs(postsOf(pair.a), postsOf(pair.b)) > 0)

    components(postsOf.keys.toSeq, links.map(link => (link.a, link.b))).flatMap { norms =>
      val posts = norms.flatMap(postsOf)
      val newByAccount = posts.groupMapReduce(_.user_id)(_.is_new)(_ || _)
      val accounts = newByAccount.size
      if (accounts < settings.minAccounts) None
      else {
        val members = norms.toSet
        val newShare = newByAccount.values.count(identity).toDouble / accounts
        val sample = mostFrequent(posts.map(_.text))
        Some(SpamCluster(
          channel = key.channel,
          window_start = key.window_start,
          window_end = key.window_end,
          // A text is in only one cluster, so its hash identifies the cluster in every re-run
          cluster_id = shortHash(norms.min),
          accounts = accounts,
          messages = posts.size,
          sample_text = sample,
          user_ids = newByAccount.keys.toSeq.sorted,
          new_account_share = newShare,
          avg_jaccard = averageJaccard(norms.map(postsOf), links.filter(link => members(link.a)), postsOf),
          kind = kindOf(accounts, newShare, normalize(sample).length, settings)
        ))
      }
    }
  }

  def kindOf(accounts: Int, newAccountShare: Double, textLength: Int, settings: Settings): String =
    if (accounts >= settings.suspiciousAccounts && newAccountShare >= settings.suspiciousNewShare &&
        textLength >= settings.suspiciousTextLength)
      "suspicious"
    else
      "crowd_reaction"

  /** Connected components: nodes that are linked directly or through other nodes. */
  def components(nodes: Seq[String], links: Seq[(String, String)]): Seq[Seq[String]] = {
    val parent = mutable.Map.from(nodes.map(node => node -> node))

    @annotation.tailrec
    def root(node: String): String = {
      val next = parent(node)
      if (next == node) node
      else {
        parent(node) = parent(next)        // shortens the path for the next search
        root(next)
      }
    }

    links.foreach { case (a, b) => parent(root(a)) = root(b) }
    nodes.groupBy(root).values.toSeq
  }

  /** Number of pairs (one message from each list) that come from different accounts. */
  private def crossPairs(a: Seq[Post], b: Seq[Post]): Long = {
    val countsB = b.groupMapReduce(_.user_id)(_ => 1L)(_ + _)
    val sameAccount = a.iterator.map(post => countsB.getOrElse(post.user_id, 0L)).sum
    a.size.toLong * b.size - sameAccount
  }

  /** Average similarity of all matched message pairs: identical texts count as 1. */
  private def averageJaccard(texts: Seq[Seq[Post]], links: Seq[TextPair],
                             postsOf: Map[String, Seq[Post]]): Double = {
    // crossPairs of a list with itself counts every pair twice
    val identical = texts.map(posts => crossPairs(posts, posts) / 2).sum
    val similar = links.map(link => (crossPairs(postsOf(link.a), postsOf(link.b)), link.jaccard))
    val total = identical + similar.map(_._1).sum
    (identical + similar.map { case (count, jaccard) => count * jaccard }.sum) / total
  }

  /** The most frequent text; the alphabetically first one if there are several. */
  private def mostFrequent(texts: Seq[String]): String =
    texts.groupMapReduce(identity)(_ => 1)(_ + _).minBy { case (text, count) => (-count, text) }._1

  private def shortHash(text: String): String =
    MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8))
      .take(8).map(byte => f"${byte & 0xff}%02x").mkString
}
