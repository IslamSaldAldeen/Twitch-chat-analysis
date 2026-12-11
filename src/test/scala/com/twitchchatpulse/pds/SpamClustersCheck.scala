package com.twitchchatpulse.pds

import com.twitchchatpulse.common.Schemas
import com.twitchchatpulse.pds.SpamClusters._
import org.apache.spark.sql.{Dataset, SparkSession}
import org.apache.spark.sql.functions.{col, window}

import java.sql.Timestamp

/**
 * Checks of SpamClusters, without a test library, Kafka or MongoDB. Run with:
 *   sbt "Test/runMain com.twitchchatpulse.pds.SpamClustersCheck"
 */
object SpamClustersCheck {

  private val start = new Timestamp(1796931900000L)            // a full 5 minutes
  private val end = new Timestamp(start.getTime + 300000)
  private val key = WindowKey("chan", start, end)
  private val settings = Settings()
  private val spam = "free golden llama skins for everyone"

  private var passed = 0
  private var failed = 0

  private def check(name: String, actual: Any, expected: Any): Unit =
    if (actual == expected) passed += 1
    else {
      failed += 1
      println(s"FAILED: $name\n  expected: $expected\n  actual:   $actual")
    }

  private def near(name: String, actual: Double, expected: Double): Unit =
    check(s"$name ($actual is about $expected)", math.abs(actual - expected) < 1e-6, true)

  def main(args: Array[String]): Unit = {
    checkText()
    checkComponents()
    checkClusters()
    checkKind()

    val spark = SparkSession.builder()
      .appName("TwitchChatPulse Spam Clusters Check")
      .master("local[2]")
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.ui.enabled", "false")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try {
      checkMessages(spark)
      checkPairs(spark)
      checkWholePipeline(spark)
    } finally spark.stop()

    println(s"$passed checks passed, $failed failed")
    if (failed > 0) sys.exit(1)
  }

  // ---------- Helpers ----------

  /** One message per listed user, all with the same text; isNew lists the new accounts. */
  private def texts(norm: String, users: Seq[String], isNew: Set[String] = Set.empty): TextPosts =
    TextPosts(key.channel, start, end, norm, users.map(user => Post(user, norm, isNew(user))))

  private def pair(a: String, b: String, jaccard: Double): TextPair =
    TextPair(key.channel, start, end, a, b, jaccard)

  private def users(count: Int): Seq[String] = (1 to count).map(n => s"u$n")

  // ---------- Checks without Spark ----------

  private def checkText(): Unit = {
    check("lowercase, spaces and line breaks", normalize("  FREE \t Skins\n NOW "), "free skins now")
    check("no-break space counts as a space", normalize("a\u00a0 b"), "a b")
    check("only spaces", normalize("   "), "")

    check("3-grams", grams("hello"), Set("hel", "ell", "llo"))
    check("repeated 3-grams count once", grams("aaaaa"), Set("aaa"))
    check("exactly 3 characters", grams("lol"), Set("lol"))
    check("too short", grams("gg"), Set.empty)

    near("same text", jaccard(grams(spam), grams(spam)), 1.0)
    near("nothing in common", jaccard(grams("abcdef"), grams("uvwxyz")), 0.0)
    near("2 of 4", jaccard(grams("hello"), grams("jello")), 0.5)   // ell, llo of hel, ell, llo, jel
    near("two empty sets", jaccard(Set.empty, Set.empty), 0.0)
  }

  private def checkComponents(): Unit = {
    def parts(nodes: String, links: (String, String)*) =
      components(nodes.map(_.toString), links).map(_.mkString.sorted).toSet

    check("no links", parts("abc"), Set("a", "b", "c"))
    check("a chain is one component", parts("abcd", "a" -> "b", "b" -> "c"), Set("abc", "d"))
    check("two components", parts("abcd", "a" -> "b", "c" -> "d"), Set("ab", "cd"))
    check("joined later", parts("abcd", "a" -> "b", "c" -> "d", "b" -> "c"), Set("abcd"))
    check("circle", parts("abc", "a" -> "b", "b" -> "c", "c" -> "a"), Set("abc"))
  }

  private def checkClusters(): Unit = {
    val one = clusterWindow(key, Seq(texts(spam, users(6), isNew = Set("u1", "u2", "u3"))), Nil, settings)
    check("identical texts need no pair", one.map(_.accounts), Seq(6))
    check("window", one.map(c => (c.channel, c.window_start, c.window_end)), Seq(("chan", start, end)))
    near("half of the accounts are new", one.head.new_account_share, 0.5)
    near("identical texts have similarity 1", one.head.avg_jaccard, 1.0)

    check("two accounts are too few", clusterWindow(key, Seq(texts(spam, users(2))), Nil, settings), Nil)
    check("one account that repeats itself is no cluster",
      clusterWindow(key, Seq(texts(spam, Seq.fill(10)("u1"))), Nil, settings), Nil)

    val mixed = clusterWindow(key, Seq(texts("text a", Seq("u1", "u1", "u2")), texts("text b", Seq("u3"))),
      Seq(pair("text a", "text b", 0.8)), settings).head
    check("messages and accounts are counted separately", (mixed.messages, mixed.accounts), (4, 3))
    // Pairs of different accounts: 2 identical (u1-u2 twice) and 3 similar (u1, u1, u2 with u3)
    near("average similarity", mixed.avg_jaccard, (2 * 1.0 + 3 * 0.8) / 5)
    check("sample is the most frequent text", mixed.sample_text, "text a")

    val chain = clusterWindow(key,
      Seq(texts("a", Seq("u1")), texts("b", Seq("u2")), texts("c", Seq("u3"))),
      Seq(pair("a", "b", 0.8), pair("b", "c", 0.8)), settings)
    check("a chain is one cluster", chain.map(_.user_ids), Seq(Seq("u1", "u2", "u3")))

    val own = clusterWindow(key, Seq(texts("a", Seq("u1")), texts("b", Seq("u1")), texts("c", Seq("u2", "u3"))),
      Seq(pair("a", "b", 0.9), pair("b", "c", 0.9)), settings)
    // "b" joins "c", but "a" stays out: only its own account posted something similar
    check("two texts of one account are not linked", own.map(_.messages), Seq(3))

    // The account is new if one of its messages says so (only its first message does)
    val firstOnly = TextPosts("chan", start, end, "a",
      Seq(Post("u1", "a", is_new = true), Post("u1", "a", is_new = false),
        Post("u2", "a", is_new = false), Post("u3", "a", is_new = false)))
    near("new account with several messages",
      clusterWindow(key, Seq(firstOnly), Nil, settings).head.new_account_share, 1.0 / 3)

    val windowTexts = Seq(texts("a", users(2)), texts("b", users(5)), texts("c", users(9)))
    val windowPairs = Seq(pair("a", "b", 0.75), pair("b", "c", 0.9))
    check("the order of the input does not matter",
      clusterWindow(key, windowTexts.reverse, windowPairs.reverse, settings),
      clusterWindow(key, windowTexts, windowPairs, settings))

    val ids = clusterWindow(key, windowTexts.tail, Nil, settings).map(_.cluster_id)
    check("clusters of one window have different ids", ids.distinct.size, 2)
    check("the id has 16 hex digits", ids.forall(_.matches("[0-9a-f]{16}")), true)
  }

  private def checkKind(): Unit = {
    check("suspicious", kindOf(5, 0.7, 15, settings), "suspicious")
    check("too few accounts", kindOf(4, 1.0, 50, settings), "crowd_reaction")
    check("too few new accounts", kindOf(50, 0.69, 50, settings), "crowd_reaction")
    check("text too short", kindOf(50, 1.0, 14, settings), "crowd_reaction")

    val everyone = users(10)
    def kinds(text: String) =
      clusterWindow(key, Seq(texts(text, everyone, isNew = everyone.toSet)), Nil, settings).map(_.kind)
    check("bot cluster", kinds(spam), Seq("suspicious"))
    check("crowd cluster", kinds("lul"), Seq("crowd_reaction"))
  }

  // ---------- Checks with Spark ----------

  private def event(user: String, text: String, more: String = ""): String =
    s"""{"type":"message","channel":"chan","ts_ms":${start.getTime + 1000},"user_id":"$user",""" +
      s""""text":"$text","badges":"subscriber/1","is_first_msg":false$more}"""

  private def readTexts(spark: SparkSession, events: Seq[String]): Dataset[TextPosts] = {
    import spark.implicits._
    val messages = chatMessages(spark.read.schema(Schemas.chatEvent).json(events.toDS()))
      .withColumn("window", window(col("event_time"), WindowLength))
      .withColumn("window_start", col("window.start"))
      .withColumn("window_end", col("window.end"))
    distinctTexts(messages)
  }

  private def checkMessages(spark: SparkSession): Unit = {
    val result = readTexts(spark, Seq(
      event("u1", "Hello  There"),
      event("u2", "hello there"),
      event("u3", "gg"),                                        // too short
      """{"type":"usernotice","channel":"chan","ts_ms":1796931901000,"user_id":"u4","text":"hello there"}""",
      """{"type":"message","channel":"chan","user_id":"u5","text":"hello there"}""",
      """{"type":"message","channel":"chan","ts_ms":1796931901000,"user_id":"u6"}"""
    )).collect()
    check("one text is left", result.map(_.norm).toSeq, Seq("hello there"))
    check("window of the message", result.map(_.key).toSeq, Seq(key))
    check("original texts are kept", result.flatMap(_.posts).map(post => (post.user_id, post.text)).toSet,
      Set(("u1", "Hello  There"), ("u2", "hello there")))

    val isNew = readTexts(spark, Seq(
      """{"type":"message","channel":"chan","ts_ms":1796931901000,"user_id":"badge","text":"abc","badges":"vip/1","is_first_msg":false}""",
      """{"type":"message","channel":"chan","ts_ms":1796931901000,"user_id":"first","text":"abc","badges":"vip/1","is_first_msg":true}""",
      """{"type":"message","channel":"chan","ts_ms":1796931901000,"user_id":"none","text":"abc","badges":"","is_first_msg":false}""",
      """{"type":"message","channel":"chan","ts_ms":1796931901000,"user_id":"null","text":"abc"}"""
    )).collect().flatMap(_.posts).map(post => post.user_id -> post.is_new).toMap
    check("new accounts", isNew, Map("badge" -> false, "first" -> true, "none" -> true, "null" -> true))
  }

  private def checkPairs(spark: SparkSession): Unit = {
    import spark.implicits._
    def row(norm: String, channel: String = "chan", windowStart: Timestamp = start) =
      TextPosts(channel, windowStart, new Timestamp(windowStart.getTime + 300000), norm, Nil)

    val variant = spam + " omegalul"
    val rows = Seq(
      row(spam), row(variant), row("something completely different"),
      row("abcdefghi"), row("abcdefghijkl"),                    // 7 of 10 3-grams: exactly 0.7
      row("0123456789"), row("01234567890123"),                 // 8 of 10: the second repeats 3-grams
      row("mnopqrst"), row("mnopqrstuvw"),                      // 6 of 9: below 0.7
      row(variant, channel = "other"), row(variant, windowStart = end)
    )
    // With this many hash tables, LSH finds every pair
    val found = similarPairs(rows.toDS().cache(), 20, 0.7).collect()
    val expected = Set(Set(spam, variant), Set("abcdefghi", "abcdefghijkl"), Set("0123456789", "01234567890123"))
    check("similar pairs of the same channel and window", found.map(p => Set(p.a, p.b)).toSet, expected)
    check("every pair once", found.length, expected.size)
    check("pairs are in the right window", found.map(_.key).toSet, Set(key))
    found.foreach(p => near(s"similarity of '${p.a}'", p.jaccard, jaccard(grams(p.a), grams(p.b))))
  }

  private def checkWholePipeline(spark: SparkSession): Unit = {
    import spark.implicits._
    val bots = (1 to 60).map { n =>
      val text = n % 3 match {
        case 0 => spam
        case 1 => spam.toUpperCase
        case _ => spam + "!!!"
      }
      event(f"bot$n%02d", text).replace("subscriber/1", "")
    }
    val viewers = (1 to 8).map(n => event(s"viewer$n", "LUL"))

    def run(events: Seq[String]): Set[SpamCluster] = {
      val found = readTexts(spark, events).cache()
      val pairs = similarPairs(found, settings.numHashTables, settings.threshold)
      val rows = toDocuments(findClusters(found, pairs, settings))
      check("field names of the contract", rows.columns.toSeq, Seq("channel", "window_start", "window_end",
        "cluster_id", "accounts", "messages", "sample_text", "user_ids", "new_account_share", "avg_jaccard", "kind"))
      rows.as[SpamCluster].collect().toSet
    }

    val clusters = run(bots ++ viewers)
    check("one bot and one crowd cluster", clusters.map(c => (c.kind, c.accounts, c.messages)),
      Set(("suspicious", 60, 60), ("crowd_reaction", 8, 8)))
    check("at most 50 user ids", clusters.map(_.user_ids.size), Set(50, 8))
    check("a second run gives the same documents", run((bots ++ viewers).reverse), clusters)
  }
}
