package com.twitchchatpulse.batch

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

/** Batch job: computes the normal chat activity ("baselines") from past bot_risk windows.
  *
  * A baseline is the usual range of chatters per 1000 viewers (25th percentile, median and
  * 75th percentile) for one category and one channel size. Both matter: small channels
  * normally have a more active chat than big ones, and it also differs between categories.
  *
  * The bot-risk job looks up the baseline for a channel's category and size. A window with
  * far fewer chatters per 1000 viewers than the low end of the range is suspicious, because
  * viewer bots raise the viewer count without chatting. A category and size with no baseline
  * uses the fallback document (category and size_bucket both `__all__`).
  *
  * Program argument (optional):
  *   - `real` (default): use only documents without a source field
  *   - `fake`: use only documents with source = "fake", and mark the results the same way
  */
object BaselinesJob {

  /** Smaller groups are dropped, so they use the fallback document instead. */
  val MinWindows = 30

  /** Category and size_bucket of the fallback document. */
  val AllKey = "__all__"

  // Only the fields this job needs. With a fixed schema the source column always exists,
  // even when no document has that field (then it is null).
  private val botRiskSchema = StructType(Seq(
    StructField("channel", StringType),
    StructField("category", StringType),
    StructField("viewers", IntegerType),
    StructField("chatters_per_1k", DoubleType),
    StructField("source", StringType)
  ))

  private val baselineKeySchema = StructType(Seq(
    StructField("category", StringType),
    StructField("size_bucket", StringType),
    StructField("source", StringType)
  ))

  def main(args: Array[String]): Unit = {

    // ===== 1. Settings =====

    val mode = args.headOption.getOrElse("real")
    require(Set("real", "fake").contains(mode), s"Unknown data mode '$mode', use real or fake")

    val mongoUri = sys.env.getOrElse("MONGODB_URI", "mongodb://localhost:27017")
    val mongoDatabase = sys.env.getOrElse("MONGODB_DATABASE", "twitch_chat_pulse")

    val spark = SparkSession.builder()
      .appName("TwitchChatPulse Baselines")
      .master("local[*]")
      .config("spark.mongodb.connection.uri", mongoUri)
      .config("spark.mongodb.database", mongoDatabase)
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    def readCollection(name: String, schema: StructType): DataFrame =
      spark.read
        .format("mongodb")
        .option("spark.mongodb.collection", name)
        .schema(schema)
        .load()

    // ===== 2. Read and clean bot_risk =====

    val sourceFilter = if (mode == "fake") col("source") === "fake" else col("source").isNull

    val windows = readCollection("bot_risk", botRiskSchema)
      .filter(sourceFilter)
      .filter(col("category").isNotNull && col("viewers") > 0 && col("chatters_per_1k").isNotNull)
      .withColumn("size_bucket",
        when(col("viewers") < 1000, "<1k")
          .when(col("viewers") < 10000, "1k-10k")
          .when(col("viewers") < 50000, "10k-50k")
          .otherwise("50k+"))

    windows.createOrReplaceTempView("bot_risk_windows")

    // ===== 3. Baselines per category and channel size (Spark SQL) =====

    val groupBaselines = spark.sql(
      s"""SELECT category,
         |       size_bucket,
         |       percentile_approx(chatters_per_1k, 0.25) AS chatters_per_1k_low,
         |       percentile_approx(chatters_per_1k, 0.5)  AS chatters_per_1k_median,
         |       percentile_approx(chatters_per_1k, 0.75) AS chatters_per_1k_high,
         |       COUNT(*)                                 AS n_windows,
         |       CAST(COUNT(DISTINCT channel) AS INT)     AS n_channels,
         |       current_timestamp()                      AS computed_at
         |FROM bot_risk_windows
         |GROUP BY category, size_bucket
         |HAVING COUNT(*) >= $MinWindows
         |""".stripMargin)

    groupBaselines.explain()

    // ===== 4. Fallback over all rows (DataFrame API) =====

    val fallback = windows
      .agg(
        percentile_approx(col("chatters_per_1k"), lit(0.25), lit(10000)).as("chatters_per_1k_low"),
        percentile_approx(col("chatters_per_1k"), lit(0.5), lit(10000)).as("chatters_per_1k_median"),
        percentile_approx(col("chatters_per_1k"), lit(0.75), lit(10000)).as("chatters_per_1k_high"),
        count(lit(1)).as("n_windows"),
        countDistinct(col("channel")).cast(IntegerType).as("n_channels"),
        current_timestamp().as("computed_at"))
      .filter(col("n_windows") > 0) // an aggregate over no rows still returns one row
      .withColumn("category", lit(AllKey))
      .withColumn("size_bucket", lit(AllKey))

    // ===== 5. Write to MongoDB =====

    val computed = groupBaselines.unionByName(fallback)

    // Fake and real baselines share the same key, so a fake result must never replace a real one.
    val results =
      if (mode == "fake") {
        val realKeys = readCollection("baselines", baselineKeySchema)
          .filter(col("source").isNull)
          .select("category", "size_bucket")
        computed
          .join(realKeys, Seq("category", "size_bucket"), "left_anti")
          .withColumn("source", lit("fake"))
      } else computed

    // Cached, so the table printed below is exactly what was written.
    results.cache()

    results.write
      .format("mongodb")
      .mode("append")
      .option("spark.mongodb.collection", "baselines")
      .option("operationType", "replace")
      .option("idFieldList", "category,size_bucket")
      .option("upsertDocument", "true")
      .save()

    // ===== 6. Results =====

    println(s"Baselines written (data mode: $mode): ${results.count()}")
    results.orderBy("category", "size_bucket").show(100, truncate = false)

    spark.stop()
  }
}
