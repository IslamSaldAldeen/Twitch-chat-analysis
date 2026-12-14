package com.twitchchatpulse.batch

import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types.StructType

/** MongoDB code shared by the batch jobs: data mode, Spark session, reading and writing. */
object MongoHelper {

  /** Data mode from the first program argument: "real" (default) or "fake". */
  def dataMode(args: Array[String]): String = {
    val mode = args.headOption.getOrElse("real")
    require(Set("real", "fake").contains(mode), s"Unknown data mode '$mode', use real or fake")
    mode
  }

  /** Spark session connected to the database from MONGODB_URI and MONGODB_DATABASE. */
  def createSession(appName: String): SparkSession = {
    val spark = SparkSession.builder()
      .appName(appName)
      .master("local[*]")
      .config("spark.mongodb.connection.uri",
        sys.env.getOrElse("MONGODB_URI", "mongodb://localhost:27017"))
      .config("spark.mongodb.database",
        sys.env.getOrElse("MONGODB_DATABASE", "twitch_chat_pulse"))
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    spark
  }

  /** Keeps the documents of one data mode: fake documents have source "fake",
    * real documents have no source or any other source.
    */
  def sourceFilter(mode: String): Column =
    if (mode == "fake") col("source") === "fake"
    else col("source").isNull || col("source") =!= "fake"

  /** Reads a collection with a fixed schema: a field missing in a document becomes null. */
  def read(spark: SparkSession, collection: String, schema: StructType): DataFrame =
    spark.read
      .format("mongodb")
      .option("spark.mongodb.collection", collection)
      .schema(schema)
      .load()

  /** Writes rows by key (see docs/mongodb_writes.md).
    *
    * @param operationType "replace" (whole document) or "update" (only the row's columns)
    * @param idFieldList   the key fields, separated by commas
    * @param upsert        whether to insert a row that matches no document
    */
  def write(df: DataFrame, collection: String, operationType: String, idFieldList: String,
            upsert: Boolean = true): Unit =
    df.write
      .format("mongodb")
      .mode("append")
      .option("spark.mongodb.collection", collection)
      .option("operationType", operationType)
      .option("idFieldList", idFieldList)
      .option("upsertDocument", upsert.toString)
      .save()
}
