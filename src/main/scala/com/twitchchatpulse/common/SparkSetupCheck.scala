package com.twitchchatpulse.common

import org.apache.spark.sql.SparkSession

object SparkSetupCheck {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("TwitchChatPulse Setup Check")
      .master("local[*]")
      .getOrCreate()

    import spark.implicits._

    println("================================")
    println("Spark is running successfully!")
    println(s"Spark Version: ${spark.version}")
    println("================================")

    val data = Seq(
      ("Alice", 10),
      ("Bob", 20),
      ("Charlie", 30)
    )

    val df = data.toDF("username", "messages")

    df.show()

    spark.stop()
  }
}