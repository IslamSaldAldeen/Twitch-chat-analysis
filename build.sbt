scalaVersion := "2.13.18"

lazy val root = (project in file("."))
  .settings(
    name := "TwitchChatPulse",
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-core" % "4.2.0",
      "org.apache.spark" %% "spark-sql" % "4.2.0",
      "org.apache.spark" %% "spark-sql-kafka-0-10" % "4.2.0",
      "org.mongodb.spark" % "mongo-spark-connector_2.13" % "11.1.0",
      "org.apache.spark" %% "spark-mllib" % "4.2.0",
      ("com.johnsnowlabs.nlp" %% "spark-nlp" % "7.0.1").exclude("io.cequence", "pinecone-scala-client_2.13")
    )
  )