scalaVersion := "2.13.18"

lazy val root = (project in file("."))
  .settings(
    name := "TwitchChatPulse",
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-sql" % "4.2.0",
      "org.apache.spark" %% "spark-mllib" % "4.2.0",
      "org.apache.spark" %% "spark-sql-kafka-0-10" % "4.2.0",
      "org.mongodb.spark" % "mongo-spark-connector_2.13" % "11.1.0",
      ("com.johnsnowlabs.nlp" %% "spark-nlp" % "7.0.1").exclude("io.cequence", "pinecone-scala-client_2.13")
    ),
    // Run in a separate JVM so the Java options below are applied
    fork := true,
    // Same module flags that spark-submit adds on Java 17+ (from Spark's JavaModuleOptions)
    javaOptions ++= Seq(
      "-XX:+IgnoreUnrecognizedVMOptions",
      "--add-opens=java.base/java.lang=ALL-UNNAMED",
      "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
      "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
      "--add-opens=java.base/java.io=ALL-UNNAMED",
      "--add-opens=java.base/java.net=ALL-UNNAMED",
      "--add-opens=java.base/java.nio=ALL-UNNAMED",
      "--add-opens=java.base/java.util=ALL-UNNAMED",
      "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
      "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED",
      "--add-opens=java.base/jdk.internal.ref=ALL-UNNAMED",
      "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
      "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
      "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
      "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED",
      "--add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED",
      "-Dio.netty.tryReflectionSetAccessible=true"
    )
  )
