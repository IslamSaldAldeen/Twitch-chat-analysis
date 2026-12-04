package com.twitchchatpulse.toxicity

import com.johnsnowlabs.nlp.DocumentAssembler
import com.johnsnowlabs.nlp.annotators.Tokenizer
import com.johnsnowlabs.nlp.annotators.classifier.dl.{DistilBertForSequenceClassification, RoBertaForSequenceClassification}
import org.apache.spark.ml.{Pipeline, PipelineStage}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.{col, expr}

object ToxicityModelCheck {

  private val defaultSamplePath = "data/sample/chat_sample.jsonl"
  private val realMessageCount = 46
  private val speedTestSize = 1000

  // Hand-written messages: clean chat, gaming banter and clear abuse
  private val handWrittenMessages = Seq(
    "gg well played everyone",
    "what is the name of this song?",
    "this boss fight is insane PogChamp",
    "WAINK IT YOU FUCKING NUT",
    "gg ez noob uninstall",
    "LMAO you absolute donkey how did you miss that",
    "shut up you worthless piece of shit",
    "nobody likes you, you pathetic idiot, just leave"
  )

  case class ModelResult(name: String, loadSeconds: Double, messagesPerSecond: Double, predictions: Seq[(String, Double)])

  def main(args: Array[String]): Unit = {

    val samplePath = args.headOption.getOrElse(defaultSamplePath)

    val spark = SparkSession.builder()
      .appName("TwitchChatPulse Toxicity Model Check")
      .master("local[*]")
      // Spark NLP recommends Kryo with a large buffer for its model weights
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .config("spark.kryoserializer.buffer.max", "2000M")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    import spark.implicits._

    println("================================")
    println(s"Spark Version: ${spark.version}")
    println(s"Java Version:  ${System.getProperty("java.version")}")
    println(s"Sample file:   $samplePath")
    println("================================")

    val realMessages = spark.read.json(samplePath).select("text").as[String].collect().toSeq

    val testMessages = realMessages.take(realMessageCount) ++ handWrittenMessages
    val testDf = testMessages.zipWithIndex.toDF("text", "id")

    // Repeat all messages until there are speedTestSize rows
    val allMessages = realMessages ++ handWrittenMessages
    val speedDf = Iterator.continually(allMessages).flatten.take(speedTestSize).toSeq.toDF("text")

    val documentAssembler = new DocumentAssembler()
      .setInputCol("text")
      .setOutputCol("document")

    val tokenizer = new Tokenizer()
      .setInputCols("document")
      .setOutputCol("token")

    def timed[T](block: => T): (T, Double) = {
      val start = System.nanoTime()
      val result = block
      (result, (System.nanoTime() - start) / 1e9)
    }

    def checkModel(name: String, loadClassifier: () => PipelineStage): ModelResult = {
      println(s"\n=== Model: $name ===")

      // pretrained() downloads to ~/cache_pretrained on the first run, later runs only load from disk
      val (classifier, loadSeconds) = timed(loadClassifier())
      println(f"Download + load time: $loadSeconds%.1f s")

      val pipeline = new Pipeline()
        .setStages(Array(documentAssembler, tokenizer, classifier))
        .fit(testDf)

      // The metadata map holds one score per label, so we look up the score of the predicted label
      val predictions = pipeline.transform(testDf)
        .select(
          col("id"),
          col("text"),
          expr("prediction.result[0]").as("label"),
          expr("prediction.metadata[0][prediction.result[0]]").cast("double").as("score")
        )
        .orderBy("id")

      predictions.show(100, truncate = false)
      val rows = predictions.select("label", "score").as[(String, Double)].collect().toSeq

      // The "noop" sink runs the full pipeline without writing anything
      val speedResult = pipeline.transform(speedDf)
      speedResult.write.format("noop").mode("overwrite").save() // warm-up run
      val (_, speedSeconds) = timed(speedResult.write.format("noop").mode("overwrite").save())
      val messagesPerSecond = speedTestSize / speedSeconds
      println(f"Speed: $speedTestSize messages in $speedSeconds%.1f s = $messagesPerSecond%.0f messages/s")

      ModelResult(name, loadSeconds, messagesPerSecond, rows)
    }

    val results = Seq(
      checkModel("A roberta_toxicity_classifier_s_nlp", () =>
        RoBertaForSequenceClassification.pretrained("roberta_toxicity_classifier_s_nlp", "en")
          .setInputCols("document", "token")
          .setOutputCol("prediction")
          // Larger batches gave the same message different scores depending on its neighbours
          .setBatchSize(1)
      ),
      checkModel("B distilbert_sequence_classifier_toxic_comment_model", () =>
        DistilBertForSequenceClassification.pretrained("distilbert_sequence_classifier_toxic_comment_model", "en")
          .setInputCols("document", "token")
          .setOutputCol("prediction")
          // The source model is uncased, so the text must be lowercased before tokenizing
          .setCaseSensitive(false)
      )
    )

    val Seq(a, b) = results

    println("\n=== Side-by-side comparison ===")
    println(f"${"message"}%-50s | ${"A label"}%-9s ${"score"}%5s | ${"B label"}%-9s ${"score"}%5s")
    println("-" * 88)
    testMessages.indices.foreach { i =>
      val (labelA, scoreA) = a.predictions(i)
      val (labelB, scoreB) = b.predictions(i)
      println(f"${testMessages(i).take(50)}%-50s | $labelA%-9s $scoreA%5.2f | $labelB%-9s $scoreB%5.2f")
    }

    println("\n=== Summary ===")
    results.foreach { r =>
      println(f"${r.name}%-55s load: ${r.loadSeconds}%6.1f s   speed: ${r.messagesPerSecond}%6.0f messages/s")
    }

    spark.stop()
  }
}
