package com.twitchchatpulse.toxicity

import com.johnsnowlabs.nlp.{DocumentAssembler, SparkNLP}
import com.johnsnowlabs.nlp.annotators.Tokenizer
import com.johnsnowlabs.nlp.annotators.classifier.dl.RoBertaForSequenceClassification
import org.apache.spark.ml.{Pipeline, PipelineModel}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{coalesce, col, expr, lit, lower, ltrim, trim}

/**
 * Shared toxicity logic, used by the streaming job and the batch label export,
 * so both filter and score messages in exactly the same way.
 */
object ToxicityPipeline {

  // Toxicity model name, used to load the model
  val toxicityModelName = "roberta_toxicity_classifier_s_nlp"

  // Model name plus Spark NLP version,
  // e.g. "roberta_toxicity_classifier_s_nlp (spark-nlp 7.0.1)"
  val modelLabel = s"$toxicityModelName (spark-nlp ${SparkNLP.currentVersion})"

  // The model has two labels: "toxic" and "neutral"
  val toxicLabel = "toxic"

  // Known service bots (lowercase). Their messages are not real chat, so they are dropped.
  val serviceBots: Seq[String] = Seq(
    "streamelements", "nightbot", "moobot", "fossabot",
    "streamlabs", "wizebot", "soundalerts", "sery_bot"
  )

  /**
   * Keeps real user chat messages: type "message", non-empty text,
   * not from a service bot and not a !command.
   */
  def filterChatMessages(events: DataFrame): DataFrame =
    events
      .filter(col("type") === "message")
      .filter(trim(col("text")) =!= "")
      // coalesce turns a null username into "" so the bot check is false instead of null (null would drop the row)
      .filter(!coalesce(lower(col("username")), lit("")).isin(serviceBots: _*))
      .filter(!ltrim(col("text")).startsWith("!"))

  /**
   * Builds the fitted model pipeline (DocumentAssembler, Tokenizer, RoBERTa classifier).
   * It reads the "text" column and writes the "prediction" column.
   */
  def buildPipelineModel(spark: SparkSession): PipelineModel = {
    import spark.implicits._

    val documentAssembler = new DocumentAssembler()
      .setInputCol("text")
      .setOutputCol("document")

    val tokenizer = new Tokenizer()
      .setInputCols("document")
      .setOutputCol("token")

    // pretrained() downloads to ~/cache_pretrained on the first run, later runs only load from disk
    val classifier = RoBertaForSequenceClassification.pretrained(toxicityModelName, "en")
      .setInputCols("document", "token")
      .setOutputCol("prediction")
      // Larger batches gave the same message different scores depending on its neighbours
      .setBatchSize(1)

    // The Tokenizer must be fitted, so we fit once on an empty DataFrame with a "text" column
    new Pipeline()
      .setStages(Array(documentAssembler, tokenizer, classifier))
      .fit(Seq.empty[String].toDF("text"))
  }

  /**
   * Scores each message with the model and adds the boolean column "is_toxic".
   * Each message is one document, so prediction.result[0] is its label.
   */
  def addIsToxic(pipelineModel: PipelineModel, messages: DataFrame): DataFrame =
    pipelineModel.transform(messages)
      .withColumn("is_toxic", expr("prediction.result[0]") === toxicLabel)
}
