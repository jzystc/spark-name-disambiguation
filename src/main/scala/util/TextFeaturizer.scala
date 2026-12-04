package util

import org.apache.spark.ml.feature.{RegexTokenizer, StopWordsRemover, Word2Vec, Word2VecModel}
import org.apache.spark.ml.param.ParamMap
import org.apache.spark.sql.DataFrame

/**
 * One tokenizer for Word2Vec fitting and for encoding org, title, abstract, and venue.
 * Pattern, lowercase, and the stop-word default are shared. Each transform copies the
 * model so sequential column renames cannot change a plan that has not run yet.
 */
object TextFeaturizer {
  val TokenPattern = "\\W"
  val ToLowercase = true
  val RemoveStopWordsDefault = false

  def tokenize(data: DataFrame, inputCol: String, wordsCol: String, removeStopWords: Boolean): DataFrame = {
    val tokenCol = if (removeStopWords) "tokenized_words" else wordsCol
    val tokenizer = new RegexTokenizer()
      .setInputCol(inputCol)
      .setOutputCol(tokenCol)
      .setPattern(TokenPattern)
      .setToLowercase(ToLowercase)
    val tokenized = tokenizer.transform(data.na.fill("", Array(inputCol))).drop(inputCol)
    if (removeStopWords) {
      val remover = new StopWordsRemover().setInputCol(tokenCol).setOutputCol(wordsCol)
      remover.transform(tokenized).drop(tokenCol)
    } else {
      tokenized
    }
  }

  def transSentence2Vec(
      data: DataFrame,
      inputCol: String,
      outputCol: String,
      model: Word2VecModel,
      removeStopWords: Boolean = RemoveStopWordsDefault): DataFrame = {
    val tokenized = tokenize(data, inputCol, "words", removeStopWords)
    val bound = model.copy(ParamMap.empty)
    bound.setInputCol("words")
    bound.setOutputCol(outputCol)
    bound.transform(tokenized).drop("words")
  }

  def newWord2Vec(vectorSize: Int, minCount: Int, windowSize: Int): Word2Vec = {
    new Word2Vec()
      .setInputCol("words")
      .setOutputCol("features")
      .setVectorSize(vectorSize)
      .setMinCount(minCount)
      .setWindowSize(windowSize)
  }
}
