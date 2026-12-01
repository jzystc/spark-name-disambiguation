import org.apache.spark.ml.classification.LogisticRegressionModel
import org.apache.spark.ml.feature.Word2VecModel
import org.apache.spark.sql.DataFrame
import org.slf4j.LoggerFactory
import network.AuthorNetwork
import util.{Config, DataPreparation, JobConfig, Names, SparkSessions, TrainingUtil}

/**
 * Cluster entry point. The Spark master comes from spark-submit.
 * Paths, the partition count, and the decision threshold come from arguments.
 */
object NameDisambiguation {
  private val log = LoggerFactory.getLogger(getClass)

  def isAbbrName(name: String): Boolean = Names.isAbbrName(name)

  def main(args: Array[String]): Unit = {
    val config = try {
      Config.parse(args)
    } catch {
      case error: IllegalArgumentException =>
        System.err.println(error.getMessage)
        System.exit(1)
        return
    }
    val session = SparkSessions.open(config.numPartitions, config.checkpointDir)
    try {
      run(session, config)
    } finally {
      session.stop()
    }
  }

  def run(session: org.apache.spark.sql.SparkSession, config: JobConfig): Unit = {
    log.info(s"mode=${config.mode} partitions=${config.numPartitions} threshold=${config.threshold} maxClique=${config.maxCliqueSize}")
    val word2Vec = Word2VecModel.load(config.w2vModelPath)
    val vectorSize = word2Vec.getVectorSize
    val publications = DataPreparation.loadPublications(session, config.pubsPath, config.numPartitions).persist()
    val venues = DataPreparation.venueVectors(
      session, config.venuesPath, word2Vec, config.numPartitions, vectorSize).persist()
    try {
      if (config.mode == "train" || config.mode == "all") {
        train(session, config, publications, venues, word2Vec, vectorSize)
      }
      if (config.mode == "disambiguate" || config.mode == "all") {
        disambiguate(session, config, publications, venues, word2Vec, vectorSize)
      }
    } finally {
      publications.unpersist()
      venues.unpersist()
    }
  }

  private def train(
      session: org.apache.spark.sql.SparkSession,
      config: JobConfig,
      publications: DataFrame,
      venues: DataFrame,
      word2Vec: Word2VecModel,
      vectorSize: Int): Unit = {
    val assignments = DataPreparation.loadAssignments(session, config.trainPath, config.numPartitions)
    val vertices = DataPreparation.buildVertices(
      session, publications, assignments, venues, word2Vec, config.numPartitions, vectorSize)
    val features = DataPreparation.pairFeatures(
      session,
      vertices,
      config.numPartitions,
      config.maxCliqueSize,
      config.lshDistance,
      config.lshHashTables,
      config.lshBucketLength,
      vectorSize).persist()
    try {
      val training = if (config.balance) TrainingUtil.balance(session, features) else features
      val model = TrainingUtil.trainLR(session, training)
      model.write.overwrite().save(config.modelPath)
      log.info(s"saved logistic regression model to ${config.modelPath}")
    } finally {
      features.unpersist()
      vertices.unpersist()
    }
  }

  private def disambiguate(
      session: org.apache.spark.sql.SparkSession,
      config: JobConfig,
      publications: DataFrame,
      venues: DataFrame,
      word2Vec: Word2VecModel,
      vectorSize: Int): Unit = {
    val model = LogisticRegressionModel.load(config.modelPath)
    val assignments = DataPreparation.loadAssignments(session, config.testPath, config.numPartitions)
    val vertices = DataPreparation.buildVertices(
      session, publications, assignments, venues, word2Vec, config.numPartitions, vectorSize)
    val features = DataPreparation.pairFeatures(
      session,
      vertices,
      config.numPartitions,
      config.maxCliqueSize,
      config.lshDistance,
      config.lshHashTables,
      config.lshBucketLength,
      vectorSize).persist()
    try {
      val scored = AuthorNetwork.disambiguate(features, model, config.threshold)
      val clusters = AuthorNetwork.writeDisambiguation(session, vertices, scored, config.outputPath)
      log.info(s"wrote clusters to ${config.outputPath}")
      clusters.unpersist()
    } finally {
      features.unpersist()
      vertices.unpersist()
    }
  }
}
