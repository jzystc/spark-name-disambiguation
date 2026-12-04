package util

import org.apache.spark.sql.SparkSession

/** Job settings. Paths and the single partition count come from the command line. */
case class JobConfig(
    mode: String,
    pubsPath: String,
    trainPath: String,
    testPath: String,
    venuesPath: String,
    w2vModelPath: String,
    modelPath: String,
    outputPath: String,
    numPartitions: Int,
    threshold: Double,
    maxCliqueSize: Int,
    lshDistance: Double,
    lshHashTables: Int,
    lshBucketLength: Double,
    checkpointDir: String,
    balance: Boolean)

object Config {
  val Usage: String =
    """Usage: NameDisambiguation
      |  --mode train|disambiguate|all
      |  --pubs PATH              publications JSON (JSON Lines, a JSON array, or an object keyed by paper id)
      |  --venues PATH            venue JSON with fields venue and text
      |  --w2v PATH               Word2Vec model directory
      |  --model PATH             logistic regression model directory (written by train, read by disambiguate)
      |  --output PATH            parquet output (vertices, edges, clusters)
      |  --checkpoint PATH        Spark checkpoint directory
      |  --train PATH             required for train and all
      |  --test PATH              required for disambiguate and all
      |  --partitions N           default 200, used for shuffles, vertices, and pair generation
      |  --threshold X            positive-edge probability threshold, default 0.5
      |  --max-clique N           names with at most N papers get every pair; larger names use LSH, default 400
      |  --lsh-distance X         Euclidean neighborhood for LSH, default 2.0
      |  --lsh-tables N           default 4
      |  --lsh-bucket X           LSH bucket width, default 1.0
      |  --balance true|false     undersample the majority class before training, default true
      |
      |Do not pass --master here. spark-submit sets the master.
      |""".stripMargin

  def parse(args: Array[String]): JobConfig = {
    if (args.isEmpty || args.contains("--help") || args.contains("-h")) {
      throw new IllegalArgumentException(Usage)
    }
    val values = collection.mutable.LinkedHashMap.empty[String, String]
    var i = 0
    while (i < args.length) {
      val key = args(i)
      if (!key.startsWith("--") || i + 1 >= args.length) {
        throw new IllegalArgumentException(s"Expected --option value near '$key'\n$Usage")
      }
      values.put(key.drop(2), args(i + 1))
      i += 2
    }
    def required(name: String): String =
      values.getOrElse(name, throw new IllegalArgumentException(s"Missing --$name\n$Usage"))
    def optional(name: String, default: String): String = values.getOrElse(name, default)

    val mode = required("mode")
    if (!Set("train", "disambiguate", "all").contains(mode)) {
      throw new IllegalArgumentException(s"--mode must be train, disambiguate, or all\n$Usage")
    }
    val partitions = optional("partitions", "200").toInt
    if (partitions <= 0) throw new IllegalArgumentException("--partitions must be positive")
    val maxClique = optional("max-clique", "400").toInt
    if (maxClique < 2) throw new IllegalArgumentException("--max-clique must be at least 2")

    if ((mode == "train" || mode == "all") && !values.contains("train")) {
      throw new IllegalArgumentException(s"--train is required for mode $mode\n$Usage")
    }
    if ((mode == "disambiguate" || mode == "all") && !values.contains("test")) {
      throw new IllegalArgumentException(s"--test is required for mode $mode\n$Usage")
    }

    JobConfig(
      mode = mode,
      pubsPath = required("pubs"),
      trainPath = values.getOrElse("train", ""),
      testPath = values.getOrElse("test", ""),
      venuesPath = required("venues"),
      w2vModelPath = required("w2v"),
      modelPath = required("model"),
      outputPath = required("output"),
      numPartitions = partitions,
      threshold = optional("threshold", "0.5").toDouble,
      maxCliqueSize = maxClique,
      lshDistance = optional("lsh-distance", "2.0").toDouble,
      lshHashTables = optional("lsh-tables", "4").toInt,
      lshBucketLength = optional("lsh-bucket", "1.0").toDouble,
      checkpointDir = required("checkpoint"),
      balance = optional("balance", "true").toBoolean)
  }
}

object SparkSessions {
  def open(partitions: Int, checkpointDir: String): SparkSession = {
    val session = SparkSession.builder()
      .appName("Author Disambiguation")
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .config("spark.kryo.registrationRequired", "false")
      .config("spark.sql.shuffle.partitions", partitions.toString)
      .config("spark.default.parallelism", partitions.toString)
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.graphx.pregel.checkpointInterval", "2")
      .getOrCreate()
    if (session.sparkContext.getCheckpointDir.isEmpty) {
      session.sparkContext.setCheckpointDir(checkpointDir)
    }
    session
  }
}
