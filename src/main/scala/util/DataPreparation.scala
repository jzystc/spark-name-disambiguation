package util

import org.apache.spark.graphx.Edge
import org.apache.spark.ml.feature.{BucketedRandomProjectionLSH, Word2VecModel}
import org.apache.spark.ml.linalg.{SQLDataTypes, Vector, Vectors}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.types._
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.{functions => F}
import org.slf4j.LoggerFactory

import scala.collection.mutable.ArrayBuffer

/**
 * Builds vertex and candidate-pair tables for every name in one Spark job.
 * Small name blocks become a distributed self-join. Larger blocks use LSH on
 * the org and text vectors so each paper is compared with a bounded neighborhood.
 */
object DataPreparation {
  private val log = LoggerFactory.getLogger(getClass)
  private val authorSchema = ArrayType(StructType(Seq(
    StructField("name", StringType, nullable = true),
    StructField("org", StringType, nullable = true))))

  private val featureSchema = StructType(Seq(
    StructField("srcVid", LongType, nullable = false),
    StructField("dstVid", LongType, nullable = false),
    StructField("name", StringType, nullable = true),
    StructField("label", DoubleType, nullable = false),
    StructField("features", SQLDataTypes.VectorType, nullable = true)))

  def generateEdges(ss: SparkSession, numVertices: Int, numPartitions: Int): RDD[Edge[GraphTypes.EdgeAttr]] = {
    val empty: GraphTypes.EdgeAttr = (0.0, 0.0, 0.0, 0.0, 0.0, 0.0)
    val slices = math.max(1, math.min(math.max(numPartitions, 1), math.max(numVertices, 1)))
    ss.sparkContext.range(1L, numVertices.toLong + 1L, 1L, slices).flatMap { src =>
      Pairing.pairsFrom(src, numVertices).map { case (srcId, dstId) =>
        Edge(srcId, dstId, empty)
      }
    }
  }

  def loadPublications(ss: SparkSession, path: String, numPartitions: Int): DataFrame =
    normalizePublications(JsonSource.publications(ss, path, numPartitions))
      .repartition(numPartitions, F.col("paperId"))

  def loadAssignments(ss: SparkSession, path: String, numPartitions: Int): DataFrame =
    normalizeAssignments(JsonSource.assignments(ss, path, numPartitions))
      .repartition(numPartitions, F.col("name"))

  def venueVectors(
      ss: SparkSession,
      path: String,
      model: Word2VecModel,
      numPartitions: Int,
      vectorSize: Int): DataFrame = {
    val lines = JsonSource.sparkJson(ss, path)
    val venue = coalesceExisting(lines, Seq("venue"), StringType)
    val text = coalesceExisting(lines, Seq("text", "venue"), StringType)
    val base = lines.select(F.trim(venue).as("venue"), text.as("text"))
      .filter(F.col("venue").isNotNull && F.length(F.col("venue")) > 0)
      .dropDuplicates("venue")
      .repartition(math.max(1, math.min(numPartitions, 64)))
    val encoded = TextFeaturizer.transSentence2Vec(base, "text", "venueVec", model)
    val zero = zeroUdf(vectorSize)
    encoded
      .withColumn("venueVec", F.when(F.col("venueVec").isNull, zero()).otherwise(F.col("venueVec")))
      .select("venue", "venueVec")
  }

  /**
   * One vertex per (name, paper) after the shared venue join.
   * Unknown venues keep the row and receive a zero vector. Vertex ids are
   * reassigned after that join, so later edges cannot point at a dropped id.
   */
  def buildVertices(
      ss: SparkSession,
      publications: DataFrame,
      assignments: DataFrame,
      venues: DataFrame,
      model: Word2VecModel,
      numPartitions: Int,
      vectorSize: Int): DataFrame = {
    val usable = F.udf { (title: String, year: Integer, venue: String, org: String) =>
      PaperFilter.usable(title, year, venue, org)
    }
    val joined = publications.join(assignments, Seq("paperId"), "inner")
    val extracted = joined.select(
      F.col("paperId"),
      F.col("authorId"),
      F.col("name"),
      F.trim(F.col("title")).as("title"),
      F.coalesce(F.col("abstract"), F.lit("")).as("abstract"),
      F.col("year").cast("int").as("year"),
      F.trim(F.col("venue")).as("venue"),
      F.element_at(
        F.filter(F.coalesce(F.col("authors"), emptyAuthors()), (author: org.apache.spark.sql.Column) =>
          author.getField("name") === F.col("name")),
        1).getField("org").as("org"),
      F.transform(
        F.coalesce(F.col("authors"), emptyAuthors()),
        (author: org.apache.spark.sql.Column) => author.getField("name")).as("coauthors"))
      .filter(usable(F.col("title"), F.col("year"), F.col("venue"), F.col("org")))
      .dropDuplicates("name", "paperId")
      .withColumn("text", F.concat_ws(" ", F.col("title"), F.col("abstract")))

    val withOrg = TextFeaturizer.transSentence2Vec(extracted, "org", "orgVec", model)
    val withText = TextFeaturizer.transSentence2Vec(withOrg, "text", "textVec", model)
    val venueTable = venues.select(F.trim(F.col("venue")).as("venue"), F.col("venueVec")).dropDuplicates("venue")
    val zero = zeroUdf(vectorSize)
    val withVenue = withText
      .join(venueTable, Seq("venue"), "left")
      .withColumn("venueVec", F.when(F.col("venueVec").isNull, zero()).otherwise(F.col("venueVec")))
      .withColumn("orgVec", F.when(F.col("orgVec").isNull, zero()).otherwise(F.col("orgVec")))
      .withColumn("textVec", F.when(F.col("textVec").isNull, zero()).otherwise(F.col("textVec")))
      .select("paperId", "authorId", "name", "orgVec", "coauthors", "year", "textVec", "venueVec")

    val prepared = withVenue.persist()
    val indexed = verticesFromRdd(ss, vertexDF2RDD(ss, prepared, numPartitions, vectorSize), numPartitions)
    val cached = indexed.persist()
    val count = cached.count()
    prepared.unpersist()
    log.info(s"vertices after venue join and renumber: $count")
    cached
  }

  /**
   * Repartitions with the job's partition count, replaces a null vector with zeros,
   * and renumbers vertex ids so they match the rows that survived the venue join.
   */
  def vertexDF2RDD(
      ss: SparkSession,
      vertexDF: DataFrame,
      numPartitions: Int,
      vectorSize: Int): RDD[(org.apache.spark.graphx.VertexId, GraphTypes.VertexAttr)] = {
    val repartitioned = vertexDF.repartition(numPartitions, F.col("name"))
    repartitioned.rdd.map { row =>
      val paperId = stringOf(row, "paperId")
      val authorId = stringOf(row, "authorId")
      val name = stringOf(row, "name")
      val orgVec = vectorOf(row, "orgVec", vectorSize)
      val coauthors = stringsOf(row, "coauthors")
      val year = intOf(row, "year")
      val textVec = vectorOf(row, "textVec", vectorSize)
      val venueVec = vectorOf(row, "venueVec", vectorSize)
      (paperId, authorId, name, orgVec, coauthors, year, textVec, venueVec)
    }.zipWithIndex.map { case (attr, index) =>
      (index + 1L, attr)
    }
  }

  def pairFeatures(
      ss: SparkSession,
      vertices: DataFrame,
      numPartitions: Int,
      maxCliqueSize: Int,
      lshDistance: Double,
      lshHashTables: Int,
      lshBucketLength: Double,
      vectorSize: Int): DataFrame = {
    val sizes = vertices.groupBy("name").agg(F.count(F.lit(1)).as("blockSize"))
    val sized = vertices.join(sizes, Seq("name"), "inner")
    val small = sized.filter(F.col("blockSize") <= maxCliqueSize).drop("blockSize")
    val large = sized.filter(F.col("blockSize") > maxCliqueSize).drop("blockSize")
    val smallPairs = projectSides(
      alias(small, "l_").join(
        alias(small, "r_"),
        F.col("l_name") === F.col("r_name") && F.col("l_vid") < F.col("r_vid")),
      "l_",
      "r_")
    val largeExists = large.limit(1).count() > 0
    val pairs = if (!largeExists) {
      smallPairs
    } else {
      val fromText = lshPairs(large, "textVec", lshDistance, lshHashTables, lshBucketLength)
      val fromOrg = lshPairs(large, "orgVec", lshDistance, lshHashTables, lshBucketLength)
      smallPairs.unionByName(fromText.unionByName(fromOrg))
    }
    val unique = pairs.dropDuplicates("srcVid", "dstVid").repartition(numPartitions)
    val rows = unique.rdd.map(row => featureRow(row, vectorSize))
    ss.createDataFrame(rows, featureSchema)
  }

  private def lshPairs(
      vertices: DataFrame,
      vectorCol: String,
      distance: Double,
      tables: Int,
      bucketLength: Double): DataFrame = {
    val nonzero = F.udf((vector: Vector) => vector != null && vector.numNonzeros > 0)
    val usable = vertices.filter(nonzero(F.col(vectorCol)))
    if (usable.limit(1).count() == 0) {
      emptyPairFrame(vertices.sparkSession)
    } else {
      val model = new BucketedRandomProjectionLSH()
        .setInputCol(vectorCol)
        .setOutputCol(vectorCol + "_hashes")
        .setNumHashTables(tables)
        .setBucketLength(bucketLength)
        .fit(usable)
      val joined: DataFrame = model.approxSimilarityJoin(usable, usable, distance, "dist")
        .filter(F.col("datasetA.name") === F.col("datasetB.name") && F.col("datasetA.vid") < F.col("datasetB.vid"))
        .toDF()
      projectNested(joined)
    }
  }

  private def emptyPairFrame(ss: SparkSession): DataFrame = {
    ss.createDataFrame(ss.sparkContext.emptyRDD[Row], pairSchema)
  }

  private val pairSchema = StructType(Seq(
    StructField("srcVid", LongType, nullable = false),
    StructField("dstVid", LongType, nullable = false),
    StructField("name", StringType, nullable = true),
    StructField("srcAuthor", StringType, nullable = true),
    StructField("dstAuthor", StringType, nullable = true),
    StructField("srcOrg", SQLDataTypes.VectorType, nullable = true),
    StructField("dstOrg", SQLDataTypes.VectorType, nullable = true),
    StructField("srcCoauthors", ArrayType(StringType), nullable = true),
    StructField("dstCoauthors", ArrayType(StringType), nullable = true),
    StructField("srcYear", IntegerType, nullable = true),
    StructField("dstYear", IntegerType, nullable = true),
    StructField("srcText", SQLDataTypes.VectorType, nullable = true),
    StructField("dstText", SQLDataTypes.VectorType, nullable = true),
    StructField("srcVenue", SQLDataTypes.VectorType, nullable = true),
    StructField("dstVenue", SQLDataTypes.VectorType, nullable = true)))

  private def projectNested(df: DataFrame): DataFrame =
    df.select(
      F.col("datasetA.vid").cast("long").as("srcVid"),
      F.col("datasetB.vid").cast("long").as("dstVid"),
      F.col("datasetA.name").as("name"),
      F.col("datasetA.authorId").as("srcAuthor"),
      F.col("datasetB.authorId").as("dstAuthor"),
      F.col("datasetA.orgVec").as("srcOrg"),
      F.col("datasetB.orgVec").as("dstOrg"),
      F.col("datasetA.coauthors").as("srcCoauthors"),
      F.col("datasetB.coauthors").as("dstCoauthors"),
      F.col("datasetA.year").cast("int").as("srcYear"),
      F.col("datasetB.year").cast("int").as("dstYear"),
      F.col("datasetA.textVec").as("srcText"),
      F.col("datasetB.textVec").as("dstText"),
      F.col("datasetA.venueVec").as("srcVenue"),
      F.col("datasetB.venueVec").as("dstVenue"))

  private def projectSides(df: DataFrame, left: String, right: String): DataFrame = {
    df.select(
        F.col(left + "vid").cast("long").as("srcVid"),
        F.col(right + "vid").cast("long").as("dstVid"),
        F.col(left + "name").as("name"),
        F.col(left + "authorId").as("srcAuthor"),
        F.col(right + "authorId").as("dstAuthor"),
        F.col(left + "orgVec").as("srcOrg"),
        F.col(right + "orgVec").as("dstOrg"),
        F.col(left + "coauthors").as("srcCoauthors"),
        F.col(right + "coauthors").as("dstCoauthors"),
        F.col(left + "year").cast("int").as("srcYear"),
        F.col(right + "year").cast("int").as("dstYear"),
        F.col(left + "textVec").as("srcText"),
        F.col(right + "textVec").as("dstText"),
        F.col(left + "venueVec").as("srcVenue"),
        F.col(right + "venueVec").as("dstVenue"))
  }

  private def alias(df: DataFrame, prefix: String): DataFrame =
    df.select(df.columns.map(column => F.col(column).as(prefix + column)): _*)

  private def featureRow(row: Row, vectorSize: Int): Row = {
    val name = stringOf(row, "name")
    val srcAuthor = stringOf(row, "srcAuthor")
    val dstAuthor = stringOf(row, "dstAuthor")
    val label = if (srcAuthor.nonEmpty && srcAuthor == dstAuthor) 1.0 else 0.0
    val features = SimilarityUtil.featureVector(
      SimilarityUtil.cosine(vectorOf(row, "srcOrg", vectorSize), vectorOf(row, "dstOrg", vectorSize)),
      SimilarityMath.jaccard(stringsOf(row, "srcCoauthors"), stringsOf(row, "dstCoauthors"), name),
      SimilarityUtil.cosine(vectorOf(row, "srcText", vectorSize), vectorOf(row, "dstText", vectorSize)),
      SimilarityMath.computeYearSim(intOf(row, "srcYear"), intOf(row, "dstYear")),
      SimilarityUtil.cosine(vectorOf(row, "srcVenue", vectorSize), vectorOf(row, "dstVenue", vectorSize)))
    Row(longOf(row, "srcVid"), longOf(row, "dstVid"), name, label, features)
  }

  private def verticesFromRdd(
      ss: SparkSession,
      vertices: RDD[(org.apache.spark.graphx.VertexId, GraphTypes.VertexAttr)],
      numPartitions: Int): DataFrame = {
    val schema = StructType(Seq(
      StructField("vid", LongType, nullable = false),
      StructField("paperId", StringType, nullable = true),
      StructField("authorId", StringType, nullable = true),
      StructField("name", StringType, nullable = true),
      StructField("orgVec", SQLDataTypes.VectorType, nullable = true),
      StructField("coauthors", ArrayType(StringType), nullable = true),
      StructField("year", IntegerType, nullable = true),
      StructField("textVec", SQLDataTypes.VectorType, nullable = true),
      StructField("venueVec", SQLDataTypes.VectorType, nullable = true)))
    val rows = vertices.map { case (vid, attr) =>
      Row(vid, attr._1, attr._2, attr._3, attr._4, attr._5, attr._6, attr._7, attr._8)
    }
    ss.createDataFrame(rows, schema).repartition(numPartitions, F.col("name"))
  }

  private def normalizePublications(df: DataFrame): DataFrame = {
    df.select(
      coalesceExisting(df, Seq("paperId", "id", "paper_id"), StringType).as("paperId"),
      coalesceExisting(df, Seq("title"), StringType).as("title"),
      coalesceExisting(df, Seq("abstract"), StringType).as("abstract"),
      coalesceExisting(df, Seq("year"), IntegerType).as("year"),
      coalesceExisting(df, Seq("venue"), StringType).as("venue"),
      (if (df.columns.contains("authors")) F.col("authors").cast(authorSchema) else emptyAuthors()).as("authors"))
  }

  private def normalizeAssignments(df: DataFrame): DataFrame = {
    df.select(
      coalesceExisting(df, Seq("name", "author_name"), StringType).as("name"),
      coalesceExisting(df, Seq("authorId", "author_id", "aid"), StringType).as("authorId"),
      coalesceExisting(df, Seq("paperId", "paper_id", "id"), StringType).as("paperId"))
      .filter(F.col("name").isNotNull && F.col("paperId").isNotNull)
  }

  private def coalesceExisting(df: DataFrame, names: Seq[String], dataType: DataType): org.apache.spark.sql.Column = {
    val present = names.filter(df.columns.contains).map(name => F.col(name).cast(dataType))
    if (present.isEmpty) F.lit(null).cast(dataType)
    else if (present.length == 1) present.head
    else F.coalesce(present: _*)
  }

  private def emptyAuthors(): org.apache.spark.sql.Column = F.from_json(F.lit("[]"), authorSchema)

  private def zeroUdf(vectorSize: Int) = {
    val zero = Vectors.zeros(vectorSize)
    F.udf(() => zero)
  }

  private def stringOf(row: Row, name: String): String = {
    val index = row.fieldIndex(name)
    if (row.isNullAt(index)) "" else String.valueOf(row.get(index))
  }

  private def intOf(row: Row, name: String): Int = {
    val index = row.fieldIndex(name)
    if (row.isNullAt(index)) 0
    else row.get(index) match {
      case value: Int => value
      case value: Long => value.toInt
      case value: Double => value.toInt
      case value: java.lang.Number => value.intValue()
      case other => throw new IllegalArgumentException(s"$name has type ${other.getClass.getName}")
    }
  }

  private def longOf(row: Row, name: String): Long = {
    val index = row.fieldIndex(name)
    row.get(index) match {
      case value: Long => value
      case value: Int => value.toLong
      case value: java.lang.Number => value.longValue()
      case other => throw new IllegalArgumentException(s"$name has type ${other.getClass.getName}")
    }
  }

  private def stringsOf(row: Row, name: String): Array[String] = {
    val index = row.fieldIndex(name)
    if (row.isNullAt(index)) Array.empty
    else row.get(index) match {
      case values: Array[String] => values
      case values: Seq[_] =>
        val buffer = ArrayBuffer.empty[String]
        values.foreach { value =>
          if (value != null) {
            val text = value.toString
            if (text.nonEmpty) buffer += text
          }
        }
        buffer.toArray
      case _ => Array.empty
    }
  }

  private def vectorOf(row: Row, name: String, vectorSize: Int): Vector = {
    val index = row.fieldIndex(name)
    if (row.isNullAt(index)) Vectors.zeros(vectorSize) else row.getAs[Vector](name)
  }
}
