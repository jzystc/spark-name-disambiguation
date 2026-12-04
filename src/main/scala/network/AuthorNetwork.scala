package network

import java.nio.file.Files

import org.apache.spark.graphx.{Edge, Graph, VertexId}
import org.apache.spark.ml.classification.LogisticRegressionModel
import org.apache.spark.ml.functions.vector_to_array
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.types.{LongType, StructField, StructType}
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.{functions => F}
import org.slf4j.LoggerFactory
import util.{AnalysisUtil, GraphTypes}

import scala.reflect.ClassTag

/**
 * Graph assembly and connected components.
 * Components are computed only on edges the classifier marked positive.
 * Vertex and edge tables are Parquet, not Java object files.
 */
object AuthorNetwork {
  private val log = LoggerFactory.getLogger(getClass)

  type EdgeAttr = GraphTypes.EdgeAttr
  type VertexAttr = GraphTypes.VertexAttr

  def disambiguate(
      features: DataFrame,
      model: LogisticRegressionModel,
      threshold: Double): DataFrame = {
    model.setThreshold(threshold)
    val scored = model.transform(features)
    scored.select(
      F.col("srcVid"),
      F.col("dstVid"),
      F.col("name"),
      F.col("label"),
      F.col("prediction").cast("double").as("prediction"),
      vector_to_array(F.col("probability")).getItem(1).as("positiveProbability"))
  }

  def writeDisambiguation(
      ss: SparkSession,
      vertices: DataFrame,
      scoredEdges: DataFrame,
      outputPath: String): DataFrame = {
    val edges = scoredEdges.persist()
    val positive = edges.filter(F.col("prediction") === 1.0)
    val vertexRdd: RDD[(VertexId, String)] = vertices.select("vid", "name").rdd.map { row =>
      (row.getAs[Long]("vid"), row.getAs[String]("name"))
    }
    val edgeRdd = positive.rdd.map { row =>
      Edge(row.getAs[Long]("srcVid"), row.getAs[Long]("dstVid"), 1.0)
    }
    val graph = Graph(vertexRdd, edgeRdd)
    val componentRows = positiveConnectedComponents(graph).vertices.map { case (vid, component) =>
      Row(vid, component)
    }
    val components = ss.createDataFrame(componentRows, StructType(Seq(
      StructField("vid", LongType, nullable = false),
      StructField("component", LongType, nullable = false))))
    val clusters = vertices
      .select("vid", "name", "paperId", "authorId")
      .join(components, Seq("vid"), "inner")
      .persist()

    vertices.select("vid", "name", "paperId", "authorId")
      .write.mode("overwrite").parquet(s"$outputPath/vertices")
    edges.write.mode("overwrite").parquet(s"$outputPath/edges")
    clusters.write.mode("overwrite").parquet(s"$outputPath/clusters")

    val labeled = clusters.filter(F.length(F.col("authorId")) > 0)
    if (labeled.limit(1).count() > 0) {
      val pairs = labeled.select(
        F.concat_ws("|", F.col("name"), F.col("authorId")).as("trueId"),
        F.concat_ws("|", F.col("name"), F.col("component").cast("string")).as("predId"))
      val (precision, recall, f1) = AnalysisUtil.pairwiseF1(pairs)
      log.info(f"pairwise precision=$precision%.4f recall=$recall%.4f f1=$f1%.4f")
    }
    edges.unpersist()
    graph.unpersist()
    clusters
  }

  /**
   * Checkpoint the positive subgraph, then run connected components.
   * Negative edges are removed before components are computed.
   */
  def positiveConnectedComponents[VD: ClassTag](graph: Graph[VD, Double]): Graph[VertexId, Double] = {
    ensureCheckpoint(graph.vertices.sparkContext)
    val positive = graph.subgraph(epred = triplet => triplet.attr == 1.0)
    positive.cache()
    positive.checkpoint()
    val vertices = positive.vertices.count()
    val edges = positive.edges.count()
    log.info(s"connected components on positive edges only: vertices=$vertices edges=$edges")
    positive.connectedComponents()
  }

  def loadPositiveGraph(ss: SparkSession, path: String): Graph[String, Double] = {
    val vertices = ss.read.parquet(s"$path/vertices")
    val edges = ss.read.parquet(s"$path/edges").filter(F.col("prediction") === 1.0)
    val vertexRdd = vertices.select("vid", "name").rdd.map { row =>
      (row.getAs[Long]("vid"), row.getAs[String]("name"))
    }
    val edgeRdd = edges.select("srcVid", "dstVid").rdd.map { row =>
      Edge(row.getAs[Long]("srcVid"), row.getAs[Long]("dstVid"), 1.0)
    }
    Graph(vertexRdd, edgeRdd)
  }

  /**
   * Reload a saved graph for a downstream embedding step.
   * The repartition result is cached; it is not discarded.
   */
  def buildForGAE(
      ss: SparkSession,
      verticesPath: String,
      edgesPath: String,
      numPartitions: Int): Graph[(String, String, String), Double] = {
    val vertices = ss.read.parquet(verticesPath).repartition(numPartitions)
    vertices.cache()
    val vertexRdd = vertices.select("vid", "paperId", "authorId", "name").rdd.map { row =>
      (row.getAs[Long]("vid"), (
        row.getAs[String]("paperId"),
        Option(row.getAs[String]("authorId")).getOrElse(""),
        row.getAs[String]("name")))
    }
    val edges = ss.read.parquet(edgesPath)
      .repartition(numPartitions)
      .filter(F.col("prediction") === 1.0)
    val edgeRdd = edges.rdd.map { row =>
      Edge(row.getAs[Long]("srcVid"), row.getAs[Long]("dstVid"), 1.0)
    }
    Graph(vertexRdd, edgeRdd)
  }

  private def ensureCheckpoint(sc: org.apache.spark.SparkContext): Unit = {
    if (sc.getCheckpointDir.isEmpty) {
      val dir = Files.createTempDirectory("name-disambiguation-checkpoint").toFile.getAbsolutePath
      sc.setCheckpointDir(dir)
      log.info(s"checkpoint directory was unset; using $dir")
    }
  }
}
