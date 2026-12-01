package util

import java.util.Arrays

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.spark.graphx.{EdgeTriplet, Graph, VertexId}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.{functions => F}

import scala.collection.mutable.ArrayBuffer
import scala.reflect.ClassTag

/**
 * Evaluation for disambiguation clusters.
 * Pairwise precision and recall come from a contingency table, not from an
 * in-memory set of every paper pair. This is the only analysis entry point.
 */
object AnalysisUtil {
  private val mapper = new ObjectMapper()

  def pairwiseF1(papers: DataFrame): (Double, Double, Double) = {
    val tp = pairCount(papers.groupBy("trueId", "predId").count())
    val predictedPairs = pairCount(papers.groupBy("predId").count())
    val truePairs = pairCount(papers.groupBy("trueId").count())
    val fp = math.max(0L, predictedPairs - tp)
    val fn = math.max(0L, truePairs - tp)
    val precision = Metrics.precision(tp, fp)
    val recall = Metrics.recall(tp, fn)
    (precision, recall, Metrics.f1(precision, recall))
  }

  /**
   * Build the per-name cluster JSON on the driver from component membership that
   * has already been collected. The RDD itself is not asked to mutate this node.
   */
  def getResultByName(graph: Graph[String, Double], name: String): ObjectNode = {
    val components = componentMembers(graph, name)
    resultJson(name, components)
  }

  def resultJson(name: String, components: Array[Array[Long]]): ObjectNode = {
    val root = mapper.createObjectNode()
    val clusters = mapper.createObjectNode()
    components.zipWithIndex.foreach { case (vertexIds, index) =>
      val sorted = vertexIds.clone()
      Arrays.sort(sorted)
      val array = mapper.createArrayNode()
      sorted.foreach(array.add)
      clusters.set(index.toString, array)
    }
    root.set(name, clusters)
    root
  }

  def componentMembers(graph: Graph[String, Double], name: String): Array[Array[Long]] = {
    val named = graph.subgraph(
      epred = (triplet: EdgeTriplet[String, Double]) => triplet.attr == 1.0,
      vpred = (_: VertexId, attr: String) => attr == name)
    val components = network.AuthorNetwork.positiveConnectedComponents(named)
    components.vertices
      .map { case (vertexId, component) => (component, vertexId) }
      .combineByKey[ArrayBuffer[Long]](
        (vertexId: Long) => ArrayBuffer(vertexId),
        (buffer: ArrayBuffer[Long], vertexId: Long) => { buffer += vertexId; buffer },
        (left: ArrayBuffer[Long], right: ArrayBuffer[Long]) => left ++= right)
      .map { case (_, members) => members.toArray }
      .collect()
  }

  def loadGraph(ss: SparkSession, path: String): Graph[String, Double] =
    network.AuthorNetwork.loadPositiveGraph(ss, path)

  private def pairCount(grouped: DataFrame): Long = {
    val pairs = (F.col("count") * (F.col("count") - F.lit(1L))) / F.lit(2.0)
    val row = grouped.agg(F.sum(pairs)).head
    if (row.isNullAt(0)) 0L else math.round(row.getDouble(0))
  }
}
