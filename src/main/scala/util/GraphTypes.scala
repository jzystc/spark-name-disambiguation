package util

import org.apache.spark.ml.linalg.Vector

/** Tuple layouts kept so existing edge and vertex consumers stay aligned. */
object GraphTypes {
  type EdgeAttr = (Double, Double, Double, Double, Double, Double)
  /** paperId, authorId, name, orgVec, coauthors, year, textVec, venueVec */
  type VertexAttr = (String, String, String, Vector, Array[String], Int, Vector, Vector)
}
