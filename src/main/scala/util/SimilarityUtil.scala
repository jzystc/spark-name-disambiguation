package util

import org.apache.spark.ml.linalg.{DenseVector, SparseVector, Vector, Vectors}

/**
 * Vector cosine similarity over the arrays Spark already stores.
 * Dense and sparse values are read in place; nothing is copied into Breeze.
 */
object SimilarityUtil {

  def cosine(v1: Vector, v2: Vector): Double = {
    if (v1 == null || v2 == null || v1.numNonzeros == 0 || v2.numNonzeros == 0 || v1.size != v2.size) {
      0.0
    } else {
      val n1 = norm2(v1)
      val n2 = norm2(v2)
      if (n1 == 0.0 || n2 == 0.0) 0.0
      else math.max(0.0, dot(v1, v2) / (n1 * n2))
    }
  }

  def featureVector(org: Double, coauthor: Double, text: Double, year: Double, venue: Double): Vector =
    Vectors.dense(org, coauthor, text, year, venue)

  def jaccard(left: Array[String], right: Array[String], focal: String): Double =
    SimilarityMath.jaccard(left, right, focal)

  def computeCoauthorSim(left: Array[String], right: Array[String], focal: String): Double =
    SimilarityMath.computeCoauthorSim(left, right, focal)

  def computeYearSim(year1: Int, year2: Int): Double =
    SimilarityMath.computeYearSim(year1, year2)

  private def dot(v1: Vector, v2: Vector): Double = (v1, v2) match {
    case (left: DenseVector, right: DenseVector) =>
      val a = left.values
      val b = right.values
      var i = 0
      var sum = 0.0
      while (i < a.length) {
        sum += a(i) * b(i)
        i += 1
      }
      sum
    case (left: SparseVector, right: SparseVector) =>
      val ai = left.indices
      val bi = right.indices
      val av = left.values
      val bv = right.values
      var i = 0
      var j = 0
      var sum = 0.0
      while (i < ai.length && j < bi.length) {
        if (ai(i) == bi(j)) {
          sum += av(i) * bv(j)
          i += 1
          j += 1
        } else if (ai(i) < bi(j)) {
          i += 1
        } else {
          j += 1
        }
      }
      sum
    case (left: DenseVector, right: SparseVector) =>
      val values = left.values
      val idx = right.indices
      val sparse = right.values
      var i = 0
      var sum = 0.0
      while (i < idx.length) {
        sum += values(idx(i)) * sparse(i)
        i += 1
      }
      sum
    case (left: SparseVector, right: DenseVector) =>
      dot(right, left)
  }

  private def norm2(v: Vector): Double = {
    val values = v match {
      case dense: DenseVector => dense.values
      case sparse: SparseVector => sparse.values
    }
    var i = 0
    var sum = 0.0
    while (i < values.length) {
      sum += values(i) * values(i)
      i += 1
    }
    math.sqrt(sum)
  }
}
