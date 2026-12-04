package util

/**
 * Spark-free similarity math. Coauthor overlap drops the focal author first,
 * then uses ordinary Jaccard. Year similarity is the value both training and
 * prediction put in the year feature.
 */
object SimilarityMath {

  def jaccard(left: Array[String], right: Array[String], focal: String): Double = {
    val a = coauthors(left, focal)
    val b = coauthors(right, focal)
    val intersection = (a & b).size
    val union = a.size + b.size - intersection
    if (union == 0) 0.0 else intersection.toDouble / union
  }

  def computeCoauthorSim(left: Array[String], right: Array[String], focal: String): Double =
    jaccard(left, right, focal)

  /** `exp(-|year1 - year2| / 10)`. Equal years score 1. */
  def computeYearSim(year1: Int, year2: Int): Double = {
    val delta = math.abs(year1 - year2).toDouble
    math.exp(-delta / 10.0)
  }

  private def coauthors(names: Array[String], focal: String): Set[String] = {
    if (names == null) Set.empty
    else names.iterator.filter(n => n != null && n.nonEmpty && n != focal).toSet
  }
}
