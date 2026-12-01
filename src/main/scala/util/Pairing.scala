package util

/**
 * Undirected pair enumeration shared by [[DataPreparation.generateEdges]].
 * Pairs are produced per source id so Spark can emit them on executors
 * without building the full edge list on the driver.
 */
object Pairing {

  /** Destination ids strictly greater than `src`, with vertex ids in `1 .. numVertices`. */
  def pairsFrom(src: Long, numVertices: Int): Iterator[(Long, Long)] = {
    if (numVertices < 2 || src < 1L || src >= numVertices) Iterator.empty
    else ((src + 1L) to numVertices.toLong).iterator.map(dst => (src, dst))
  }

  /** Every unordered pair `(i, j)` with `1 <= i < j <= numVertices`. */
  def unorderedPairs(numVertices: Int): Seq[(Long, Long)] = {
    require(numVertices >= 0, s"numVertices must be non-negative, got $numVertices")
    (1 to numVertices).flatMap(i => pairsFrom(i.toLong, numVertices).toSeq)
  }
}
