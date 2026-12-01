package util

/**
 * Confusion-matrix and pairwise cluster scores.
 * Pairwise F1 is computed from cluster sizes and contingency-cell sizes,
 * which is `O(papers + cells)` rather than `O(pairs)`.
 */
object Metrics {

  def combinations2(n: Long): Long = if (n < 2) 0L else n * (n - 1) / 2

  /** `(label, prediction)` pairs. Both classes are counted; a positive-only slice is not assumed. */
  def binaryCounts(rows: Iterable[(Double, Double)]): (Long, Long, Long, Long) = {
    var tp, fp, fn, tn = 0L
    val it = rows.iterator
    while (it.hasNext) {
      val (label, prediction) = it.next()
      (label, prediction) match {
        case (1.0, 1.0) => tp += 1
        case (0.0, 1.0) => fp += 1
        case (1.0, 0.0) => fn += 1
        case _ => tn += 1
      }
    }
    (tp, fp, fn, tn)
  }

  def precision(tp: Long, fp: Long): Double =
    if (tp + fp == 0) 0.0 else tp.toDouble / (tp + fp)

  def recall(tp: Long, fn: Long): Double =
    if (tp + fn == 0) 0.0 else tp.toDouble / (tp + fn)

  def f1(precision: Double, recall: Double): Double =
    if (precision + recall == 0.0) 0.0 else 2.0 * precision * recall / (precision + recall)

  /**
   * Pairwise true positives, false positives, and false negatives from a contingency table.
   * `trueClusters` and `predClusters` are sets of member ids (paper ids).
   */
  def pairwiseConfusion(trueClusters: Seq[Set[String]], predClusters: Seq[Set[String]]): (Long, Long, Long) = {
    val predicted = scala.collection.mutable.HashMap.empty[String, Int]
    predClusters.zipWithIndex.foreach { case (members, index) =>
      members.foreach(member => predicted.put(member, index))
    }
    val cells = scala.collection.mutable.HashMap.empty[(Int, Int), Long]
    trueClusters.zipWithIndex.foreach { case (members, trueIndex) =>
      members.foreach { member =>
        val predIndex = predicted.getOrElse(member, -1)
        val key = (trueIndex, predIndex)
        cells.update(key, cells.getOrElse(key, 0L) + 1L)
      }
    }
    val tp = cells.values.iterator.map(combinations2).sum
    val truePairs = trueClusters.iterator.map(members => combinations2(members.size.toLong)).sum
    val predPairs = predClusters.iterator.map(members => combinations2(members.size.toLong)).sum
    (tp, predPairs - tp, truePairs - tp)
  }
}
