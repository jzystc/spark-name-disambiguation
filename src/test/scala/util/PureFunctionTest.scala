package util

import java.io.ByteArrayInputStream
import java.nio.charset.StandardCharsets

import org.junit.runner.RunWith
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatestplus.junit.JUnitRunner

/**
 * Pure checks for the bugs that do not need a Spark cluster:
 * edge enumeration, coauthor Jaccard, abbreviated names, and confusion counts.
 */
@RunWith(classOf[JUnitRunner])
class PureFunctionTest extends AnyFunSuite with Matchers {

  test("generateEdges pair ids cover every unordered pair for n = 2, 3, and 4") {
    Pairing.unorderedPairs(2) should contain theSameElementsAs Seq((1L, 2L))

    Pairing.unorderedPairs(3) should contain theSameElementsAs Seq(
      (1L, 2L), (1L, 3L), (2L, 3L))

    val four = Pairing.unorderedPairs(4)
    four should have size 6
    four should contain theSameElementsAs Seq(
      (1L, 2L), (1L, 3L), (1L, 4L), (2L, 3L), (2L, 4L), (3L, 4L))
    all(four.map { case (src, dst) => src < dst }) shouldBe true
    four.flatMap { case (src, dst) => Seq(src, dst) }.toSet shouldBe Set(1L, 2L, 3L, 4L)
  }

  test("unordered pair counts match n choose 2, including the previous off-by-one cases") {
    Pairing.unorderedPairs(0) shouldBe empty
    Pairing.unorderedPairs(1) shouldBe empty
    Seq(2, 3, 4, 5).foreach { n =>
      Pairing.unorderedPairs(n) should have size (n * (n - 1) / 2)
    }
  }

  test("jaccard removes the focal author before intersection over union") {
    SimilarityMath.jaccard(Array("ann", "bob"), Array("ann", "bob"), "ann") shouldBe 1.0 +- 1e-12
    SimilarityMath.jaccard(
      Array("ann", "bob", "cara"),
      Array("ann", "bob", "cara"),
      "ann") shouldBe 1.0 +- 1e-12
    SimilarityMath.jaccard(
      Array("ann", "bob", "cara"),
      Array("ann", "bob", "dan"),
      "ann") shouldBe (1.0 / 3.0) +- 1e-12
    SimilarityMath.jaccard(Array("ann"), Array("ann"), "ann") shouldBe 0.0
    SimilarityMath.jaccard(Array("ann", "bob"), Array("ann", "cara"), "ann") shouldBe 0.0
    SimilarityMath.computeCoauthorSim(Array("ann", "bob"), Array("ann", "bob"), "ann") shouldBe 1.0 +- 1e-12
  }

  test("year similarity is shared and is not the constant zero") {
    SimilarityMath.computeYearSim(2000, 2000) shouldBe 1.0 +- 1e-12
    SimilarityMath.computeYearSim(2000, 2010) shouldBe math.exp(-1.0) +- 1e-12
    SimilarityMath.computeYearSim(2010, 2000) shouldBe math.exp(-1.0) +- 1e-12
  }

  test("isAbbrName is true when any token is a single character") {
    Names.isAbbrName("h_liang") shouldBe true
    Names.isAbbrName("a_b_chen") shouldBe true
    Names.isAbbrName("hongbin_liang") shouldBe false
    Names.isAbbrName("ab") shouldBe false
    Names.isAbbrName("") shouldBe false
    Names.isAbbrName(null) shouldBe false
  }

  test("confusion counts include false positives from negative labels") {
    val (tp, fp, fn, tn) = Metrics.binaryCounts(Seq(
      (1.0, 1.0),
      (0.0, 1.0),
      (1.0, 0.0),
      (0.0, 0.0)))
    tp shouldBe 1L
    fp shouldBe 1L
    fn shouldBe 1L
    tn shouldBe 1L
    Metrics.precision(tp, fp) shouldBe 0.5 +- 1e-12
    Metrics.recall(tp, fn) shouldBe 0.5 +- 1e-12
    Metrics.f1(0.5, 0.5) shouldBe 0.5 +- 1e-12
    Metrics.precision(0, 0) shouldBe 0.0
  }

  test("pairwise F1 uses contingency cells instead of materializing pairs") {
    val (splitTp, splitFp, splitFn) = Metrics.pairwiseConfusion(
      Seq(Set("a", "b", "c"), Set("d", "e")),
      Seq(Set("a", "b"), Set("c"), Set("d", "e")))
    splitTp shouldBe 2L
    splitFp shouldBe 0L
    splitFn shouldBe 2L

    val (mergeTp, mergeFp, mergeFn) = Metrics.pairwiseConfusion(
      Seq(Set("a", "b"), Set("c", "d")),
      Seq(Set("a", "b", "c", "d")))
    mergeTp shouldBe 2L
    mergeFp shouldBe 4L
    mergeFn shouldBe 0L
    Metrics.precision(mergeTp, mergeFp) shouldBe (2.0 / 6.0) +- 1e-12
  }

  test("a paper missing title, year, venue, or org is skipped") {
    PaperFilter.usable("title", 2020, "KDD", "csu") shouldBe true
    PaperFilter.usable(null, 2020, "KDD", "csu") shouldBe false
    PaperFilter.usable("  ", 2020, "KDD", "csu") shouldBe false
    PaperFilter.usable("title", null, "KDD", "csu") shouldBe false
    PaperFilter.usable("title", 2020, null, "csu") shouldBe false
    PaperFilter.usable("title", 2020, "KDD", null) shouldBe false
  }

  test("publication and assignment JSON is streamed without a single pre-sized byte array") {
    val publications = """{"p1":{"title":"T","year":2020,"venue":"V","authors":[{"name":"a","org":"o"}]},"p2":{"title":"U"}}"""
    val publicationStream = new ByteArrayInputStream(publications.getBytes(StandardCharsets.UTF_8))
    val publicationLines = try JsonUtil.readPublicationLines(publicationStream) finally publicationStream.close()
    publicationLines should have size 2
    publicationLines.head should include ("p1")
    publicationLines.head should include ("paperId")

    val assignments = """{"ann_lee":{"a1":["p1","p2"],"a2":["p3"]}}"""
    val assignmentStream = new ByteArrayInputStream(assignments.getBytes(StandardCharsets.UTF_8))
    val assignmentLines = try JsonUtil.readAssignmentLines(assignmentStream) finally assignmentStream.close()
    assignmentLines should have size 3
    assignmentLines.forall(_.contains("ann_lee")) shouldBe true
  }

  test("JSON shape detection distinguishes lines, arrays, and object maps") {
    JsonSource.classify("{\"paperId\":\"1\"}\n{\"paperId\":\"2\"}\n") shouldBe "lines"
    JsonSource.classify("[\n  {\"paperId\":\"1\"}\n]") shouldBe "array"
    JsonSource.classify("{\n  \"p1\": {\"title\": \"T\"}\n}") shouldBe "object"
  }
}
