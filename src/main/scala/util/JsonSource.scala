package util

import java.io.InputStream
import java.nio.charset.StandardCharsets
import java.util.zip.GZIPInputStream

import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, SparkSession}

/** Loads publication and assignment JSON with Spark's JSON reader. */
object JsonSource {

  def publications(ss: SparkSession, path: String, numPartitions: Int): DataFrame =
    read(ss, path, numPartitions, assignments = false)

  def assignments(ss: SparkSession, path: String, numPartitions: Int): DataFrame =
    read(ss, path, numPartitions, assignments = true)

  /** Spark JSON reader for line-delimited, array, or single-document files that are not name maps. */
  def sparkJson(ss: SparkSession, path: String): DataFrame = {
    classify(peek(ss, path)) match {
      case "array" => ss.read.option("multiLine", true).json(path)
      case "lines" => ss.read.json(path)
      case _ => ss.read.option("multiLine", true).json(path)
    }
  }

  private def read(ss: SparkSession, path: String, numPartitions: Int, assignments: Boolean): DataFrame = {
    val header = peek(ss, path)
    classify(header) match {
      case "array" =>
        ss.read.option("multiLine", true).json(path)
      case "lines" =>
        ss.read.json(path)
      case _ =>
        val lines = objectLines(ss, path, numPartitions, assignments)
        ss.read.json(lines)
    }
  }

  /** Visible for tests that do not start Spark. */
  def classify(header: String): String = {
    val trimmed = header.dropWhile(c => c.isWhitespace || c == '\uFEFF')
    if (trimmed.startsWith("[")) "array"
    else if (trimmed.startsWith("{")) {
      val newline = trimmed.indexOf('\n')
      if (newline >= 0 && trimmed.substring(newline + 1).dropWhile(_.isWhitespace).startsWith("{")) "lines"
      else "object"
    } else "lines"
  }

  private def objectLines(ss: SparkSession, path: String, numPartitions: Int, assignments: Boolean): RDD[String] = {
    ss.sparkContext.binaryFiles(path, math.max(1, numPartitions)).flatMap { case (name, stream) =>
      val raw = stream.open()
      val in = maybeGzip(name, raw)
      try {
        if (assignments) JsonUtil.readAssignmentLines(in) else JsonUtil.readPublicationLines(in)
      } finally {
        in.close()
      }
    }
  }

  private def peek(ss: SparkSession, path: String): String = {
    val conf = ss.sparkContext.hadoopConfiguration
    val fsPath = new Path(path)
    val fs = FileSystem.get(fsPath.toUri, conf)
    val file = firstFile(fs, fsPath)
    val raw = fs.open(file)
    val in = maybeGzip(file.getName, raw)
    try {
      val buf = new Array[Byte](65536)
      val n = in.read(buf)
      if (n <= 0) ""
      else new String(buf, 0, n, StandardCharsets.UTF_8).stripPrefix("\uFEFF")
    } finally {
      in.close()
    }
  }

  private def firstFile(fs: FileSystem, path: Path): Path = {
    val status = fs.getFileStatus(path)
    if (status.isFile) path
    else {
      val files = fs.listStatus(path).iterator.filter { status =>
        status.isFile && !status.getPath.getName.startsWith("_") && !status.getPath.getName.startsWith(".")
      }.toArray
      if (files.isEmpty) throw new IllegalArgumentException(s"No data files under $path")
      files.minBy(_.getPath.getName).getPath
    }
  }

  private def maybeGzip(name: String, in: InputStream): InputStream = {
    val lower = name.toLowerCase
    if (lower.endsWith(".gz")) new GZIPInputStream(in) else in
  }
}
