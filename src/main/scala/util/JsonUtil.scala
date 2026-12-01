package util

import java.io.InputStream

import com.fasterxml.jackson.core.{JsonFactory, JsonParser, JsonToken}
import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}

/**
 * Streaming JSON readers. Callers own the input stream and close it.
 * The parser does not buffer the whole document into a single byte array.
 */
object JsonUtil {
  private val mapper = new ObjectMapper()
  mapper.getFactory.configure(JsonParser.Feature.AUTO_CLOSE_SOURCE, false)

  def readPublicationLines(in: InputStream): Vector[String] = {
    val parser = mapper.getFactory.createParser(in)
    try {
      val first = parser.nextToken()
      if (first != JsonToken.START_OBJECT) {
        throw new IllegalArgumentException("publication file must be a JSON object keyed by paper id")
      }
      val out = Vector.newBuilder[String]
      while (parser.nextToken() == JsonToken.FIELD_NAME) {
        val id = parser.getCurrentName
        parser.nextToken()
        val node: JsonNode = mapper.readTree(parser)
        if (node != null && node.isObject) {
          val obj = node.asInstanceOf[ObjectNode]
          if (!obj.hasNonNull("paperId")) obj.put("paperId", id)
          out += mapper.writeValueAsString(obj)
        }
      }
      out.result()
    } finally {
      parser.close()
    }
  }

  def readAssignmentLines(in: InputStream): Vector[String] = {
    val parser = mapper.getFactory.createParser(in)
    try {
      val first = parser.nextToken()
      if (first != JsonToken.START_OBJECT) {
        throw new IllegalArgumentException("assignment file must be a JSON object keyed by author name")
      }
      val out = Vector.newBuilder[String]
      while (parser.nextToken() == JsonToken.FIELD_NAME) {
        val name = parser.getCurrentName
        val valueToken = parser.nextToken()
        if (valueToken == JsonToken.START_OBJECT) {
          while (parser.nextToken() == JsonToken.FIELD_NAME) {
            val authorId = parser.getCurrentName
            val arrayToken = parser.nextToken()
            if (arrayToken == JsonToken.START_ARRAY) {
              while (parser.nextToken() != JsonToken.END_ARRAY) {
                val paperId = parser.getValueAsString
                if (paperId != null && paperId.nonEmpty) {
                  val node = mapper.createObjectNode()
                  node.put("name", name)
                  node.put("authorId", authorId)
                  node.put("paperId", paperId)
                  out += mapper.writeValueAsString(node)
                }
              }
            } else {
              parser.skipChildren()
            }
          }
        } else {
          parser.skipChildren()
        }
      }
      out.result()
    } finally {
      parser.close()
    }
  }

  def readTree(in: InputStream): JsonNode = {
    val parser = mapper.getFactory.createParser(in)
    try mapper.readTree(parser)
    finally parser.close()
  }

  def writeString(node: JsonNode): String = mapper.writeValueAsString(node)
}
