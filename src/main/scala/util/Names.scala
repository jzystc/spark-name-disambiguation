package util

/** Name-shape helpers used by the disambiguation entry point. */
object Names {

  /**
   * A name is abbreviated when any underscore-separated token is a single character,
   * for example `h_liang` or `a_b_chen`.
   */
  def isAbbrName(name: String): Boolean = {
    if (name == null || name.isEmpty) false
    else name.split("_").exists(_.length == 1)
  }
}
