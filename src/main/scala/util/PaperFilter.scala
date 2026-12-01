package util

/** Row predicate for publication records. Missing title, year, venue, or org is not usable. */
object PaperFilter {

  def usable(title: String, year: Integer, venue: String, org: String): Boolean = {
    present(title) && year != null && present(venue) && present(org)
  }

  private def present(value: String): Boolean = value != null && value.trim.nonEmpty
}
