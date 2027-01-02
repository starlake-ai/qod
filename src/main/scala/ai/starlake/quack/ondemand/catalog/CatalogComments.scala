package ai.starlake.quack.ondemand.catalog

/** The bound on a `COMMENT ON` text in MCP and REST catalog answers (issue #494). DuckDB and
  * DuckLake store a comment of any length and every table and column of a listing carries one, so
  * each is cut to [[MaxChars]] code points and marked `commentTruncated`. SQL listings read it
  * whole. The query cuts it first ([[selected]]), so a long one is never loaded.
  */
object CatalogComments:

  val MaxChars: Int = 4096

  /** What a catalog query selects for the comment in `column`: at most one code point more than
    * [[MaxChars]], which is how [[cut]] still sees that the comment was longer. For Postgres and
    * for DuckDB.
    */
  def selected(column: String): String = s"left($column, ${MaxChars + 1})"

  /** `raw` cut to [[MaxChars]] code points, and whether it was cut. */
  def cut(raw: Option[String]): (Option[String], Boolean) =
    raw match
      case Some(s) if s.codePointCount(0, s.length) > MaxChars =>
        (Some(s.substring(0, s.offsetByCodePoints(0, MaxChars))), true)
      case other => (other, false)
