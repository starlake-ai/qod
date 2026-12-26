package ai.starlake.quack.ondemand.catalog

/** The bound on a `COMMENT ON` text in MCP and REST catalog answers (issue #494). DuckDB and
  * DuckLake store a comment of any length and every table and column of a listing carries one, so
  * each is cut to [[MaxChars]] code points and marked `commentTruncated`. SQL listings read it
  * whole.
  */
object CatalogComments:

  val MaxChars: Int = 4096

  /** `raw` cut to [[MaxChars]] code points, and whether it was cut. */
  def cut(raw: Option[String]): (Option[String], Boolean) =
    raw match
      case Some(s) if s.codePointCount(0, s.length) > MaxChars =>
        (Some(s.substring(0, s.offsetByCodePoints(0, MaxChars))), true)
      case other => (other, false)
