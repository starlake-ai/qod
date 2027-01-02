package ai.starlake.quack.ondemand.catalog

/** The path of a DuckLake schema, outermost first: one segment for a top-level schema, more for a
  * nested one (DuckLake 1.1).
  *
  * Its text form is what the catalog browser takes and gives as a schema's name. Segments are
  * joined by a dot, and one that holds a dot or a double quote is written in double quotes, `"`
  * doubled: `a.main` is `main` inside `a`, `"a.main"` the top-level schema of that name. Two paths
  * never share a text, and a top-level name with neither character is its own text.
  *
  * Statements, grants and policies name a top-level schema by its raw name, never by this text:
  * cross with [[topLevel]] and [[SchemaPath.top]].
  */
final case class SchemaPath(segments: List[String]):

  def render: String = segments.map(SchemaPath.renderSegment).mkString(".")

  /** The raw name of a top-level schema; None for a nested one, which has no grantable name. */
  def topLevel: Option[String] = segments match
    case name :: Nil => Some(name)
    case _           => None

object SchemaPath:

  /** The path text of the top-level schema `name`. */
  def top(name: String): String = SchemaPath(List(name)).render

  /** [[SchemaPath.topLevel]] of a path text; None too for a text that is no path. */
  def topLevelOf(path: String): Option[String] = parse(path).flatMap(_.topLevel)

  /** What a caller is told of an action a nested schema does not have. */
  val NestedRefusal: String = "nested schemas can be browsed but not queried"

  private def renderSegment(s: String): String =
    if s.isEmpty || s.exists(c => c == '.' || c == '"') then quoted(s) else s

  /** `s` in double quotes, `"` doubled: how DuckLake writes a name in `changes_made`. */
  def quoted(s: String): String = "\"" + s.replace("\"", "\"\"") + "\""

  /** None for an empty segment, an open quote, or a quote inside a bare segment. */
  def parse(text: String): Option[SchemaPath] =
    // The text of a quoted segment whose opening quote is at i - 1, and the index past its closing.
    @scala.annotation.tailrec
    def inQuotes(i: Int, acc: StringBuilder): Option[(String, Int)] =
      if i >= text.length then None
      else if text.charAt(i) != '"' then inQuotes(i + 1, acc.append(text.charAt(i)))
      else if i + 1 < text.length && text.charAt(i + 1) == '"' then inQuotes(i + 2, acc.append('"'))
      else Some((acc.toString, i + 1))
    def segment(i: Int): Option[(String, Int)] =
      if i < text.length && text.charAt(i) == '"' then inQuotes(i + 1, new StringBuilder)
      else
        val dot = text.indexOf('.', i)
        val end = if dot < 0 then text.length else dot
        val s   = text.substring(i, end)
        Option.when(!s.contains('"'))((s, end))
    @scala.annotation.tailrec
    def go(i: Int, acc: List[String]): Option[List[String]] =
      segment(i) match
        case Some((s, end)) if s.nonEmpty =>
          if end == text.length then Some((s :: acc).reverse)
          else if text.charAt(end) == '.' then go(end + 1, s :: acc)
          else None
        case _ => None
    go(0, Nil).map(SchemaPath(_))

  /** `<schema path>.<table>` as the schema's path text and the table's raw name. */
  def parseTable(text: String): Option[(String, String)] =
    parse(text).collect {
      case SchemaPath(segments) if segments.size > 1 =>
        (SchemaPath(segments.init).render, segments.last)
    }
