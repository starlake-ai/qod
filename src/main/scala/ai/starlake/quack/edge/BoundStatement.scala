package ai.starlake.quack.edge

import ai.starlake.quack.edge.authz.{FunctionClass, FunctionClasses}
import ai.starlake.quack.edge.sql.FunctionCalls
import ai.starlake.sql.SqlLexer
import ai.starlake.sql.SqlLexer.{Kind, Token}
import net.sf.jsqlparser.parser.{CCJSqlParserConstants, CCJSqlParserUtil}
import org.apache.arrow.memory.ArrowBuf
import org.apache.arrow.vector.*
import org.apache.arrow.vector.complex.{FixedSizeListVector, LargeListVector, ListVector}

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import java.time.format.DateTimeFormatter
import java.time.temporal.ChronoUnit
import java.time.{Instant, LocalDate, LocalDateTime, LocalTime, ZoneOffset}
import java.util.{Locale, UUID}
import scala.jdk.CollectionConverters.*
import scala.util.Try
import scala.util.control.NonFatal

/** Writes the values a client bound into the positional `?` of its statement. This is the only
  * place a bound value becomes SQL text: every check then runs on the finished statement.
  *
  * A value is written in parentheses, so DuckDB can only read it as an expression: a table name, an
  * alias or a struct key written that way is a syntax error.
  */
object BoundStatement:

  enum Value:
    case Null
    case Text(value: String)
    case Bool(value: Boolean)
    case Integer(value: BigInt)
    case Decimal(value: java.math.BigDecimal, precision: Int, scale: Int)
    case Real(value: Float)
    case Double(value: scala.Double)
    case Date(value: LocalDate)
    case Time(value: LocalTime)
    case Timestamp(value: LocalDateTime)
    case TimestampTz(value: Instant)
    case Uuid(value: UUID)
    case Many(values: Vector[Value])

  /** The most `?` one statement may have. */
  val MaxParameters: Int = 1000

  /** The most elements one bind's lists may hold together. */
  val MaxListElements: Int = 10000

  /** The most UTF-8 bytes of text one bind may carry. */
  val MaxTextBytes: Int = 1 << 20

  /** The longest statement, in characters, once the values are written into it. */
  val MaxStatementChars: Int = 4 << 20

  /** The words a value may follow. After any other word (`count ?`, `e ?`, `DATE ?`) DuckDB refuses
    * a parameter, but would read `count (...)` as a function call.
    */
  private val WordsBefore = Set(
    "select",
    "distinct",
    "all",
    "where",
    "having",
    "on",
    "and",
    "or",
    "not",
    "in",
    "like",
    "ilike",
    "glob",
    "to",
    "escape",
    "between",
    "when",
    "then",
    "else",
    "case",
    "limit",
    "offset",
    "from",
    "for",
    "by",
    "is",
    "qualify",
    "both",
    "leading",
    "trailing",
    "placing"
  )

  /** SQL's own words that open a parenthesis, and no function of the table. */
  private val SyntaxWords = (WordsBefore - "glob") ++ Set(
    "as",
    "any",
    "some",
    "exists",
    "values",
    "over",
    "filter",
    "lateral",
    "union",
    "intersect",
    "except",
    "materialized",
    "cast",
    "try_cast",
    "coalesce",
    "extract",
    "interval",
    "array",
    "group"
  )

  /** Words a table cannot end with, so a `join` after one is a function's name. */
  private val NoTableBefore =
    SyntaxWords ++ Set("join", "pivot", "unpivot", "describe", "desc", "show", "summarize")

  /** Whether the word at `i` of `solid` is SQL's own there. `join`, `zone`, `try` and a few others
    * can also name a function, so the words before them decide. After a dot every word is a name.
    */
  private def isSyntax(view: String, solid: Vector[Token], i: Int): Boolean =
    def word(at: Int): String =
      solid
        .lift(at)
        .filter(_.kind == Kind.Word)
        .fold("")(t => view.substring(t.start, t.end).toLowerCase(Locale.ROOT))
    def before(s: String): Boolean =
      solid.lift(i - 1).exists(t => view.substring(t.start, t.end) == s)
    if before(".") then false
    else
      word(i) match
        case "join" =>
          before(")") || solid.lift(i - 1).exists(_.kind == Kind.Literal) ||
          (word(i - 1).nonEmpty && !NoTableBefore(word(i - 1)))
        case "zone"            => word(i - 1) == "time" && word(i - 2) == "at"
        case "sets"            => word(i - 1) == "grouping"
        case "rollup" | "cube" => word(i - 1) == "by" && word(i - 2) == "group"
        case "ifnull" | "try"  => !Set("from", "join", "lateral")(word(i - 1))
        case w                 => SyntaxWords(w)

  /** Table functions that make their rows from their arguments alone. */
  private val Generators =
    Set("range", "generate_series", "repeat", "repeat_row", "unnest", "json_each", "json_tree")

  /** The functions a value may be an argument of: known, open to everyone, and a table only when it
    * reads nothing ([[Generators]]). Any other table function, one that takes SQL text, a table
    * name or a path, and one QoD does not know are all left out, so a value cannot choose what a
    * statement reads.
    */
  private lazy val PlainFunctions: Set[String] =
    FunctionClasses.all
      .groupBy((key, _) => key.name)
      .collect {
        case (name, entries)
            if entries.forall((key, cls) =>
              cls == FunctionClass.Allowed &&
                (Generators(name) || !Set("table", "pragma", "table_macro")(key.tpe))
            ) =>
          name
      }
      .toSet

  /** Scalar functions that take a name or SQL text. A column can feed them a value, so a statement
    * with values may not call them at all.
    */
  private val NameTakers = Set(
    "getenv",
    "getvariable",
    "current_setting",
    "nextval",
    "currval",
    "json_serialize_sql",
    "json_serialize_plan",
    "json_deserialize_sql"
  )

  /** Why a value may not be where one of `solid`'s `?` is, by the calls around it. */
  private def refusedCall(sql: String, solid: Vector[Token]): Option[String] =
    val view                                    = SqlLexer.engineView(sql)
    def punct(t: Token, chars: String): Boolean =
      t.kind == Kind.Punct && chars.indexOf(sql.charAt(t.start).toInt) >= 0
    // For each open parenthesis, why no value may be inside it.
    var open  = List.empty[Option[String]]
    var name  = Option.empty[String] // the word or quoted name just read
    var found = Option.empty[String]
    var i     = 0
    while found.isEmpty && i < solid.size do
      val t = solid(i)
      if punct(t, "(") then
        found = name.collect {
          case n if NameTakers(n) => s"values cannot be bound to a statement that calls $n"
        }
        val own = name.collect {
          case n if !PlainFunctions(n) && !isSyntax(view, solid, i - 1) =>
            s"a ? cannot be an argument of $n: a value cannot choose what a statement reads"
        }
        open = open.headOption.flatten.orElse(own) :: open
      else if punct(t, ")") then open = open.drop(1)
      else if punct(t, "?") then found = open.headOption.flatten
      name = FunctionCalls.identifier(view, t)
      i += 1
    found

  /** Where a `?` sits: `in ?`, `in (?)`, `in ?` with more to its expression (`in ?::DATE[]`) or
    * anywhere else. A list fills the first two with its elements, and is one list value (`[1, 2]`)
    * in the others.
    */
  private enum Place:
    case InBare, InList, InExpression, Scalar

  private final case class Mark(token: Token, place: Place)

  private def isMark(sql: String, t: Token): Boolean =
    t.kind == Kind.Punct && sql.charAt(t.start) == '?'

  /** How many `?` `sql` has, those in literals, quoted names and comments not counted. */
  def parameterCount(sql: String): Int =
    SqlLexer.tokens(sql).count(isMark(sql, _))

  private def marks(sql: String): Either[String, Vector[Mark]] =
    val all                  = SqlLexer.tokens(sql)
    val solid                = all.filterNot(_.isTrivia)
    lazy val view            = SqlLexer.engineView(sql)
    def text(i: Int): String =
      solid.lift(i).fold("")(t => sql.substring(t.start, t.end).toLowerCase(Locale.ROOT))
    def mark(i: Int): Boolean = solid.lift(i).exists(isMark(sql, _))
    val found                 = solid.indices.filter(mark).toVector
    // A trailing `;` ends the statement. Any other one starts a second statement.
    val last                        = solid.lastIndexWhere(t => sql.charAt(t.start) != ';')
    def bad(i: Int): Option[String] =
      val t = solid(i)
      if t.kind == Kind.Punct && sql.charAt(t.start) == ';' && i < last then
        Some("values can only be bound to one statement")
      else if t.kind == Kind.Punct && sql.charAt(t.start) == '$' then
        Some("only positional ? parameters are supported")
      else if !mark(i) then None
      else if solid.lift(i + 1).exists(n => n.start == t.end && n.kind == Kind.Number) then
        Some("only positional ? parameters are supported")
      else
        val before = solid.lift(i - 1)
        val fits   = before.exists(b =>
          b.kind match
            case Kind.Operator => text(i - 1) != "::"
            case Kind.Punct    => Set("(", ",", "[", ":", "{")(text(i - 1))
            case Kind.Word     =>
              WordsBefore(text(i - 1)) ||
              (text(i - 1) == "zone" && isSyntax(view, solid, i - 1)) ||
              // `= ANY ?`, where `ALL` is one of the words above.
              (Set("any", "some")(text(i - 1)) &&
                solid.lift(i - 2).exists(_.kind == Kind.Operator))
            case _ => false
        ) && !solid
          .lift(i + 1)
          .exists(a => a.kind == Kind.Literal || a.kind == Kind.Number || mark(i + 1))
        Option.unless(fits)("a ? is where DuckDB takes no parameter")
    // `[x FOR x IN ?]` or `[x FOR x, i IN ?]`: this `in` walks a list and compares nothing.
    def comprehension(in: Int): Boolean =
      val names = if text(in - 2) == "," then 3 else 1
      text(in - names - 1) == "for" && {
        var depth = 0
        var j     = in - 1
        while j >= 0 && depth >= 0 do
          text(j) match
            case ")" | "]" | "}" => depth += 1
            case "(" | "[" | "{" => depth -= 1
            case _               =>
          j -= 1
        depth < 0 && text(j + 1) == "["
      }
    if found.isEmpty then Right(Vector.empty)
    else if all.exists(SqlLexer.unterminated(sql, _)) then
      Left("the statement has an unclosed quote or comment")
    else
      solid.indices.iterator.flatMap(bad).nextOption().orElse(refusedCall(sql, solid)) match
        case Some(why) => Left(why)
        case None      =>
          Right(found.map { i =>
            val place =
              if text(i - 1) == "in" && !comprehension(i - 1) then
                if Set("::", "[", "||")(text(i + 1)) then Place.InExpression else Place.InBare
              else if text(i - 1) == "(" && text(i - 2) == "in" && text(i + 1) == ")" &&
                !comprehension(i - 2)
              then Place.InList
              else Place.Scalar
            Mark(solid(i), place)
          })

  private def literal(value: Value): Either[String, String] = value match
    case Value.Null => Right("(NULL)")
    // As DuckDB types a literal: `DATE - ?`, `round(x, ?)` and `lpad(s, ?, '0')` take no BIGINT.
    case Value.Integer(n) =>
      val tpe = if n.isValidInt then "INTEGER" else if n.isValidLong then "BIGINT" else "HUGEINT"
      Right(s"(CAST('$n' AS $tpe))")
    case Value.Bool(b)                      => Right(s"(CAST('$b' AS BOOLEAN))")
    case Value.Decimal(d, precision, scale) =>
      if precision < 1 || precision > 38 || scale < 0 || scale > precision then
        Left(s"a decimal of precision $precision and scale $scale is not supported")
      else Right(s"(CAST('${d.toPlainString}' AS DECIMAL($precision, $scale)))")
    case Value.Real(f)   => Right(s"(CAST('$f' AS FLOAT))")
    case Value.Double(d) => Right(s"(CAST('$d' AS DOUBLE))")
    case Value.Uuid(u)   => Right(s"(CAST('$u' AS UUID))")
    case Value.Time(t)   =>
      if t.getNano % 1000 != 0 then Left("a time value is finer than a microsecond")
      else Right(s"(CAST('${TimeMicros.format(t)}' AS TIME))")
    case Value.TimestampTz(i) =>
      val t = LocalDateTime.ofInstant(i, ZoneOffset.UTC)
      if t.getNano % 1000 != 0 then Left("a timestamp value is finer than a microsecond")
      else inRange(t.toLocalDate).map(_ => s"(CAST('${Micros.format(t)}+00' AS TIMESTAMPTZ))")
    case Value.Text(s) =>
      if s.indexOf('\u0000') >= 0 then Left("a text value holds a NUL character")
      else if !StandardCharsets.UTF_8.newEncoder().canEncode(s) then
        Left("a text value is not valid Unicode")
      // Neither DuckDB nor the gateway's parser reads a backslash in a plain string as an escape.
      else Right("('" + s.replace("'", "''") + "')")
    case Value.Date(d) =>
      inRange(d).map(_ => s"(CAST('$d' AS DATE))")
    case Value.Timestamp(t) =>
      if t.getNano % 1000 != 0 then Left("a timestamp value is finer than a microsecond")
      else inRange(t.toLocalDate).map(_ => s"(CAST('${Micros.format(t)}' AS TIMESTAMP))")
    case Value.Many(values) => list(values).map(l => s"($l)")

  private def list(values: Vector[Value]): Either[String, String] =
    traverse(values)(literal).map(_.mkString("[", ", ", "]"))

  private def written(mark: Mark, value: Value): Either[String, String] = value match
    // In parentheses, `IN ([1])::INTEGER[]` would compare first and cast the answer.
    case Value.Many(values) if mark.place == Place.InExpression => list(values)
    case Value.Many(values) if mark.place != Place.Scalar       =>
      // `NULL IN ()` is NULL. Here it is false, as when DuckDB binds an empty list to `IN ?`.
      if values.isEmpty then
        Right(if mark.place == Place.InBare then "[]" else "SELECT NULL WHERE false")
      else
        traverse(values)(literal).map { all =>
          val items = all.mkString(", ")
          if mark.place == Place.InBare then s"($items)" else items
        }
    case other => literal(other)

  private val Micros     = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss.SSSSSS")
  private val TimeMicros = DateTimeFormatter.ofPattern("HH:mm:ss.SSSSSS")

  private def inRange(d: LocalDate): Either[String, Unit] =
    Either.cond(d.getYear >= 1 && d.getYear <= 9999, (), "a date value is outside years 1 to 9999")

  private[edge] def traverse[A, B](
      in: Vector[A]
  )(f: A => Either[String, B]): Either[String, Vector[B]] =
    in.foldLeft[Either[String, Vector[B]]](Right(Vector.empty))((acc, a) =>
      acc.flatMap(done => f(a).map(done :+ _))
    )

  /** `sql` with each `?` replaced by its value. The result is read back before it is used: every
    * value must come back as what was written, and everything else as the client wrote it.
    */
  def bind(sql: String, values: Seq[Value]): Either[String, String] =
    for
      found <- marks(sql)
      _     <- Either.cond(found.size <= MaxParameters, (), tooManyParameters)
      _     <- Either.cond(
        found.size == values.size,
        (),
        s"the statement takes ${found.size} parameters, ${values.size} were bound"
      )
      literals <- traverse(found.zip(values))(written)
      bound = splice(sql, found.map(_.token).zip(literals))
      _ <- Either.cond(
        bound.length <= MaxStatementChars,
        (),
        "the statement with its values is too long"
      )
      _ <- Either.cond(
        readsBack(sql, found.map(_.token), literals, bound) && gatewayReads(bound, literals),
        (),
        "a value cannot be written safely into this statement"
      )
    yield bound

  private def splice(sql: String, at: Vector[(Token, String)]): String =
    val out  = new StringBuilder
    var from = 0
    at.foreach { (mark, lit) =>
      out.append(sql.substring(from, mark.start)).append(' ').append(lit).append(' ')
      from = mark.end
    }
    out.append(sql.substring(from)).toString

  /** What DuckDB's tokenizer reads of `sql`, its unicode-space pass included. */
  private def seen(sql: String): Vector[(Kind, String)] =
    val view = SqlLexer.keptSpacesRestored(SqlLexer.engineView(sql))
    SqlLexer.tokens(sql).filterNot(_.isTrivia).map(t => t.kind -> view.substring(t.start, t.end))

  private def readsBack(
      sql: String,
      marks: Vector[Token],
      literals: Vector[String],
      bound: String
  ): Boolean =
    val at       = marks.map(_.start).zip(literals).toMap
    val tokens   = SqlLexer.tokens(sql).filterNot(_.isTrivia)
    val expected = tokens.zip(seen(sql)).flatMap { (t, read) =>
      at.get(t.start).fold(Vector(read))(seen)
    }
    seen(bound) == expected

  /** The gateway's metadata filter reads statements with its own parser, and prints what it
    * rewrites from that reading. It must see each written string as one string too, or a value
    * could land outside it. A statement its tokenizer cannot read is one it never rewrites.
    */
  private def gatewayReads(bound: String, literals: Vector[String]): Boolean =
    ai.starlake.sql.ParserInput.renderWithoutTimeTravel(bound).toOption.forall { input =>
      def strings(text: String): Option[Vector[String]] =
        Try {
          val parser = CCJSqlParserUtil.newParser(text)
          Iterator
            .continually(parser.getNextToken())
            .takeWhile(_.kind != CCJSqlParserConstants.EOF)
            .filter(_.kind == CCJSqlParserConstants.S_CHAR_LITERAL)
            .map(_.image)
            .toVector
        }.toOption
      def rendered(l: String) =
        ai.starlake.sql.ParserInput.renderWithoutTimeTravel(l).fold(_ => l, _.text)
      strings(input.text).forall { read =>
        // Each written string, in order: one walk over what was read.
        val rest                        = read.iterator
        def follows(s: String): Boolean =
          var found = false
          while !found && rest.hasNext do found = rest.next() == s
          found
        literals.iterator.flatMap(l => strings(rendered(l)).getOrElse(Vector(l))).forall(follows)
      }
    }

  private val Hidden = "details hidden, the statement had bound values"

  /** An error of a statement that ran with bound values, as history and audit keep it. DuckDB
    * repeats values in many shapes (quoted, cast, cut short), so only the kind of error is kept.
    * QoD's own refusals keep their text ([[hideValues]]).
    */
  def hideError(error: String): String = errorKind(error).fold(Hidden)(kind => s"$kind: $Hidden")

  /** What kind of error DuckDB or QoD says `error` is. */
  def errorKind(error: String): Option[String] = ErrorKind.findFirstIn(error)

  /** `t` as the log keeps the failure of a statement with bound values: the class, the kind and the
    * stack of it and of each cause, never a message, which can repeat a value.
    */
  def withoutMessages(t: Throwable): Throwable = withoutMessages(t, MaxCauses)

  private def withoutMessages(t: Throwable, causes: Int): Throwable =
    val kind  = Option(t.getMessage).flatMap(errorKind).fold("")(k => s" ($k)")
    val cause = Option(t.getCause).filter(_ => causes > 0).map(withoutMessages(_, causes - 1))
    val shown = new RuntimeException(t.getClass.getName + kind, cause.orNull)
    shown.setStackTrace(t.getStackTrace)
    if causes > 0 then
      t.getSuppressed.foreach(s => shown.addSuppressed(withoutMessages(s, causes - 1)))
    shown

  /** The most causes followed: one can name itself. */
  private val MaxCauses = 8

  /** `refusal`, QoD's own, of the client's statement `client` that ran as `bound`, as history and
    * audit keep it: a `?` for each bound value it quotes. It is hidden like any other error when it
    * names a file, and what it repeats of DuckDB's or the gateway's parser always is, as those can
    * cut a value short.
    */
  def hideValues(refusal: String, client: String, bound: String): String =
    if refusal.length > MaxShownRefusal || AbsolutePath.findFirstIn(refusal).isDefined then
      hideError(refusal)
    else
      // Every value but NULL is written as a string of its own.
      val quoted = strings(bound)
        .diff(strings(client))
        .flatMap(s => List(s, s.replace("''", "'")))
        .distinct
        .filter(v => v.exists(Character.isLetterOrDigit) && refusal.contains(v))
        .sortBy(-_.length)
      // A value inside a longer word is that word's own letters.
      def alone(v: String) =
        val before = if inWord(v.head) then "(?<![\\p{L}\\p{N}_])" else ""
        val after  = if inWord(v.last) then "(?![\\p{L}\\p{N}_])" else ""
        before + java.util.regex.Pattern.quote(v) + after
      val shown =
        if quoted.isEmpty then refusal
        else quoted.map(alone).mkString("|").r.replaceAllIn(refusal, "?")
      ParserMessage.findFirstMatchIn(shown) match
        case Some(m)                          => shown.substring(0, m.end) + Hidden
        case None if shown.indexOf('\n') >= 0 => hideError(refusal)
        case None                             => shown

  private def inWord(c: Char): Boolean = Character.isLetterOrDigit(c) || c == '_'

  /** What stands between the quotes of each plain string of `sql`. */
  private def strings(sql: String): Vector[String] =
    SqlLexer
      .tokens(sql)
      .filter(t => t.kind == Kind.Literal && t.end - t.start >= 2 && sql.charAt(t.start) == '\'')
      .map(t => sql.substring(t.start + 1, t.end - 1))

  /** The longest refusal kept: a longer one can only repeat the client's own names. */
  private val MaxShownRefusal = 10000

  /** A URL or an absolute path, as every location a refusal names is written, but for one refused
    * for being relative.
    */
  private val AbsolutePath = "://|(?<![\\p{L}\\p{N}_/])[/\\\\][^\\s/)]".r

  /** What comes before a message of DuckDB's parser or of the gateway's. */
  private val ParserMessage =
    "(?:the statement cannot be screened|the statement does not parse|parse error): ".r

  private val ErrorKind =
    ("access denied|(?:Binder|Catalog|Conversion|Constraint|Invalid Input|Out of Range|Parser|" +
      "IO|HTTP|Permission|Out of Memory|Internal) Error").r

  /** The first row of a bound parameter batch. The batch is the client's own bytes: every offset
    * and length is checked before anything is read or allocated from it.
    */
  def valuesOf(columns: Vector[FieldVector]): Either[String, Vector[Value]] =
    val budget = new Budget
    if columns.size > MaxParameters then Left(tooManyParameters)
    else traverse(columns)(valueOf(_, 0, budget))

  private[edge] val ListOfLists = "a list of lists or structs is not supported"

  private[edge] def tooManyElements = s"one bind takes at most $MaxListElements list elements"

  /** What a 16 byte column says to hold UUIDs. */
  private[edge] val UuidMetadata = Map("ARROW:extension:name" -> "arrow.uuid")

  private[edge] def tooManyParameters = s"a statement takes at most $MaxParameters parameters"

  /** What one bind has used of its limits. */
  private final class Budget:
    var elements: Long = 0L
    var bytes: Long    = 0L

  private val BadOffsets = "a value's offsets are outside its data"

  private def valueOf(vector: FieldVector, row: Int, budget: Budget): Either[String, Value] =
    // A dictionary column holds indexes, which would read as integers.
    if vector.getField.getDictionary != null then
      Left("dictionary encoded parameters are not supported")
    else if row < 0 || row >= vector.getValueCount then Left("a column has no value for the row")
    else
      try
        if vector.isNull(row) then Right(Value.Null)
        else read(vector, row, budget)
      catch case NonFatal(_) => Left("a value could not be read from its Arrow buffers")

  private def read(vector: FieldVector, row: Int, budget: Budget): Either[String, Value] =
    def text(length: Long, bytes: => Array[Byte]): Either[String, Value] =
      if length < 0 then Left(BadOffsets)
      else if length > MaxTextBytes - budget.bytes then
        Left(s"too much text: one bind takes at most $MaxTextBytes bytes")
      else
        budget.bytes += length
        Try(StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString).toOption
          .map(Value.Text(_))
          .toRight("a text value is not valid Unicode")
    def within(from: Long, until: Long, data: ArrowBuf, bytes: => Array[Byte]) =
      if from < 0 || until < from || until > data.capacity then Left(BadOffsets)
      else text(until - from, bytes)
    vector match
      case t: VarCharVector =>
        val offsets = t.getOffsetBuffer
        within(
          offsets.getInt(row * 4L).toLong,
          offsets.getInt((row + 1) * 4L).toLong,
          t.getDataBuffer,
          t.get(row)
        )
      case t: LargeVarCharVector =>
        val offsets = t.getOffsetBuffer
        within(
          offsets.getLong(row * 8L),
          offsets.getLong((row + 1) * 8L),
          t.getDataBuffer,
          t.get(row)
        )
      // A view starts with its length, in its 16 bytes of the view buffer.
      case t: ViewVarCharVector => text(t.getDataBuffer.getInt(row * 16L).toLong, t.get(row))
      case n: UInt8Vector       => Right(Value.Integer(BigInt(n.getObjectNoOverflow(row))))
      case n: BaseIntVector     => Right(Value.Integer(n.getValueAsLong(row)))
      case b: BitVector         => Right(Value.Bool(b.get(row) == 1))
      case f: Float2Vector      => Right(Value.Real(f.getValueAsFloat(row)))
      case f: Float4Vector      => Right(Value.Real(f.get(row)))
      case d: Float8Vector      => Right(Value.Double(d.get(row)))
      case d: DecimalVector     =>
        Right(Value.Decimal(d.getObject(row), d.getPrecision, d.getScale))
      case d: Decimal256Vector =>
        Right(Value.Decimal(d.getObject(row), d.getPrecision, d.getScale))
      // Arrow Java has no UUID vector: the type is a 16 byte column that says what it holds.
      case b: FixedSizeBinaryVector
          if b.getByteWidth == 16 &&
            UuidMetadata.forall((key, value) => b.getField.getMetadata.get(key) == value) =>
        val bytes = ByteBuffer.wrap(b.get(row))
        Right(Value.Uuid(new UUID(bytes.getLong, bytes.getLong)))
      case d: DateDayVector        => Right(Value.Date(LocalDate.ofEpochDay(d.get(row).toLong)))
      case t: TimeSecVector        => Right(Value.Time(time(t.get(row).toLong, ChronoUnit.SECONDS)))
      case t: TimeMilliVector      => Right(Value.Time(time(t.get(row).toLong, ChronoUnit.MILLIS)))
      case t: TimeMicroVector      => Right(Value.Time(time(t.get(row), ChronoUnit.MICROS)))
      case t: TimeNanoVector       => Right(Value.Time(time(t.get(row), ChronoUnit.NANOS)))
      case t: TimeStampSecTZVector => Right(instant(t.get(row), ChronoUnit.SECONDS))
      case t: TimeStampMilliTZVector => Right(instant(t.get(row), ChronoUnit.MILLIS))
      case t: TimeStampMicroTZVector => Right(instant(t.get(row), ChronoUnit.MICROS))
      case t: TimeStampNanoTZVector  => Right(instant(t.get(row), ChronoUnit.NANOS))
      case t: (TimeStampSecVector | TimeStampMilliVector | TimeStampMicroVector |
            TimeStampNanoVector) =>
        Right(Value.Timestamp(t.getObject(row).asInstanceOf[LocalDateTime]))
      case l: ListVector =>
        val offsets = l.getOffsetBuffer
        many(
          l.getDataVector,
          offsets.getInt(row * 4L).toLong,
          offsets.getInt((row + 1) * 4L).toLong,
          budget
        )
      case l: LargeListVector =>
        val offsets = l.getOffsetBuffer
        many(l.getDataVector, offsets.getLong(row * 8L), offsets.getLong((row + 1) * 8L), budget)
      case l: FixedSizeListVector =>
        val size = l.getListSize.toLong
        many(l.getDataVector, row * size, (row + 1) * size, budget)
      case other => Left(s"parameters of type ${other.getField.getType} are not supported")

  /** Refused past one day, where `LocalTime.plus` would wrap around. */
  private def time(value: Long, unit: ChronoUnit): LocalTime =
    LocalTime.ofNanoOfDay(Math.multiplyExact(value, unit.getDuration.toNanos))

  private def instant(value: Long, unit: ChronoUnit): Value =
    Value.TimestampTz(Instant.EPOCH.plus(value, unit))

  private def many(
      data: FieldVector,
      from: Long,
      until: Long,
      budget: Budget
  ): Either[String, Value] =
    if from < 0 || until < from || until > data.getValueCount then
      Left("a list's offsets are outside its values")
    else if until - from > MaxListElements - budget.elements then Left(tooManyElements)
    else if !data.getField.getChildren.isEmpty then Left(ListOfLists)
    else
      budget.elements += until - from
      val items = Vector.newBuilder[Value]
      var i     = from.toInt
      var error = Option.empty[String]
      while error.isEmpty && i < until do
        valueOf(data, i, budget) match
          case Right(value) => items += value
          case Left(why)    => error = Some(why)
        i += 1
      error.toLeft(Value.Many(items.result()))
