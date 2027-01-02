package ai.starlake.quack.edge

import ai.starlake.quack.edge.BoundStatement.Value
import ai.starlake.quack.edge.authz.AccessLog
import ai.starlake.quack.edge.meta.{MetadataFilterOutcome, MetadataFilterRewriter}
import ai.starlake.quack.ondemand.InProcessDuckDb
import ai.starlake.quack.ondemand.rbac.EffectiveSet
import ai.starlake.quack.ondemand.state.{RbacUser, RolePermission}
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.*
import org.apache.arrow.vector.complex.{LargeListVector, ListVector}
import org.apache.arrow.vector.dictionary.DictionaryEncoder
import org.apache.arrow.vector.types.pojo.{ArrowType, DictionaryEncoding, FieldType}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.charset.StandardCharsets
import java.sql.{Connection, DriverManager}
import java.time.{Instant, LocalDate, LocalDateTime, LocalTime}
import scala.jdk.CollectionConverters.*

/** The one place a bound value becomes SQL. What it writes is read back by an in-process DuckDB. */
class BoundStatementSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll:

  private var duck: Connection = null

  override def beforeAll(): Unit =
    Class.forName("org.duckdb.DuckDBDriver")
    duck = DriverManager.getConnection("jdbc:duckdb:", InProcessDuckDb.properties)

  override def afterAll(): Unit = if duck != null then duck.close()

  private def rows(sql: String): List[List[String]] =
    val st = duck.createStatement()
    try
      val rs  = st.executeQuery(sql)
      val n   = rs.getMetaData.getColumnCount
      val out = List.newBuilder[List[String]]
      while rs.next() do out += (1 to n).toList.map(rs.getString)
      out.result()
    finally st.close()

  private def bind(sql: String, values: Value*): String =
    BoundStatement.bind(sql, values).fold(why => fail(why), identity)

  private val hostile = List(
    "",
    "'",
    "''",
    "' OR 1=1 --",
    "\\",
    "\\'",
    "\\\\'",
    "a\\",
    "a\\' ; DROP TABLE t; --",
    "E'x'",
    "/* x */",
    "*/",
    "--",
    "?",
    "$1",
    "$$",
    "$q$x$q$",
    "\"",
    "`",
    ";",
    "\n\r\t",
    "\n\n\n",
    "\u00a0",
    "\u200b\ufeff\u3000",
    "\u0001\u001b",
    "\ud83d\ude00",
    "\u00e9",
    "\u02bc\u2019\uff07",
    "%s ${x} {x}",
    "x" * 100000
  )

  /** Statements whose own quotes and comments could shift where a value's quotes pair up. */
  private val carriers = List(
    "SELECT ? AS v",
    "SELECT ? AS v, 'it''s ?' AS q /* don't ? */ -- ?\n",
    "SELECT ? AS v /* ' /* \" */ $$ */, 1 AS \"?'\"",
    "SELECT $$ ' ? $$ AS q, ? AS v",
    "SELECT E'\\' ?' AS q, ? AS v"
  )

  "A bound text" should "read back as itself from DuckDB, or be refused" in {
    var written = 0
    for carrier <- carriers; text <- hostile do
      BoundStatement.bind(carrier, List(Value.Text(text))) match
        case Right(sql) =>
          val st = duck.createStatement()
          try
            val rs = st.executeQuery(sql)
            rs.next() shouldBe true
            withClue(s"$carrier / $text: ")(rs.getString("v") shouldBe text)
            written += 1
          finally st.close()
        case Left(why) => why should include("cannot be written safely")
    written should be >= (hostile.size * 3)
  }

  it should "read back from random quoting characters" in {
    val alphabet = Vector("'", "\\", "\"", "$", "-", "/", "*", "?", ";", "\n", " ", "\u00a0", "a")
    val random   = new scala.util.Random(489)
    for _ <- 1 to 2000 do
      val text = List.fill(random.nextInt(12))(alphabet(random.nextInt(alphabet.size))).mkString
      val sql  = bind("SELECT ? AS v, 1 AS after", Value.Text(text))
      withClue(sql)(rows(sql) shouldBe List(List(text, "1")))
  }

  it should "be refused when it holds NUL or half a character" in {
    for text <- List("a\u0000b", "\ud83d", "\ude00") do
      BoundStatement.bind("SELECT ?", List(Value.Text(text))).isLeft shouldBe true
  }

  "Other values" should "keep their type" in {
    val sql = bind(
      "SELECT typeof(?), typeof(?), typeof(?), ? IS NULL",
      Value.Integer(Long.MinValue),
      Value.Date(LocalDate.parse("2026-01-02")),
      Value.Timestamp(LocalDateTime.parse("2026-01-02T03:04:05.000006")),
      Value.Null
    )
    rows(sql) shouldBe List(List("BIGINT", "DATE", "TIMESTAMP", "true"))
    rows(bind("SELECT 5 -?", Value.Integer(-5))) shouldBe List(List("10"))
  }

  private def decimal(text: String, precision: Int, scale: Int): Value =
    Value.Decimal(new java.math.BigDecimal(text), precision, scale)

  it should "come back as the value and type that were bound" in {
    val uuid = java.util.UUID.fromString("00000000-0000-0000-0000-0000000000ff")
    for (value, tpe, sql) <- List(
        (Value.Bool(true), "BOOLEAN", "true"),
        (Value.Bool(false), "BOOLEAN", "false"),
        (Value.Real(0.1f), "FLOAT", "0.1::FLOAT"),
        (Value.Real(Float.MaxValue), "FLOAT", "3.4028235e38::FLOAT"),
        (Value.Double(-0.1), "DOUBLE", "-0.1::DOUBLE"),
        (Value.Double(1e300), "DOUBLE", "1e300"),
        (Value.Double(scala.Double.MinPositiveValue), "DOUBLE", "4.9e-324"),
        (Value.Double(scala.Double.NaN), "DOUBLE", "'nan'::DOUBLE"),
        (Value.Double(scala.Double.NegativeInfinity), "DOUBLE", "'-inf'::DOUBLE"),
        (decimal("1.50", 3, 2), "DECIMAL(3,2)", "1.50"),
        (decimal("-0.01", 10, 2), "DECIMAL(10,2)", "-0.01"),
        (decimal("1E+2", 3, 0), "DECIMAL(3,0)", "100"),
        (decimal("9" * 38, 38, 0), "DECIMAL(38,0)", s"'${"9" * 38}'::DECIMAL(38, 0)"),
        (Value.Time(LocalTime.parse("03:04:05.000006")), "TIME", "TIME '03:04:05.000006'"),
        (Value.Time(LocalTime.MIDNIGHT), "TIME", "TIME '00:00:00'"),
        (
          Value.TimestampTz(Instant.parse("2026-01-02T03:04:05.000006Z")),
          "TIMESTAMP WITH TIME ZONE",
          "TIMESTAMPTZ '2026-01-02 04:04:05.000006+01'"
        ),
        (Value.Uuid(uuid), "UUID", s"'$uuid'::UUID")
      )
    do
      withClue(s"$value: ") {
        rows(
          bind(s"SELECT typeof(?), ? = $sql, $sql IN ?", value, value, Value.Many(Vector(value)))
        )
          .shouldBe(List(List(tpe, "true", "true")))
      }
  }

  it should "be refused when DuckDB has no such type" in {
    for v <- List(
        decimal("1", 39, 0),
        decimal("1", 3, -2),
        decimal("1", 3, 4),
        Value.Time(LocalTime.ofNanoOfDay(1)),
        Value.TimestampTz(Instant.ofEpochSecond(0, 1)),
        Value.TimestampTz(Instant.parse("+10000-01-01T00:00:00Z"))
      )
    do withClue(v)(BoundStatement.bind("SELECT ?", List(v)).isLeft shouldBe true)
  }

  "A whole number" should "be an INTEGER when it fits, and a wider type when not" in {
    for (n, tpe) <- List[(BigInt, String)](
        BigInt(0)                   -> "INTEGER",
        BigInt(Int.MaxValue.toLong) -> "INTEGER",
        BigInt(Int.MinValue.toLong) -> "INTEGER",
        BigInt(Int.MaxValue + 1L)   -> "BIGINT",
        BigInt(Int.MinValue - 1L)   -> "BIGINT",
        BigInt(Long.MaxValue)       -> "BIGINT",
        BigInt(Long.MaxValue) + 1   -> "HUGEINT"
      )
    do
      rows(bind("SELECT typeof(?), ?", Value.Integer(n), Value.Integer(n))) shouldBe
        List(List(tpe, n.toString))
  }

  it should "go where DuckDB takes an INTEGER only" in {
    rows(
      bind(
        "SELECT DATE '2026-01-08' - ?, round(1.2345::DECIMAL(9, 4), ?), lpad('5', ?, '0')",
        Value.Integer(7),
        Value.Integer(2),
        Value.Integer(3)
      )
    ) shouldBe List(List("2026-01-01", "1.23", "005"))
    rows(
      bind(
        "SELECT 5000000000 IN ?",
        Value.Many(Vector(Value.Integer(1), Value.Integer(5000000000L)))
      )
    ) shouldBe List(List("true"))
  }

  "A ? DuckDB takes" should "be taken here too" in {
    val one     = Value.Integer(1)
    val queries = List(
      "SELECT * FROM t JOIN (SELECT * FROM u WHERE id = ?) b ON t.id = b.id"             -> one,
      "SELECT * FROM t a LEFT JOIN (SELECT * FROM u WHERE id = ?) b USING (id)"          -> one,
      "SELECT * FROM \"t\" JOIN (SELECT * FROM u WHERE id = ?) b USING (id)"             -> one,
      "SELECT * FROM (SELECT * FROM t) JOIN (SELECT * FROM u WHERE id = ?) b USING (id)" -> one,
      "SELECT * FROM t CROSS JOIN (SELECT ? AS z) b"                                     -> one,
      "SELECT * FROM t JOIN (u JOIN (SELECT ? AS id) v USING (id)) ON t.id = u.id"       -> one,
      "SELECT id FROM t QUALIFY (row_number() OVER (ORDER BY id) = ?)"                   -> one,
      "SELECT id FROM t QUALIFY ? = row_number() OVER (ORDER BY id)"                     -> one,
      "SELECT INTERVAL (?) DAY"                                                          -> one,
      "SELECT ts - INTERVAL (?) DAY FROM t"                                              -> one,
      "SELECT ts AT TIME ZONE ? FROM t"                                     -> Value.Text("UTC"),
      "SELECT ts AT TIME ZONE (?) FROM t"                                   -> Value.Text("UTC"),
      "SELECT ifnull(s, ?) FROM t"                                          -> Value.Text("x"),
      "SELECT try(id / ?) FROM t"                                           -> one,
      "SELECT trim(BOTH ? FROM s) FROM t"                                   -> Value.Text("x"),
      "SELECT overlay(s PLACING ? FROM 1) FROM t"                           -> Value.Text("x"),
      "SELECT count(*) FROM t GROUP BY ROLLUP (id + ?)"                     -> one,
      "SELECT count(*) FROM t GROUP BY CUBE (id + ?)"                       -> one,
      "SELECT count(*) FROM t GROUP BY GROUPING SETS ((id), (id + ?))"      -> one,
      "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY id + ?) FROM t"   -> one,
      "SELECT ARRAY(SELECT id FROM t WHERE id = ?)"                         -> one,
      "SELECT * FROM range(?)"                                              -> one,
      "SELECT * FROM generate_series(?, 3)"                                 -> one,
      "SELECT * FROM generate_series(DATE '2026-01-01', ?, INTERVAL 1 DAY)" -> Value.Date(
        LocalDate.parse("2026-01-03")
      ),
      "SELECT * FROM repeat(?, 2)"     -> Value.Text("x"),
      "SELECT repeat(s, ?) FROM t"     -> one,
      "SELECT * FROM t, range(?) r(n)" -> one,
      "SELECT * FROM unnest([?, 2])"   -> one,
      "SELECT unnest([?, 2])"          -> one,
      "SELECT value FROM json_each(?)" -> Value.Text("[1, 2]")
    )
    val st = duck.createStatement()
    try
      st.execute("CREATE OR REPLACE TEMP TABLE t(id INTEGER, s VARCHAR, ts TIMESTAMP)")
      st.execute("CREATE OR REPLACE TEMP TABLE u(id INTEGER)")
      st.execute("INSERT INTO t VALUES (1, 'axa', '2026-01-01')")
      st.execute("INSERT INTO u VALUES (1)")
      for (sql, value) <- queries do
        withClue(sql) {
          duck.prepareStatement(sql).close()
          rows(bind(sql, value)) should not be empty
        }
    finally st.close()
  }

  it should "be refused outside what SQL can hold" in {
    for v <- List(
        Value.Date(LocalDate.ofEpochDay(-2000000)),
        Value.Date(LocalDate.of(10000, 1, 1)),
        Value.Timestamp(LocalDateTime.parse("2026-01-02T03:04:05.000000001"))
      )
    do BoundStatement.bind("SELECT ?", List(v)).isLeft shouldBe true
  }

  "A text" should "compare with a date as a literal does" in {
    rows(
      bind("SELECT DATE '2026-01-02' = ?, 7 = ?", Value.Text("2026-01-02"), Value.Text("7"))
    ) shouldBe List(List("true", "true"))
  }

  "A value" should "never be read as a table, an alias or a key" in {
    for sql <- List(
        "SELECT * FROM ?",
        "SELECT * FROM t, ?",
        "SELECT * FROM t JOIN ? USING (a)",
        "SELECT ?: 1",
        "SELECT {?: 1}"
      )
    do
      BoundStatement.bind(sql, List(Value.Text("x.csv"))).foreach { bound =>
        val e = intercept[java.sql.SQLException](rows(bound))
        e.getMessage should include("Parser Error")
      }
  }

  "A ? DuckDB would not take" should "be refused" in {
    for sql <- List(
        "SELECT e?",
        "SELECT count ?",
        "SELECT DATE ?",
        "SELECT zone ?",
        "SELECT 'a'\n?",
        "SELECT x ?",
        "SELECT ?1",
        "SELECT ? 'b'",
        "SELECT ??",
        "SELECT $1, ?",
        "SELECT ?; SELECT 1",
        "SELECT ? /* open",
        "SELECT ?, 'open",
        "SELECT 1::?"
      )
    do withClue(sql)(BoundStatement.bind(sql, List(Value.Text("a"))).isLeft shouldBe true)
  }

  it should "not be counted in a literal, a quoted name or a comment" in {
    BoundStatement.parameterCount("SELECT '?', \"?\", `?`, $$?$$ /* ? */ -- ?") shouldBe 0
    bind("SELECT ? ;", Value.Integer(1)) should endWith(";")
  }

  "A list" should "fill IN ? and IN (?)" in {
    val two = Value.Many(Vector(Value.Integer(1), Value.Text("2")))
    rows(bind("SELECT 2 IN ?, 3 NOT IN (?)", two, two)) shouldBe List(List("true", "true"))
  }

  it should "match nothing in IN when it is empty, and everything in NOT IN" in {
    val empty = Value.Many(Vector.empty)
    val t     = "FROM (VALUES (1, 'a'), (2, NULL)) t(i, s)"
    for in <- List("IN ?", "IN (?)", "IN ( /* none */ ? )") do
      withClue(in) {
        rows(bind(s"SELECT i $t WHERE s $in", empty)) shouldBe Nil
        rows(bind(s"SELECT i $t WHERE i $in OR i = 2", empty)) shouldBe List(List("2"))
        rows(bind(s"SELECT i $t WHERE s NOT $in ORDER BY i", empty)) shouldBe
          List(List("1"), List("2"))
        rows(bind(s"SELECT s $in $t ORDER BY i", empty)) shouldBe
          List(List("false"), List("false"))
      }
  }

  it should "follow ANY, SOME and ALL without parentheses" in {
    val a = Value.Many(Vector(Value.Text("a")))
    for (sql, out) <- List(
        "'a' = ANY ?"  -> "true",
        "'b' = SOME ?" -> "false",
        "'b' <> ALL ?" -> "true"
      )
    do withClue(sql)(rows(bind(s"SELECT $sql", a)) shouldBe List(List(out)))
    for sql <- List("SELECT any ?", "SELECT 1 AS some ?", "SELECT t.any ? FROM t") do
      withClue(sql)(BoundStatement.bind(sql, List(a)).isLeft shouldBe true)
  }

  it should "be one list value anywhere else, an empty one too" in {
    val ab    = Value.Many(Vector(Value.Text("a"), Value.Text("b")))
    val empty = Value.Many(Vector.empty)
    val t     = "FROM (VALUES (1, 'a'), (2, 'b'), (3, 'c')) t(i, s)"
    def picked(where: String, values: Value*): List[String] =
      rows(bind(s"SELECT i $t WHERE $where ORDER BY i", values*)).map(_.head)
    picked("list_contains(?, s)", ab) shouldBe List("1", "2")
    picked("s = ANY (?)", ab) shouldBe List("1", "2")
    picked("s = ANY (?)", empty) shouldBe Nil
    picked("len(?) = 0 OR list_contains(?, s)", empty, empty) shouldBe List("1", "2", "3")
    picked("len(?) = 0 OR list_contains(?, s)", ab, ab) shouldBe List("1", "2")
    val byCase = "list_contains(CASE ? WHEN 'name' THEN ? ELSE ? END, s)"
    picked(byCase, Value.Text("name"), ab, empty) shouldBe List("1", "2")
    picked(byCase, Value.Text("other"), ab, empty) shouldBe Nil
    rows(bind("SELECT * FROM unnest(?)", ab)) shouldBe List(List("a"), List("b"))
  }

  it should "keep the type and the text of its elements" in {
    val dates = Value.Many(Vector(Value.Date(LocalDate.of(2024, 1, 2)), Value.Null))
    rows(bind("SELECT typeof(?), len(?)", dates, dates)) shouldBe List(List("DATE[]", "2"))
    for text <- hostile.filterNot(_.exists(_ == '\u0000')) do
      withClue(text)(
        rows(bind("SELECT (?)[2]", Value.Many(Vector(Value.Text("x"), Value.Text(text))))) shouldBe
          List(List(text))
      )
  }

  it should "not be read where a table is named" in {
    val file = Value.Many(Vector(Value.Text("x.csv")))
    a[java.sql.SQLException] should be thrownBy rows(bind("SELECT * FROM ?", file))
    a[java.sql.SQLException] should be thrownBy rows(bind("SELECT 1 UNION SELECT * FROM (?)", file))
  }

  it should "be walked by a list comprehension" in {
    val ab    = Value.Many(Vector(Value.Text("a"), Value.Text("b")))
    val empty = Value.Many(Vector.empty)
    for (sql, out) <- List(
        "[x || '!' FOR x IN ?]"             -> List("[a!, b!]", "[]"),
        "[x FOR x IN (?)]"                  -> List("[a, b]", "[]"),
        "[x FOR x, i IN ? IF i > 1]"        -> List("[b]", "[]"),
        "[upper(x) FOR x IN ? IF x <> 'a']" -> List("[B]", "[]")
      )
    do
      withClue(sql) {
        List(ab, empty).map(l =>
          rows(bind(s"SELECT CAST($sql AS VARCHAR)", l)).head.head
        ) shouldBe out
      }
    // The second IN compares.
    rows(bind("SELECT len([x FOR x IN ? IF x IN ?])", ab, ab)) shouldBe List(List("2"))
  }

  it should "be cast, cut or joined after IN" in {
    val one   = Value.Many(Vector(Value.Text("1"), Value.Text("2")))
    val empty = Value.Many(Vector.empty)
    val t     = "FROM (VALUES (1), (2), (3)) t(i)"
    for (in, some, none) <- List(
        ("IN ?::INTEGER[]", List("1", "2"), Nil),
        ("IN CAST(? AS INTEGER[])", List("1", "2"), Nil),
        ("NOT IN ?::INTEGER[]", List("3"), List("1", "2", "3"))
      )
    do
      withClue(in) {
        rows(bind(s"SELECT i $t WHERE i $in ORDER BY i", one)).map(_.head) shouldBe some
        rows(bind(s"SELECT i $t WHERE i $in ORDER BY i", empty)).map(_.head) shouldBe none
      }
    rows(bind("SELECT '1' IN ?[2:2], '3' IN ? || ['3']", one, one)) shouldBe
      List(List("false", "true"))
  }

  private val filter = new MetadataFilterRewriter(enabled = true, opaTenant = _ => false)
  private val alice  = EffectiveSet(
    RbacUser("u", Some("acme"), "alice", "user"),
    Nil,
    Nil,
    List(RolePermission("p", "r", "db", "main", "docs", "RO")),
    Nil
  )
  private val ctx = ai.starlake.quack.edge.cls.SchemaContext(Some("db"), Some("main"), Set.empty)

  "The metadata filter" should "read a listing with a list in it, an empty one too" in {
    val one = Value.Many(Vector(Value.Text("docs")))
    for
      where <- List("IN ?", "IN (?)", "NOT IN ?", "= ANY ?", "= ANY (?)")
      list  <- List(one, Value.Many(Vector.empty))
    do
      val sql =
        bind(s"SELECT count(*) FROM information_schema.tables WHERE table_name $where", list)
      withClue(sql) {
        filter.rewrite(sql, alice, ctx) match
          case MetadataFilterOutcome.Rewritten(out) => rows(out) should have size 1
          case other                                => fail(other.toString)
      }
  }

  it should "leave the values it rewrites around as written" in {
    for text <- List("a\\", "\\' UNION SELECT 1 --", "x'y", "$$", "information", "\n\n\n") do
      val sql = bind(
        "SELECT ? AS v, count(*) AS n FROM information_schema.tables WHERE table_name <> ?",
        Value.Text(text),
        Value.Text(text)
      )
      filter.rewrite(sql, alice, ctx) match
        case MetadataFilterOutcome.Rewritten(out) =>
          withClue(out)(rows(out).map(_.head) shouldBe List(text))
        case MetadataFilterOutcome.Denied(_)   => ()
        case MetadataFilterOutcome.Passthrough => fail(s"unfiltered: $sql")
  }

  "A statement the gateway's parser would read otherwise" should "be refused" in {
    // jsqlparser takes the backslash for an escape, so the value's quote would close its string.
    val sql = "SELECT 'C:\\' AS root, ? AS v FROM information_schema.tables"
    BoundStatement.bind(sql, List(Value.Text(" UNION SELECT 1 --"))) match
      case Left(why)  => why should include("cannot be written safely")
      case Right(out) =>
        filter.rewrite(out, alice, ctx) should not be MetadataFilterOutcome.Passthrough
  }

  "A hidden error" should "keep its kind only" in {
    BoundStatement.hideError("Conversion Error: invalid date \"s3cret\"\nLINE 1: 's3cret'") shouldBe
      "Conversion Error: details hidden, the statement had bound values"
    BoundStatement.hideError("access denied: s3cret") shouldBe
      "access denied: details hidden, the statement had bound values"
    BoundStatement.hideError("s3cret") shouldBe "details hidden, the statement had bound values"
  }

  "A failure without its messages" should "keep the class, stack and kind of each cause" in {
    val cause = new IllegalStateException("Binder Error: hidden-value-7")
    val why   = new RuntimeException("hidden-value-7", cause)
    why.addSuppressed(new java.io.IOException("hidden-value-7"))
    val shown = BoundStatement.withoutMessages(why)
    val text  = new java.io.StringWriter
    shown.printStackTrace(new java.io.PrintWriter(text))
    text.toString should not include "hidden-value-7"
    text.toString should (include("java.lang.RuntimeException") and
      include("java.lang.IllegalStateException (Binder Error)") and include("java.io.IOException"))
    shown.getStackTrace shouldBe why.getStackTrace
    shown.getCause.getStackTrace shouldBe cause.getStackTrace
    // One that names itself as a cause ends.
    val loop = new RuntimeException("a")
    loop.initCause(new RuntimeException("b", loop))
    BoundStatement.withoutMessages(loop).getMessage shouldBe "java.lang.RuntimeException"
  }

  "An access record" should "say values were bound and keep the rest" in {
    val refused = AccessLog.refusedRecord(
      AccessLog.Refusal(AccessLog.Rule.FileLocation, location = Some("s3://acme/x.csv")),
      Nil,
      List("""{"location":"s3://acme/y.csv"}"""),
      false
    )
    val marked = AccessLog.markBound(refused)
    marked should include("\"boundValues\":true")
    marked should include("s3://acme/x.csv")
    marked should include("s3://acme/y.csv")
  }

  private def why(sql: String): String =
    BoundStatement
      .bind(sql, Vector.fill(BoundStatement.parameterCount(sql))(Value.Text("x")))
      .left
      .getOrElse(fail(s"accepted: $sql"))

  "A value" should "not be an argument of anything that chooses what is read" in {
    val refused = List(
      "SELECT * FROM read_csv(?)",
      "SELECT * FROM READ_CSV (?)",
      "SELECT * FROM \"read_csv\"(?)",
      "SELECT * FROM system.main.read_csv(?)",
      "SELECT * FROM read_csv /* c */ (?)",
      "SELECT * FROM read_csv(coalesce(?, 'x.csv'))",
      "SELECT * FROM read_csv(['x.csv', ?])",
      "SELECT * FROM read_csv('x.csv', header => ?)",
      "SELECT * FROM read_csv((SELECT ?))",
      "SELECT * FROM t, LATERAL read_csv(concat(t.a, ?))",
      "SELECT (SELECT count(*) FROM read_parquet(?))",
      "WITH c AS (SELECT * FROM read_text(?)) SELECT * FROM c",
      "SELECT * FROM glob(?)",
      "SELECT * FROM query(?)",
      "SELECT * FROM query_table(?)",
      "SELECT * FROM x: read_csv(?)",
      "SELECT * FROM read_csv(range(?))",
      "SELECT * FROM glob(repeat('x', ?))",
      "SELECT * FROM my_macro(?)",
      "SELECT my_function(?)",
      "SELECT * FROM \"in\"(?)",
      "SELECT * FROM join(?)",
      "SELECT * FROM t, join(?)",
      "SELECT * FROM t JOIN join(?) ON true",
      "SELECT * FROM t JOIN \"join\"(?) ON true",
      "SELECT * FROM main.join(?)",
      "SELECT * FROM join((SELECT ?))",
      "SELECT * FROM x: join(?)",
      "SELECT zone(?)",
      "SELECT * FROM zone(?)",
      "SELECT * FROM t JOIN ifnull(?) ON true",
      "SELECT * FROM try(?)",
      "SELECT * FROM main.any(?)",
      "SELECT * FROM rollup(?)",
      "SELECT * FROM t ORDER BY cube(?)",
      "SELECT sets(?)"
    )
    for sql <- refused do withClue(sql)(why(sql) should include("a value cannot choose"))
  }

  it should "not reach a function that takes a name through a column" in {
    val refused = List(
      "SELECT getvariable(t.f) FROM (SELECT ? AS f) t",
      "SELECT nextval(f) FROM (SELECT ? AS f) t",
      "SELECT (?).nextval()",
      "SELECT current_setting(?)",
      "SELECT getenv(?)",
      "SELECT json_serialize_sql(f) FROM (SELECT ? AS f) t"
    )
    for sql <- refused do
      withClue(sql)(why(sql) should include("cannot be bound to a statement that calls"))
  }

  it should "still go where an ordinary expression takes it" in {
    val allowed = List(
      "SELECT lower(?), coalesce(?, 'a'), CAST(? AS VARCHAR), nullif(?, '')",
      "SELECT count(*) FILTER (WHERE ? = 'x') OVER (PARTITION BY ?)",
      "SELECT * FROM read_csv('x.csv') WHERE upper(a) = upper(?)",
      "SELECT * FROM (SELECT ? AS a) t WHERE a IN (?) AND EXISTS (SELECT ?)",
      "WITH c AS (SELECT ?) SELECT * FROM c"
    )
    for sql <- allowed do
      withClue(sql) {
        BoundStatement
          .bind(sql, Vector.fill(BoundStatement.parameterCount(sql))(Value.Text("x")))
          .map(_ => ()) shouldBe Right(())
      }
  }

  "Binding at the limits" should "take time in proportion to the statement" in {
    val values =
      Value.Many(Vector.tabulate(BoundStatement.MaxListElements)(i => Value.Text(s"v$i")))
    val strings = Iterator.fill(600000)("'a'").mkString(", ")
    val sql     = s"SELECT * FROM t WHERE x IN ? AND y IN ($strings)"
    val started = System.nanoTime()
    val out     = bind(sql, values)
    val seconds = (System.nanoTime() - started) / 1e9
    out.length should be > (1 << 20)
    info(f"$seconds%.1f s for ${out.length} characters")
    seconds should be < 20.0
  }

  /** `column` alone in a batch of one row, as its buffers say, however wrong they are. */
  private def decoded(column: RootAllocator => FieldVector): Either[String, Vector[Value]] =
    val allocator = new RootAllocator()
    val vector    = column(allocator)
    val root      = new VectorSchemaRoot(List(vector).asJava)
    try BoundStatement.valuesOf(root.getFieldVectors.asScala.toVector)
    finally
      vector.close()
      allocator.close()

  private def refusal(column: RootAllocator => FieldVector): String =
    decoded(column).left.getOrElse(fail("accepted"))

  /** The value of a one row `vector` that `set` filled. */
  private def one[V <: FieldVector](make: RootAllocator => V)(set: V => Unit): Value =
    decoded { a =>
      val v = make(a)
      v.allocateNew()
      set(v)
      v.setValueCount(1)
      v
    }.fold(why => fail(why), _.head)

  "Each Arrow type" should "be read as the value it holds" in {
    val micros = 11045000006L
    one(new BitVector("p", _))(_.setSafe(0, 1)) shouldBe Value.Bool(true)
    one(new BitVector("p", _))(_.setSafe(0, 0)) shouldBe Value.Bool(false)
    one(new TinyIntVector("p", _))(_.setSafe(0, -1)) shouldBe Value.Integer(-1)
    one(new UInt1Vector("p", _))(_.setSafe(0, 255)) shouldBe Value.Integer(255)
    one(new UInt2Vector("p", _))(_.setSafe(0, 65535)) shouldBe Value.Integer(65535)
    one(new UInt4Vector("p", _))(_.setSafe(0, -1)) shouldBe Value.Integer(4294967295L)
    one(new UInt8Vector("p", _))(_.setSafe(0, -1L)) shouldBe
      Value.Integer(BigInt("18446744073709551615"))
    one(new Float4Vector("p", _))(_.setSafe(0, 1.5f)) shouldBe Value.Real(1.5f)
    one(new Float8Vector("p", _))(_.setSafe(0, 1.5)) shouldBe Value.Double(1.5)
    val price = new java.math.BigDecimal("-1.50")
    one(new DecimalVector("p", _, 10, 2))(_.setSafe(0, price)) shouldBe Value.Decimal(price, 10, 2)
    one(new Decimal256Vector("p", _, 10, 2))(_.setSafe(0, price)) shouldBe
      Value.Decimal(price, 10, 2)
    val time = Value.Time(LocalTime.parse("03:04:05"))
    one(new TimeSecVector("p", _))(_.setSafe(0, 11045)) shouldBe time
    one(new TimeMilliVector("p", _))(_.setSafe(0, 11045000)) shouldBe time
    one(new TimeMicroVector("p", _))(_.setSafe(0, micros)) shouldBe
      Value.Time(LocalTime.parse("03:04:05.000006"))
    one(new TimeNanoVector("p", _))(_.setSafe(0, 11045000000000L)) shouldBe time
    val at = Value.TimestampTz(Instant.parse("1970-01-01T03:04:05Z"))
    one(new TimeStampSecTZVector("p", _, "UTC"))(_.setSafe(0, 11045L)) shouldBe at
    one(new TimeStampMilliTZVector("p", _, "Europe/Paris"))(_.setSafe(0, 11045000L)) shouldBe at
    one(new TimeStampMicroTZVector("p", _, "+10:00"))(_.setSafe(0, 11045000000L)) shouldBe at
    one(new TimeStampNanoTZVector("p", _, "UTC"))(_.setSafe(0, 11045000000000L)) shouldBe at
  }

  it should "be refused when its number is outside the type" in {
    def refusedOne[V <: FieldVector](make: RootAllocator => V)(set: V => Unit): String =
      refusal { a =>
        val v = make(a)
        v.allocateNew()
        set(v)
        v.setValueCount(1)
        v
      }
    refusedOne(new TimeSecVector("p", _))(_.setSafe(0, 86400)) should include("could not be read")
    refusedOne(new TimeMicroVector("p", _))(_.setSafe(0, -1L)) should include("could not be read")
    refusedOne(new TimeStampSecTZVector("p", _, "UTC"))(_.setSafe(0, Long.MaxValue)) should
      include("could not be read")
  }

  private def bytes16(metadata: Map[String, String]): RootAllocator => FieldVector = a =>
    val tpe = new FieldType(true, new ArrowType.FixedSizeBinary(16), null, metadata.asJava)
    val v   = new FixedSizeBinaryVector("p", tpe, a)
    v.allocateNew()
    v.setSafe(0, Array.tabulate[Byte](16)(i => (i + 240).toByte))
    v.setValueCount(1)
    v

  "Sixteen bytes" should "be a UUID only when the column says so" in {
    decoded(bytes16(Map("ARROW:extension:name" -> "arrow.uuid"))) shouldBe
      Right(Vector(Value.Uuid(java.util.UUID.fromString("f0f1f2f3-f4f5-f6f7-f8f9-fafbfcfdfeff"))))
    refusal(bytes16(Map.empty)) should include("are not supported")
  }

  private def texts(allocator: RootAllocator, values: String*): VarCharVector =
    val c = new VarCharVector("p", allocator)
    c.allocateNew()
    values.zipWithIndex.foreach((v, i) => c.setSafe(i, v.getBytes(StandardCharsets.UTF_8)))
    c.setValueCount(values.size)
    c

  private def list(allocator: RootAllocator, size: Int): ListVector =
    val l = ListVector.empty("p", allocator)
    l.addOrGetVector[BigIntVector](FieldType.nullable(new ArrowType.Int(64, true)))
    l.allocateNew()
    val data = l.getDataVector.asInstanceOf[BigIntVector]
    l.startNewValue(0)
    for i <- 0 until size do data.setSafe(i, i.toLong)
    l.endValue(0, size)
    data.setValueCount(size)
    l.setValueCount(1)
    l

  private def largeList(allocator: RootAllocator, from: Long, until: Long): LargeListVector =
    val l = LargeListVector.empty("p", allocator)
    l.addOrGetVector[BigIntVector](FieldType.nullable(new ArrowType.Int(64, true)))
    l.allocateNew()
    val data = l.getDataVector.asInstanceOf[BigIntVector]
    l.startNewValue(0)
    for i <- 0 until 4 do data.setSafe(i, i.toLong)
    l.endValue(0, 4)
    data.setValueCount(4)
    l.setValueCount(1)
    l.getOffsetBuffer.setLong(0, from)
    l.getOffsetBuffer.setLong(8, until)
    l

  "A batch with wrong offsets" should "be refused before anything is read with them" in {
    for (from, until) <- List(0 -> Int.MaxValue, 0 -> 5000000, -3 -> 2, 3 -> 1, 0 -> -1) do
      withClue(s"list $from..$until: ") {
        refusal { a =>
          val l = list(a, 4)
          l.getOffsetBuffer.setInt(0, from)
          l.getOffsetBuffer.setInt(4, until)
          l
        } should include("offsets")
      }
      withClue(s"text $from..$until: ") {
        refusal { a =>
          val t = texts(a, "abcd")
          t.getOffsetBuffer.setInt(0, from)
          t.getOffsetBuffer.setInt(4, until)
          t
        } should (include("offsets") or include("too much text"))
      }
  }

  it should "not have a long offset cut to an int" in {
    refusal(largeList(_, 0L, (1L << 32) + 2)) should include("offsets")
    refusal(largeList(_, 1L << 32, (1L << 32) + 2)) should include("offsets")
  }

  it should "be refused when a column is shorter than the batch" in {
    refusal(a => texts(a)) should include("no value")
  }

  "A bind" should "take no more list elements than its limit" in {
    decoded(list(_, BoundStatement.MaxListElements)).isRight shouldBe true
    refusal(list(_, BoundStatement.MaxListElements + 1)) should include("list elements")
  }

  it should "take no more text than its limit" in {
    val half = "x" * (BoundStatement.MaxTextBytes / 2)
    decoded(texts(_, half + half)).isRight shouldBe true
    refusal(texts(_, half + half + "x")) should include("too much text")
  }

  it should "write no statement longer than its limit" in {
    BoundStatement
      .bind("SELECT ?" + " " * BoundStatement.MaxStatementChars, List(Value.Integer(1)))
      .left
      .getOrElse("") should include("too long")
  }

  it should "take no more parameters than its limit" in {
    val n = BoundStatement.MaxParameters + 1
    BoundStatement
      .bind("SELECT " + List.fill(n)("?").mkString(","), List.fill(n)(Value.Null))
      .left
      .getOrElse("") should include("parameters")
  }

  "A bound batch" should "be refused when its column is a dictionary" in {
    val allocator = new RootAllocator()
    val words     = new VarCharVector("words", allocator)
    words.allocateNew()
    words.setSafe(0, "a".getBytes(StandardCharsets.UTF_8))
    words.setValueCount(1)
    val encoding   = new DictionaryEncoding(1L, false, new ArrowType.Int(32, true))
    val dictionary = new org.apache.arrow.vector.dictionary.Dictionary(words, encoding)
    val indexes    = DictionaryEncoder.encode(words, dictionary).asInstanceOf[FieldVector]
    val root       = new VectorSchemaRoot(List(indexes).asJava)
    try
      BoundStatement
        .valuesOf(root.getFieldVectors.asScala.toVector)
        .left
        .getOrElse("") should include("dictionary")
    finally
      root.close()
      words.close()
      allocator.close()
  }

  it should "be refused when its text is not UTF-8" in {
    val allocator = new RootAllocator()
    val column    = new VarCharVector("p", allocator)
    column.allocateNew()
    column.setSafe(0, Array(0xc3.toByte, 0x28.toByte))
    column.setValueCount(1)
    val root = new VectorSchemaRoot(List[FieldVector](column).asJava)
    try
      BoundStatement
        .valuesOf(root.getFieldVectors.asScala.toVector)
        .left
        .getOrElse("") should include("not valid Unicode")
    finally
      root.close()
      allocator.close()
  }
