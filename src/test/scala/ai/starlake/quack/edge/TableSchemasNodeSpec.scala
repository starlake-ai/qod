package ai.starlake.quack.edge

import ai.starlake.quack.edge.adapter.{QuackHttpClient, QuackResponse, TestArrow}
import ai.starlake.quack.ondemand.runtime.{LiveQodNode, QodNodeTestBinary}
import cats.effect.unsafe.implicits.global
import org.apache.arrow.vector.types.pojo.Schema
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Path}

/** A batch of table rows read as structs gives each table the schema its own probe gives, on a real
  * qod-node, for every type a DuckDB table and a DuckLake table can hold. Cancelled without a
  * qod-node build.
  */
class TableSchemasNodeSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll:

  private var dir: Path         = null
  private var live: LiveQodNode = null
  private val client            = new QuackHttpClient(TestArrow.sharedAllocator)

  /** One table per type, then one holding them all, in the memory catalog and in a DuckLake. */
  private val Types: List[(String, String)] = List(
    "b"    -> "BOOLEAN",
    "i1"   -> "TINYINT",
    "i2"   -> "SMALLINT",
    "i4"   -> "INTEGER",
    "i8"   -> "BIGINT",
    "i16"  -> "HUGEINT",
    "u1"   -> "UTINYINT",
    "u2"   -> "USMALLINT",
    "u4"   -> "UINTEGER",
    "u8"   -> "UBIGINT",
    "u16"  -> "UHUGEINT",
    "f4"   -> "FLOAT",
    "f8"   -> "DOUBLE",
    "d1"   -> "DECIMAL(4,1)",
    "d2"   -> "DECIMAL(9,2)",
    "d3"   -> "DECIMAL(18,3)",
    "d4"   -> "DECIMAL(38,10)",
    "s"    -> "VARCHAR",
    "bl"   -> "BLOB",
    "bt"   -> "BIT",
    "dt"   -> "DATE",
    "tm"   -> "TIME",
    "tmns" -> "TIME_NS",
    "tmtz" -> "TIMETZ",
    "ts"   -> "TIMESTAMP",
    "tss"  -> "TIMESTAMP_S",
    "tsms" -> "TIMESTAMP_MS",
    "tsns" -> "TIMESTAMP_NS",
    "tstz" -> "TIMESTAMPTZ",
    "iv"   -> "INTERVAL",
    "id"   -> "UUID",
    "js"   -> "JSON",
    "en"   -> "mood",
    "en2"  -> "ENUM('a', 'b')",
    "li"   -> "INTEGER[]",
    "lis"  -> "VARCHAR[][]",
    "ar"   -> "INTEGER[3]",
    "st"   -> "STRUCT(x INTEGER, \"y.z\" VARCHAR, \"q\"\"t\" DATE)",
    "mp"   -> "MAP(VARCHAR, INTEGER)",
    "un"   -> "UNION(n INTEGER, t VARCHAR)",
    "ne"   -> "STRUCT(l mood[], m MAP(INTEGER, STRUCT(e mood)))",
    "bn"   -> "BIGNUM",
    "va"   -> "VARIANT",
    "geo"  -> "GEOMETRY"
  )

  /** The types DuckLake refuses (`Failed to convert DuckDB type to DuckLake`). */
  private val NotInLake = Set("bt", "en", "en2", "ar", "un", "ne", "bn")

  private def init: String =
    val memory = Types.map((c, t) => s"CREATE TABLE memory.main.t_$c($c $t);")
    val all    = Types.map((c, t) => s"$c $t").mkString(", ")
    val lake   = Types
      .filterNot((c, _) => NotInLake(c))
      .map((c, t) => s"CREATE TABLE lake.main.t_$c($c $t);")
    (List(
      "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');",
      "INSTALL ducklake;",
      "LOAD ducklake;",
      s"ATTACH 'ducklake:$dir/meta.ducklake' AS lake (DATA_PATH '$dir/data');"
    ) ++ memory ++ List(
      s"CREATE TABLE memory.main.all_types($all);",
      "CREATE VIEW memory.main.v_all AS SELECT * FROM memory.main.all_types;",
      "CREATE TABLE memory.main.\"we.ird\"\"name\"(\"a.b\" INTEGER, \"c\"\"d\" VARCHAR);",
      "CREATE TABLE memory.main.collide(a INTEGER, _qod_row STRUCT(x INTEGER));",
      "CREATE TABLE memory.main.\"MiXed\"(\"A\" INTEGER, \"Bc\" VARCHAR, \"é\" INTEGER, \"É\" INTEGER);",
      // DuckDB names the second and third columns A_1 and a_1_1.
      "CREATE VIEW memory.main.dup AS SELECT 1 AS a, 2 AS A, 3 AS a_1;",
      // Columns with no type of their own, at the top and nested.
      "CREATE VIEW memory.main.untyped AS " +
        "SELECT 1 AS a, NULL AS n, [] AS l, [NULL] AS ln, {'x': NULL} AS s, MAP {} AS m;",
      "CREATE VIEW lake.main.untyped AS SELECT 1 AS a, NULL AS n, [] AS l, {'x': NULL} AS s;",
      "CREATE TABLE lake.main.\"MiXed\"(\"A\" INTEGER, \"Bc\" VARCHAR);"
    ) ++ lake).mkString("\n")

  override def beforeAll(): Unit =
    if QodNodeTestBinary.path.nonEmpty then
      dir = Files.createTempDirectory("qod-table-schemas").toRealPath()
      live = LiveQodNode.start(dir, init)

  override def afterAll(): Unit =
    if live != null then live.stop()

  private def ready(): Unit = assume(live != null, "no qod-node binary")

  /** The schema a client is shown for `sql`'s answer, or the node's error. */
  private def shown(sql: String): Either[String, Schema] =
    client.query(live.endpoint, live.token, sql, None, live.authorize()).unsafeRunSync() match
      case ok: QuackResponse.Ok =>
        try
          ok.rows.loadNextBatch()
          Right(FlightProducerImpl.shownSchema(ok.rows))
        finally ok.close()
      case QuackResponse.Failed(err, _) => Left(err.toString)

  private def tables: List[TableSchemas.Table] =
    live
      .query(
        client,
        "SELECT table_catalog, table_schema, table_name FROM information_schema.tables " +
          "WHERE table_catalog IN ('memory', 'lake') AND table_schema = 'main' ORDER BY 1, 2, 3"
      )
      .fold(e => fail(e), identity)
      .map { line =>
        val parts = line.split(",", 3)
        TableSchemas.Table(parts(0), parts(1), parts(2))
      }

  /** The schema as `GetTables` sends it: one IPC message. */
  private def bytes(schema: Schema): Seq[Byte] =
    val out = new java.io.ByteArrayOutputStream()
    org.apache.arrow.vector.ipc.message.MessageSerializer.serialize(
      new org.apache.arrow.vector.ipc.WriteChannel(java.nio.channels.Channels.newChannel(out)),
      schema
    )
    out.toByteArray.toSeq

  "A batch" should "give each table the schema of its own probe, byte for byte" in {
    ready()
    val all = tables
    all.map(_.name) should contain allOf ("all_types", "t_en", "t_va", "t_bn", "MiXed", "dup")
    all.count(_.name == "untyped") shouldBe 2
    all.count(_.catalog == "lake") shouldBe Types.size - NotInLake.size + 2
    val shownBatch = shown(TableSchemas.batch(all, TableSchemas.freshAlias()))
      .fold(e => fail(e), identity)
    val parts = TableSchemas.split(shownBatch, all.size).getOrElse(fail("not the batch's answer"))
    all.zip(parts).foreach { (table, fromBatch) =>
      val own = shown(TableSchemas.probe(table)).fold(e => fail(e), identity)
      withClue(table.quoted)(fromBatch.map(bytes) shouldBe Some(bytes(own)))
    }
  }
