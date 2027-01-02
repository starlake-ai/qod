package ai.starlake.quack.edge

import ai.starlake.quack.edge.adapter.{QuackError, QuackResponse, TestArrow}
import ai.starlake.quack.edge.meta.MetadataFilterRewriter
import ai.starlake.quack.model.PoolKey
import ai.starlake.quack.ondemand.InProcessDuckDb
import ai.starlake.quack.ondemand.telemetry.EventJournal
import ai.starlake.quack.ondemand.telemetry.testkit.RecordingTelemetryStore
import ai.starlake.quack.security.{FlightEdgeHarness, SecurityFixtures}
import org.apache.arrow.flight.{CallOption, CallOptions, FlightCallHeaders, HeaderCallOption}
import org.apache.arrow.flight.sql.FlightSqlClient
import org.apache.arrow.vector.{VarBinaryVector, VarCharVector}
import org.duckdb.DuckDBConnection
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.charset.StandardCharsets
import java.sql.DriverManager
import java.util.Base64
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import scala.jdk.CollectionConverters.*

/** `GetTables` with `include_schema` (what JDBC's `getColumns` asks): the tables' schemas are read
  * several tables to a statement, and each is the one its own `SELECT * ... LIMIT 0` gives. Over an
  * edge whose node is one DuckDB holding a catalog `lake`.
  */
class GetTablesSchemaSpec extends AnyFlatSpec with Matchers:

  private val Pool = PoolKey(
    SecurityFixtures.TenantId,
    SecurityFixtures.TenantDbName,
    SecurityFixtures.PoolName
  )

  /** What the node answers: `refuse` names a statement it refuses, `fail` one it fails otherwise,
    * and every statement takes `delayMs`.
    */
  private final case class Node(
      refuse: String => Boolean = _ => false,
      fail: String => Option[QuackError] = _ => None,
      delayMs: Long = 0L
  )

  /** A batch statement: it reads rows under the batch's alias. */
  private def isBatch(sql: String): Boolean = sql.contains(TableSchemas.AliasPrefix)

  private def isProbe(sql: String): Boolean = sql.startsWith("SELECT * FROM \"lake\"")

  private final class Edge(
      val h: FlightEdgeHarness.Harness,
      val base: DuckDBConnection,
      val received: ConcurrentLinkedQueue[String],
      val most: AtomicInteger,
      val telemetry: RecordingTelemetryStore,
      val journal: EventJournal
  ):
    /** What the node received, without the router's `USE` prelude. */
    def statements: List[String] = received.asScala.toList.map(_.replaceFirst("^USE [^;]*; *", ""))

    def history: List[StatementRecord] = h.router.history.snapshot(10000)

    /** The schema bytes a table's own probe gives, as the edge answered it before batches. */
    def ownSchema(table: String): Array[Byte] =
      val conn = base.duplicate()
      val rs   = conn
        .createStatement()
        .executeQuery(s"""SELECT * FROM "lake"."sales"."${table.replace("\"", "\"\"")}" LIMIT 0""")
      val reader = TestArrow.fromResultSet(conn, rs)
      try
        reader.loadNextBatch()
        val out = new java.io.ByteArrayOutputStream()
        org.apache.arrow.vector.ipc.message.MessageSerializer.serialize(
          new org.apache.arrow.vector.ipc.WriteChannel(java.nio.channels.Channels.newChannel(out)),
          FlightProducerImpl.shownSchema(reader)
        )
        out.toByteArray
      finally reader.close()

  /** An edge whose node is one DuckDB, `setup` run on it first. */
  private def withEdge[A](setup: List[String], node: Node = Node())(run: Edge => A): A =
    val base = DriverManager
      .getConnection("jdbc:duckdb:", InProcessDuckDb.properties)
      .asInstanceOf[DuckDBConnection]
    try
      val st = base.createStatement()
      st.execute("ATTACH ':memory:' AS lake")
      st.execute("CREATE SCHEMA lake.sales")
      setup.foreach(st.execute)
      val received                        = new ConcurrentLinkedQueue[String]()
      val running                         = new AtomicInteger()
      val most                            = new AtomicInteger()
      val telemetry                       = new RecordingTelemetryStore
      val journal                         = new EventJournal(telemetry)
      val answer: String => QuackResponse = sql =>
        received.add(sql)
        val now = running.incrementAndGet()
        most.accumulateAndGet(now, math.max)
        try
          if node.delayMs > 0 then Thread.sleep(node.delayMs)
          if node.refuse(sql) then
            QuackResponse.Failed(
              QuackError.Permanent("Permission Error: QoD: user:alice lacks grants on secret"),
              1L
            )
          else
            node.fail(sql) match
              case Some(error) => QuackResponse.Failed(error, 1L)
              case None        =>
                val conn = base.duplicate()
                try
                  val rs = conn.createStatement().executeQuery(sql)
                  QuackResponse.Ok(TestArrow.fromResultSet(conn, rs), 1L, () => ())
                catch
                  case e: Throwable =>
                    conn.close()
                    throw e
        finally running.decrementAndGet(): Unit
      val h = FlightEdgeHarness.boot(
        SecurityFixtures.freshStore().store,
        wiring = FlightEdgeHarness.RouterWiring(
          nodeQuery = answer,
          journal = journal,
          spawnNodes = true,
          metadataFilterRewriter =
            new MetadataFilterRewriter(enabled = false, opaTenant = _ => false),
          protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled
        )
      )
      try run(new Edge(h, base, received, most, telemetry, journal))
      finally h.shutdown()
    finally base.close()

  private def credentials: HeaderCallOption =
    val secret = s"${SecurityFixtures.AliceUsername}:${SecurityFixtures.AlicePassword}"
    val hdrs   = new FlightCallHeaders()
    hdrs.insert("tenant", SecurityFixtures.TenantName)
    hdrs.insert("pool", SecurityFixtures.PoolName)
    hdrs.insert(
      "authorization",
      s"Basic ${Base64.getEncoder.encodeToString(secret.getBytes("UTF-8"))}"
    )
    new HeaderCallOption(hdrs)

  /** The rows of `GetTables` with `include_schema`: each table's name and schema bytes. */
  private def tablesWithSchema(edge: Edge, options: CallOption*): List[(String, Array[Byte])] =
    val client = edge.h.newClient()
    try
      val sql    = new FlightSqlClient(client)
      val all    = (credentials +: options).toArray[CallOption]
      val info   = sql.getTables("lake", "sales", null, null, true, all*)
      val stream = client.getStream(info.getEndpoints.get(0).getTicket, all*)
      try
        val out = List.newBuilder[(String, Array[Byte])]
        while stream.next() do
          val root   = stream.getRoot
          val names  = root.getVector("table_name").asInstanceOf[VarCharVector]
          val schema = root.getVector("table_schema").asInstanceOf[VarBinaryVector]
          (0 until root.getRowCount).foreach { i =>
            out += (new String(names.get(i), StandardCharsets.UTF_8) -> schema.get(i))
          }
        out.result()
      finally stream.close()
    finally client.close()

  private def tableSetup(names: Seq[String]): List[String] =
    names.zipWithIndex.toList.map { (name, i) =>
      val quoted = "\"" + name.replace("\"", "\"\"") + "\""
      if i % 3 == 0 then s"CREATE TABLE lake.sales.$quoted(a INTEGER, b VARCHAR)"
      else if i % 3 == 1 then
        s"CREATE TABLE lake.sales.$quoted(\"Mixed\" DECIMAL(9,2), l INTEGER[], s STRUCT(x DATE))"
      else s"CREATE VIEW lake.sales.$quoted AS SELECT 1 AS a, 2 AS A, 'x' AS c"
    }

  private val many: List[String] =
    (0 until 120).map(i => f"t$i%03d").toList ++ List("we.ird\"name", "MiXed")

  "GetTables with include_schema" should "give each table the schema its own probe gives" in
    withEdge(tableSetup(many)) { edge =>
      val rows = tablesWithSchema(edge)
      rows.map(_._1) shouldBe many.sorted
      rows.foreach { (name, bytes) =>
        withClue(name)(bytes.toSeq shouldBe edge.ownSchema(name).toSeq)
      }
    }

  it should "read many tables in each statement" in withEdge(tableSetup(many)) { edge =>
    tablesWithSchema(edge)
    val probes = edge.statements.filter(s => isBatch(s) || isProbe(s))
    probes.count(isBatch) shouldBe math.ceil(many.size / TableSchemas.BatchSize.toDouble).toInt
    probes.filterNot(isBatch) shouldBe empty
  }

  it should "read a lone table with its own probe" in withEdge(tableSetup(List("only"))) { edge =>
    val rows = tablesWithSchema(edge)
    rows.map(_._1) shouldBe List("only")
    rows.head._2.toSeq shouldBe edge.ownSchema("only").toSeq
    edge.statements.filter(s => isBatch(s) || isProbe(s)) shouldBe
      List("""SELECT * FROM "lake"."sales"."only" LIMIT 0""")
  }

  it should "record no successful read in history" in withEdge(tableSetup(many)) { edge =>
    tablesWithSchema(edge)
    edge.history.filter(r => isBatch(r.sql) || isProbe(r.sql)) shouldBe empty
  }

  private val refusedSecret = Node(refuse = sql => sql.contains("\"secret\""))

  "A refused table" should "have an empty schema and leave the others' schemas as they are" in
    withEdge(tableSetup(many :+ "secret"), refusedSecret) { edge =>
      val rows = tablesWithSchema(edge).toMap
      rows("secret") shouldBe empty
      many.foreach(name => withClue(name)(rows(name).toSeq shouldBe edge.ownSchema(name).toSeq))
    }

  it should "be recorded once, as its own probe, and its batch never" in
    withEdge(tableSetup(many :+ "secret"), refusedSecret) { edge =>
      tablesWithSchema(edge)
      edge.journal.drainNow()
      val probes = edge.history.filter(r => isBatch(r.sql) || isProbe(r.sql))
      probes.map(r => (r.sql, r.status)) shouldBe
        List(("""SELECT * FROM "lake"."sales"."secret" LIMIT 0""", "denied"))
      edge.telemetry.events.map(_.toString).filter(_.contains(TableSchemas.AliasPrefix)) shouldBe
        empty
      edge.telemetry.events.map(_.toString).count(_.contains("\"secret\"")) shouldBe 1
    }

  it should "have only its batch's tables read one by one" in
    withEdge(tableSetup(many :+ "secret"), refusedSecret) { edge =>
      tablesWithSchema(edge)
      val alone = edge.statements.filter(isProbe)
      alone.size shouldBe TableSchemas.BatchSize
      alone should contain("""SELECT * FROM "lake"."sales"."secret" LIMIT 0""")
    }

  private val failingBatches =
    Node(fail = sql => Option.when(isBatch(sql))(QuackError.Permanent("Binder Error: no")))

  "A batch that fails" should "have its tables read one by one, at most 8 at once" in
    withEdge(tableSetup(many), failingBatches.copy(delayMs = 20)) { edge =>
      val rows = tablesWithSchema(edge)
      rows.map(_._1) shouldBe many.sorted
      rows.foreach { (name, bytes) =>
        withClue(name)(bytes.toSeq shouldBe edge.ownSchema(name).toSeq)
      }
      edge.statements.count(isProbe) shouldBe many.size
      edge.most.get() should (be > 1 and be <= TableSchemas.Parallelism)
      edge.history.filter(r => isBatch(r.sql) || isProbe(r.sql)) shouldBe empty
    }

  it should "leave its node healthy and its load as it was" in
    withEdge(
      tableSetup(many),
      Node(fail =
        sql => Option.when(isBatch(sql))(QuackError.Transient("connection reset", notSent = false))
      )
    ) { edge =>
      val before = edge.h.supervisor.snapshot(Pool).get.load.values.map(_.totalServed).sum
      tablesWithSchema(edge)
      val after = edge.h.supervisor.snapshot(Pool).get
      after.load.values.forall(_.healthy) shouldBe true
      // The listing is the one statement counted.
      after.load.values.map(_.totalServed).sum shouldBe before + 1
    }

  "A client that goes away" should "stop the reads" in
    withEdge(tableSetup(many), failingBatches.copy(delayMs = 200)) { edge =>
      val call = scala.util.Try(
        tablesWithSchema(edge, CallOptions.timeout(1, java.util.concurrent.TimeUnit.SECONDS))
      )
      call.isFailure shouldBe true
      val atEnd = edge.statements.size
      Thread.sleep(1000)
      // What was in flight when the client left may still end; nothing starts after it.
      edge.statements.size should be <= atEnd + TableSchemas.Parallelism
      edge.statements.count(isProbe) should be < many.size
    }
