package ai.starlake.quack.split

import ai.starlake.quack.edge.adapter.*
import ai.starlake.quack.edge.authz.{
  NodeKeys,
  NodePrincipal,
  NodeTask,
  PolicyVersions,
  ReadOnlyCatalogs
}
import ai.starlake.quack.ondemand.runtime.{LiveQodNode, QodNodeTestBinary, StubDecideServer}
import cats.effect.unsafe.IORuntime
import io.circe.Json
import io.circe.parser.parse
import org.apache.arrow.memory.RootAllocator
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Path}

/** The facts call of the distributed engine (plan 1) end to end on a real qod-node, through the
  * manager's own handle mint and native client: a tenant user's statement under a `facts` handle
  * answers its plan facts v2 instead of its rows, and the next statement under an ordinary handle
  * runs. Cancelled without a qod-node build.
  */
class PlanFactsLiveSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll:

  private val allocator         = new RootAllocator()
  private var dir: Path         = null
  private var live: LiveQodNode = null
  private val Alice             =
    NodePrincipal("u-1", "alice", Some("acme"), superuser = false, system = false)

  private val secret = NodeKeys.randomSecret()
  private val decide = StubDecideServer.start(secret)
  private val keys   = new NodeKeys(
    secret,
    decide.url,
    readOnlyCatalogs = ReadOnlyCatalogs.none,
    versions = PolicyVersions.zero
  )

  private val Statement = "SELECT g, sum(v) AS s FROM t WHERE k < 2800 GROUP BY g"

  override def beforeAll(): Unit =
    if QodNodeTestBinary.path.nonEmpty then
      dir = Files.createTempDirectory("qod-plan-facts")
      live = LiveQodNode.start(
        dir,
        """CREATE TABLE t AS SELECT range::INTEGER AS k, (range % 50)::INTEGER AS g, range * 0.5 AS v
          |FROM range(3000);
          |""".stripMargin,
        keys = keys
      )

  override def afterAll(): Unit =
    try
      try if live != null then live.stop()
      finally decide.stop()
      allocator.close()
    finally
      if dir != null then
        val tree = Files.walk(dir)
        try tree.sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.delete(p))
        catch
          case e: Exception =>
            System.err.println(s"[PlanFactsLiveSpec] afterAll: could not fully delete $dir: $e")
        finally tree.close()

  private def node: LiveQodNode =
    assume(live != null, "no qod-node binary (QOD_NODE_BIN or a local build)")
    live

  private def withConnection[A](f: Connection => A): A =
    given IORuntime = IORuntime.global
    val protocol    = new QuackProtocol(
      new QuackProtocol.JdkHttpTransport(java.net.http.HttpClient.newHttpClient()),
      allocator
    )
    val conn = protocol.open(node.endpoint, node.token).unsafeRunSync()
    try f(conn)
    finally conn.close().unsafeRunSync()

  private def rows(conn: Connection, sql: String): Either[String, List[List[String]]] =
    given IORuntime = IORuntime.global
    try
      val reader = conn.execute(sql).unsafeRunSync()
      try
        val root = reader.getVectorSchemaRoot
        val out  = List.newBuilder[List[String]]
        while reader.loadNextBatch() do
          for r <- 0 until root.getRowCount do
            out += (0 until root.getFieldVectors.size).toList.map { c =>
              Option(root.getVector(c).getObject(r)).map(_.toString).getOrElse("")
            }
        Right(out.result())
      finally reader.close(false)
    catch case e: QuackWireError => Left(e.getMessage)

  private def as(
      conn: Connection,
      sql: String,
      task: NodeTask
  ): Either[String, List[List[String]]] =
    rows(conn, keys.prelude(node.node, Alice, task)) shouldBe Right(List(List("true")))
    rows(conn, sql)

  private def facts(conn: Connection, sql: String): Json =
    as(conn, sql, NodeTask.Facts) match
      case Right(List(List(text))) => parse(text).fold(e => fail(s"not JSON: $text ($e)"), identity)
      case other                   => fail(s"a facts call answered $other")

  "a facts call" should "answer plan facts v2 instead of the rows" in {
    val answer = withConnection(conn => facts(conn, Statement))
    answer.hcursor.get[Int]("v") shouldBe Right(2)
    answer.hcursor.get[String]("refusal") shouldBe Right("")
    answer.hcursor.get[String]("hash").map(_.matches("[0-9a-f]{64}")) shouldBe Right(true)
    val operators =
      answer.hcursor.downField("operators").as[List[Json]].fold(e => fail(e.toString), identity)
    val gets = operators.filter(_.hcursor.get[String]("type").contains("get"))
    gets.map(_.hcursor.get[String]("table")) shouldBe List(Right("t"))
    gets.head.hcursor.downField("filters").as[List[Json]].map(_.map(_.noSpaces)) shouldBe Right(
      List("""{"column":"k","op":"<","type":"INTEGER","value":"2800"}""")
    )
  }

  it should "answer the same hash for the same statement" in {
    val (first, second) = withConnection(conn => (facts(conn, Statement), facts(conn, Statement)))
    first.hcursor.get[String]("hash") shouldBe second.hcursor.get[String]("hash")
  }

  "an ordinary statement after a facts call" should "run" in
    withConnection { conn =>
      facts(conn, Statement)
      as(conn, "SELECT count(*) AS c FROM t", NodeTask.Statement) shouldBe Right(List(List("3000")))
    }
