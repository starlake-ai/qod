package ai.starlake.quack.it

import ai.starlake.quack.split.engine.TpchLake
import io.circe.Json
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.concurrent.duration.*

/** The distributed engine end to end on TPC-H ([[EngineTpchWorld]]: a real manager, a pool `split`
  * of four dual qod-node processes that serve the exchange with `split` on and a pool `one` of one
  * node with it off, both on one DuckLake database), the split forced by configuration
  * ([[EngineTpchWorld.forced]]). Each of the 22 queries answers on `split`, distributed, what it
  * answers on `one`; so does each query a policy reaches, for a user under a row policy on
  * `lineitem` and a mask on `customer`.
  *
  * Scale factor 1, or `QOD_ENGINE_TPCH_SF`. Linux only (the CI job's platform: four nodes over 1 GB
  * of data are a laptop suite's worth of time); `QOD_ENGINE_TPCH_E2E=1` runs it elsewhere. Every
  * test CANCELS off Linux without that variable and without what [[EngineTpchWorld.missing]] names;
  * a setup step that fails for any other reason FAILS every test.
  */
class EngineTpchE2ESpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll:

  import EngineTpchE2ESpec.*
  import EngineTpchWorld.*

  private val CarolPw = "carol-tpch-e2e-pw-1"

  private lazy val missing: Option[String] =
    if !scala.util.Properties.isLinux && !scala.util.Properties.isWin &&
      !sys.env.get(AnyOs).contains("1")
    then Some(s"Linux, its CI job's platform ($AnyOs=1 runs it elsewhere)")
    else EngineTpchWorld.missing

  private var world: EngineTpchWorld          = null
  private var setupFailure: Option[Throwable] = None

  override def beforeAll(): Unit =
    if missing.isEmpty then
      try
        world = new EngineTpchWorld(
          "tpch_e2e",
          "acmetpchx",
          Ports(21120, 31420, 29520, 21122, 23420, 23439),
          forced(RunTimeoutSec)
        )
        world.boot()
        provisionCarol()
        world.load(Scale)
      catch case t: Throwable => setupFailure = Some(t)

  override def afterAll(): Unit = if world != null then world.stop()

  /** Cancels without the environment, fails every test after a broken setup. */
  override def withFixture(test: NoArgTest): org.scalatest.Outcome =
    missing match
      case Some(m) => org.scalatest.Canceled(s"the TPC-H end to end needs $m")
      case None    =>
        setupFailure match
          case Some(t) => org.scalatest.Failed(s"end-to-end setup failed: $t", t)
          case None    => super.withFixture(test)

  private def obj(fields: (String, Json)*): String = Json.obj(fields*).noSpaces
  private def s(v: String): Json                   = Json.fromString(v)

  /** Carol reads every table under a row policy on `lineitem` (no MAIL shipments) and a mask on
    * `customer.c_name`.
    */
  private def provisionCarol(): Unit =
    val role = world.role("tpch_carol")
    world.stack.post(
      "/api/role/row-policy/create",
      obj(
        "roleId"       -> s(role),
        "name"         -> s("lineitem_no_mail"),
        "catalogName"  -> s(world.lake),
        "schemaName"   -> s("main"),
        "tableName"    -> s("lineitem"),
        "predicateSql" -> s(s"l_shipmode <> '$HiddenMode'")
      )
    )
    world.stack.post(
      "/api/role/column-policy/create",
      obj(
        "roleId"       -> s(role),
        "catalogName"  -> s(world.lake),
        "schemaName"   -> s("main"),
        "tableName"    -> s("customer"),
        "columnName"   -> s("c_name"),
        "action"       -> s("mask"),
        "transformSql" -> s(s"'$Mask'")
      )
    )
    world.user("carol", CarolPw, "tpch_carol")

  private def as(user: String, password: String)(pool: String, sql: String): List[String] =
    world.as(user, password)(pool, sql).fold(err => fail(s"$user on $pool: $sql -> $err"), identity)

  private def alice(pool: String, sql: String): List[String] = as(Reader, ReaderPw)(pool, sql)
  private def carol(pool: String, sql: String): List[String] = as("carol", CarolPw)(pool, sql)

  private def same(split: List[String], one: List[String]): Unit =
    difference(split, one).foreach(d => fail(s"the answers differ: $d"))

  /** Until nothing is held on the nodes of `split`, within 30 s: less than a run's time
    * ([[RunTimeoutSec]]), so a run left open is not yet dropped by its expiry.
    */
  private def nothingHeld(): Unit = world.nothingHeld(30.seconds)

  // ---------- the 22 ----------

  "a split-on pool" should "answer each TPC-H query as one node does, its stages across its nodes" in {
    TpchLake.Queries.foreach { q =>
      withClue(s"$q: ") {
        val sql           = marked(q)
        val (answer, row) = world.recorded("split", sql)(alice("split", sql))
        answer should not be empty
        same(answer, alice("one", sql))
        (runMode(row), reason(row)) shouldBe ("engine", None)
        stages(row).getOrElse(fail("no stage count")) should be >= 2
        stageNodes(row).distinct.size should be >= 2
      }
    }
    // Every run closed what it opened.
    nothingHeld()
  }

  // ---------- policies ----------

  it should "answer a row policy's and a mask's holder as one node does, distributed" in
    PolicyQueries.foreach { (q, masked) =>
      withClue(s"$q: ") {
        val sql           = marked(q)
        val (answer, row) = world.recorded("split", sql)(carol("split", sql))
        same(answer, carol("one", sql))
        (runMode(row), reason(row)) shouldBe ("engine", None)
        // The policies took effect: carol's answer is not alice's.
        answer should not be alice("one", sql)
        masked.foreach(column => all(answer.map(_.split(",", -1)(column))) shouldBe Mask)
      }
    }

object EngineTpchE2ESpec:

  /** Runs the spec off Linux. */
  val AnyOs = "QOD_ENGINE_TPCH_E2E"

  /** The scale factor: 1, or `QOD_ENGINE_TPCH_SF`. */
  val Scale: Double = sys.env.get("QOD_ENGINE_TPCH_SF").map(_.toDouble).getOrElse(1.0)

  /** How long a distributed run may take before it reruns on one node. */
  val RunTimeoutSec = 60

  /** The ship mode carol's row policy hides. */
  val HiddenMode = "MAIL"

  /** What carol reads of `customer.c_name`. */
  val Mask = "***"

  /** The queries the policies reach, each with the column of its answer that carries
    * `customer.c_name` (masked), if any: q01 and q12 read `lineitem` only (q12 counts MAIL and SHIP
    * lines), q10 and q18 also show customers' names.
    */
  val PolicyQueries: List[(String, Option[Int])] =
    List("q01" -> None, "q12" -> None, "q10" -> Some(1), "q18" -> Some(0))
