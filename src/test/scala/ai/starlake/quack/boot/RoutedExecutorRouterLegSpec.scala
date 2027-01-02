package ai.starlake.quack.boot

import ai.starlake.quack.ondemand.runtime.testkit.TestPorts
import ai.starlake.quack.edge.adapter.*
import ai.starlake.quack.edge.{FlightSqlRouter, RouterFailure, SessionRegistry}
import ai.starlake.quack.model.{
  NodeSpec,
  PoolKey,
  RoleDistribution,
  RunningNode,
  Tenant,
  TenantDbKind
}
import ai.starlake.quack.ondemand.PoolSupervisor
import ai.starlake.quack.ondemand.api.ExecCaller
import ai.starlake.quack.ondemand.auth.TokenRestriction
import ai.starlake.quack.ondemand.runtime.QuackBackend
import ai.starlake.quack.ondemand.state.{InMemoryControlPlaneStore, RbacUser}
import ai.starlake.quack.ondemand.telemetry.{EventJournal, StatementQuery}
import ai.starlake.quack.ondemand.telemetry.testkit.RecordingTelemetryStore
import ai.starlake.quack.route.StatementClassifier
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant
import java.util.concurrent.{CountDownLatch, TimeUnit}
import scala.collection.concurrent.TrieMap
import scala.concurrent.duration.*

/** The routed executor's production router leg ([[RoutedExecutor.viaRouter]]) against a real
  * router: what the caller value carries (source, preferred node) must reach the router, and a
  * token timeout must not drop the result it stops waiting for without closing it.
  */
class RoutedExecutorRouterLegSpec extends AnyFlatSpec with Matchers:

  private val poolKey: PoolKey = PoolKey("acme", "acme_default", "sales")

  private final case class Fixture(
      sup: PoolSupervisor,
      router: FlightSqlRouter,
      journal: EventJournal,
      store: RecordingTelemetryStore,
      nodes: List[RunningNode]
  ):
    def leg: RoutedExecutor.Run = RoutedExecutor.viaRouter(router)

    /** The whole executor (restriction checks, then the leg); a system caller skips the handshake
      * so these cases need no grants.
      */
    def executor = RoutedExecutor(sup, StatementClassifier.default, leg)(recordExecution = true)

  private def setup(
      nodeCount: Int = 1,
      respond: () => IO[QuackResponse] = () => IO.pure(TestArrow.okResponse()),
      controlPlane: InMemoryControlPlaneStore = new InMemoryControlPlaneStore()
  ): Fixture =
    val backend = new QuackBackend:
      def allowsLocalFiles   = true
      private val n          = TrieMap.empty[String, RunningNode]
      def start(s: NodeSpec) = IO {
        val r = RunningNode(
          s.nodeId,
          s.poolKey,
          s.role,
          "127.0.0.1",
          TestPorts.ofSlot(21800, s.nodeId),
          "tok",
          Some(1L),
          None,
          Instant.EPOCH,
          maxConcurrent = s.maxConcurrent
        )
        n.put(s.nodeId, r); r
      }
      def stop(key: PoolKey, id: String) = IO { n.remove(id); () }
      def isAlive(id: String)            = n.contains(id)
      def discoverExisting()             = IO.pure(n.values.toList)
      def cleanup()                      = IO(n.clear())
    val tracker = new NodeLoadTracker(unchecked = NodeLoadTracker.Unchecked.Routed)
    val sup     = new PoolSupervisor(backend, tracker, controlPlane)
    sup.createTenant(Tenant(poolKey.tenant)).unsafeRunSync()
    sup
      .createTenantDb(
        poolKey.tenant,
        poolKey.tenantDb,
        TenantDbKind.InMemory,
        Map.empty,
        "",
        writerTrusted = true
      )
      .unsafeRunSync()
    sup.createPool(poolKey, RoleDistribution(0, 0, nodeCount)).unsafeRunSync()
    val store   = new RecordingTelemetryStore
    val journal = new EventJournal(store)
    val client  = new QuackHttpClient(TestArrow.sharedAllocator):
      override def query(
          endpoint: String,
          token: String,
          sql: String,
          session: Option[String],
          authorize: () => String,
          interrupt: Option[cats.effect.kernel.DeferredSource[IO, Unit]]
      ) =
        respond()
    val router = new FlightSqlRouter(
      sup,
      new SessionRegistry,
      tracker,
      new QuackHttpAdapter(client, tracker, ai.starlake.quack.edge.authz.NodeKeys.ephemeral()),
      journal = journal,
      metadataFilterRewriter = new ai.starlake.quack.edge.meta.MetadataFilterRewriter(
        enabled = true,
        opaTenant = _ => false
      ),
      protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled
    )
    Fixture(sup, router, journal, store, sup.get(poolKey).get.nodes)

  /** The node's authorization refusal, as qod-node answers an ungranted read. */
  private val refusing: () => IO[QuackResponse] = () =>
    IO.pure(
      QuackResponse.Failed(
        QuackError.Permanent("Permission Error: QoD: user:alice lacks grants on t:select"),
        1L
      )
    )

  private def timedSystem(id: String, ms: Int): ExecCaller =
    ExecCaller
      .system(id)
      .copy(restriction = TokenRestriction.Unrestricted.copy(stmtTimeoutMs = Some(ms)))

  "RoutedExecutor.viaRouter" should "route to the caller's preferred node" in:
    val fx     = setup(nodeCount = 3)
    val target = fx.nodes(2).nodeId
    val caller = ExecCaller
      .unrestricted("c-1", "alice", superuserAdmissible = false)
      .copy(preferredNode = Some(target))
    val out = fx.leg(caller, poolKey, "SELECT 1", None, true).unsafeRunSync()
    out.map(_.nodeId) shouldBe Right(target)
    out.foreach(_.close())

  it should "record the caller's source as the audit origin" in:
    val fx     = setup(respond = refusing)
    val caller = ExecCaller
      .unrestricted("c-2", "alice", superuserAdmissible = false)
      .copy(source = "rest-data")
    fx.leg(caller, poolKey, "SELECT * FROM t", None, true).unsafeRunSync() shouldBe a[Left[?, ?]]
    fx.journal.drainNow()
    fx.store.events.map(_.origin) shouldBe List("rest-data")

  it should "keep the FlightSQL origin for a caller that names no source" in:
    val fx = setup(respond = refusing)
    fx.leg(
      ExecCaller.unrestricted("c-3", "alice", superuserAdmissible = false),
      poolKey,
      "SELECT * FROM t",
      None,
      true
    ).unsafeRunSync()
    fx.journal.drainNow()
    fx.store.events.map(_.origin) shouldBe List("flightsql")

  "the routed executor" should "hold a superuser's token to its reads, and record the refusal" in:
    val rows = new InMemoryControlPlaneStore()
    rows.upsertUserIdentity(
      RbacUser(id = "u-root", tenant = None, username = "root", kind = "admin")
    )
    val sent = new java.util.concurrent.atomic.AtomicInteger(0)
    val fx   = setup(
      respond = () => IO { sent.incrementAndGet(); TestArrow.okResponse() },
      controlPlane = rows
    )
    def run(r: TokenRestriction, sql: String) = fx
      .executor(
        ExecCaller("mcp-pat-1", "root", r, superuserAdmissible = true, patId = Some("pat-1")),
        poolKey,
        sql
      )
      .unsafeRunSync()
    val readOnly   = TokenRestriction.Unrestricted.copy(verbCeiling = Some("RO"))
    val branchOnly = TokenRestriction.Unrestricted.copy(branchOnly = true)
    val branchText =
      "access denied: write_requires_branch: this token may only write on a branch " +
        "(create_branch, then pass branch=<name>)"
    val refused = List(
      (readOnly, "DROP TABLE t", "access denied: this token may only read"),
      (branchOnly, "SELECT 1; DELETE FROM t", branchText),
      (branchOnly, "DELETE FROM t", branchText)
    )
    refused.foreach { (r, sql, text) =>
      run(r, sql).left.toOption.collect { case RouterFailure.AccessDenied(t, _) => t } shouldBe
        Some(text)
    }
    sent.get shouldBe 0
    fx.journal.drainNow()
    fx.store
      .searchStatements(StatementQuery(limit = 10))
      .map(row => (row.event.sql, row.event.status, row.event.patId))
      .reverse shouldBe refused.map((_, sql, _) => (sql, "denied", Some("pat-1")))
    fx.store.events.map(_.family) shouldBe List.fill(3)("data-denial")
    List(readOnly, branchOnly).foreach { r =>
      val out = run(r, "SELECT 1")
      out.isRight shouldBe true
      out.foreach(_.close())
    }
    run(TokenRestriction.Unrestricted, "DROP TABLE t").map(_.close()) shouldBe Right(())

  it should "answer within the token's limit and close a late result" in:
    // The node call blocks like the real one (IO.blocking, not interruptible by cancellation) and
    // answers after 1.5s whatever happens, so a wait that is not bounded shows up as elapsed time
    // rather than as a hung suite.
    val release = new CountDownLatch(1)
    val fx      = setup(respond =
      () => IO.blocking { release.await(1500, TimeUnit.MILLISECONDS); TestArrow.okResponse() }
    )
    val t0  = System.nanoTime()
    val out = fx.executor(timedSystem("c-4", 50), poolKey, "SELECT 1").unsafeRunSync()
    (System.nanoTime() - t0).nanos should be < 1.second
    out match
      case Left(RouterFailure.TimedOut(m)) => m should include("50ms")
      case other                           => fail(s"expected TimedOut, got $other")
    // The statement is still running on the node and still registered.
    fx.router.registry.list() should have size 1
    release.countDown()
    // Closing the late result deregisters it; a plain timeoutTo dropped it unclosed.
    val deadline = System.nanoTime() + 5.seconds.toNanos
    while fx.router.registry.list().nonEmpty && System.nanoTime() < deadline do Thread.sleep(10)
    fx.router.registry.list() shouldBe empty

  it should "count the token's limit from the statement's arrival, the router's deadline too" in:
    val sent = new java.util.concurrent.atomic.AtomicInteger(0)
    val fx   = setup(respond = () => IO { sent.incrementAndGet(); TestArrow.okResponse() })
    val out  = fx
      .executor(
        timedSystem("c-6", 1000).copy(arrivedAt = Some(java.time.Instant.now().minusSeconds(5))),
        poolKey,
        "SELECT 1"
      )
      .unsafeRunSync()
    out match
      case Left(RouterFailure.TimedOut(_)) => ()
      case other                           => fail(s"expected TimedOut, got $other")
    // The router refused it past its deadline: nothing was sent, nothing stays registered.
    Thread.sleep(300)
    sent.get shouldBe 0
    fx.router.registry.list() shouldBe Nil

  "RoutedExecutor.left" should "be what is left of the limit since the arrival, never negative" in:
    val now = java.time.Instant.parse("2026-12-17T10:00:00Z")
    RoutedExecutor.left(None, 500, now) shouldBe 500.millis
    RoutedExecutor.left(Some(now.minusMillis(200)), 500, now) shouldBe 300.millis
    RoutedExecutor.left(Some(now.minusSeconds(5)), 500, now) shouldBe Duration.Zero

  "the routed executor" should "hand a result delivered within the limit to the caller, still open" in:
    val fx  = setup()
    val out = fx.executor(timedSystem("c-5", 5000), poolKey, "SELECT 1").unsafeRunSync()
    out shouldBe a[Right[?, ?]]
    fx.router.registry.list() should have size 1
    out.foreach(_.close())
    fx.router.registry.list() shouldBe empty
