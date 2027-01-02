package ai.starlake.quack.edge

import ai.starlake.quack.ondemand.runtime.testkit.TestPorts
import ai.starlake.quack.edge.adapter._
import ai.starlake.quack.edge.meta.MetadataFilterRewriter
import ai.starlake.quack.model.{
  NodeSpec,
  PoolKey,
  RoleDistribution,
  RunningNode,
  Tenant,
  TenantDbKind
}
import ai.starlake.quack.ondemand.PoolSupervisor
import ai.starlake.quack.ondemand.runtime.QuackBackend
import ai.starlake.quack.ondemand.state.InMemoryControlPlaneStore
import ai.starlake.quack.ondemand.telemetry.EventJournal
import ai.starlake.quack.ondemand.telemetry.testkit.RecordingTelemetryStore
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant
import scala.collection.concurrent.TrieMap

/** Verifies that [[FlightSqlRouter]] emits the correct audit journal events for data-plane
  * outcomes: denied statements (data-denial/sql.denied), write statements (data-write/sql.write),
  * DDL statements (data-write/sql.ddl), and that SELECT queries produce no event.
  *
  * Uses the same no-Flight-wire fixture stack as [[FlightSqlRouterSpec]].
  */
class FlightSqlRouterAuditSpec extends AnyFlatSpec with Matchers:

  private val poolKey: PoolKey = PoolKey("acme", "acme_default", "sales")

  private def defaultStub: () => QuackResponse = () => TestArrow.okResponse()

  private def buildSupervisor(
      replicas: Int = 1,
      tracker: NodeLoadTracker = new NodeLoadTracker(unchecked = NodeLoadTracker.Unchecked.Routed)
  ): PoolSupervisor =
    val backend = new QuackBackend:
      def allowsLocalFiles = true

      private val n          = TrieMap.empty[String, RunningNode]
      def start(s: NodeSpec) = IO {
        val r = RunningNode(
          s.nodeId,
          s.poolKey,
          s.role,
          "127.0.0.1",
          TestPorts.ofSlot(21500, s.nodeId),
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
    val sup = new PoolSupervisor(backend, tracker, new InMemoryControlPlaneStore())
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
    sup.createPool(poolKey, RoleDistribution(0, 0, replicas)).unsafeRunSync()
    sup

  /** Builds a router wired to a [[RecordingTelemetryStore]]-backed journal. Returns (router,
    * journal, store) so the test can call drainNow() and then assert on store.events.
    */
  private def setupWithJournal(
      stub: () => QuackResponse = defaultStub
  ): (FlightSqlRouter, EventJournal, RecordingTelemetryStore) =
    val sup     = buildSupervisor()
    val store   = new RecordingTelemetryStore
    val journal = new EventJournal(store)
    val tracker = new NodeLoadTracker(unchecked = NodeLoadTracker.Unchecked.Routed)
    val client  = new QuackHttpClient(TestArrow.sharedAllocator):
      override def query(
          endpoint: String,
          token: String,
          sql: String,
          session: Option[String],
          authorize: () => String,
          interrupt: Option[cats.effect.kernel.DeferredSource[IO, Unit]]
      ) =
        IO.pure(stub())
    val adapter =
      new QuackHttpAdapter(client, tracker, ai.starlake.quack.edge.authz.NodeKeys.ephemeral())
    val sessions = new SessionRegistry
    val router   = new FlightSqlRouter(
      sup,
      sessions,
      tracker,
      adapter,
      journal = journal,
      metadataFilterRewriter = new MetadataFilterRewriter(enabled = true, opaTenant = _ => false),
      protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled
    )
    (router, journal, store)

  "FlightSqlRouter audit journal" should
    "emit data-write/sql.write/ok for an INSERT with actor, tenant, origin, sql, durationMs" in {
      val (router, journal, store) = setupWithJournal()
      router
        .execute("aud-1", "alice", poolKey, "INSERT INTO acme.public.t VALUES (1)", recordAs = None)
        .unsafeRunSync()
      journal.drainNow()
      store.events should have size 1
      val e = store.events.head
      e.family shouldBe "data-write"
      e.action shouldBe "sql.write"
      e.outcome shouldBe "ok"
      e.actor shouldBe "alice"
      e.tenant shouldBe Some("acme")
      e.origin shouldBe "flightsql"
      e.detail.contains("sql") shouldBe true
      e.detail.contains("durationMs") shouldBe true
    }

  it should "thread patId into the data-write audit event" in {
    val (router, journal, store) = setupWithJournal()
    router
      .execute(
        "aud-1b",
        "alice",
        poolKey,
        "INSERT INTO acme.public.t VALUES (1)",
        patId = Some("pat-7"),
        recordAs = None
      )
      .unsafeRunSync()
    journal.drainNow()
    store.events should have size 1
    store.events.head.patId shouldBe Some("pat-7")
  }

  it should "leave patId at None on a data-write event when execute() carries none" in {
    val (router, journal, store) = setupWithJournal()
    router
      .execute("aud-1c", "alice", poolKey, "INSERT INTO acme.public.t VALUES (1)", recordAs = None)
      .unsafeRunSync()
    journal.drainNow()
    store.events should have size 1
    store.events.head.patId shouldBe None
  }

  it should "stamp the audit origin with the source the caller of execute names" in {
    val refusal = () =>
      QuackResponse.Failed(
        QuackError.Permanent(
          "Permission Error: QoD: user:alice lacks grants on cat.sch.tbl:select"
        ),
        1L
      )
    val (router, journal, store) = setupWithJournal(stub = refusal)
    router
      .execute(
        "aud-src",
        "alice",
        poolKey,
        "SELECT * FROM cat.sch.tbl",
        source = "rest-data",
        recordAs = None
      )
      .unsafeRunSync()
    journal.drainNow()
    store.events should have size 1
    store.events.head.action shouldBe "sql.denied"
    store.events.head.origin shouldBe "rest-data"
  }

  it should "emit data-write/sql.ddl/ok for a CREATE TABLE" in {
    val (router, journal, store) = setupWithJournal()
    router
      .execute("aud-2", "alice", poolKey, "CREATE TABLE acme.public.foo (id INT)", recordAs = None)
      .unsafeRunSync()
    journal.drainNow()
    store.events should have size 1
    val e = store.events.head
    e.family shouldBe "data-write"
    e.action shouldBe "sql.ddl"
    e.outcome shouldBe "ok"
  }

  it should "emit NO journal event for a SELECT" in {
    val (router, journal, store) = setupWithJournal()
    router.execute("aud-3", "alice", poolKey, "SELECT 1", recordAs = None).unsafeRunSync()
    journal.drainNow()
    store.events shouldBe empty
  }

  it should "emit data-denial/sql.denied/denied for a node's authorization refusal" in {
    val refusal = () =>
      QuackResponse.Failed(
        QuackError.Permanent(
          "Permission Error: QoD: user:alice lacks grants on cat.sch.tbl:insert"
        ),
        1L
      )
    val (router, journal, store) = setupWithJournal(stub = refusal)
    router
      .execute(
        "aud-5",
        "alice",
        poolKey,
        "INSERT INTO cat.sch.tbl VALUES (1)",
        patId = Some("pat-9"),
        recordAs = None
      )
      .unsafeRunSync()
    journal.drainNow()
    store.events should have size 1
    val e = store.events.head
    e.family shouldBe "data-denial"
    e.action shouldBe "sql.denied"
    e.outcome shouldBe "denied"
    e.actor shouldBe "alice"
    e.tenant shouldBe Some("acme")
    e.origin shouldBe "flightsql"
    e.patId shouldBe Some("pat-9")
    e.detail("sql") shouldBe "INSERT INTO cat.sch.tbl VALUES (1)"
    e.detail("reason") should include("QoD: user:alice lacks grants on cat.sch.tbl:insert")
  }

  it should "not throw and not record when using the default noop journal (EventJournal.noop)" in {
    val sup     = buildSupervisor()
    val tracker = new NodeLoadTracker(unchecked = NodeLoadTracker.Unchecked.Routed)
    val client  = new QuackHttpClient(TestArrow.sharedAllocator):
      override def query(
          endpoint: String,
          token: String,
          sql: String,
          session: Option[String],
          authorize: () => String,
          interrupt: Option[cats.effect.kernel.DeferredSource[IO, Unit]]
      ) =
        IO.pure(defaultStub())
    val adapter =
      new QuackHttpAdapter(client, tracker, ai.starlake.quack.edge.authz.NodeKeys.ephemeral())
    val sessions = new SessionRegistry
    // No journal param -> defaults to EventJournal.noop
    val router = new FlightSqlRouter(
      sup,
      sessions,
      tracker,
      adapter,
      metadataFilterRewriter = new MetadataFilterRewriter(enabled = true, opaTenant = _ => false),
      protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled
    )
    val result = router
      .execute("aud-5", "alice", poolKey, "INSERT INTO acme.public.t VALUES (1)", recordAs = None)
      .unsafeRunSync()
    result shouldBe a[Right[?, ?]]
  }

  /** Two nodes behind one scripted transport, driven by the real client, adapter and protocol: the
    * first node a connection reaches answers every request as a quack node whose database is closed
    * (`must_invalidate` set), the other runs each session handle and answers each statement with
    * `statement`. `executions` counts the statements sent to a node, session handles aside.
    */
  private final class ClosedAndOpen(statement: () => IO[Array[Byte]]):
    val executions         = new java.util.concurrent.atomic.AtomicInteger(0)
    private val closedPort = new java.util.concurrent.atomic.AtomicInteger(-1)
    def closedOn: Int      = closedPort.get

    val transport: QuackTransport = new QuackTransport:
      def post(uri: java.net.URI, body: Array[Byte]): IO[Array[Byte]] = IO.defer {
        val t       = QuackNativeBridge.parseMessageType(body)
        val connect = t == MessageType.ConnectionRequest.wireOrdinal
        if connect then closedPort.compareAndSet(-1, uri.getPort)
        if uri.getPort == closedPort.get then IO(QuackTestFixtures.closedDatabaseErrorResponse())
        else if t == MessageType.PrepareRequest.wireOrdinal then
          val text = new String(body, java.nio.charset.StandardCharsets.ISO_8859_1)
          if text.contains("CALL system.main.qod_session(") then
            IO(
              QuackTestFixtures
                .serializeSamplePrepareResponse(java.math.BigInteger.ONE, false, false)
            )
          else IO(executions.incrementAndGet()) *> statement()
        else IO(QuackTestFixtures.serializeSampleConnectionResponse("conn-open"))
      }

  /** A router over a two-node pool whose nodes `nodes` serves (see [[ClosedAndOpen]]), with the
    * nodes it routes to.
    */
  private def setupClosedAndOpen(
      nodes: ClosedAndOpen
  ): (FlightSqlRouter, EventJournal, RecordingTelemetryStore, List[RunningNode]) =
    val tracker = new NodeLoadTracker(unchecked = NodeLoadTracker.Unchecked.Routed)
    val sup     = buildSupervisor(replicas = 2, tracker = tracker)
    val store   = new RecordingTelemetryStore
    val journal = new EventJournal(store)
    val client  = new QuackHttpClient(
      TestArrow.sharedAllocator,
      protocolFactory = Some(alloc => new QuackProtocol(nodes.transport, alloc))
    )
    val adapter =
      new QuackHttpAdapter(client, tracker, ai.starlake.quack.edge.authz.NodeKeys.ephemeral())
    val router = new FlightSqlRouter(
      sup,
      new SessionRegistry,
      tracker,
      adapter,
      journal = journal,
      metadataFilterRewriter = new MetadataFilterRewriter(enabled = true, opaTenant = _ => false),
      protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled
    )
    (router, journal, store, sup.get(poolKey).get.nodes)

  /** A tenant user's effective set: the real client mints a session handle for its principal. */
  private val alice = ai.starlake.quack.ondemand.rbac.EffectiveSet(
    ai.starlake.quack.ondemand.state.RbacUser("u-alice", Some(poolKey.tenant), "alice", "user"),
    Nil,
    Nil,
    Nil,
    Nil,
    Nil
  )

  it should "audit a write or DDL a closed node refused once, on the node that ran it" in
    // The first node refuses the connection with its database closed, so nothing was sent: the
    // router runs the statement on the other node, and books both tries.
    Seq(
      "INSERT INTO acme.public.t VALUES (1)"  -> "sql.write",
      "CREATE TABLE acme.public.foo (id INT)" -> "sql.ddl"
    ).foreach { (sql, action) =>
      val nodes = new ClosedAndOpen(() =>
        IO(QuackTestFixtures.serializeSamplePrepareResponse(java.math.BigInteger.TWO, false, true))
      )
      val (router, journal, store, running) = setupClosedAndOpen(nodes)
      val answer                            = router
        .execute("aud-closed", "alice", poolKey, sql, effectiveSet = Some(alice), recordAs = None)
        .unsafeRunSync()
      answer shouldBe a[Right[?, ?]]
      answer.foreach(_.close())
      nodes.executions.get shouldBe 1
      journal.drainNow()
      store.events.map(e => (e.family, e.action, e.outcome)) shouldBe
        List(("data-write", action, "ok"))
      val closedId = running.find(_.port == nodes.closedOn).get.nodeId
      val openId   = running.find(_.port != nodes.closedOn).get.nodeId
      val rows     = router.history.snapshot(2).reverse
      rows.map(r => (r.nodeId, r.status)) shouldBe List(closedId -> "transient", openId -> "ok")
      rows.head.error shouldBe Some(QuackProtocol.DatabaseClosed)
      rows(1).error shouldBe None
    }

  it should "name the retry node when a retried write is lost after it was sent" in {
    // The retry node took the INSERT and its answer was lost: it may have committed there, so the
    // client reads "outcome is unknown" and history names that node.
    val nodes =
      new ClosedAndOpen(() => IO.raiseError(QuackWireError.Transient("HTTP 503 from Quack node")))
    val (router, journal, store, running) = setupClosedAndOpen(nodes)
    router
      .execute(
        "aud-lost",
        "alice",
        poolKey,
        "INSERT INTO acme.public.t VALUES (1)",
        effectiveSet = Some(alice),
        recordAs = None
      )
      .unsafeRunSync() match
      case Left(RouterFailure.Internal(reason)) =>
        reason should include("outcome is unknown")
        reason should include("HTTP 503 from Quack node")
      case other => fail(s"expected an unknown outcome, got $other")
    nodes.executions.get shouldBe 1
    journal.drainNow()
    store.events shouldBe empty
    val closedId = running.find(_.port == nodes.closedOn).get.nodeId
    val openId   = running.find(_.port != nodes.closedOn).get.nodeId
    val rows     = router.history.snapshot(2).reverse
    rows.map(r => (r.nodeId, r.status)) shouldBe
      List(closedId -> "transient", openId -> "transient")
    rows(1).error.get should include("HTTP 503 from Quack node")
  }
