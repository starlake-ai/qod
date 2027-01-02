package ai.starlake.quack.ondemand.api

import ai.starlake.quack.edge.{ActiveStatementRegistry, ConnectionContext, StatementHistoryStore}
import ai.starlake.quack.ondemand.state.InMemoryControlPlaneStore
import ai.starlake.quack.ondemand.telemetry.testkit.RecordingTelemetryStore
import ai.starlake.quack.ondemand.telemetry.{EventJournal, StatementEvent, StatementQuery}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.util.concurrent.{CountDownLatch, TimeUnit}
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future}

class KillBroadcastSpec extends AnyFlatSpec with Matchers:

  private def freshHandlers(
      registry: ActiveStatementRegistry,
      history: StatementHistoryStore,
      journal: EventJournal = EventJournal.noop
  ) =
    new ActiveStatementHandlers(
      registry,
      history,
      journal,
      new InMemoryControlPlaneStore(),
      haEnabled = false
    )

  /** Runs `stop` on handlers of `registry`, and returns what the stored history then holds. */
  private def stored(
      registry: ActiveStatementRegistry,
      history: StatementHistoryStore = new StatementHistoryStore()
  )(stop: ActiveStatementHandlers => Unit): List[StatementEvent] =
    val telemetry = new RecordingTelemetryStore
    val journal   = new EventJournal(telemetry)
    stop(freshHandlers(registry, history, journal))
    journal.drainNow()
    telemetry.searchStatements(StatementQuery()).map(_.event)

  // The console's History page and `GET /api/history/statements` read the stored history (#630).
  "A stop" should "be stored in the statement history, as killed or as timeout" in:
    val t0    = java.time.Instant.now().minusSeconds(5)
    val stops = List[(String, String => ActiveStatementHandlers => Unit)](
      "killed"  -> (id => _.onKillBroadcast(KillBroadcast.encode(id, None))),
      "killed"  -> (_ => h => { h.killByPats(Set("pat-a")); () }),
      "timeout" -> (_ => h => { h.expireOverdue(); () })
    )
    for (status, stop) <- stops do
      val registry = new ActiveStatementRegistry()
      val id       = registry.register(
        "alice",
        "acme",
        "bi",
        "n1",
        "SELECT 1",
        patId = Some("pat-a"),
        now = t0,
        deadline = Some(t0.plusSeconds(1)),
        tenantDb = Some("acme_sales")
      )
      val rows = stored(registry)(stop(id))
      rows should have size 1
      val row = rows.head
      row.status shouldBe status
      (row.username, row.tenant, row.tenantDb, row.pool, row.nodeId) shouldBe
        ("alice", "acme", Some("acme_sales"), "bi", "n1")
      (row.sql, row.patId, row.error) shouldBe ("SELECT 1", Some("pat-a"), None)
      row.durationMs should be >= 5000L

  it should "be stored without the password its statement holds" in:
    val registry = new ActiveStatementRegistry()
    val history  = new StatementHistoryStore()
    val id       =
      registry.register("root", "acme", "bi", "n1", "CREATE USER bob PASSWORD 'topsecret'")
    val rows = stored(registry, history)(_.onKillBroadcast(KillBroadcast.encode(id, None)))
    (rows.map(_.sql) ++ history.snapshot(10).map(_.sql)) shouldBe
      List.fill(2)(ai.starlake.quack.edge.admin.AdminSqlParser.RedactedPlaceholder)

  it should "store no more of a long statement than its own row does" in:
    val registry = new ActiveStatementRegistry()
    val long     = "SELECT " + "1," * 400 + "1"
    val id       = registry.register("alice", "acme", "bi", "n1", long)
    stored(registry)(_.onKillBroadcast(KillBroadcast.encode(id, None))).map(_.sql) shouldBe
      List(long.take(500))

  it should "store nothing for a probe" in:
    val registry = new ActiveStatementRegistry()
    val t0       = java.time.Instant.parse("2026-12-17T10:00:00Z")
    registry.register("alice", "acme", "bi", "n1", "SELECT 1", deadline = Some(t0), listed = false)
    stored(registry) { h => h.expireOverdue(t0) shouldBe 1; () } shouldBe Nil

  "onKillBroadcast" should "kill an owned statement within the tenant scope and record killed" in:
    val registry = new ActiveStatementRegistry()
    val history  = new StatementHistoryStore()
    val h        = freshHandlers(registry, history)
    val id       = registry.register("alice", "acme", "bi", "n1", "SELECT 1")
    h.onKillBroadcast(KillBroadcast.encode(id, Some(List("acme"))))
    registry.list() shouldBe Nil
    history.snapshot(10).map(_.status) shouldBe List("killed")

  it should "ignore a broadcast whose tenant scope does not cover the statement" in:
    val registry = new ActiveStatementRegistry()
    val h        = freshHandlers(registry, new StatementHistoryStore())
    val id       = registry.register("bob", "globex", "bi", "n1", "SELECT 1")
    h.onKillBroadcast(KillBroadcast.encode(id, Some(List("acme"))))
    registry.list().map(_.id) shouldBe List(id)

  it should "ignore malformed payloads and unknown ids" in:
    val registry = new ActiveStatementRegistry()
    val h        = freshHandlers(registry, new StatementHistoryStore())
    h.onKillBroadcast("not json")
    h.onKillBroadcast(KillBroadcast.encode("unknown-id", None))
    registry.list() shouldBe Nil

  "killByPats" should "kill matching statements, record killed, and count them" in:
    val registry = new ActiveStatementRegistry()
    val history  = new StatementHistoryStore()
    val h        = freshHandlers(registry, history)
    registry.register("agent", "acme", "bi", "n1", "SELECT 1", patId = Some("pat-a"))
    registry.register("agent", "acme", "bi", "n1", "SELECT 2", patId = Some("pat-b"))
    val idSession = registry.register("alice", "acme", "bi", "n1", "SELECT 3")
    h.killByPats(Set("pat-a", "pat-b")) shouldBe 2
    registry.list().map(_.id) shouldBe List(idSession)
    history.snapshot(10).map(_.status) shouldBe List("killed", "killed")

  it should "kill both statements sharing one patId and record both" in:
    val registry = new ActiveStatementRegistry()
    val history  = new StatementHistoryStore()
    val h        = freshHandlers(registry, history)
    registry.register("agent", "acme", "bi", "n1", "SELECT 1", patId = Some("pat-shared"))
    registry.register("agent", "acme", "bi", "n1", "SELECT 2", patId = Some("pat-shared"))
    val idSession = registry.register("alice", "acme", "bi", "n1", "SELECT 3")
    h.killByPats(Set("pat-shared")) shouldBe 2
    registry.list().map(_.id) shouldBe List(idSession)
    history.snapshot(10).map(_.status) shouldBe List("killed", "killed")

  it should "take and count every statement at once, and stop each apart" in:
    val registry = new ActiveStatementRegistry()
    val history  = new StatementHistoryStore()
    val h        = freshHandlers(registry, history)
    val held     = new CountDownLatch(1)
    val stopped  = new CountDownLatch(3)
    // Nodes that do not answer their interrupt: each handle blocks until released.
    (1 to 3).foreach { i =>
      val id = registry.register("agent", "acme", "bi", s"n$i", "SELECT 1", patId = Some("pat-a"))
      registry.attachCancel(id, () => { stopped.countDown(); held.await() })
    }
    val killed = Future(h.killByPats(Set("pat-a")))(using ExecutionContext.global)
    try
      Await.result(killed, 5.seconds) shouldBe 3
      registry.list() shouldBe Nil
      history.snapshot(10).map(_.status) shouldBe List("killed", "killed", "killed")
      stopped.await(5, TimeUnit.SECONDS) shouldBe true
    finally held.countDown()

  "expireOverdue" should "stop the statements past their deadline and record each as timeout" in:
    val registry = new ActiveStatementRegistry()
    val history  = new StatementHistoryStore()
    val h        = freshHandlers(registry, history)
    val t0       = java.time.Instant.parse("2026-12-17T10:00:00Z")
    val stopped  = new java.util.concurrent.atomic.AtomicInteger(0)
    val overdue  =
      registry.register("alice", "acme", "bi", "n1", "SELECT 1", now = t0, deadline = Some(t0))
    registry.attachCancel(overdue, () => { stopped.incrementAndGet(); () })
    val later =
      registry.register("bob", "acme", "bi", "n1", "SELECT 2", deadline = Some(t0.plusSeconds(60)))
    registry.register("carol", "acme", "bi", "n1", "SELECT 3") // no limit
    h.expireOverdue(t0.plusSeconds(1)) shouldBe 1
    stopped.get shouldBe 1
    registry.timedOut(overdue) shouldBe true
    registry.list().map(_.id) should contain(later)
    registry.list() should have size 2
    history.snapshot(10).map(r => (r.user, r.status)) shouldBe List(("alice", "timeout"))

  it should "record every overdue statement before any stop runs, and stop each apart" in:
    val registry = new ActiveStatementRegistry()
    val history  = new StatementHistoryStore()
    val h        = freshHandlers(registry, history)
    val t0       = java.time.Instant.parse("2026-12-17T10:00:00Z")
    val held     = new java.util.concurrent.CountDownLatch(1)
    val other    = new java.util.concurrent.CountDownLatch(1)
    val stuck    =
      registry.register("alice", "acme", "bi", "n1", "SELECT 1", now = t0, deadline = Some(t0))
    val next =
      registry.register("bob", "acme", "bi", "n2", "SELECT 2", now = t0, deadline = Some(t0))
    // A node that does not answer its interrupt: the handle blocks until released.
    registry.attachCancel(stuck, () => { held.await(); () })
    registry.attachCancel(next, () => other.countDown())
    val t1 = System.nanoTime()
    h.expireOverdue(t0.plusSeconds(1), ActiveStatementHandlers.stopApart) shouldBe 2
    (System.nanoTime() - t1) should be < 2_000_000_000L
    other.await(5, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
    registry.timedOut(stuck) shouldBe true
    registry.timedOut(next) shouldBe true
    history.snapshot(10).map(_.status) shouldBe List("timeout", "timeout")
    held.countDown()

  it should "stop a probe past its deadline without a history row" in:
    val registry = new ActiveStatementRegistry()
    val history  = new StatementHistoryStore()
    val h        = freshHandlers(registry, history)
    val t0       = java.time.Instant.parse("2026-12-17T10:00:00Z")
    registry.register("alice", "acme", "bi", "n1", "SELECT 1", deadline = Some(t0), listed = false)
    h.expireOverdue(t0) shouldBe 1
    history.snapshot(10) shouldBe Nil

  "onPatKillBroadcast" should "kill by pat set from the wire payload" in:
    val registry = new ActiveStatementRegistry()
    val history  = new StatementHistoryStore()
    val h        = freshHandlers(registry, history)
    registry.register("agent", "acme", "bi", "n1", "SELECT 1", patId = Some("pat-a"))
    h.onPatKillBroadcast(PatKillBroadcast.encode(Set("pat-a")))
    registry.list() shouldBe Nil
    history.snapshot(10).map(_.status) shouldBe List("killed")

  // Revocation ends the token's FlightSQL sessions too, on the replica that revoked (killByPats)
  // and on every other (the qod_pat_kill payload): each is bound with the token id it opened with.
  "killByPats and onPatKillBroadcast" should "drop the FlightSQL sessions of the named tokens only" in:
    val poolKey = ai.starlake.quack.model.PoolKey("acme", "acme_db", "bi")
    val peers   = List("kb-direct", "kb-wire", "kb-other", "kb-password")
    try
      ConnectionContext.bind(
        "kb-direct",
        poolKey,
        "c1",
        "agent",
        None,
        pat = Some(
          ConnectionContext
            .BoundPat("pat-direct", _ => ai.starlake.quack.ondemand.auth.PatRecheck.Live(None))
        ),
        workloadMappingId = None
      )
      ConnectionContext.bind(
        "kb-wire",
        poolKey,
        "c2",
        "agent",
        None,
        pat = Some(
          ConnectionContext
            .BoundPat("pat-wire", _ => ai.starlake.quack.ondemand.auth.PatRecheck.Live(None))
        ),
        workloadMappingId = None
      )
      ConnectionContext.bind(
        "kb-other",
        poolKey,
        "c3",
        "agent",
        None,
        pat = Some(
          ConnectionContext
            .BoundPat("pat-other", _ => ai.starlake.quack.ondemand.auth.PatRecheck.Live(None))
        ),
        workloadMappingId = None
      )
      ConnectionContext.bind(
        "kb-password",
        poolKey,
        "c4",
        "alice",
        None,
        pat = None,
        workloadMappingId = None
      )
      val h = freshHandlers(new ActiveStatementRegistry(), new StatementHistoryStore())
      h.killByPats(Set("pat-direct"))
      ConnectionContext.entry("kb-direct") shouldBe None
      ConnectionContext.entry("kb-wire").isDefined shouldBe true
      h.onPatKillBroadcast(PatKillBroadcast.encode(Set("pat-wire")))
      ConnectionContext.entry("kb-wire") shouldBe None
      ConnectionContext.entry("kb-other").map(_.patId) shouldBe Some(Some("pat-other"))
      ConnectionContext.entry("kb-password").map(_.user) shouldBe Some("alice")
    finally peers.foreach(ConnectionContext.unbind)

  "PatKillBroadcast.encodeBatches" should "split large pat sets into decodable NOTIFY-sized payloads" in:
    val ids      = (1 to 101).map(i => f"pat-$i%032d").toSet
    val payloads = PatKillBroadcast.encodeBatches(ids)
    payloads should have size 2
    payloads.foreach(p => p.getBytes("UTF-8").length should be < 8000)
    val decoded = payloads.flatMap { p =>
      io.circe.parser.decode[PatKillBroadcast](p).toOption.map(_.patIds).getOrElse(Nil)
    }
    decoded.toSet shouldBe ids

  it should "keep exactly 100 ids in a single payload and send nothing for an empty set" in:
    val ids = (1 to 100).map(i => f"pat-$i%032d").toSet
    PatKillBroadcast.encodeBatches(ids) should have size 1
    PatKillBroadcast.encodeBatches(Set.empty) shouldBe Nil

  it should "ignore malformed payloads and unknown pat ids" in:
    val registry = new ActiveStatementRegistry()
    val h        = freshHandlers(registry, new StatementHistoryStore())
    val id       = registry.register("agent", "acme", "bi", "n1", "SELECT 1", patId = Some("pat-a"))
    h.onPatKillBroadcast("not json")
    h.onPatKillBroadcast(PatKillBroadcast.encode(Set("pat-unknown")))
    registry.list().map(_.id) shouldBe List(id)
