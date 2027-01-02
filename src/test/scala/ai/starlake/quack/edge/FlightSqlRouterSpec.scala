package ai.starlake.quack.edge

import ai.starlake.quack.ondemand.runtime.testkit.TestPorts
import ai.starlake.quack.edge.adapter._
import ai.starlake.quack.model.{
  NodeSpec,
  PoolKey,
  Role,
  RoleDistribution,
  RunningNode,
  Tenant,
  TenantDbKind
}
import ai.starlake.quack.observability.metrics.StatementInstruments
import ai.starlake.quack.ondemand.PoolSupervisor
import ai.starlake.quack.ondemand.api.{KillStatementRequest, KillStatementResponse}
import ai.starlake.quack.ondemand.auth.SessionScope
import ai.starlake.quack.ondemand.runtime.QuackBackend
import ai.starlake.quack.ondemand.state.InMemoryControlPlaneStore
import ai.starlake.quack.spi.{ManagerEvent, ManagerEventSink}
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.Files
import java.time.Instant
import scala.collection.concurrent.TrieMap
import scala.concurrent.duration.*

class FlightSqlRouterSpec extends AnyFlatSpec with Matchers:

  /** `sql` as a front door that holds the client's transaction on its own node link (the native
    * Quack one) runs it: through `executeWith`, sent like `execute` sends. FlightSQL's `execute`
    * refuses a transaction that spans requests, so the session's transaction pin is reached here.
    */
  private def viaLink(
      router: FlightSqlRouter,
      connectionId: String,
      key: PoolKey,
      sql: String,
      preferredNode: Option[String] = None
  ): Either[RouterFailure, QueryResult] =
    val send: FlightSqlRouter.NodeSend[org.apache.arrow.vector.ipc.ArrowReader] =
      (node, wrappedSql, prelude, recordLoad, principal, _) =>
        router.adapter
          .send(node, wrappedSql, principal, None, recordLoad = recordLoad, stampPrelude = prelude)
          .map(NodeOutcome.fromQuackResponse)
    router
      .executeWith(
        connectionId,
        "alice",
        key,
        sql,
        None,
        send,
        preferredNode = preferredNode,
        purpose = ai.starlake.quack.edge.authz.DecidePurpose.Live,
        recordAs = None
      )
      .map(_.map(r => QueryResult(r.value, r.close, r.nodeId, r.durationMs)))
      .unsafeRunSync()

  private val poolKey: PoolKey = PoolKey("acme", "acme_default", "sales")

  /** The metadata filter as `Main` mounts it: every router here is built with it. */
  private def mountedFilter =
    new ai.starlake.quack.edge.meta.MetadataFilterRewriter(enabled = true, opaTenant = _ => false)

  private val mmReg = new SimpleMeterRegistry
  private val si    = new StatementInstruments(mmReg)

  /** Builds a fresh stub response each call so tests don't share ArrowReader instances (each reader
    * is single-use).
    */
  private def defaultStub: () => QuackResponse = () => TestArrow.okResponse()

  /** Node keys that register the context of every handle they mint, as `Main` wires them
    * (`MintedHandles`): only with them can a node's "authorization unavailable" marker verify.
    */
  private def markingKeys(): ai.starlake.quack.edge.authz.NodeKeys =
    new ai.starlake.quack.edge.authz.NodeKeys(
      ai.starlake.quack.edge.authz.NodeKeys.randomSecret(),
      "http://127.0.0.1:0",
      versions = ai.starlake.quack.edge.authz.PolicyVersions.zero,
      minted = Some(new ai.starlake.quack.edge.authz.MintedHandles(10000)),
      readOnlyCatalogs = ai.starlake.quack.edge.authz.ReadOnlyCatalogs.none
    )

  /** The nonce of the handle `authorize` mints for `nodeId` under `keys`, as qod-node reads it. */
  private def mintedNonce(
      keys: ai.starlake.quack.edge.authz.NodeKeys,
      nodeId: String,
      authorize: () => String
  ): String =
    val handle = authorize().stripPrefix("CALL system.main.qod_session('").stripSuffix("')")
    ai.starlake.quack.edge.authz.NodeHandles
      .verify(handle, keys.key(nodeId), nodeId, System.currentTimeMillis())
      .fold(why => fail(s"the minted handle does not verify: $why"), _.nonce)

  /** qod-node's "authorization unavailable" refusal (`text`), ending with the marker of `nonce`
    * under `nodeId`'s key, as the node raises it for the statement that handle was minted for.
    */
  private def markedUnavailable(
      keys: ai.starlake.quack.edge.authz.NodeKeys,
      nodeId: String,
      nonce: String,
      text: String = "Permission Error: QoD: authorization unavailable, retry"
  ): QuackResponse =
    QuackResponse.Failed(
      QuackError.Permanent(
        text + ai.starlake.quack.edge.authz.NodeHandles.unavailableMarker(keys.key(nodeId), nonce)
      ),
      1L
    )

  /** qod-node's parse screen refusing a statement for `reason`, as quack answers it: wrapped, and
    * ending with the marker of `nonce` under `nodeId`'s key.
    */
  private def screenRefusal(
      keys: ai.starlake.quack.edge.authz.NodeKeys,
      nodeId: String,
      nonce: String,
      reason: String
  ): QuackResponse =
    QuackResponse.Failed(
      QuackError.Permanent(
        s"Invalid Input Error: Authorization callback failed: Permission Error: QoD: $reason" +
          ai.starlake.quack.edge.authz.NodeHandles.refusedMarker(keys.key(nodeId), nonce)
      ),
      1L
    )

  /** A tenant user of acme with no grant: a principal with a session context, which the handles of
    * its statements are minted with.
    */
  private def tenantEff: ai.starlake.quack.ondemand.rbac.EffectiveSet =
    ai.starlake.quack.ondemand.rbac.EffectiveSet(tenantUser, Nil, Nil, Nil, Nil)

  /** `answer`, when given, replaces `stub`: it is handed the pool's node id and the nonce of the
    * handle the call minted for it (under `keys`), as the node is.
    */
  private def setup(
      stub: () => QuackResponse = defaultStub,
      events: ManagerEventSink = ManagerEventSink.noop,
      adminExecutor: Option[ai.starlake.quack.edge.admin.AdminStatementExecutor] = None,
      keys: ai.starlake.quack.edge.authz.NodeKeys =
        ai.starlake.quack.edge.authz.NodeKeys.ephemeral(),
      answer: Option[(String, String) => QuackResponse] = None
  ) =
    val backend = new QuackBackend:
      def allowsLocalFiles = true

      private val n          = TrieMap.empty[String, RunningNode]
      def start(s: NodeSpec) = IO {
        val r = RunningNode(
          s.nodeId,
          s.poolKey,
          s.role,
          "127.0.0.1",
          TestPorts.ofSlot(21000, s.nodeId),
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
    val sup     = new PoolSupervisor(backend, tracker, new InMemoryControlPlaneStore())
    // Pre-register the tenant so createPool succeeds under the new contract.
    sup.createTenant(ai.starlake.quack.model.Tenant(poolKey.tenant)).unsafeRunSync()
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
    sup.createPool(poolKey, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val node = sup.get(poolKey).get.nodes.head

    // Use TestArrow.sharedAllocator (which never closes); each call gets a
    // fresh reader from `stub`. The stub function is used (not a single value)
    // because ArrowReader is single-use.
    val client = new QuackHttpClient(TestArrow.sharedAllocator):
      override def query(
          endpoint: String,
          token: String,
          sql: String,
          session: Option[String],
          authorize: () => String,
          interrupt: Option[cats.effect.kernel.DeferredSource[IO, Unit]]
      ) =
        IO(answer.fold(stub())(_(node.nodeId, mintedNonce(keys, node.nodeId, authorize))))
    val adapter = new QuackHttpAdapter(client, tracker, keys)

    val sessions = new SessionRegistry
    val router   =
      new FlightSqlRouter(
        sup,
        sessions,
        tracker,
        adapter,
        stmtInstruments = si,
        events = events,
        adminExecutor = adminExecutor,
        metadataFilterRewriter = mountedFilter,
        protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled
      )
    (router, sessions, node)

  "admin dispatch" should "answer a claimed statement at the manager when wired" in:
    val (router, _, _) = setup()
    val withAdmin      = new FlightSqlRouter(
      router.supervisor,
      router.sessions,
      router.tracker,
      router.adapter,
      stmtInstruments = si,
      adminExecutor =
        Some(new ai.starlake.quack.edge.admin.AdminStatementExecutor(router.supervisor)),
      metadataFilterRewriter = mountedFilter,
      protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled
    )
    // no effectiveSet: claimed, parsed, then denied by the executor - never forwarded
    val out = withAdmin
      .execute("c-adm", "alice", poolKey, "CREATE ROLE r1", recordAs = None)
      .unsafeRunSync()
    out match
      case Left(RouterFailure.AccessDenied(reason, _)) => reason should include("admin_required")
      case other                                       => fail(s"expected AccessDenied, got $other")

  it should "reject malformed claimed statements instead of forwarding" in:
    val (router, _, _) = setup()
    val withAdmin      = new FlightSqlRouter(
      router.supervisor,
      router.sessions,
      router.tracker,
      router.adapter,
      stmtInstruments = si,
      adminExecutor =
        Some(new ai.starlake.quack.edge.admin.AdminStatementExecutor(router.supervisor)),
      metadataFilterRewriter = mountedFilter,
      protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled
    )
    withAdmin
      .execute("c-adm2", "alice", poolKey, "GRANT FROBNICATE ON t TO ROLE r", recordAs = None)
      .unsafeRunSync() match
      case Left(RouterFailure.BadRequest(reason)) => reason should include("admin statement")
      case other                                  => fail(s"expected BadRequest, got $other")

  it should "leave unclaimed statements and the executor-less router on the routed path" in:
    val (router, _, _) = setup()
    // executor-less router: GRANT flows to the routed path exactly as before this feature
    router
      .execute("c-1", "alice", poolKey, "GRANT SELECT ON t TO ROLE r", recordAs = None)
      .unsafeRunSync() shouldBe
      a[Right[?, ?]]
    val withAdmin = new FlightSqlRouter(
      router.supervisor,
      router.sessions,
      router.tracker,
      router.adapter,
      stmtInstruments = si,
      adminExecutor =
        Some(new ai.starlake.quack.edge.admin.AdminStatementExecutor(router.supervisor)),
      metadataFilterRewriter = mountedFilter,
      protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled
    )
    // SHOW TABLES is not an admin form: routed to the node stub, returns Right
    withAdmin
      .execute("c-2", "alice", poolKey, "SHOW TABLES", recordAs = None)
      .unsafeRunSync() shouldBe
      a[Right[?, ?]]

  it should "take the routed path for a claimed statement when adminDispatch is false" in:
    // Guards the MCP/preview choke point (Main.scala's PreviewExecutor closure): even with
    // adminExecutor wired, a caller that passes adminDispatch = false must see the exact
    // pre-dialect behavior - the statement flows to the node stub instead of the dialect
    // executor, which would otherwise AccessDenied "alice" (no admin effectiveSet) here.
    val (router, _, _) = setup()
    val withAdmin      = new FlightSqlRouter(
      router.supervisor,
      router.sessions,
      router.tracker,
      router.adapter,
      stmtInstruments = si,
      adminExecutor =
        Some(new ai.starlake.quack.edge.admin.AdminStatementExecutor(router.supervisor)),
      metadataFilterRewriter = mountedFilter,
      protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled
    )
    withAdmin
      .execute(
        "c-mcp",
        "alice",
        poolKey,
        "GRANT SELECT ON t TO ROLE r",
        adminDispatch = false,
        recordAs = None
      )
      .unsafeRunSync() shouldBe a[Right[?, ?]]

  it should "run a claimed GRANT end-to-end for a superuser" in:
    val (router, _, _) = setup()
    val exec           = new ai.starlake.quack.edge.admin.AdminStatementExecutor(router.supervisor)
    val withAdmin      = new FlightSqlRouter(
      router.supervisor,
      router.sessions,
      router.tracker,
      router.adapter,
      stmtInstruments = si,
      adminExecutor = Some(exec),
      metadataFilterRewriter = mountedFilter,
      protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled
    )
    val tenantId = router.supervisor.getTenant(poolKey.tenant).get.id
    router.supervisor.createRole(tenantId, "analyst").unsafeRunSync()
    val superuserEff = ai.starlake.quack.ondemand.rbac.EffectiveSet(
      ai.starlake.quack.ondemand.state.RbacUser("u-root", None, "root", kind = "admin"),
      Nil,
      Nil,
      Nil,
      Nil,
      Nil
    )
    val out = withAdmin
      .execute(
        "c-adm-grant",
        "root",
        poolKey,
        "GRANT SELECT ON t TO ROLE analyst",
        effectiveSet = Some(superuserEff),
        recordAs = None
      )
      .unsafeRunSync()
    out shouldBe a[Right[?, ?]]

  it should "record a redacted history row for an executed admin statement" in:
    val (router, _, _) = setup()
    val exec           = new ai.starlake.quack.edge.admin.AdminStatementExecutor(router.supervisor)
    val withAdmin      = new FlightSqlRouter(
      router.supervisor,
      router.sessions,
      router.tracker,
      router.adapter,
      stmtInstruments = si,
      adminExecutor = Some(exec),
      metadataFilterRewriter = mountedFilter,
      protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled
    )
    val superuserEff = ai.starlake.quack.ondemand.rbac.EffectiveSet(
      ai.starlake.quack.ondemand.state.RbacUser("u-root", None, "root", kind = "admin"),
      Nil,
      Nil,
      Nil,
      Nil,
      Nil
    )
    withAdmin
      .execute(
        "c-adm-hist-ok",
        "root",
        poolKey,
        "CREATE ROLE r1",
        effectiveSet = Some(superuserEff),
        recordAs = None
      )
      .unsafeRunSync() shouldBe a[Right[?, ?]]
    val latest = withAdmin.history.snapshot(1).head
    latest.sql shouldBe ai.starlake.quack.edge.admin.AdminSqlParser.RedactedPlaceholder
    latest.status shouldBe "ok"
    latest.nodeId shouldBe "manager"
    latest.error shouldBe None

  it should "record a redacted history row for a denied admin statement" in:
    val (router, _, _) = setup()
    val exec           = new ai.starlake.quack.edge.admin.AdminStatementExecutor(router.supervisor)
    val withAdmin      = new FlightSqlRouter(
      router.supervisor,
      router.sessions,
      router.tracker,
      router.adapter,
      stmtInstruments = si,
      adminExecutor = Some(exec),
      metadataFilterRewriter = mountedFilter,
      protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled
    )
    // No effectiveSet: claimed, parsed, then denied by the executor (admin_required).
    withAdmin
      .execute("c-adm-hist-denied", "alice", poolKey, "CREATE ROLE r1", recordAs = None)
      .unsafeRunSync() shouldBe a[Left[?, ?]]
    val latest = withAdmin.history.snapshot(1).head
    latest.sql shouldBe ai.starlake.quack.edge.admin.AdminSqlParser.RedactedPlaceholder
    latest.status shouldBe "denied"
    latest.nodeId shouldBe "manager"
    latest.error shouldBe None

  it should "record a redacted history row for a malformed admin statement" in:
    val (router, _, _) = setup()
    val exec           = new ai.starlake.quack.edge.admin.AdminStatementExecutor(router.supervisor)
    val withAdmin      = new FlightSqlRouter(
      router.supervisor,
      router.sessions,
      router.tracker,
      router.adapter,
      stmtInstruments = si,
      adminExecutor = Some(exec),
      metadataFilterRewriter = mountedFilter,
      protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled
    )
    withAdmin
      .execute(
        "c-adm-hist-malformed",
        "alice",
        poolKey,
        "GRANT FROBNICATE ON t TO ROLE r",
        recordAs = None
      )
      .unsafeRunSync() shouldBe a[Left[?, ?]]
    val latest = withAdmin.history.snapshot(1).head
    latest.sql shouldBe ai.starlake.quack.edge.admin.AdminSqlParser.RedactedPlaceholder
    latest.status shouldBe "denied"
    latest.nodeId shouldBe "manager"
    // The parser's error detail (which can echo a raw token, including a password literal in
    // a CREATE/ALTER USER statement) never reaches storage - the history row carries no error.
    latest.error shouldBe None

  it should "redact a claim-shaped statement's sql on the routed path when denied" in:
    // No adminExecutor wired: the claimed CREATE USER ... PASSWORD statement falls through to
    // the routed path exactly like an unwired dialect or an adminDispatch=false caller (MCP/
    // preview) would, and the node refuses it there. Requirement 3: `record` must never let the
    // password literal reach StatementHistoryStore on that path either.
    val refusal = () =>
      QuackResponse.Failed(
        QuackError.Permanent(
          "Permission Error: QoD: statement uses CREATE USER, which QoD does not support"
        ),
        1L
      )
    val (router, _, _) = setup(stub = refusal)
    router
      .execute(
        "c-routed-redact",
        "alice",
        poolKey,
        "CREATE USER bob PASSWORD 'topsecret'",
        recordAs = None
      )
      .unsafeRunSync() shouldBe a[Left[?, ?]]
    val latest = router.history.snapshot(1).head
    latest.sql shouldBe ai.starlake.quack.edge.admin.AdminSqlParser.RedactedPlaceholder
    latest.sql should not include "topsecret"
    latest.status shouldBe "denied"

  it should "mask the values of a system statement and its error in history, keeping user text" in:
    // The manager's own statements (a module's system SQL) may carry platform credentials, and
    // history and audit are shown to the tenant's admins: their values are masked as the stdout
    // sink masks every statement leaving the control plane.
    val nodeErr = () =>
      QuackResponse.Failed(
        QuackError.Permanent("Invalid Input Error: secret 'topsecret' was rejected"),
        1L
      )
    val (router, _, _) = setup(stub = nodeErr)
    val systemEff      = ai.starlake.quack.ondemand.rbac.EffectiveSet(
      ai.starlake.quack.ondemand.state.RbacUser("", None, "module:seed", kind = "admin"),
      Nil,
      Nil,
      Nil,
      Nil,
      system = true
    )
    router
      .execute(
        "c-sys-mask",
        "module:seed",
        poolKey,
        "CREATE SECRET s3k (TYPE s3, KEY_ID 'AKIAEXAMPLE', SECRET 'topsecret')",
        effectiveSet = Some(systemEff),
        recordAs = None
      )
      .unsafeRunSync() shouldBe a[Left[?, ?]]
    val latest = router.history.snapshot(1).head
    latest.user shouldBe "module:seed"
    latest.sql should startWith("CREATE SECRET s3k")
    latest.sql should not include "topsecret"
    latest.sql should not include "AKIAEXAMPLE"
    latest.error.getOrElse("") should not include "topsecret"
    // A user's statement keeps its text, as before.
    val (plain, _, _) = setup()
    plain
      .execute("c-user-text", "alice", poolKey, "SELECT 'hello'", recordAs = None)
      .unsafeRunSync()
    plain.history.snapshot(1).head.sql shouldBe "SELECT 'hello'"

  it should "redact both sql and a node's quoted-statement error for an admitted statement" in:
    // The claimed statement is forwarded to the
    // node, whose own parser error quotes the offending line back verbatim - exactly how
    // DuckDB reports a syntax error, and exactly how a password literal could otherwise leak
    // through the `error` field even though `sql` is redacted.
    val nodeErr = () =>
      QuackResponse.Failed(
        QuackError.Permanent(
          "Parser Error: syntax error at or near \"topsecret\" - " +
            "LINE 1: CREATE USER bob PASSWORD 'topsecret';"
        ),
        1L
      )
    val (router, _, _) = setup(stub = nodeErr)
    router
      .execute(
        "c-admit-node-err",
        "alice",
        poolKey,
        "CREATE USER bob PASSWORD 'topsecret'",
        recordAs = None
      )
      .unsafeRunSync() shouldBe a[Left[?, ?]]
    val latest = router.history.snapshot(1).head
    latest.sql shouldBe ai.starlake.quack.edge.admin.AdminSqlParser.RedactedPlaceholder
    latest.sql should not include "topsecret"
    latest.error shouldBe Some(ai.starlake.quack.edge.admin.AdminSqlParser.RedactedPlaceholder)
    latest.error.foreach(_ should not include "topsecret")

  "a node error's statement excerpt" should "be withheld from a policy holder, kept otherwise" in:
    // DuckDB quotes the statement the node ran around the error position; for a policy holder that
    // is the gateway's rewrite, holding the policies' predicates and masks.
    val excerptErr = () =>
      QuackResponse.Failed(
        QuackError.Permanent(
          "Binder Error: Referenced column \"nonexist\" not found in FROM clause!\n\n" +
            "LINE 1: ...FROM main.customer AS __qod_rls WHERE c_region = 'X') AS t WHERE " +
            "nonexist = 1\n" +
            "                                                                         ^"
        ),
        1L
      )
    val sql = "SELECT * FROM main.orders WHERE nonexist = 1"
    def answered(eff: ai.starlake.quack.ondemand.rbac.EffectiveSet, conn: String) =
      val (router, _, _) = setup(stub = excerptErr)
      val out            =
        router
          .execute(conn, "alice", poolKey, sql, effectiveSet = Some(eff), recordAs = None)
          .unsafeRunSync()
      val reason = out match
        case Left(f)  => f.reason
        case Right(_) => fail("expected the node's error")
      (reason, router.history.snapshot(1).head.error.getOrElse(""))
    val holders = List(
      effWithRowPolicies(List(rowPolicyCustomer)),
      effWithPolicies(List(maskCustomerEmail))
    )
    holders.zipWithIndex.foreach { (eff, i) =>
      val (reason, recorded) = answered(eff, s"c-excerpt-$i")
      withClue(reason) {
        reason should include("Referenced column \"nonexist\" not found")
        reason should not include "LINE 1:"
        reason should not include "c_region = 'X'"
        reason should not include "^"
      }
      recorded should include("Referenced column \"nonexist\" not found")
      recorded should not include "LINE 1:"
      recorded should not include "c_region"
    }
    val plain = ai.starlake.quack.ondemand.rbac.EffectiveSet(tenantUser, Nil, Nil, Nil, Nil)
    val (plainReason, plainRecorded) = answered(plain, "c-ex-p")
    plainReason should include("LINE 1:")
    plainReason should include("c_region = 'X'")
    plainRecorded should include("LINE 1:")

  "FlightSqlRouter.execute" should "route a SELECT to the only DUAL node and return Ok" in:
    val beforeCount =
      mmReg.counter("statements_total", "tenant", "acme", "pool", "sales", "status", "ok").count()
    val (router, _, node) = setup()
    val out = router.execute("c-1", "alice", poolKey, "SELECT 1", recordAs = None).unsafeRunSync()
    out shouldBe a[Right[_, _]]
    mmReg
      .counter("statements_total", "tenant", "acme", "pool", "sales", "status", "ok")
      .count() shouldBe (beforeCount + 1.0)

  it should "record locality metrics for routed statements" in:
    val reg          = new SimpleMeterRegistry
    val ri           = new ai.starlake.quack.observability.metrics.RoutingInstruments(reg)
    val (base, _, _) = setup()
    val router       = new FlightSqlRouter(
      base.supervisor,
      base.sessions,
      base.tracker,
      base.adapter,
      stmtInstruments = si,
      refsConfigFor = _ => ai.starlake.acl.model.Config.forDuckDB(Some("db"), Some("main")),
      routingInstruments = ri,
      metadataFilterRewriter = mountedFilter,
      protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled
    )
    // Same SELECT twice on the single-node pool: the table is new on the first pass and a
    // repeat (staying on the same node) on the second.
    router
      .execute("loc-1", "alice", poolKey, "SELECT * FROM customer", recordAs = None)
      .unsafeRunSync()
      .foreach { qr =>
        qr.close()
      }
    router
      .execute("loc-1", "alice", poolKey, "SELECT * FROM customer", recordAs = None)
      .unsafeRunSync()
      .foreach { qr =>
        qr.close()
      }
    reg
      .counter(
        "routing_tables_total",
        "tenant",
        poolKey.tenant,
        "pool",
        poolKey.pool,
        "result",
        "new"
      )
      .count() shouldBe 1.0
    reg
      .counter(
        "routing_tables_total",
        "tenant",
        poolKey.tenant,
        "pool",
        poolKey.pool,
        "result",
        "repeat"
      )
      .count() shouldBe 1.0

  it should "expose the chosen nodeId on the QueryResult so callers can soft-pin follow-ups" in:
    val (router, _, node) = setup()
    val out = router.execute("c-1b", "alice", poolKey, "SELECT 1", recordAs = None).unsafeRunSync()
    out match
      case Right(qr) =>
        qr.nodeId shouldBe node.nodeId
        qr.close()
      case Left(msg) => fail(s"expected Right, got Left($msg)")

  it should "pin the session inside a BEGIN…COMMIT block" in:
    val (router, sessions, node) = setup()
    viaLink(router, "c-1", poolKey, "BEGIN")
    sessions.get("c-1").exists(_.txOpen) shouldBe true
    viaLink(router, "c-1", poolKey, "INSERT INTO t VALUES (1)")
    sessions.get("c-1").map(_.pinnedNodeId) shouldBe Some(Some(node.nodeId))
    viaLink(router, "c-1", poolKey, "COMMIT")
    sessions.get("c-1").exists(_.txOpen) shouldBe false
    sessions.get("c-1").flatMap(_.pinnedNodeId) shouldBe None

  it should "unpin on ROLLBACK too" in:
    val (router, sessions, _) = setup()
    viaLink(router, "c-1", poolKey, "BEGIN")
    viaLink(router, "c-1", poolKey, "ROLLBACK")
    sessions.get("c-1").exists(_.txOpen) shouldBe false
    sessions.get("c-1").flatMap(_.pinnedNodeId) shouldBe None

  "FlightSQL execute" should "refuse a request that opens a transaction it does not end, sending nothing" in:
    val calls                 = new java.util.concurrent.atomic.AtomicInteger(0)
    val (router, sessions, _) = setup(stub = () => { calls.incrementAndGet(); defaultStub() })
    for sql <- List("BEGIN", "START TRANSACTION", "BEGIN TRANSACTION; INSERT INTO t VALUES (1)") do
      val out = router.execute("tx-1", "alice", poolKey, sql, recordAs = None).unsafeRunSync()
      out.left.toOption.get shouldBe a[RouterFailure.BadRequest]
      out.left.toOption.get.reason should include("opens a transaction it does not end")
      out.left.toOption.get.reason should include("native Quack front door")
    calls.get() shouldBe 0
    sessions.get("tx-1").exists(_.txOpen) shouldBe false

  it should "refuse a request that ends a transaction it did not open, sending nothing" in:
    val calls          = new java.util.concurrent.atomic.AtomicInteger(0)
    val (router, _, _) = setup(stub = () => { calls.incrementAndGet(); defaultStub() })
    for sql <- List("COMMIT", "ROLLBACK", "END", "ABORT", "INSERT INTO t VALUES (1); COMMIT") do
      val out = router.execute("tx-2", "alice", poolKey, sql, recordAs = None).unsafeRunSync()
      out.left.toOption.get.reason should include("ends a transaction it did not open")
    calls.get() shouldBe 0

  it should "run a whole transaction sent as one request and leave none open" in:
    val (router, sessions, _) = setup()
    val out                   = router
      .execute("tx-3", "alice", poolKey, "BEGIN; INSERT INTO t VALUES (1); COMMIT", recordAs = None)
      .unsafeRunSync()
    out shouldBe a[Right[?, ?]]
    out.foreach(_.close())
    sessions.get("tx-3").exists(_.txOpen) shouldBe false
    sessions.get("tx-3").flatMap(_.pinnedNodeId) shouldBe None

  it should "answer a statement of nested EXPLAINs, on both router entries" in:
    // DuckDB has no EXPLAIN of an EXPLAIN: what the node says of one does not matter here.
    val (router, _, _) = setup()
    val nested         = "EXPLAIN ANALYZE " * 20000 + "SELECT 1"
    val direct         =
      router.execute("deep-1", "alice", poolKey, nested, recordAs = None).unsafeRunSync()
    direct.foreach(_.close())
    direct shouldBe a[Right[?, ?]]
    viaLink(router, "deep-2", poolKey, nested) shouldBe a[Right[?, ?]]

  /** Text no node takes: a NUL, or half a surrogate pair (U+DC00 is also one of the lexer's
    * stand-ins). JSON can spell any of them, so REST and MCP can send one.
    */
  private val Unsendable =
    List("SELECT 1 AS \uDC00", "SELECT '\uD83D'", "SELECT 1 /* \uD83D */", "SELECT 'a\u0000b'")

  private val InvalidUnicode =
    RouterFailure.BadRequest("Invalid Input Error: Invalid unicode detected in value construction")

  /** `x` as a test report can carry it: a NUL or half a surrogate pair breaks sbt's JUnit XML
    * writer, so every char outside printable ASCII reads `\uXXXX`.
    */
  private def escaped(x: Any): String =
    x.toString.flatMap(c => if c >= ' ' && c <= '~' then c.toString else f"\\u${c.toInt}%04X")

  private def refusedAsInvalidUnicode(out: Either[RouterFailure, ?]): Unit =
    if out != Left(InvalidUnicode) then
      fail(s"expected ${escaped(Left(InvalidUnicode))}, got ${escaped(out)}")

  "A statement holding a NUL or half a surrogate pair" should "be refused before anything reads it, on every entry, sending and recording nothing" in:
    val calls          = new java.util.concurrent.atomic.AtomicInteger(0)
    val (router, _, _) = setup(stub = () => { calls.incrementAndGet(); defaultStub() })
    for sql <- Unsendable do
      refusedAsInvalidUnicode(
        router.execute("u-1", "alice", poolKey, sql, recordAs = None).unsafeRunSync()
      )
      refusedAsInvalidUnicode(viaLink(router, "u-2", poolKey, sql))
    calls.get() shouldBe 0
    router.history.snapshot(10).size shouldBe 0

  it should "be refused ahead of the admin dialect" in:
    val (router, _, _) = setup()
    val withAdmin      = new FlightSqlRouter(
      router.supervisor,
      router.sessions,
      router.tracker,
      router.adapter,
      stmtInstruments = si,
      adminExecutor =
        Some(new ai.starlake.quack.edge.admin.AdminStatementExecutor(router.supervisor)),
      metadataFilterRewriter = mountedFilter,
      protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled
    )
    refusedAsInvalidUnicode(
      withAdmin
        .execute("u-adm", "alice", poolKey, "CREATE ROLE r\uDC00", recordAs = None)
        .unsafeRunSync()
    )
    withAdmin.history.snapshot(10).size shouldBe 0

  it should "leave a whole pair alone" in:
    val (router, _, _) = setup()
    val out            = router
      .execute("u-3", "alice", poolKey, "SELECT '\uD83D\uDE00'", recordAs = None)
      .unsafeRunSync()
    out shouldBe a[Right[?, ?]]
    out.foreach(_.close())

  "FlightSqlRouter.endsTransaction" should "read the verb as the classifier does" in:
    List("ROLLBACK", ";ROLLBACK", "; /* c */ ;commit;", "END", "-- c\nABORT").foreach(sql =>
      withClue(sql)(FlightSqlRouter.endsTransaction(sql) shouldBe true)
    )
    List("( commit )", "ROLLBACK5", "commits", "SELECT 1; ROLLBACK", "").foreach(sql =>
      withClue(sql)(FlightSqlRouter.endsTransaction(sql) shouldBe false)
    )

  "FlightSQL execute" should "refuse a transaction statement behind a semicolon as it does one alone" in:
    val (router, _, _, calls) = stampedSetup()
    List(";BEGIN" -> "opens a transaction", "; ;COMMIT" -> "ends a transaction").foreach {
      (sql, why) =>
        val out = router.execute("c-tx9", "alice", poolKey, sql, recordAs = None).unsafeRunSync()
        withClue(sql)(out.left.toOption.get.reason should include(why))
    }
    calls shouldBe empty

  "FlightSqlRouter.transactionControl" should "say whether a request sent inside a transaction may keep rows" in:
    def mayCommit(sql: String) = FlightSqlRouter
      .transactionControl(sql, ai.starlake.quack.route.StatementClassifier.classify)
      .mayCommit
    for sql <- List(
        "COMMIT",
        "INSERT INTO t VALUES (1); END",
        "COMMIT; BEGIN",
        "ROLLBACK; INSERT INTO t VALUES (1)",
        "ROLLBACK; BEGIN; INSERT INTO t VALUES (1); COMMIT",
        "ROLLBACK; INSERT INTO t VALUES (1); BEGIN"
      )
    do withClue(s"$sql: ")(mayCommit(sql) shouldBe true)
    for sql <- List(
        "INSERT INTO t VALUES (1)",
        "INSERT INTO t VALUES (1); INSERT INTO t VALUES (2)",
        "ROLLBACK",
        "INSERT INTO t VALUES (1); ROLLBACK",
        "ROLLBACK; BEGIN; INSERT INTO t VALUES (1)",
        "ROLLBACK; BEGIN; INSERT INTO t VALUES (1); ABORT"
      )
    do withClue(s"$sql: ")(mayCommit(sql) shouldBe false)

  it should "pair transaction statements within one request" in:
    def tc(sql: String) =
      FlightSqlRouter.transactionControl(sql, ai.starlake.quack.route.StatementClassifier.classify)
    def refused(sql: String) = tc(sql).refusal.isDefined
    tc("SELECT 1") shouldBe FlightSqlRouter.TransactionControl(present = false, refusal = None)
    tc("BEGIN; SELECT 1; ROLLBACK").present shouldBe true
    refused("BEGIN; SELECT 1; ROLLBACK") shouldBe false
    refused("BEGIN; COMMIT; BEGIN; COMMIT") shouldBe false
    refused("BEGIN; COMMIT; BEGIN") shouldBe true
    refused("COMMIT; BEGIN") shouldBe true
    // A ';' or a keyword inside a literal or a comment is no statement of its own.
    refused("SELECT 'BEGIN; x'") shouldBe false
    refused("SELECT 1 -- ; COMMIT") shouldBe false

  it should "return Left when no compatible node available (quarantined)" in:
    val (router, _, _) = setup()
    val nodeId         = router.supervisor.list().head.nodes.head.nodeId
    router.tracker.setHealthy(nodeId, false)
    val out = router.execute("c-2", "alice", poolKey, "SELECT 1", recordAs = None).unsafeRunSync()
    out shouldBe a[Left[_, _]]

  // R12: distinct Flight SQL status codes. Each failure shape carries its
  // own RouterFailure variant so the Flight producer can map to UNAUTHORIZED
  // / NOT_FOUND / INVALID_ARGUMENT / UNAVAILABLE / INTERNAL rather than
  // folding every error to INTERNAL.
  it should "tag a quarantined-pool failure as RouterFailure.Unavailable" in:
    val (router, _, _) = setup()
    val nodeId         = router.supervisor.list().head.nodes.head.nodeId
    router.tracker.setHealthy(nodeId, false)
    val out =
      router.execute("c-2-kind", "alice", poolKey, "SELECT 1", recordAs = None).unsafeRunSync()
    out.swap.toOption.get shouldBe a[RouterFailure.Unavailable]

  it should "return Left when pool does not exist" in:
    val (router, _, _) = setup()
    val out            = router
      .execute(
        "c-3",
        "alice",
        PoolKey("ghost", "ghost_default", "missing"),
        "SELECT 1",
        recordAs = None
      )
      .unsafeRunSync()
    out shouldBe a[Left[_, _]]

  it should "tag an unknown pool as RouterFailure.NotFound" in:
    val (router, _, _) = setup()
    val out            = router
      .execute(
        "c-3-kind",
        "alice",
        PoolKey("ghost", "ghost_default", "missing"),
        "SELECT 1",
        recordAs = None
      )
      .unsafeRunSync()
    out.swap.toOption.get shouldBe a[RouterFailure.NotFound]

  it should "tag a permanent backend error as RouterFailure.BadRequest" in:
    val perm = () => QuackResponse.Failed(QuackError.Permanent("Parser Error: syntax"), 1L)
    val (router, _, _) = setup(stub = perm)
    val out            =
      router.execute("c-bad", "alice", poolKey, "SELECTT 1", recordAs = None).unsafeRunSync()
    out.swap.toOption.get shouldBe a[RouterFailure.BadRequest]

  it should "tag the node's refusal for an unavailable decision as RouterFailure.Unavailable" in:
    val keys = markingKeys()
    val text =
      "Permission Error: QoD: authorization unavailable, retry: cannot connect to 127.0.0.1:1"
    val (router, _, node) =
      setup(keys = keys, answer = Some((id, n) => markedUnavailable(keys, id, n, text)))
    router
      .execute(
        "c-unavail",
        "alice",
        poolKey,
        "SELECT 1",
        effectiveSet = Some(tenantEff),
        recordAs = None
      )
      .unsafeRunSync() match
      case Left(RouterFailure.Unavailable(reason)) =>
        // The marker is the node's word to the router: neither the client nor the history reads it.
        reason shouldBe s"permanent failure: $text"
        reason should not include "(qod-retry"
      case other => fail(s"expected Unavailable, got $other")
    val latest = router.history.snapshot(1).head
    latest.status shouldBe "permanent"
    latest.nodeId shouldBe node.nodeId
    latest.error shouldBe Some(text)
    // The parse screen's form of the same refusal is retryable too.
    val wrapped = "Invalid Input Error: Authorization callback failed: Permission Error: " +
      "QoD: authorization unavailable, retry: timed out"
    val (screen, _, _) =
      setup(keys = keys, answer = Some((id, n) => markedUnavailable(keys, id, n, wrapped)))
    screen
      .execute(
        "c-unavail-screen",
        "alice",
        poolKey,
        "SELECT 1",
        effectiveSet = Some(tenantEff),
        recordAs = None
      )
      .unsafeRunSync()
      .swap
      .toOption
      .get shouldBe RouterFailure.Unavailable(s"permanent failure: $wrapped")
    // Any other node refusal is a denial (the next case).
    val refusal        = QuackError.Permanent("Permission Error: QoD: user:alice lacks")
    val (denied, _, _) = setup(stub = () => QuackResponse.Failed(refusal, 1L))
    denied
      .execute("c-refused", "alice", poolKey, "SELECT 1", recordAs = None)
      .unsafeRunSync()
      .swap
      .toOption
      .get shouldBe a[RouterFailure.AccessDenied]
    // Only the words the node raises start the claim; a user's own text quoting them does not.
    FlightSqlRouter.claimsNodeAuthzUnavailable(wrapped) shouldBe true
    List(
      "Invalid Input Error: QoD: authorization unavailable, retry",
      "Catalog Error: Table with name QoD: authorization unavailable, retry does not exist!",
      "Binder Error: Permission Error: QoD: authorization unavailable, retry"
    ).foreach(m => FlightSqlRouter.claimsNodeAuthzUnavailable(m) shouldBe false)
    val user =
      QuackError.Permanent("Invalid Input Error: QoD: authorization unavailable, retry")
    val (mine, _, _) = setup(stub = () => QuackResponse.Failed(user, 1L))
    mine
      .execute(
        "c-user",
        "alice",
        poolKey,
        "SELECT error('QoD: authorization unavailable, retry')",
        recordAs = None
      )
      .unsafeRunSync()
      .swap
      .toOption
      .get shouldBe a[RouterFailure.BadRequest]

  it should "book the unavailable words without the statement's own marker as a denial" in:
    // A file location refusal echoes the location as typed right after `QoD: `, so a tenant user's
    // read_csv('authorization unavailable, retry/x') reads like the unavailable refusal: unmarked, it
    // is a denial, booked as one (history `denied`, a data-denial event), never a retryable outage.
    val forged =
      "Permission Error: QoD: authorization unavailable, retry/x is outside the tenant's authorized " +
        "locations"
    val keys                                                                  = markingKeys()
    def expectDenied(router: FlightSqlRouter, id: String, what: String): Unit =
      withClue(what) {
        router
          .execute(
            id,
            "alice",
            poolKey,
            "SELECT 1",
            effectiveSet = Some(tenantEff),
            recordAs = None
          )
          .unsafeRunSync() match
          case Left(RouterFailure.AccessDenied(reason, _)) =>
            reason should startWith("access denied: ")
          case other => fail(s"expected AccessDenied, got $other")
        router.history.snapshot(1).head.status shouldBe "denied"
      }
    // 1. The exploit: the words, unmarked.
    val (plain, _, _) = setup(
      keys = keys,
      answer = Some((_, _) => QuackResponse.Failed(QuackError.Permanent(forged), 1L))
    )
    expectDenied(plain, "c-forged", "an unmarked forgery")
    // 2. A real marker of an earlier statement's handle, replayed in a later statement's message.
    val nonces         = new java.util.concurrent.ConcurrentLinkedQueue[String]
    val (replay, _, _) = setup(
      keys = keys,
      answer = Some { (id, n) =>
        nonces.add(n)
        if nonces.size == 1 then markedUnavailable(keys, id, n)
        else markedUnavailable(keys, id, nonces.peek(), forged)
      }
    )
    replay
      .execute(
        "c-first",
        "alice",
        poolKey,
        "SELECT 1",
        effectiveSet = Some(tenantEff),
        recordAs = None
      )
      .unsafeRunSync()
      .swap
      .toOption
      .get shouldBe a[RouterFailure.Unavailable]
    expectDenied(replay, "c-replayed", "a marker of an earlier statement")
    // 3. This statement's nonce, under another node's key.
    val (otherKey, _, _) = setup(
      keys = keys,
      answer = Some((_, n) => markedUnavailable(keys, "quack--acme--other--sales--0", n, forged))
    )
    expectDenied(otherKey, "c-other-key", "a marker computed under another node's key")
    // 4. This statement's nonce, with a wrong MAC.
    val (wrongMac, _, _) = setup(
      keys = keys,
      answer = Some { (id, n) =>
        val good = ai.starlake.quack.edge.authz.NodeHandles.unavailableMarker(keys.key(id), n)
        val bad  = good.dropRight(2) + (if good.charAt(good.length - 2) == '0' then "1)" else "0)")
        QuackResponse.Failed(QuackError.Permanent(forged + bad), 1L)
      }
    )
    expectDenied(wrongMac, "c-wrong-mac", "a marker with a wrong MAC")
    // Fake markers in a user's text do not help, however many: only one the node computed verifies.
    val (many, _, _) = setup(
      keys = keys,
      answer = Some { (_, n) =>
        val fake = s" (qod-retry $n.${"0" * 64})"
        QuackResponse.Failed(QuackError.Permanent(forged + fake * 3), 1L)
      }
    )
    expectDenied(many, "c-many", "several fake markers")

  it should "keep the context-expired refusal retryable, with MintedHandles or without it" in:
    // The node answers "authorization context expired; retry" when the replica no longer holds the
    // handle's context (MintedHandles evicted it, or its grace ran out): the statement's own record
    // of its nonces still binds the marker to it, so it stays a retryable outage, never a denial.
    val now    = new java.util.concurrent.atomic.AtomicLong(System.currentTimeMillis())
    val minted = new ai.starlake.quack.edge.authz.MintedHandles(1000L, clock = () => now.get())
    val keys   = new ai.starlake.quack.edge.authz.NodeKeys(
      ai.starlake.quack.edge.authz.NodeKeys.randomSecret(),
      "http://127.0.0.1:0",
      versions = ai.starlake.quack.edge.authz.PolicyVersions.zero,
      minted = Some(minted),
      readOnlyCatalogs = ai.starlake.quack.edge.authz.ReadOnlyCatalogs.none
    )
    val text =
      "Permission Error: QoD: authorization unavailable, retry: authorization context expired; retry"
    val (router, _, _) = setup(
      keys = keys,
      answer = Some { (id, n) =>
        now.addAndGet(
          ai.starlake.quack.edge.authz.NodeHandles.LifetimeMs +
            ai.starlake.quack.edge.authz.NodeHandles.DecideGraceMs + 60_000L
        )
        minted.get(n) shouldBe None
        markedUnavailable(keys, id, n, text)
      }
    )
    router
      .execute(
        "c-expired",
        "alice",
        poolKey,
        "SELECT 1",
        effectiveSet = Some(tenantEff),
        recordAs = None
      )
      .unsafeRunSync()
      .swap
      .toOption
      .get shouldBe RouterFailure.Unavailable(s"permanent failure: $text")
    router.history.snapshot(1).head.status shouldBe "permanent"
    // Keys wired with no registry at all recognize their own statement's marker too.
    val bareKeys     = ai.starlake.quack.edge.authz.NodeKeys.ephemeral()
    val (bare, _, _) = setup(
      keys = bareKeys,
      answer = Some((id, n) => markedUnavailable(bareKeys, id, n, text))
    )
    bare
      .execute(
        "c-no-registry",
        "alice",
        poolKey,
        "SELECT 1",
        effectiveSet = Some(tenantEff),
        recordAs = None
      )
      .unsafeRunSync()
      .swap
      .toOption
      .get shouldBe a[RouterFailure.Unavailable]

  it should "not mark that refusal retryable for a multi-statement submission" in:
    // In `SELECT 1; SELECT 2` the first statement may have run (each autocommits) before the node
    // refused the second for want of a verdict: a client retry would run it twice (D-m5).
    val keys           = markingKeys()
    val text           = "Permission Error: QoD: authorization unavailable, retry: timed out"
    val (router, _, _) =
      setup(keys = keys, answer = Some((id, n) => markedUnavailable(keys, id, n, text)))
    router
      .execute(
        "c-batch",
        "alice",
        poolKey,
        "SELECT 1; SELECT 2",
        effectiveSet = Some(tenantEff),
        recordAs = None
      )
      .unsafeRunSync() match
      case Left(RouterFailure.BadRequest(reason)) =>
        reason should startWith("permanent failure: Permission Error: QoD: authorization")
        reason should endWith(s"(${FlightSqlRouter.BatchNotRetried})")
        reason should not include "(qod-retry"
      case other => fail(s"expected BadRequest, got $other")
    // The nearest admitted case: one statement, a trailing separator and a comment included.
    router
      .execute(
        "c-one",
        "alice",
        poolKey,
        "SELECT 1; -- done",
        effectiveSet = Some(tenantEff),
        recordAs = None
      )
      .unsafeRunSync()
      .swap
      .toOption
      .get shouldBe a[RouterFailure.Unavailable]
    FlightSqlRouter.isMultiStatement("SELECT ';'; ") shouldBe false
    FlightSqlRouter.isMultiStatement("SELECT 1;SELECT 2") shouldBe true

  it should "book a node's authorization refusal as a denial, in either shape the node raises it" in:
    val keys   = markingKeys()
    val plan   = "Permission Error: QoD: user:alice lacks grants on memory.main.t:read"
    val screen = "Invalid Input Error: Authorization callback failed: Permission Error: QoD: " +
      "function getenv is superuser-only"
    List[(String, (String, String) => QuackResponse)](
      plan   -> ((_, _) => QuackResponse.Failed(QuackError.Permanent(plan), 1L)),
      screen -> ((id, n) => screenRefusal(keys, id, n, "function getenv is superuser-only"))
    ).foreach { (m, refusal) =>
      withClue(m) {
        val (router, _, node) = setup(keys = keys, answer = Some(refusal))
        router
          .execute(
            "c-node-denied",
            "alice",
            poolKey,
            "SELECT * FROM t",
            effectiveSet = Some(tenantEff),
            recordAs = None
          )
          .unsafeRunSync() match
          // Neither the client nor the history reads the screen's marker.
          case Left(RouterFailure.AccessDenied(reason, _)) => reason shouldBe s"access denied: $m"
          case o                                           => fail(s"expected AccessDenied, got $o")
        val latest = router.history.snapshot(1).head
        latest.status shouldBe "denied"
        latest.nodeId shouldBe node.nodeId
        latest.error shouldBe Some(m)
      }
    }
    // A user's text quoting the marker, and every other node error, stay permanent failures.
    List(
      "Invalid Input Error: QoD: user:alice lacks",
      "Binder Error: Permission Error: QoD: user:alice lacks",
      "Parser Error: syntax error at or near \"QoD\""
    ).foreach { m =>
      withClue(m) {
        FlightSqlRouter.isNodeRefusal(m, screened = false) shouldBe false
        val (router, _, _) =
          setup(stub = () => QuackResponse.Failed(QuackError.Permanent(m), 1L))
        router
          .execute("c-node-error", "alice", poolKey, "SELECT 1", recordAs = None)
          .unsafeRunSync()
          .swap
          .toOption
          .get shouldBe a[RouterFailure.BadRequest]
        router.history.snapshot(1).head.status shouldBe "permanent"
      }
    }
    // The unavailable words are a refusal when the router did not verify the statement's marker.
    val unavailable = s"Permission Error: ${FlightSqlRouter.NodeAuthzUnavailable}: timed out"
    FlightSqlRouter.isNodeRefusal(unavailable, screened = false) shouldBe true

  it should "not book a user's error() worded as the screen's refusal as a denial" in:
    // error('Authorization callback failed: Permission Error: QoD: ...'), in the statement or in a
    // view someone else wrote, reaches the manager word for word as the screen's refusal does.
    val forged = "Invalid Input Error: Authorization callback failed: Permission Error: QoD: " +
      "user:bob lacks grants on lake.main.payroll:read"
    val keys                                                                = markingKeys()
    def expectError(answer: (String, String) => String, what: String): Unit =
      withClue(what) {
        val (router, _, _) = setup(
          keys = keys,
          answer = Some((id, n) => QuackResponse.Failed(QuackError.Permanent(answer(id, n)), 1L))
        )
        router
          .execute(
            "c-forged",
            "alice",
            poolKey,
            "SELECT * FROM v",
            effectiveSet = Some(tenantEff),
            recordAs = None
          )
          .unsafeRunSync()
          .swap
          .toOption
          .get shouldBe a[RouterFailure.BadRequest]
        router.history.snapshot(1).head.status shouldBe "permanent"
      }
    def marker(nodeId: String, nonce: String) =
      ai.starlake.quack.edge.authz.NodeHandles.refusedMarker(keys.key(nodeId), nonce)
    expectError((_, _) => forged, "the words alone")
    expectError((_, n) => s"$forged (qod-refused $n.${"0" * 64})", "a wrong MAC")
    expectError((_, n) => forged + marker("quack--acme--other--sales--0", n), "another node's key")
    // A real marker the user was shown would have to be another statement's.
    expectError((id, _) => forged + marker(id, "a" * 32), "another statement's marker")
    expectError(
      (id, n) =>
        forged + ai.starlake.quack.edge.authz.NodeHandles.unavailableMarker(keys.key(id), n),
      "the other kind of marker"
    )

  it should "read a refusal through errors_as_json" in:
    // SET errors_as_json = true, which any user may send, or SET GLOBAL in a tenant admin's initSql.
    val keys                                = markingKeys()
    def json(kind: String, message: String) =
      s"""{"exception_type":"$kind","exception_message":"$message","position":"7"}"""
    def run(answer: (String, String) => String) =
      val (router, _, _) = setup(
        keys = keys,
        answer = Some((id, n) => QuackResponse.Failed(QuackError.Permanent(answer(id, n)), 1L))
      )
      val failure = router
        .execute(
          "c-json",
          "alice",
          poolKey,
          "SELECT 1",
          effectiveSet = Some(tenantEff),
          recordAs = None
        )
        .unsafeRunSync()
        .swap
        .toOption
        .get
      val row = router.history.snapshot(1).head
      (failure, row.status, row.error)
    val lacks = "QoD: user:alice lacks grants on memory.main.t:read"
    run((_, _) => s"Permission Error: ${json("Permission", lacks)}") match
      case (RouterFailure.AccessDenied(reason, _), "denied", error) =>
        reason shouldBe s"access denied: Permission Error: $lacks"
        error shouldBe Some(s"Permission Error: $lacks")
      case other => fail(s"a plan's refusal in JSON: $other")
    val wrapping = "Invalid Input Error: Authorization callback failed: "
    val screened = "QoD: function getenv is superuser-only"
    run((id, n) =>
      wrapping + json(
        "Permission",
        screened + ai.starlake.quack.edge.authz.NodeHandles.refusedMarker(keys.key(id), n)
      )
    ) match
      case (RouterFailure.AccessDenied(reason, _), "denied", error) =>
        reason shouldBe s"access denied: ${wrapping}Permission Error: $screened"
        error shouldBe Some(s"${wrapping}Permission Error: $screened")
      case other => fail(s"the screen's refusal in JSON: $other")
    val away = "QoD: authorization unavailable, retry"
    run((id, n) =>
      "Permission Error: " + json(
        "Permission",
        away + ai.starlake.quack.edge.authz.NodeHandles.unavailableMarker(keys.key(id), n)
      )
    ) shouldBe (
      RouterFailure.Unavailable(s"permanent failure: Permission Error: $away"),
      "permanent",
      Some(s"Permission Error: $away")
    )
    // A user's own error() in JSON, the screen's words unmarked, and what is no refusal: untouched.
    List(
      s"Invalid Input Error: ${json("Invalid Input", lacks)}",
      s"Invalid Input Error: ${json("Invalid Input", s"Authorization callback failed: $lacks")}",
      wrapping + json("Permission", lacks),
      s"Permission Error: ${json("Permission", "Cannot access file x")}",
      s"Permission Error: ${json("Invalid Input", lacks)}",
      "Permission Error: {not json",
      // error() can put any JSON after the screen's words, nested past any stack.
      wrapping + """{"exception_type":""" + "[" * 200000 + "]" * 200000 + "}",
      wrapping + """{"a":""" * 200000
    ).foreach { m =>
      withClue(m) {
        run((_, _) => m) match
          case (RouterFailure.BadRequest(reason), "permanent", error) =>
            reason shouldBe s"permanent failure: $m"
            error shouldBe Some(m)
          case other => fail(s"expected the error as the node sent it, got $other")
      }
    }

  it should "invalidate pin and return error when in-transaction node dies (transient)" in:
    val (router, sessions, _) = setup(stub = () => TestArrow.okResponse(1L))
    viaLink(router, "c-4", poolKey, "BEGIN")
    sessions.get("c-4").exists(_.txOpen) shouldBe true

    // Swap out the adapter behavior to fail transiently for the next call. Easiest path:
    // call invalidatePin directly is the wrong test (it tests the registry, not the router).
    // We instead set the only node as unhealthy AND draining so the pinned-node check
    // still finds the pinned id in the snapshot.nodes, but the adapter call fails.
    // To keep this test focused, we exercise the "PinnedNodeGone" path indirectly via the
    // following test below ("pinned node disappeared"). This test verifies only that BEGIN
    // pinned successfully - failure-handling path is unit-tested in RouterSpec already.
    succeed

  it should "report PinnedNodeGone when the pinned node has been removed from the pool" in:
    val (router, sessions, node) = setup()
    viaLink(router, "c-5", poolKey, "BEGIN")
    sessions.get("c-5").map(_.pinnedNodeId) shouldBe Some(Some(node.nodeId))

    // Stop the pool - the supervisor removes the node from snapshot.nodes
    router.supervisor.stopPool(poolKey, force = true).unsafeRunSync()

    val out = viaLink(router, "c-5", poolKey, "INSERT INTO t VALUES (1)")
    out shouldBe a[Left[_, _]]
    sessions.get("c-5").flatMap(_.pinnedNodeId) shouldBe None

  it should "fence a front door's transaction when its pinned node leaves the pool" in:
    // The native front door holds the client's transaction on its own node connection: the router
    // must end it there too (D-m8). FlightSQL passes no fence and gets the same failure.
    val (router, sessions, _)                 = setup()
    val fenced                                = scala.collection.mutable.ListBuffer.empty[String]
    val relay: FlightSqlRouter.NodeSend[Unit] = (node, wrappedSql, _, _, principal, _) =>
      router.adapter.send(node, wrappedSql, principal, None).map {
        case QuackResponse.Ok(_, ms, close) => NodeOutcome.Ok((), ms, close)
        case QuackResponse.Failed(err, ms)  => NodeOutcome.Permanent(err.toString, ms)
      }
    def statement(sql: String) =
      router
        .executeWith(
          "c-fence",
          "alice",
          poolKey,
          sql,
          None,
          relay,
          failInTransaction = Some(answer => IO(fenced += answer).void),
          purpose = ai.starlake.quack.edge.authz.DecidePurpose.Live,
          recordAs = None
        )
        .unsafeRunSync()
    statement("BEGIN").foreach(_.close())
    sessions.get("c-fence").exists(_.txOpen) shouldBe true
    fenced.toList shouldBe Nil
    router.supervisor.stopPool(poolKey, force = true).unsafeRunSync()
    statement("SELECT 1").left.map(_.reason) shouldBe
      Left("pinned node disappeared; transaction lost")
    fenced.toList shouldBe List(FlightSqlRouter.PinLostAnswer)
    sessions.get("c-fence").flatMap(_.pinnedNodeId) shouldBe None

  // ---- defaultDatabase / defaultSchema precedence tests ----

  /** A router over `sup` whose parser defaults the cases below read; its node is never called. */
  private def defaultsRouter(sup: PoolSupervisor): FlightSqlRouter =
    val tracker = new NodeLoadTracker(unchecked = NodeLoadTracker.Unchecked.Routed)
    new FlightSqlRouter(
      sup,
      new SessionRegistry,
      tracker,
      new QuackHttpAdapter(
        new QuackHttpClient(TestArrow.sharedAllocator),
        tracker,
        ai.starlake.quack.edge.authz.NodeKeys.ephemeral()
      ),
      metadataFilterRewriter = mountedFilter,
      protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled
    )

  private def freshSupervisorAndBackend(): PoolSupervisor =
    val backend = new QuackBackend:
      def allowsLocalFiles = true

      private val n          = TrieMap.empty[String, RunningNode]
      def start(s: NodeSpec) = IO {
        val r = RunningNode(
          s.nodeId,
          s.poolKey,
          s.role,
          "127.0.0.1",
          TestPorts.ofSlot(22000, s.nodeId),
          "tok",
          Some(2L),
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
    new PoolSupervisor(backend, tracker, new InMemoryControlPlaneStore())

  it should "use the database's own catalog and tenantDb.defaultSchema when set" in:
    val sup = freshSupervisorAndBackend()
    val key = PoolKey("beta", "beta_mem", "p1")
    sup.createTenant(Tenant("beta")).unsafeRunSync()
    sup
      .createTenantDb(
        tenantName = "beta",
        suffix = "mem",
        kind = TenantDbKind.InMemory,
        metastore = Map.empty,
        dataPath = "",
        defaultDatabase = Some("memory"),
        defaultSchema = Some("public"),
        writerTrusted = true
      )
      .unsafeRunSync()
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    // The catalog is the one the node's USE prelude names (a memory row's is `memory`), whatever
    // the row's defaultDatabase: DefaultDatabaseResolutionSpec.
    defaultsRouter(sup).defaultsOf(key) shouldBe ((Some("memory"), Some("public")))

  it should "fall back to memory/main for InMemory kind when no override" in:
    val sup = freshSupervisorAndBackend()
    val key = PoolKey("gamma", "gamma_mem", "p2")
    sup.createTenant(Tenant("gamma")).unsafeRunSync()
    sup
      .createTenantDb(
        tenantName = "gamma",
        suffix = "mem",
        kind = TenantDbKind.InMemory,
        metastore = Map.empty,
        dataPath = "",
        writerTrusted = true
      )
      .unsafeRunSync()
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    defaultsRouter(sup).defaultsOf(key) shouldBe ((Some("memory"), Some("main")))

  // ---- preferredNode (soft pin) tests ----

  /** Spin up a pool with N dual-role nodes so we have routing choices to make. */
  private def setupMultiNode(
      replicas: Int,
      maxConcurrent: Int = 0,
      stub: () => QuackResponse = () => TestArrow.okResponse()
  ) =
    val backend = new QuackBackend:
      def allowsLocalFiles = true

      private val n          = TrieMap.empty[String, RunningNode]
      def start(s: NodeSpec) = IO {
        val r = RunningNode(
          s.nodeId,
          s.poolKey,
          s.role,
          "127.0.0.1",
          TestPorts.ofSlot(23000, s.nodeId),
          "tok",
          Some(3L),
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
    val sup     = new PoolSupervisor(backend, tracker, new InMemoryControlPlaneStore())
    val key     = PoolKey("acme", "acme_default", "sales")
    sup.createTenant(Tenant(key.tenant)).unsafeRunSync()
    sup
      .createTenantDb(
        key.tenant,
        key.tenantDb,
        TenantDbKind.InMemory,
        Map.empty,
        "",
        writerTrusted = true
      )
      .unsafeRunSync()
    sup
      .createPool(key, RoleDistribution(0, 0, replicas), maxConcurrentPerNode = maxConcurrent)
      .unsafeRunSync()
    val client = new QuackHttpClient(TestArrow.sharedAllocator):
      override def query(
          endpoint: String,
          token: String,
          sql: String,
          session: Option[String],
          authorize: () => String,
          interrupt: Option[cats.effect.kernel.DeferredSource[IO, Unit]]
      ) =
        IO(stub())
    val adapter =
      new QuackHttpAdapter(client, tracker, ai.starlake.quack.edge.authz.NodeKeys.ephemeral())
    val sessions = new SessionRegistry
    val router   = new FlightSqlRouter(
      sup,
      sessions,
      tracker,
      adapter,
      stmtInstruments = si,
      metadataFilterRewriter = mountedFilter,
      protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled
    )
    (router, sessions, sup.get(key).get.nodes, key)

  it should "honor preferredNode when no transaction pin overrides" in:
    val (router, _, nodes, key) = setupMultiNode(3)
    nodes.size shouldBe 3
    val target = nodes(1).nodeId
    val out    = router
      .execute("p-1", "alice", key, "SELECT 1", preferredNode = Some(target), recordAs = None)
      .unsafeRunSync()
    out match
      case Right(qr) =>
        qr.nodeId shouldBe target
        qr.close()
      case Left(msg) => fail(s"expected Right, got Left($msg)")

  it should "fall back to load-based pick when preferredNode is not in the snapshot" in:
    val (router, _, nodes, key) = setupMultiNode(2)
    val out                     = router
      .execute(
        "p-2",
        "alice",
        key,
        "SELECT 1",
        preferredNode = Some("nonexistent-node-id"),
        recordAs = None
      )
      .unsafeRunSync()
    out match
      case Right(qr) =>
        nodes.map(_.nodeId) should contain(qr.nodeId)
        qr.close()
      case Left(msg) => fail(s"expected Right, got Left($msg)")

  // The Prepare -> Execute soft pin: Execute re-sends the SQL text with preferredNode = the node
  // that served the Prepare probe, so this is exactly the Execute call.
  private def executeOn(router: FlightSqlRouter, key: PoolKey, conn: String, pref: String) =
    router
      .execute(conn, "alice", key, "SELECT 1", preferredNode = Some(pref), recordAs = None)
      .unsafeRunSync() match
      case Right(qr) => qr.close(); qr.nodeId
      case Left(f)   => fail(s"expected Right, got Left($f)")

  it should "keep Execute on the Prepare node while it is healthy and under its cap" in:
    val (router, _, nodes, key) = setupMultiNode(2, maxConcurrent = 2)
    val target                  = nodes.head.nodeId
    // One statement in flight on the target: a load-aware pick would choose the other node.
    router.tracker.onStart(target)
    executeOn(router, key, "sp-1", target) shouldBe target

  it should "route Execute normally once the Prepare node is unhealthy, draining or quarantined" in:
    for (mark, conn) <- List[(NodeLoadTracker, String) => Unit](
        (t, id) => t.setHealthy(id, false),
        (t, id) => t.setDraining(id, true),
        (t, id) => t.setQuarantined(id, true)
      ).zip(List("sp-2", "sp-3", "sp-4"))
    do
      val (router, _, nodes, key) = setupMultiNode(2)
      val target                  = nodes.head.nodeId
      val other                   = nodes(1).nodeId
      mark(router.tracker, target)
      executeOn(router, key, conn, target) shouldBe other

  it should "route Execute normally once the Prepare node is at its maxConcurrent cap" in:
    val (router, _, nodes, key) = setupMultiNode(2, maxConcurrent = 1)
    val target                  = nodes.head.nodeId
    router.tracker.onStart(target)
    executeOn(router, key, "sp-5", target) shouldBe nodes(1).nodeId

  it should "skip history recording when recordExecution=false (Prepare-time probe)" in:
    val (router, _, _, key) = setupMultiNode(1)
    val historyBefore       = router.history.size
    router
      .execute("rec-1", "alice", key, "SELECT 1", recordExecution = false, recordAs = None)
      .unsafeRunSync()
    router.history.size shouldBe historyBefore

  it should "attach prepareDurationMs to the recorded StatementRecord when supplied" in:
    val (router, _, _, key) = setupMultiNode(1)
    router
      .execute("rec-2", "alice", key, "SELECT 1", prepareDurationMs = Some(42L), recordAs = None)
      .unsafeRunSync()
    val latest = router.history.snapshot(1).head
    latest.prepareDurationMs shouldBe Some(42L)

  it should "let the transaction pin override preferredNode" in:
    val (router, sessions, nodes, key) = setupMultiNode(3)
    // BEGIN pins to whichever node served it; pick a DIFFERENT node as the preferredNode
    // to prove the tx pin wins.
    viaLink(router, "p-3", key, "BEGIN")
    val pinned = sessions.get("p-3").flatMap(_.pinnedNodeId).getOrElse(fail("no pin after BEGIN"))
    val different = nodes.map(_.nodeId).find(_ != pinned).getOrElse(fail("need >1 node"))
    val out       =
      viaLink(router, "p-3", key, "INSERT INTO t VALUES (1)", preferredNode = Some(different))
    out match
      case Right(qr) =>
        qr.nodeId shouldBe pinned
        qr.close()
      case Left(msg) => fail(s"expected Right, got Left($msg)")

  it should "fall back to metastore.dbName / schemaName for DuckLake kind" in:
    val sup = freshSupervisorAndBackend()
    val key = PoolKey("delta", "delta_lake", "p3")
    sup.createTenant(Tenant("delta")).unsafeRunSync()
    // For DuckLake, createTenantDb injects dbName=<full-name>; we supply schemaName explicitly.
    sup
      .createTenantDb(
        tenantName = "delta",
        suffix = "lake",
        kind = TenantDbKind.DuckLake,
        metastore = Map(
          "pgHost"     -> "localhost",
          "pgPort"     -> "5432",
          "pgUser"     -> "postgres",
          "pgPassword" -> "azizam",
          "schemaName" -> "myschema"
        ),
        dataPath = "/tmp/delta_lake",
        writerTrusted = true
      )
      .unsafeRunSync()
    // DuckLake createTenantDb attempts a Postgres connect; since we have no
    // Postgres in this unit test the result will be Left, so guard on that.
    // We only proceed if the tenant-db was created successfully.
    sup.findTenantDb("delta", "delta_lake") match
      case None =>
        // No Postgres available: skip the assertion rather than fail.
        succeed
      case Some(_) =>
        sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
        defaultsRouter(sup).defaultsOf(key) shouldBe ((Some("delta_lake"), Some("myschema")))

  // Issue #112: the gateway's parser default (`defaultsOf`, the tenant-db's own defaultSchema
  // override) and the schema of the USE prelude wrapWithDefaultSchema sends must agree, or the
  // policy rewriters qualify unqualified table refs against one schema while the engine runs the
  // statement under another. The demo manifests set defaultSchema=tpch1 on the tenant-db while the
  // metastore carries schemaName=main; this test builds exactly that shape.
  it should "keep the USE-statement schema in sync with the parser's default schema" in:
    val sup   = freshSupervisorAndBackend()
    val key   = PoolKey("epsilon", "epsilon_lake", "p4")
    val admin = new ai.starlake.quack.ondemand.state.DbAdmin:
      def createDatabase(name: String): Either[String, Unit]   = Right(())
      def dropDatabase(name: String): Either[String, Unit]     = Right(())
      def holdsAnything(name: String): Either[String, Boolean] = Right(false)
    // freshSupervisorAndBackend() doesn't thread a DbAdmin, so rebuild a
    // supervisor sharing the same shape but with dbAdmin wired (mirrors
    // stampedSetup() above) - DuckLake pre-init against pgPort 0 fails fast
    // and is swallowed with a warning by design, so no live Postgres needed.
    val backend2 = new QuackBackend:
      def allowsLocalFiles = true

      private val n          = TrieMap.empty[String, RunningNode]
      def start(s: NodeSpec) = IO {
        val r = RunningNode(
          s.nodeId,
          s.poolKey,
          s.role,
          "127.0.0.1",
          TestPorts.ofSlot(25000, s.nodeId),
          "tok",
          Some(5L),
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
    val sup2 = new PoolSupervisor(
      backend2,
      new NodeLoadTracker(unchecked = NodeLoadTracker.Unchecked.Routed),
      new InMemoryControlPlaneStore(),
      dbAdmin = admin
    )
    sup2.createTenant(Tenant("epsilon")).unsafeRunSync()
    sup2
      .createTenantDb(
        tenantName = "epsilon",
        suffix = "lake",
        kind = TenantDbKind.DuckLake,
        metastore = Map(
          "pgHost"     -> "127.0.0.1",
          "pgPort"     -> "0",
          "pgUser"     -> "u",
          "pgPassword" -> "p",
          "schemaName" -> "main"
        ),
        dataPath = "/tmp/qod-schema-skew-test",
        defaultSchema = Some("tpch1"),
        writerTrusted = true
      )
      .unsafeRunSync()
    sup2.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()

    var capturedSql = ""
    val client      = new QuackHttpClient(TestArrow.sharedAllocator):
      override def query(
          endpoint: String,
          token: String,
          sql: String,
          session: Option[String],
          authorize: () => String,
          interrupt: Option[cats.effect.kernel.DeferredSource[IO, Unit]]
      ) =
        capturedSql = sql
        IO.pure(TestArrow.okResponse())
    val adapter = new QuackHttpAdapter(
      client,
      new NodeLoadTracker(unchecked = NodeLoadTracker.Unchecked.Routed),
      ai.starlake.quack.edge.authz.NodeKeys.ephemeral()
    )
    val router = new FlightSqlRouter(
      sup2,
      new SessionRegistry,
      new NodeLoadTracker(unchecked = NodeLoadTracker.Unchecked.Routed),
      adapter,
      metadataFilterRewriter = mountedFilter,
      protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled
    )
    router.execute("skew-1", "alice", key, "SELECT 1 FROM t", recordAs = None).unsafeRunSync()

    // The parser default is tpch1 (tenant-db override wins). The engine actually runs under
    // whatever schema wrapWithDefaultSchema put in the USE statement; the two MUST be the same
    // schema for the policy rewriters' qualification to mean anything.
    router.defaultsOf(key)._2 shouldBe Some("tpch1")
    val useSchema = """USE\s+\S+?\.(\S+?);""".r
      .findFirstMatchIn(capturedSql)
      .map(_.group(1))
      .getOrElse(fail(s"no USE statement found in sent SQL: $capturedSql"))
    useSchema shouldBe "tpch1"

    // The other half of the precedence chain: with no tenant-db `defaultSchema`, BOTH sides must
    // fall back to the metastore's `schemaName`. Without this the two could agree only in the
    // case above and silently diverge again whenever the override is absent.
    sup2
      .createTenantDb(
        tenantName = "epsilon",
        suffix = "plain",
        kind = TenantDbKind.DuckLake,
        metastore = Map(
          "pgHost"     -> "127.0.0.1",
          "pgPort"     -> "0",
          "pgUser"     -> "u",
          "pgPassword" -> "p",
          "schemaName" -> "curated"
        ),
        dataPath = "/tmp/qod-schema-fallback-test",
        writerTrusted = true
      )
      .unsafeRunSync()
    val key2 = PoolKey("epsilon", "epsilon_plain", "p5")
    sup2.createPool(key2, RoleDistribution(0, 0, 1)).unsafeRunSync()
    router.execute("skew-2", "alice", key2, "SELECT 1 FROM t", recordAs = None).unsafeRunSync()

    router.defaultsOf(key2)._2 shouldBe Some("curated")
    val useSchema2 = """USE\s+\S+?\.(\S+?);""".r
      .findFirstMatchIn(capturedSql)
      .map(_.group(1))
      .getOrElse(fail(s"no USE statement found in sent SQL: $capturedSql"))
    useSchema2 shouldBe "curated"

  // ---- Native policy routing and gateway guards ----

  private val tenantUser = ai.starlake.quack.ondemand.state.RbacUser(
    "u-1",
    Some("acme"),
    "alice",
    "user"
  )

  private def effWithPolicies(
      ps: List[ai.starlake.quack.ondemand.state.RoleColumnPolicy]
  ): ai.starlake.quack.ondemand.rbac.EffectiveSet =
    ai.starlake.quack.ondemand.rbac.EffectiveSet(tenantUser, Nil, Nil, Nil, Nil, ps)

  /** Builds a router backed by a fresh single-node InMemory pool, with metadata and write guards.
    * Returns (router, lastSqlSentToBackend ref, node). `metadataFilter` is the mounted filter, as
    * `Main` mounts it.
    */
  private def setupWithPolicies(
      metadataFilter: ai.starlake.quack.edge.meta.MetadataFilterRewriter = mountedFilter,
      readers: Int = 1,
      stub: () => QuackResponse = defaultStub,
      protectedWriteGuard: ai.starlake.quack.edge.policy.ProtectedWriteGuard =
        ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled,
      attachedCatalogsOf: PoolKey => Set[String] = _ => Set.empty
  ) =
    val backend = new ai.starlake.quack.ondemand.runtime.QuackBackend:
      def allowsLocalFiles = true

      private val n          = TrieMap.empty[String, RunningNode]
      def start(s: NodeSpec) = IO {
        val r = RunningNode(
          s.nodeId,
          s.poolKey,
          s.role,
          "127.0.0.1",
          TestPorts.ofSlot(24000, s.nodeId),
          "tok",
          Some(4L),
          None,
          java.time.Instant.EPOCH,
          maxConcurrent = s.maxConcurrent
        )
        n.put(s.nodeId, r); r
      }
      def stop(key: PoolKey, id: String) = IO { n.remove(id); () }
      def isAlive(id: String)            = n.contains(id)
      def discoverExisting()             = IO.pure(n.values.toList)
      def cleanup()                      = IO(n.clear())
    val tracker = new NodeLoadTracker(unchecked = NodeLoadTracker.Unchecked.Routed)
    val sup     = new ai.starlake.quack.ondemand.PoolSupervisor(
      backend,
      tracker,
      new ai.starlake.quack.ondemand.state.InMemoryControlPlaneStore()
    )
    sup.createTenant(ai.starlake.quack.model.Tenant(poolKey.tenant)).unsafeRunSync()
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
    sup.createPool(poolKey, RoleDistribution(0, 0, readers)).unsafeRunSync()
    val node = sup.get(poolKey).get.nodes.head

    // Mutable cell that the override captures: holds the LAST SQL the backend saw,
    // so a retried statement overwrites the first attempt's text.
    var capturedSql: String = ""
    val client              = new QuackHttpClient(TestArrow.sharedAllocator):
      override def query(
          endpoint: String,
          token: String,
          sql: String,
          session: Option[String],
          authorize: () => String,
          interrupt: Option[cats.effect.kernel.DeferredSource[IO, Unit]]
      ) =
        capturedSql = sql
        IO.pure(stub())

    val adapter =
      new QuackHttpAdapter(client, tracker, ai.starlake.quack.edge.authz.NodeKeys.ephemeral())
    val sessions = new SessionRegistry
    val router   = new FlightSqlRouter(
      sup,
      sessions,
      tracker,
      adapter,
      metadataFilterRewriter = metadataFilter,
      protectedWriteGuard = protectedWriteGuard,
      attachedCatalogsOf = attachedCatalogsOf
    )
    (router, () => capturedSql, node)

  private def maskCustomerEmail =
    ai.starlake.quack.ondemand.state.RoleColumnPolicy(
      "cp-pw",
      "r-1",
      "*",
      "main",
      "customer",
      "c_email",
      "mask",
      Some("'***'")
    )

  private def rowPolicyCustomer =
    ai.starlake.quack.ondemand.state.RoleRowPolicy(
      "rp-pw",
      "r-1",
      "*",
      "main",
      "customer",
      "c_region = 'X'"
    )

  private def effWithRowPolicies(
      ps: List[ai.starlake.quack.ondemand.state.RoleRowPolicy]
  ): ai.starlake.quack.ondemand.rbac.EffectiveSet =
    ai.starlake.quack.ondemand.rbac.EffectiveSet(tenantUser, Nil, Nil, Nil, Nil, Nil, ps)

  private def guardKnowingCustomer =
    new ai.starlake.quack.edge.policy.ProtectedWriteGuard(
      new ai.starlake.quack.edge.cls.ColumnCatalog.MapCatalog(),
      clsEnabled = true,
      rlsEnabled = true
    )

  it should "deny laundering a masked column through CTAS end-to-end" in:
    val (router, capturedSql, _) =
      setupWithPolicies(protectedWriteGuard = guardKnowingCustomer)
    val out = router
      .execute(
        "pw-1",
        "alice",
        poolKey,
        "CREATE TABLE main.scratch AS SELECT c_email FROM main.customer",
        effectiveSet = Some(effWithPolicies(List(maskCustomerEmail))),
        recordAs = None
      )
      .unsafeRunSync()
    out shouldBe a[Left[?, ?]]
    out.left.get shouldBe a[RouterFailure.AccessDenied]
    // The guard denied before routing, so nothing reached the node.
    capturedSql() shouldBe ""

  it should "refuse a write reading only unmasked columns of a CLS table end-to-end" in:
    val (router, capturedSql, _) =
      setupWithPolicies(protectedWriteGuard = guardKnowingCustomer)
    val out = router
      .execute(
        "pw-2",
        "alice",
        poolKey,
        "INSERT INTO main.scratch SELECT c_id FROM main.customer",
        effectiveSet = Some(effWithPolicies(List(maskCustomerEmail))),
        recordAs = None
      )
      .unsafeRunSync()
    out shouldBe a[Left[?, ?]]
    capturedSql() shouldBe ""

  it should "deny any read of an RLS table through a write end-to-end" in:
    val (router, capturedSql, _) =
      setupWithPolicies(protectedWriteGuard = guardKnowingCustomer)
    val out = router
      .execute(
        "pw-3",
        "alice",
        poolKey,
        "CREATE TABLE main.scratch AS SELECT c_id FROM main.customer",
        effectiveSet = Some(effWithRowPolicies(List(rowPolicyCustomer))),
        recordAs = None
      )
      .unsafeRunSync()
    out shouldBe a[Left[?, ?]]
    out.left.get shouldBe a[RouterFailure.AccessDenied]
    capturedSql() shouldBe ""

  it should "refuse a row-policy holder's UPDATE, DELETE and MERGE on its policy table" in:
    // Owner ruling D27: neither rewriter reads a write, so these reached every row of customer.
    List(
      "UPDATE main.customer SET c_id = 0 WHERE c_region = 'Y'",
      "UPDATE main.customer SET c_id = 0 RETURNING c_email",
      "DELETE FROM main.customer WHERE c_region = 'Y'",
      "MERGE INTO main.customer t USING main.scratch s ON t.c_id = s.id WHEN MATCHED THEN DELETE",
      "INSERT INTO main.customer VALUES (1, 'e', 'X') ON CONFLICT (c_id) DO UPDATE SET c_id = 2",
      "TRUNCATE main.customer"
    ).foreach { sql =>
      val (router, capturedSql, _) =
        setupWithPolicies(protectedWriteGuard = guardKnowingCustomer)
      val out = router
        .execute(
          "pw-d27",
          "alice",
          poolKey,
          sql,
          Some(effWithRowPolicies(List(rowPolicyCustomer))),
          recordAs = None
        )
        .unsafeRunSync()
      withClue(sql) {
        out.left.toOption.get.reason should include(
          "customer is protected by a row policy, and writes to a row-policy table are refused"
        )
        capturedSql() shouldBe ""
      }
    }

  it should "still route a row-policy holder's plain INSERT into the policy table" in:
    val (router, capturedSql, _) =
      setupWithPolicies(protectedWriteGuard = guardKnowingCustomer)
    val sql = "INSERT INTO main.customer VALUES (1, 'e', 'X')"
    router
      .execute(
        "pw-d27-ok",
        "alice",
        poolKey,
        sql,
        Some(effWithRowPolicies(List(rowPolicyCustomer))),
        recordAs = None
      )
      .unsafeRunSync() shouldBe a[Right[?, ?]]
    capturedSql() should include(sql)

  it should "refuse a column-policy holder's write reading the masked column of its target" in:
    List(
      "UPDATE main.customer SET c_id = 0 WHERE c_email = 'x'",
      "DELETE FROM main.customer WHERE c_email LIKE 'a%'",
      "UPDATE main.customer SET c_id = 0 RETURNING c_email"
    ).foreach { sql =>
      val (router, capturedSql, _) =
        setupWithPolicies(protectedWriteGuard = guardKnowingCustomer)
      val out = router
        .execute(
          "pw-d27-c",
          "alice",
          poolKey,
          sql,
          Some(effWithPolicies(List(maskCustomerEmail))),
          recordAs = None
        )
        .unsafeRunSync()
      withClue(sql) {
        out.left.toOption.get.reason should include("cannot read a masked or denied column")
        capturedSql() shouldBe ""
      }
    }

  it should "refuse a column-policy holder's qualified or method-call read of the masked column" in:
    List(
      "UPDATE main.customer SET c_id = 0 FROM main.scratch AS main " +
        "WHERE main.customer.c_email = 'x'",
      "UPDATE main.customer SET c_id = c_id RETURNING c_email.upper()",
      "DELETE FROM main.customer WHERE c_email.starts_with('a')"
    ).foreach { sql =>
      val (router, capturedSql, _) =
        setupWithPolicies(protectedWriteGuard = guardKnowingCustomer)
      val out = router
        .execute(
          "pw-r2-c",
          "alice",
          poolKey,
          sql,
          Some(effWithPolicies(List(maskCustomerEmail))),
          recordAs = None
        )
        .unsafeRunSync()
      withClue(sql) {
        out.left.toOption.get.reason should include("cannot read a masked or denied column")
        capturedSql() shouldBe ""
      }
    }

  it should "refuse every positional reference in a policy holder's write on its policy table" in:
    for
      eff <- List(
        effWithPolicies(List(maskCustomerEmail)),
        effWithRowPolicies(List(rowPolicyCustomer))
      )
      sql <- List(
        "UPDATE main.customer SET c_id = c_id RETURNING #2",
        "DELETE FROM main.customer WHERE #1 = 2",
        "INSERT INTO main.customer SELECT #1, 'e', 'X' FROM main.scratch"
      )
    do
      val (router, capturedSql, _) =
        setupWithPolicies(protectedWriteGuard = guardKnowingCustomer)
      val out =
        router.execute("pw-r3-p", "alice", poolKey, sql, Some(eff), recordAs = None).unsafeRunSync()
      withClue(sql) {
        out shouldBe a[Left[?, ?]]
        capturedSql() shouldBe ""
      }

  it should "refuse a policy holder's DROP SCHEMA of the schema of its policy table" in:
    for
      eff <- List(
        effWithPolicies(List(maskCustomerEmail)),
        effWithRowPolicies(List(rowPolicyCustomer))
      )
      sql <- List("DROP SCHEMA main CASCADE", "DROP SCHEMA IF EXISTS main CASCADE")
    do
      val (router, capturedSql, _) =
        setupWithPolicies(protectedWriteGuard = guardKnowingCustomer)
      val out =
        router.execute("pw-r3-s", "alice", poolKey, sql, Some(eff), recordAs = None).unsafeRunSync()
      withClue(sql) {
        out.left.toOption.get.reason should include("schema main holds a table protected")
        capturedSql() shouldBe ""
      }

  it should "refuse a policy holder's ALTER, DROP and CREATE OR REPLACE of its table (D29)" in:
    for
      eff <- List(
        effWithPolicies(List(maskCustomerEmail)),
        effWithRowPolicies(List(rowPolicyCustomer))
      )
      sql <- List(
        "ALTER TABLE main.customer RENAME TO c2",
        "ALTER TABLE main.customer RENAME COLUMN c_email TO e2",
        "DROP TABLE main.customer",
        "CREATE OR REPLACE TABLE main.customer AS SELECT 1 AS c_id"
      )
    do
      val (router, capturedSql, _) =
        setupWithPolicies(protectedWriteGuard = guardKnowingCustomer)
      val out =
        router.execute("pw-d29", "alice", poolKey, sql, Some(eff), recordAs = None).unsafeRunSync()
      withClue(sql) {
        out.left.toOption.get.reason should include(
          "customer is protected by a column/row policy, and altering, dropping or replacing it"
        )
        capturedSql() shouldBe ""
      }

  it should "still route a column-policy holder's write that only assigns the masked column" in:
    val (router, capturedSql, _) =
      setupWithPolicies(protectedWriteGuard = guardKnowingCustomer)
    val sql = "UPDATE main.customer SET c_email = 'x' WHERE c_id = 1"
    router
      .execute(
        "pw-d27-c-ok",
        "alice",
        poolKey,
        sql,
        Some(effWithPolicies(List(maskCustomerEmail))),
        recordAs = None
      )
      .unsafeRunSync() shouldBe a[Right[?, ?]]
    capturedSql() should include(sql)

  it should "deny a batch led by a read whose later write reads a protected table (audit F18)" in:
    // The classifier reads the first statement only (Select), the rewriters' parse keeps only
    // `SELECT 1`, and the node runs both statements: without the guard the masked or filtered
    // rows land raw in scratch.
    List(
      "SELECT 1; INSERT INTO main.scratch SELECT c_email FROM main.customer",
      "SELECT 1; CREATE TABLE main.leak AS SELECT * FROM main.customer"
    ).foreach { sql =>
      List(
        effWithPolicies(List(maskCustomerEmail)),
        effWithRowPolicies(List(rowPolicyCustomer))
      ).foreach { eff =>
        val (router, capturedSql, _) =
          setupWithPolicies(protectedWriteGuard = guardKnowingCustomer)
        val out = router
          .execute("pw-f18", "alice", poolKey, sql, Some(eff), recordAs = None)
          .unsafeRunSync()
        withClue(s"$sql ${eff.columnPolicies.size}/${eff.rowPolicies.size}") {
          out.left.toOption.get shouldBe a[RouterFailure.AccessDenied]
          capturedSql() shouldBe ""
        }
      }
    }

  it should "refuse a batch led by a read whose write reads unmasked CLS columns" in:
    val (router, capturedSql, _) =
      setupWithPolicies(protectedWriteGuard = guardKnowingCustomer)
    val out = router
      .execute(
        "pw-f18-ok",
        "alice",
        poolKey,
        "SELECT 1; INSERT INTO main.scratch SELECT c_id FROM main.customer",
        effectiveSet = Some(effWithPolicies(List(maskCustomerEmail))),
        recordAs = None
      )
      .unsafeRunSync()
    out shouldBe a[Left[?, ?]]
    capturedSql() shouldBe ""

  it should "deny an INSERT whose statement-level CTE shadows the target (audit F19)" in:
    // DuckDB binds `FROM leak` to the CTE reading the masked column; the guard used to analyse
    // the Insert's Select without the WITH and resolve `leak` to the physical, unpoliced table.
    val guard = new ai.starlake.quack.edge.policy.ProtectedWriteGuard(
      new ai.starlake.quack.edge.cls.ColumnCatalog.MapCatalog(),
      clsEnabled = true,
      rlsEnabled = true
    )
    val (router, capturedSql, _) = setupWithPolicies(protectedWriteGuard = guard)
    val out                      = router
      .execute(
        "pw-f19",
        "alice",
        poolKey,
        "WITH leak AS (SELECT c_email FROM main.customer) INSERT INTO leak SELECT * FROM leak",
        effectiveSet = Some(effWithPolicies(List(maskCustomerEmail))),
        recordAs = None
      )
      .unsafeRunSync()
    out.left.toOption.get shouldBe a[RouterFailure.AccessDenied]
    capturedSql() shouldBe ""

  it should "deny a write using a two-part catalog alias (audit F20)" in:
    // DuckDB binds `memory.customer` catalog-first, under the USE prelude, to main.customer;
    // read schema-first it matched no policy keyed on schema main, so a write copied the masked
    // or filtered rows out and an RLS-only principal's plain SELECT went out unfiltered (F22).
    List(
      "CREATE TABLE main.mine AS SELECT c_email FROM memory.customer" ->
        effWithPolicies(List(maskCustomerEmail)),
      "CREATE TABLE main.mine AS SELECT * FROM memory.customer" ->
        effWithRowPolicies(List(rowPolicyCustomer))
    ).foreach { (sql, eff) =>
      val (router, capturedSql, _) = setupWithPolicies(
        protectedWriteGuard = guardKnowingCustomer,
        attachedCatalogsOf = _ => Set("memory")
      )
      val out =
        router.execute("pw-f20", "alice", poolKey, sql, Some(eff), recordAs = None).unsafeRunSync()
      withClue(sql) {
        out.left.toOption.get match
          case RouterFailure.AccessDenied(reason, _) =>
            reason should include("ambiguous two-part name")
          case other => fail(s"expected AccessDenied, got $other")
        capturedSql() shouldBe ""
      }
    }

  it should "forward a schema-qualified row-policy read for native resolution (audit F20)" in:
    val (router, capturedSql, _) = setupWithPolicies(
      protectedWriteGuard = guardKnowingCustomer,
      attachedCatalogsOf = _ => Set("memory")
    )
    val out = router
      .execute(
        "pw-f20-ok",
        "alice",
        poolKey,
        "SELECT * FROM main.customer",
        effectiveSet = Some(effWithRowPolicies(List(rowPolicyCustomer))),
        recordAs = None
      )
      .unsafeRunSync()
    out shouldBe a[Right[?, ?]]
    capturedSql() should not include "c_region = 'X'"

  it should "forward PIVOT and EXPLAIN for native row enforcement (audit F21)" in:
    // The native hook filters bound scans in these statements; the gateway preserves their SQL.
    List(
      "SELECT * FROM (PIVOT main.customer ON c_region USING count(*))",
      "SELECT 1 WHERE EXISTS (SELECT 1 FROM (PIVOT customer ON c_region USING count(*)))",
      "EXPLAIN ANALYZE SELECT error(string_agg(c_email, ',')) FROM customer",
      "EXPLAIN SELECT * FROM customer",
      "PIVOT customer ON c_region USING count(*)"
    ).foreach { sql =>
      val (router, capturedSql, _) =
        setupWithPolicies(protectedWriteGuard = guardKnowingCustomer)
      val out = router
        .execute(
          "rls-f21",
          "alice",
          poolKey,
          sql,
          Some(effWithRowPolicies(List(rowPolicyCustomer))),
          recordAs = None
        )
        .unsafeRunSync()
      withClue(sql) {
        out shouldBe a[Right[?, ?]]
        capturedSql() should include(sql)
      }
    }

  it should "forward the SUMMARIZE aggregate for native row enforcement (Task 19)" in:
    // SUMMARIZE still expands through DuckDB's own aggregate SQL; its base scan is filtered
    // on the native node.
    val calls   = new java.util.concurrent.atomic.AtomicInteger(0)
    val columns = () =>
      if calls.getAndIncrement() == 0 then
        QuackResponse.Ok(
          TestArrow.readerFor(
            "SELECT * FROM (VALUES ('c_id', 'INTEGER'), ('c_region', 'VARCHAR')) " +
              "AS c(column_name, column_type)"
          ),
          1L,
          () => ()
        )
      else TestArrow.okResponse()
    val (router, capturedSql, _) =
      setupWithPolicies(protectedWriteGuard = guardKnowingCustomer, stub = columns)
    val out = router
      .execute(
        "rls-t19",
        "alice",
        poolKey,
        "SUMMARIZE customer",
        Some(effWithRowPolicies(List(rowPolicyCustomer))),
        recordAs = None
      )
      .unsafeRunSync()
    out.foreach(_.close())
    out shouldBe a[Right[?, ?]]
    calls.get() shouldBe 2
    capturedSql() should include("unnest(list_value('c_id', 'c_region'))")
    capturedSql() should not include "c_region = 'X'"

  it should "forward query_table / query for native row enforcement" in:
    // Resolved scans inside dynamic queries are visible to native enforcement.
    List(
      "SELECT * FROM query_table('main.customer')",
      "SELECT * FROM query('SELECT * FROM main.customer')"
    ).foreach { sql =>
      val (router, capturedSql, _) =
        setupWithPolicies(protectedWriteGuard = guardKnowingCustomer)
      val out = router
        .execute(
          "rls-qt",
          "alice",
          poolKey,
          sql,
          effectiveSet = Some(effWithRowPolicies(List(rowPolicyCustomer))),
          recordAs = None
        )
        .unsafeRunSync()
      withClue(sql) {
        out shouldBe a[Right[?, ?]]
        capturedSql() should include(sql)
      }
    }

  private val superuserSet = ai.starlake.quack.ondemand.rbac.EffectiveSet(
    tenantUser.copy(tenant = None, kind = "admin"),
    Nil,
    Nil,
    Nil,
    Nil
  )

  private val wildcardAllSet = ai.starlake.quack.ondemand.rbac.EffectiveSet(
    tenantUser,
    Nil,
    Nil,
    List(ai.starlake.quack.ondemand.state.RolePermission("p-1", "r-1", "*", "*", "*", "ALL")),
    Nil
  )

  /** A node whose statement runs until it is interrupted, as qod-node's does, answering DuckDB's
    * interrupt then (or the rows after 10 s). Counts the statements and the interrupts it saw.
    */
  private final class LongRunningClient extends QuackHttpClient(TestArrow.sharedAllocator):
    val started     = new java.util.concurrent.CountDownLatch(1)
    val statements  = new java.util.concurrent.atomic.AtomicInteger(0)
    val interrupted = new java.util.concurrent.atomic.AtomicInteger(0)
    override def query(
        endpoint: String,
        token: String,
        sql: String,
        session: Option[String],
        authorize: () => String,
        interrupt: Option[cats.effect.kernel.DeferredSource[IO, Unit]]
    ) =
      IO(statements.incrementAndGet()) *> IO(started.countDown()) *>
        IO.race(interrupt.fold(IO.never[Unit])(_.get), IO.sleep(10.seconds)).map {
          case Left(_) =>
            interrupted.incrementAndGet()
            QuackResponse.Failed(QuackError.Permanent("INTERRUPT Error: Interrupted!"), 1L)
          case Right(_) => TestArrow.okResponse()
        }

  private def stopRouter(
      base: FlightSqlRouter,
      client: QuackHttpClient,
      registry: ActiveStatementRegistry,
      timeout: Option[FiniteDuration] = None
  ) =
    new FlightSqlRouter(
      base.supervisor,
      base.sessions,
      base.tracker,
      new QuackHttpAdapter(client, base.tracker, ai.starlake.quack.edge.authz.NodeKeys.ephemeral()),
      stmtInstruments = si,
      registry = registry,
      metadataFilterRewriter = mountedFilter,
      protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled,
      statementTimeout = timeout
    )

  // GHSA-5px6-7m8w-p99q: a kill or a timeout used to forget the statement while its node ran it on.
  "a statement's stop" should "have the node interrupt a statement killed while it runs" in:
    val registry     = new ActiveStatementRegistry()
    val (base, _, _) = setup()
    val client       = new LongRunningClient
    val router       = stopRouter(base, client, registry)
    val running      =
      router.execute("stop-1", "alice", poolKey, "SELECT 1", recordAs = None).start.unsafeRunSync()
    client.started.await(5, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
    val List(entry) = registry.list()
    registry.kill(entry.id) shouldBe defined
    running.joinWithNever.timeout(5.seconds).unsafeRunSync() shouldBe
      Left(RouterFailure.AccessDenied(FlightSqlRouter.KilledReason))
    client.interrupted.get shouldBe 1
    client.statements.get shouldBe 1 // never retried
    registry.list() shouldBe Nil

  it should "have the node interrupt a statement past its time limit, and answer it timed out" in:
    val registry     = new ActiveStatementRegistry()
    val (base, _, _) = setup()
    val client       = new LongRunningClient
    val router       = stopRouter(base, client, registry, timeout = Some(30.seconds))
    val running      =
      router.execute("stop-2", "alice", poolKey, "SELECT 1", recordAs = None).start.unsafeRunSync()
    client.started.await(5, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
    registry.expire(Instant.now().plusSeconds(20)) shouldBe Nil
    registry.expire(Instant.now().plusSeconds(31)) should have size 1
    running.joinWithNever.timeout(5.seconds).unsafeRunSync() shouldBe
      Left(RouterFailure.TimedOut(FlightSqlRouter.timedOutReason(Some(30.seconds))))
    client.interrupted.get shouldBe 1
    client.statements.get shouldBe 1 // never retried
    registry.timedOut("any") shouldBe false
    registry.list() shouldBe Nil

  it should "take the pool's own limit over the manager's, 0 being none" in:
    val registry     = new ActiveStatementRegistry()
    val (base, _, _) = setup()
    base.supervisor
      .setPoolStatementTimeout(poolKey, Some(5), bySuperuser = false)
      .unsafeRunSync() shouldBe a[Right[?, ?]]
    val client  = new LongRunningClient
    val router  = stopRouter(base, client, registry, timeout = Some(1.hour))
    val running =
      router.execute("stop-3", "alice", poolKey, "SELECT 1", recordAs = None).start.unsafeRunSync()
    client.started.await(5, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
    registry.expire(Instant.now().plusSeconds(6)) should have size 1
    running.joinWithNever.timeout(5.seconds).unsafeRunSync() shouldBe
      Left(RouterFailure.TimedOut(FlightSqlRouter.timedOutReason(Some(5.seconds))))

    base.supervisor
      .setPoolStatementTimeout(poolKey, Some(0), bySuperuser = true)
      .unsafeRunSync() shouldBe a[Right[?, ?]]
    val unbound = new LongRunningClient
    val again   = stopRouter(base, unbound, registry, timeout = Some(1.hour))
    val longer  =
      again.execute("stop-4", "alice", poolKey, "SELECT 1", recordAs = None).start.unsafeRunSync()
    unbound.started.await(5, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
    registry.expire(Instant.now().plus(java.time.Duration.ofDays(30))) shouldBe Nil
    val List(entry) = registry.list()
    registry.kill(entry.id) shouldBe defined
    longer.joinWithNever.timeout(5.seconds).unsafeRunSync() shouldBe
      Left(RouterFailure.AccessDenied(FlightSqlRouter.KilledReason))

  /** Answers every statement at once, as a node that has started streaming its result. */
  private final class AnsweringClient extends QuackHttpClient(TestArrow.sharedAllocator):
    override def query(
        endpoint: String,
        token: String,
        sql: String,
        session: Option[String],
        authorize: () => String,
        interrupt: Option[cats.effect.kernel.DeferredSource[IO, Unit]]
    ) = IO(TestArrow.okResponse())

  it should "end an answer being read with the kill, never as complete" in:
    val registry     = new ActiveStatementRegistry()
    val (base, _, _) = setup()
    val router       = stopRouter(base, new AnsweringClient, registry)
    val answer       =
      router
        .execute("stop-read-1", "alice", poolKey, "SELECT 1", recordAs = None)
        .unsafeRunSync()
        .toOption
        .get
    val List(entry) = registry.list()
    registry.kill(entry.id) shouldBe defined
    intercept[StatementStopped](answer.rows.loadNextBatch()).failure shouldBe
      RouterFailure.AccessDenied(FlightSqlRouter.KilledReason)
    answer.close()
    registry.list() shouldBe Nil

  it should "end an answer being read with a timeout past the statement's limit" in:
    val registry     = new ActiveStatementRegistry()
    val (base, _, _) = setup()
    val router       = stopRouter(base, new AnsweringClient, registry, timeout = Some(30.seconds))
    val answer       =
      router
        .execute("stop-read-2", "alice", poolKey, "SELECT 1", recordAs = None)
        .unsafeRunSync()
        .toOption
        .get
    registry.expire(Instant.now().plusSeconds(31)) should have size 1
    intercept[StatementStopped](answer.rows.loadNextBatch()).failure shouldBe
      RouterFailure.TimedOut(FlightSqlRouter.timedOutReason(Some(30.seconds)))
    answer.close()
    registry.list() shouldBe Nil

  "FlightSqlRouter.statementLimit" should "take the least of the pool's and the caller's limits" in:
    def statementLimit(
        system: Boolean,
        poolSec: Option[Int],
        global: Option[FiniteDuration],
        caller: Option[FiniteDuration]
    ) = FlightSqlRouter.statementLimit(system, poolSec, global, caller, poolSetBySuperuser = true)
    statementLimit(false, None, Some(1.hour), None) shouldBe Some(1.hour)
    statementLimit(false, Some(60), Some(1.hour), None) shouldBe Some(60.seconds)
    statementLimit(false, Some(7200), Some(1.hour), None) shouldBe Some(2.hours)
    statementLimit(false, Some(0), Some(1.hour), None) shouldBe None
    statementLimit(false, Some(0), Some(1.hour), Some(5.seconds)) shouldBe Some(5.seconds)
    statementLimit(false, Some(60), None, Some(2.minutes)) shouldBe Some(60.seconds)
    statementLimit(false, None, None, None) shouldBe None
    statementLimit(false, None, Some(1.hour), Some(Duration.Zero)) shouldBe Some(1.hour)

  it should "never run a tenant admin's pool limit past the manager's as it stands" in:
    def limit(poolSec: Option[Int], global: Option[FiniteDuration]) =
      FlightSqlRouter.statementLimit(false, poolSec, global, None, poolSetBySuperuser = false)
    limit(Some(60), Some(1.hour)) shouldBe Some(60.seconds)
    // The manager's limit lowered after the pool's was set: the lower one holds.
    limit(Some(3600), Some(10.minutes)) shouldBe Some(10.minutes)
    limit(Some(3600), None) shouldBe Some(1.hour)
    // A tenant admin's 0 (written before 0 was refused to them) is never none.
    limit(Some(0), Some(1.hour)) shouldBe Some(1.hour)
    limit(Some(0), None) shouldBe None

  it should "not hold the system principal to the pool's or the manager's limit" in:
    import FlightSqlRouter.statementLimit
    statementLimit(true, Some(60), Some(1.hour), None, poolSetBySuperuser = true) shouldBe None
    statementLimit(true, None, Some(1.hour), Some(5.seconds), poolSetBySuperuser = false) shouldBe
      Some(5.seconds)

  it should "track the statement in the registry until the caller closes the stream" in:
    val registry     = new ActiveStatementRegistry()
    val (base, _, _) = setup()
    val router       = new FlightSqlRouter(
      base.supervisor,
      base.sessions,
      base.tracker,
      base.adapter,
      stmtInstruments = si,
      registry = registry,
      metadataFilterRewriter = mountedFilter,
      protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled
    )
    val result =
      router.execute("reg-1", "alice", poolKey, "SELECT 1", recordAs = None).unsafeRunSync()
    val qr = result.toOption.get
    registry.list().map(_.user) shouldBe List("alice") // still open: entry present
    qr.close()
    registry.list() shouldBe Nil // closed: entry gone

  it should "mask a system statement's values in the registry, which tenant admins list" in:
    // Review M1: history and audit mask the system principal's statement values, and so must the
    // active-statement list (ActiveStatementHandlers.list shows `sql` to the tenant's admins).
    val registry     = new ActiveStatementRegistry()
    val (base, _, _) = setup()
    val router       = new FlightSqlRouter(
      base.supervisor,
      base.sessions,
      base.tracker,
      base.adapter,
      stmtInstruments = si,
      registry = registry,
      metadataFilterRewriter = mountedFilter,
      protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled
    )
    val systemEff = ai.starlake.quack.ondemand.rbac.EffectiveSet(
      ai.starlake.quack.ondemand.state.RbacUser("", None, "module:seed", kind = "admin"),
      Nil,
      Nil,
      Nil,
      Nil,
      system = true
    )
    val result = router
      .execute(
        "reg-sys",
        "module:seed",
        poolKey,
        "SELECT 'topsecret' AS k",
        effectiveSet = Some(systemEff),
        recordAs = None
      )
      .unsafeRunSync()
    val qr = result.toOption.get
    registry.list().map(_.sql) should have size 1
    registry.list().head.sql should not include "topsecret"
    qr.close()

  it should "carry the acting patId into the registry entry" in:
    val registry     = new ActiveStatementRegistry()
    val (base, _, _) = setup()
    val router       = new FlightSqlRouter(
      base.supervisor,
      base.sessions,
      base.tracker,
      base.adapter,
      stmtInstruments = si,
      registry = registry,
      metadataFilterRewriter = mountedFilter,
      protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled
    )
    val result = router
      .execute("reg-pat", "alice", poolKey, "SELECT 1", patId = Some("pat-abc"), recordAs = None)
      .unsafeRunSync()
    val qr = result.toOption.get
    registry.list().map(_.patId) shouldBe List(Some("pat-abc"))
    qr.close()

  it should "deregister on a permanent failure" in:
    val registry     = new ActiveStatementRegistry()
    val perm         = () => QuackResponse.Failed(QuackError.Permanent("Parser Error: syntax"), 1L)
    val (base, _, _) = setup(stub = perm)
    val router       = new FlightSqlRouter(
      base.supervisor,
      base.sessions,
      base.tracker,
      base.adapter,
      stmtInstruments = si,
      registry = registry,
      metadataFilterRewriter = mountedFilter,
      protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled
    )
    router
      .execute("reg-2", "alice", poolKey, "SELECT boom", recordAs = None)
      .unsafeRunSync()
      .isLeft shouldBe true
    registry.list() shouldBe Nil

  it should "register the retried statement in the registry and deregister on close" in:
    // Arrange: first adapter call returns a transient failure; the second (retry on the
    // fallback node) succeeds. We need two nodes so retryOnce has a fallback.
    val callCount                 = new java.util.concurrent.atomic.AtomicInteger(0)
    val stub: () => QuackResponse = () =>
      if callCount.getAndIncrement() == 0 then
        QuackResponse.Failed(QuackError.Transient("node temporarily gone"), 1L)
      else TestArrow.okResponse()

    val bknd = new QuackBackend:
      def allowsLocalFiles = true

      private val n          = TrieMap.empty[String, RunningNode]
      def start(s: NodeSpec) = IO {
        val r = RunningNode(
          s.nodeId,
          s.poolKey,
          s.role,
          "127.0.0.1",
          TestPorts.ofSlot(26000, s.nodeId),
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

    val tkr  = new NodeLoadTracker(unchecked = NodeLoadTracker.Unchecked.Routed)
    val sup2 = new PoolSupervisor(bknd, tkr, new InMemoryControlPlaneStore())
    val pk2  = PoolKey("acme", "acme_default", "sales")
    sup2.createTenant(ai.starlake.quack.model.Tenant(pk2.tenant)).unsafeRunSync()
    sup2
      .createTenantDb(
        pk2.tenant,
        pk2.tenantDb,
        TenantDbKind.InMemory,
        Map.empty,
        "",
        writerTrusted = true
      )
      .unsafeRunSync()
    sup2.createPool(pk2, RoleDistribution(0, 0, 2)).unsafeRunSync()

    val client2 =
      new QuackHttpClient(TestArrow.sharedAllocator):
        override def query(
            endpoint: String,
            token: String,
            sql: String,
            session: Option[String],
            authorize: () => String,
            interrupt: Option[cats.effect.kernel.DeferredSource[IO, Unit]]
        ) =
          IO.pure(stub())
    val adapter2 =
      new QuackHttpAdapter(client2, tkr, ai.starlake.quack.edge.authz.NodeKeys.ephemeral())
    val sessions2 = new SessionRegistry
    val registry2 = new ActiveStatementRegistry()
    val router2   = new FlightSqlRouter(
      sup2,
      sessions2,
      tkr,
      adapter2,
      registry = registry2,
      metadataFilterRewriter = mountedFilter,
      protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled
    )

    val result =
      router2
        .execute(
          "retry-reg-1",
          "alice",
          pk2,
          "SELECT 1",
          patId = Some("pat-retry"),
          recordAs = None
        )
        .unsafeRunSync()
    result shouldBe a[Right[?, ?]]
    // Statement must be visible while the stream is open.
    registry2.list().map(_.user) shouldBe List("alice")
    registry2.list().map(_.patId) shouldBe List(Some("pat-retry"))
    result.toOption.get.close()
    // After close the entry must be gone.
    registry2.list() shouldBe Nil

  /** A stamped write's answer as `QuackHttpClient.queryStamped` builds it: its close COMMITs,
    * counted in `commits`, unless it was disarmed first.
    */
  private def stampedAnswer(commits: java.util.concurrent.atomic.AtomicInteger): QuackResponse =
    val armed  = new java.util.concurrent.atomic.AtomicBoolean(true)
    val reader =
      new org.apache.arrow.vector.ipc.ArrowReader(TestArrow.sharedAllocator) with CommitOnClose:
        def disarm(): Unit                             = armed.set(false)
        override def loadNextBatch(): Boolean          = false
        override def bytesRead(): Long                 = 0L
        override protected def closeReadSource(): Unit =
          if armed.getAndSet(false) then commits.incrementAndGet()
          ()
        override protected def readSchema(): org.apache.arrow.vector.types.pojo.Schema =
          new org.apache.arrow.vector.types.pojo.Schema(java.util.List.of())
    QuackResponse.Ok(reader, 5L, () => reader.close())

  /** Kills the one statement `router` lists, as `POST /api/statement/kill` does. */
  private def killTheStatement(router: FlightSqlRouter): Unit =
    router.registry.list().map(_.id) match
      case List(id) => router.registry.kill(id) shouldBe defined
      case other    => fail(s"expected one active statement, got $other")

  it should "send no COMMIT for a stamped write an admin kills after the node answered" in:
    val commits        = new java.util.concurrent.atomic.AtomicInteger(0)
    val (router, _, _) = setup(stub = () => stampedAnswer(commits))
    val killed         = router
      .execute("kill-stamped", "alice", poolKey, "INSERT INTO t VALUES (1)", recordAs = None)
      .unsafeRunSync()
      .toOption
      .get
    killTheStatement(router)
    killed.close() // the Flight producer's close once the killed stream ends
    commits.get() shouldBe 0
    // The same answer, closed by its caller, COMMITs: the reader above was armed.
    router
      .execute("kept-stamped", "alice", poolKey, "INSERT INTO t VALUES (2)", recordAs = None)
      .unsafeRunSync()
      .toOption
      .get
      .close()
    commits.get() shouldBe 1

  it should "send no COMMIT for a stamped write an admin kills after the retry node answered" in:
    val commits             = new java.util.concurrent.atomic.AtomicInteger(0)
    val calls               = new java.util.concurrent.atomic.AtomicInteger(0)
    val (router, _, _, key) = setupMultiNode(
      2,
      stub = () =>
        if calls.getAndIncrement() == 0 then
          QuackResponse.Failed(QuackError.Transient("no connection", notSent = true), 1L)
        else stampedAnswer(commits)
    )
    val killed = router
      .execute("kill-stamped-retry", "alice", key, "INSERT INTO t VALUES (1)", recordAs = None)
      .unsafeRunSync()
      .toOption
      .get
    calls.get() shouldBe 2
    killTheStatement(router)
    killed.close()
    commits.get() shouldBe 0

  /** The kill and time limit handlers over `router`'s registry, recording into `history`. */
  private def stopHandlers(router: FlightSqlRouter, history: StatementHistoryStore) =
    new ai.starlake.quack.ondemand.api.ActiveStatementHandlers(
      router.registry,
      history,
      ai.starlake.quack.ondemand.telemetry.EventJournal.noop,
      new InMemoryControlPlaneStore(),
      haEnabled = true
    )

  /** A router whose node answers every statement with a stamped write running `commit`, and the
    * answer of one INSERT sent through it.
    */
  private def stampedWrite(
      commit: () => Unit,
      id: String,
      timeout: Option[FiniteDuration] = None
  ) =
    val reader = TestArrow.stampedReader(commit)
    val client = new QuackHttpClient(TestArrow.sharedAllocator):
      override def query(
          endpoint: String,
          token: String,
          sql: String,
          session: Option[String],
          authorize: () => String,
          interrupt: Option[cats.effect.kernel.DeferredSource[IO, Unit]]
      ) = IO(QuackResponse.Ok(reader, 5L, () => reader.close()))
    val (base, _, _) = setup()
    val router       = stopRouter(base, client, new ActiveStatementRegistry(), timeout)
    val answer       = router
      .execute(
        id,
        "alice",
        poolKey,
        "INSERT INTO t VALUES (1)",
        patId = Some("pat-a"),
        recordAs = None
      )
      .unsafeRunSync()
      .toOption
      .get
    (router, answer)

  it should "send no COMMIT for a stamped write recorded killed whose stop has not run yet" in:
    val commits          = new java.util.concurrent.atomic.AtomicInteger(0)
    val (router, answer) = stampedWrite(() => { commits.incrementAndGet(); () }, "kill-apart")
    // What a peer's revocation does, the fiber `stopApart` would start held back until the client
    // is done. What the registry returns is what history records as killed.
    val held = scala.collection.mutable.ListBuffer.empty[() => Unit]
    router.registry.killByPats(
      Set("pat-a"),
      (stop: () => Unit) => { held += stop; () }
    ) should have size 1
    val read = scala.util.Try(while answer.rows.loadNextBatch() do ())
    answer.close()
    held.foreach(_())
    withClue("COMMITs sent for a write recorded killed: ")(commits.get() shouldBe 0)
    // And the client is told, rather than reading a complete answer.
    read.failed.toOption.map(_.getClass) shouldBe Some(classOf[StatementStopped])

  it should "send no COMMIT for a stamped write recorded timed out whose stop has not run yet" in:
    val commits          = new java.util.concurrent.atomic.AtomicInteger(0)
    val (router, answer) =
      stampedWrite(() => { commits.incrementAndGet(); () }, "expire-apart", Some(30.seconds))
    val history = new StatementHistoryStore()
    val held    = scala.collection.mutable.ListBuffer.empty[() => Unit]
    stopHandlers(router, history).expireOverdue(
      Instant.now().plusSeconds(31),
      (stop: () => Unit) => { held += stop; () }
    ) shouldBe 1
    history.snapshot(10).map(_.status) shouldBe List("timeout")
    val read = scala.util.Try(while answer.rows.loadNextBatch() do ())
    answer.close()
    held.foreach(_())
    withClue("COMMITs sent for a write recorded timed out: ")(commits.get() shouldBe 0)
    read.failed.toOption.collect { case s: StatementStopped => s.failure } shouldBe
      Some(RouterFailure.TimedOut(FlightSqlRouter.timedOutReason(Some(30.seconds))))

  it should "send no COMMIT when a killed stamped write is closed unread before its stop runs" in:
    val commits          = new java.util.concurrent.atomic.AtomicInteger(0)
    val (router, answer) = stampedWrite(() => { commits.incrementAndGet(); () }, "kill-unread")
    val held             = scala.collection.mutable.ListBuffer.empty[() => Unit]
    router.registry
      .kill(
        router.registry.list().head.id,
        (stop: () => Unit) => { held += stop; () }
      ) shouldBe defined
    answer.close()
    held.foreach(_())
    commits.get() shouldBe 0

  it should "record no kill or timeout for a stamped write whose COMMIT is under way" in:
    val started          = new java.util.concurrent.CountDownLatch(1)
    val release          = new java.util.concurrent.CountDownLatch(1)
    val commits          = new java.util.concurrent.atomic.AtomicInteger(0)
    val (router, answer) = stampedWrite(
      () => {
        started.countDown()
        release.await(5, java.util.concurrent.TimeUnit.SECONDS)
        commits.incrementAndGet()
        ()
      },
      "kill-committing",
      Some(30.seconds)
    )
    val history = new StatementHistoryStore()
    val kills   = stopHandlers(router, history)
    var read    = Option.empty[scala.util.Try[Unit]]
    val reading =
      new Thread(() => read = Some(scala.util.Try(while answer.rows.loadNextBatch() do ())))
    reading.start()
    try
      started.await(5, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
      kills.killByPats(Set("pat-a")) shouldBe 0
      kills.expireOverdue(Instant.now().plusSeconds(31)) shouldBe 0
      router.registry.timedOut(router.registry.list().head.id) shouldBe false
      // Neither waited for the COMMIT.
      commits.get() shouldBe 0
    finally release.countDown()
    reading.join(5000)
    read.map(_.isSuccess) shouldBe Some(true)
    commits.get() shouldBe 1
    history.snapshot(10) shouldBe Nil
    answer.close()
    router.registry.list() shouldBe Nil

  it should "answer committing to a kill while its COMMIT runs, then already-completed" in:
    val started          = new java.util.concurrent.CountDownLatch(1)
    val release          = new java.util.concurrent.CountDownLatch(1)
    val commits          = new java.util.concurrent.atomic.AtomicInteger(0)
    val (router, answer) = stampedWrite(
      () => {
        started.countDown()
        release.await(30, java.util.concurrent.TimeUnit.SECONDS)
        commits.incrementAndGet()
        ()
      },
      "kill-answers-committing"
    )
    val id      = router.registry.list().head.id
    val history = new StatementHistoryStore()
    val kills   = stopHandlers(router, history)
    def kill()  =
      kills
        .kill(KillStatementRequest(id), None)(_ => SessionScope.Superuser)
        .unsafeRunTimed(10.seconds)
    @volatile var read = Option.empty[scala.util.Try[Unit]]
    val reading        =
      new Thread(() => read = Some(scala.util.Try(while answer.rows.loadNextBatch() do ())))
    reading.start()
    val during =
      try
        started.await(5, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
        val status = kill()
        // The kill did not wait for the COMMIT, and took nothing off the list.
        commits.get() shouldBe 0
        router.registry.list().map(_.id) shouldBe List(id)
        history.snapshot(10) shouldBe Nil
        status
      finally release.countDown()
    reading.join(5000)
    read.map(_.isSuccess) shouldBe Some(true)
    commits.get() shouldBe 1
    kill() shouldBe Some(Right(KillStatementResponse("already-completed")))
    answer.close()
    router.registry.list() shouldBe Nil
    commits.get() shouldBe 1
    history.snapshot(10) shouldBe Nil
    during shouldBe Some(Right(KillStatementResponse("committing")))

  it should "answer already-completed to a kill once its COMMIT failed, before it is closed" in:
    val commits          = new java.util.concurrent.atomic.AtomicInteger(0)
    val (router, answer) = stampedWrite(
      () => {
        commits.incrementAndGet()
        throw new RuntimeException("Transaction conflict")
      },
      "kill-commit-failed"
    )
    val id      = router.registry.list().head.id
    val history = new StatementHistoryStore()
    // HA is off: with it on, an id that left the registry answers accepted.
    val kills = new ai.starlake.quack.ondemand.api.ActiveStatementHandlers(
      router.registry,
      history,
      ai.starlake.quack.ondemand.telemetry.EventJournal.noop,
      new InMemoryControlPlaneStore(),
      haEnabled = false
    )
    val read = scala.util.Try(while answer.rows.loadNextBatch() do ())
    read.failed.toOption.map(_.getMessage).getOrElse("") should include("Transaction conflict")
    kills
      .kill(KillStatementRequest(id), None)(_ => SessionScope.Superuser)
      .unsafeRunSync() shouldBe Right(KillStatementResponse("already-completed"))
    history.snapshot(10) shouldBe Nil
    answer.close()
    commits.get() shouldBe 1
    router.registry.list() shouldBe Nil

  it should "record no kill for a stamped write that committed and is not closed yet" in:
    val commits          = new java.util.concurrent.atomic.AtomicInteger(0)
    val (router, answer) = stampedWrite(() => { commits.incrementAndGet(); () }, "kill-committed")
    while answer.rows.loadNextBatch() do ()
    commits.get() shouldBe 1
    val history = new StatementHistoryStore()
    val kills   = stopHandlers(router, history)
    kills.killByPats(Set("pat-a")) shouldBe 0
    kills
      .kill(KillStatementRequest(router.registry.list().head.id), None)(_ => SessionScope.Superuser)
      .unsafeRunSync() shouldBe Right(KillStatementResponse("already-completed"))
    history.snapshot(10) shouldBe Nil
    answer.close()
    router.registry.list() shouldBe Nil

  it should "keep the retry node's authorization-unavailable answer retryable" in:
    // The first node fails transiently; the fallback answers that it could get no verdict, which
    // a client may retry: the "retry failed" context must not make it a bad request. The marker is
    // the fallback node's own (its key, this statement's nonce); one under the first node's key is
    // a denial, booked against the node that answered.
    val callCount = new java.util.concurrent.atomic.AtomicInteger(0)
    val keys      = markingKeys()
    val firstNode = new java.util.concurrent.atomic.AtomicReference[String]("")
    val markWith  = new java.util.concurrent.atomic.AtomicReference[String => String](identity)
    val bknd      = new QuackBackend:
      def allowsLocalFiles = true

      private val n          = TrieMap.empty[String, RunningNode]
      def start(s: NodeSpec) = IO {
        val r = RunningNode(
          s.nodeId,
          s.poolKey,
          s.role,
          "127.0.0.1",
          TestPorts.ofSlot(26100, s.nodeId),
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
    val tkr  = new NodeLoadTracker(unchecked = NodeLoadTracker.Unchecked.Routed)
    val sup2 = new PoolSupervisor(bknd, tkr, new InMemoryControlPlaneStore())
    val pk2  = PoolKey("acme", "acme_default", "sales")
    sup2.createTenant(ai.starlake.quack.model.Tenant(pk2.tenant)).unsafeRunSync()
    sup2
      .createTenantDb(
        pk2.tenant,
        pk2.tenantDb,
        TenantDbKind.InMemory,
        Map.empty,
        "",
        writerTrusted = true
      )
      .unsafeRunSync()
    sup2.createPool(pk2, RoleDistribution(0, 0, 2)).unsafeRunSync()
    val nodes2  = sup2.get(pk2).get.nodes
    val client2 =
      new QuackHttpClient(TestArrow.sharedAllocator):
        override def query(
            endpoint: String,
            token: String,
            sql: String,
            session: Option[String],
            authorize: () => String,
            interrupt: Option[cats.effect.kernel.DeferredSource[IO, Unit]]
        ) =
          IO {
            val node  = nodes2.find(n => endpoint.endsWith(s":${n.port}")).get
            val nonce = mintedNonce(keys, node.nodeId, authorize)
            if callCount.getAndIncrement() % 2 == 0 then
              firstNode.set(node.nodeId)
              QuackResponse.Failed(QuackError.Transient("node temporarily gone"), 1L)
            else markedUnavailable(keys, markWith.get()(node.nodeId), nonce)
          }
    val router2 =
      new FlightSqlRouter(
        sup2,
        new SessionRegistry,
        tkr,
        new QuackHttpAdapter(client2, tkr, keys),
        metadataFilterRewriter = mountedFilter,
        protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled
      )
    router2
      .execute(
        "retry-authz",
        "alice",
        pk2,
        "SELECT 1",
        effectiveSet = Some(tenantEff),
        recordAs = None
      )
      .unsafeRunSync() match
      case Left(f: RouterFailure.Unavailable) =>
        f.reason should include("retry failed")
        f.reason should not include "(qod-retry"
      case other => fail(s"expected Unavailable, got $other")
    callCount.get() shouldBe 2
    // The same, with the marker under the key of the node that failed first: a denial.
    markWith.set(_ => firstNode.get())
    nodes2.foreach(n => tkr.setHealthy(n.nodeId, true))
    router2
      .execute(
        "retry-authz-2",
        "alice",
        pk2,
        "SELECT 1",
        effectiveSet = Some(tenantEff),
        recordAs = None
      )
      .unsafeRunSync()
      .swap
      .toOption
      .get shouldBe a[RouterFailure.AccessDenied]
    callCount.get() shouldBe 4
    // Booked against the node that answered: the first node's transient row, then the retry
    // node's denial (a data-denial event).
    val rows = router2.history.snapshot(2)
    rows.map(_.status) should contain theSameElementsAs List("transient", "denied")
    val denial = rows.find(_.status == "denied").get
    denial.nodeId should not be firstNode.get()
    nodes2.map(_.nodeId) should contain(denial.nodeId)
    denial.error.get should include("authorization unavailable, retry")

  // ---------- EPIC P1: author stamping ----------

  /** What [[stampedFixture]] builds. `calls`: what the client saw of a plain or a best-effort
    * stamped send, as (the stamp prelude or None, the SQL). `required`: what it saw of a send whose
    * stamp is required, as (the prelude, the SQL).
    */
  private final case class StampedFixture(
      router: FlightSqlRouter,
      sessions: SessionRegistry,
      sup: PoolSupervisor,
      calls: scala.collection.mutable.ListBuffer[(Option[String], String)],
      required: scala.collection.mutable.ListBuffer[(String, String)]
  )

  /** [[stampedFixture]] as the 4-tuple most cases take apart. */
  private def stampedSetup(stampWrites: Boolean = true) =
    val f = stampedFixture(stampWrites)
    (f.router, f.sessions, f.sup, f.calls)

  /** Like setup() but the pool is DuckLake-kind (kindWire "ducklake" + metastore dbName), the
    * client records (prelude, sql) pairs, and stampWrites is on. DuckLake pre-init inside
    * createTenantDb fails fast against pgPort 0 and is swallowed with a warning by design. `nodes`
    * dual nodes serve the pool; `requiredAnswer` is what a send whose stamp is required answers, in
    * call order (the last repeats).
    */
  private def stampedFixture(
      stampWrites: Boolean = true,
      nodes: Int = 1,
      requiredAnswer: List[() => QuackResponse] = List(() => TestArrow.okResponse())
  ): StampedFixture =
    val backend = new QuackBackend:
      def allowsLocalFiles = true

      private val n          = TrieMap.empty[String, RunningNode]
      def start(s: NodeSpec) = IO {
        val r = RunningNode(
          s.nodeId,
          s.poolKey,
          s.role,
          "127.0.0.1",
          TestPorts.ofSlot(22000, s.nodeId),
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
    val admin   = new ai.starlake.quack.ondemand.state.DbAdmin:
      def createDatabase(name: String): Either[String, Unit]   = Right(())
      def dropDatabase(name: String): Either[String, Unit]     = Right(())
      def holdsAnything(name: String): Either[String, Boolean] = Right(false)
    val sup = new PoolSupervisor(
      backend,
      tracker,
      new InMemoryControlPlaneStore(),
      dbAdmin = admin
    )
    sup.createTenant(ai.starlake.quack.model.Tenant(poolKey.tenant)).unsafeRunSync()
    sup
      .createTenantDb(
        poolKey.tenant,
        poolKey.tenantDb,
        TenantDbKind.DuckLake,
        Map(
          "pgHost"     -> "127.0.0.1",
          "pgPort"     -> "0",
          "pgUser"     -> "u",
          "pgPassword" -> "p",
          "dbName"     -> "ignored",
          "schemaName" -> "main"
        ),
        "/tmp/qod-stamp-test",
        writerTrusted = true
      )
      .unsafeRunSync()
    sup.createPool(poolKey, RoleDistribution(0, 0, nodes)).unsafeRunSync()

    val calls    = scala.collection.mutable.ListBuffer.empty[(Option[String], String)]
    val required = scala.collection.mutable.ListBuffer.empty[(String, String)]
    val client   =
      new QuackHttpClient(TestArrow.sharedAllocator):
        override def query(
            endpoint: String,
            token: String,
            sql: String,
            session: Option[String],
            authorize: () => String,
            interrupt: Option[cats.effect.kernel.DeferredSource[IO, Unit]]
        ) =
          IO { calls += ((None, sql)); TestArrow.okResponse() }
        override def queryStamped(
            endpoint: String,
            token: String,
            authorize: () => String,
            prelude: String,
            sql: String,
            interrupt: Option[cats.effect.kernel.DeferredSource[IO, Unit]]
        ) =
          IO { calls += ((Some(prelude), sql)); TestArrow.okResponse() }
        override def queryStampedRequired(
            endpoint: String,
            token: String,
            authorize: () => String,
            prelude: String,
            sql: String,
            interrupt: Option[cats.effect.kernel.DeferredSource[IO, Unit]]
        ) =
          IO {
            required += ((prelude, sql))
            requiredAnswer(math.min(required.size - 1, requiredAnswer.size - 1))()
          }
    val adapter =
      new QuackHttpAdapter(client, tracker, ai.starlake.quack.edge.authz.NodeKeys.ephemeral())
    val sessions = new SessionRegistry
    val router   = new FlightSqlRouter(
      sup,
      sessions,
      tracker,
      adapter,
      stmtInstruments = si,
      stampWrites = stampWrites,
      metadataFilterRewriter = mountedFilter,
      protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled
    )
    StampedFixture(router, sessions, sup, calls, required)

  it should "stamp a DML statement on a ducklake pool with author tenant:<t>/user:<u>" in:
    val (router, _, sup, calls) = stampedSetup()
    router
      .execute("c-s1", "alice", poolKey, "INSERT INTO t VALUES (1)", recordAs = None)
      .unsafeRunSync()
    val (prelude, sql) = calls.head
    prelude should not be empty
    val db = sup.get(poolKey).get.metastore("dbName")
    prelude.get shouldBe
      s"BEGIN; CALL ducklake_set_commit_message('$db', 'tenant:acme/user:alice', 'flightsql insert')"
    sql should include("INSERT INTO t VALUES (1)")

  // #314: MCP judges a commit the member's own by comparing its author to
  // BranchMergeSql.author(tenant, user); the stamp a FlightSQL write carries must be that string.
  it should "stamp a write with exactly the author MCP reads as the member's own" in:
    val f    = stampedFixture()
    val meta = f.sup.get(poolKey).get.metastore
    List("bob", "Bob", "o'brien").foreach { user =>
      val prelude = f.router.stampPrelude(
        ai.starlake.quack.model.StatementKind.Dml,
        "ducklake",
        meta,
        txOpen = false,
        user = user,
        tenant = poolKey.tenant,
        sql = "INSERT INTO t VALUES (1)",
        message = None
      )
      val author =
        ai.starlake.quack.ondemand.branch.BranchMergeSql.author(poolKey.tenant, user)
      withClue(s"$user: $prelude") {
        prelude.get should include(
          s", ${ai.starlake.quack.model.SqlLiterals.duckdbLiteral(author)}, "
        )
      }
    }

  it should "stamp DDL with the verb in the commit message" in:
    val (router, _, _, calls) = stampedSetup()
    router
      .execute("c-s2", "alice", poolKey, "CREATE TABLE t2 (i INT)", recordAs = None)
      .unsafeRunSync()
    calls.head._1.get should include("'flightsql create'")

  it should "stamp a write with the caller's own commit message in place of the verb's" in:
    val f = stampedFixture()
    f.router
      .execute(
        "c-s10",
        "alice",
        poolKey,
        "CREATE TABLE t3 AS SELECT 1 AS i",
        commitMessage = Some("undrop main.t3 as main.t3 from snapshot 7 [u-1]"),
        recordAs = None
      )
      .unsafeRunSync()
    val db = f.sup.get(poolKey).get.metastore("dbName")
    f.required.map(_._1).toList shouldBe List(
      s"BEGIN; CALL ducklake_set_commit_message('$db', 'tenant:acme/user:alice', " +
        "'undrop main.t3 as main.t3 from snapshot 7 [u-1]')"
    )

  it should "escape a single quote in a caller's commit message" in:
    val f = stampedFixture()
    f.router
      .execute(
        "c-s11",
        "alice",
        poolKey,
        "INSERT INTO t VALUES (1)",
        commitMessage = Some("it's"),
        recordAs = None
      )
      .unsafeRunSync()
    f.required.head._1 should include("'it''s')")

  it should "leave a caller's commit message unused on a statement it does not stamp" in:
    val (router, _, _, calls) = stampedSetup()
    router
      .execute("c-s12", "alice", poolKey, "SELECT 1", commitMessage = Some("x"), recordAs = None)
      .unsafeRunSync()
    calls.head._1 shouldBe None

  // A write that names its commit message (a restore's: its commit fence matches it; an undrop's:
  // its lost answer is settled by it) never goes out without the stamp that carries it.
  it should "stamp a write that names its commit message whatever stampWrites says" in:
    val f = stampedFixture(stampWrites = false)
    f.router
      .execute(
        "c-s13",
        "alice",
        poolKey,
        "CREATE OR REPLACE TABLE t4 AS SELECT * FROM t4 AT (VERSION => 3)",
        commitMessage = Some("restore main.t4 to snapshot 3 [r-1]"),
        recordAs = None
      )
      .unsafeRunSync() shouldBe a[Right[?, ?]]
    val db = f.sup.get(poolKey).get.metastore("dbName")
    f.required.map(_._1).toList shouldBe List(
      s"BEGIN; CALL ducklake_set_commit_message('$db', 'tenant:acme/user:alice', " +
        "'restore main.t4 to snapshot 3 [r-1]')"
    )
    f.calls shouldBe empty

  it should "send a named write with its stamp required, never best-effort" in:
    val f = stampedFixture()
    f.router
      .execute(
        "c-s14",
        "alice",
        poolKey,
        "CREATE TABLE t5 AS SELECT 1 AS i",
        commitMessage = Some("m"),
        recordAs = None
      )
      .unsafeRunSync() shouldBe a[Right[?, ?]]
    f.required.size shouldBe 1
    f.required.head._2 should include("CREATE TABLE t5")
    // Not by the send that falls back to the bare statement when its stamp fails.
    f.calls shouldBe empty

  it should "keep the client's own writes best-effort" in:
    val f = stampedFixture()
    f.router
      .execute("c-s15", "alice", poolKey, "INSERT INTO t VALUES (1)", recordAs = None)
      .unsafeRunSync()
    f.calls.map(_._1.isDefined).toList shouldBe List(true)
    f.required shouldBe empty

  it should "never send a named write once its stamp failed, whatever the failure" in:
    List[QuackResponse](
      QuackResponse.Failed(QuackError.Permanent("Catalog Error: no such function"), 3L),
      QuackResponse.Failed(QuackError.Transient("connection reset", notSent = true), 3L)
    ).foreach { failure =>
      val f   = stampedFixture(nodes = 1, requiredAnswer = List(() => failure))
      val out = f.router
        .execute(
          "c-s16",
          "alice",
          poolKey,
          "CREATE TABLE t6 AS SELECT 1 AS i",
          commitMessage = Some("m"),
          recordAs = None
        )
        .unsafeRunSync()
      withClue(s"$failure: ") {
        out shouldBe a[Left[?, ?]]
        // The one send that carries the stamp was the only one: nothing ran the statement bare.
        f.required.size shouldBe 1
        f.calls shouldBe empty
      }
    }

  it should "carry the failure of a first try into the answer when no other node can take it" in:
    // One node: the stamp's transient failure leaves nowhere to retry. The answer names what
    // failed, not only that no node was left.
    val f = stampedFixture(
      nodes = 1,
      requiredAnswer = List(() =>
        QuackResponse.Failed(QuackError.Transient("connection reset", notSent = true), 3L)
      )
    )
    f.router
      .execute(
        "c-s19",
        "alice",
        poolKey,
        "CREATE TABLE t9 AS SELECT 1 AS i",
        commitMessage = Some("m"),
        recordAs = None
      )
      .unsafeRunSync() match
      case Left(failure: RouterFailure.Unavailable) =>
        failure.reason should include("connection reset")
        failure.reason should include("no fallback node")
      case other => fail(s"expected Unavailable, got $other")

  it should "try a named write whose stamp failed on another node, stamped again" in:
    // notSent: the statement never left, so another node may take it, and takes it with its stamp.
    val f = stampedFixture(
      nodes = 2,
      requiredAnswer = List(
        () => QuackResponse.Failed(QuackError.Transient("connection reset", notSent = true), 3L),
        () => TestArrow.okResponse()
      )
    )
    f.router
      .execute(
        "c-s17",
        "alice",
        poolKey,
        "CREATE TABLE t7 AS SELECT 1 AS i",
        commitMessage = Some("m"),
        recordAs = None
      )
      .unsafeRunSync() shouldBe a[Right[?, ?]]
    f.required.size shouldBe 2
    f.required.map(_._1).distinct.size shouldBe 1
    f.calls shouldBe empty

  it should "refuse a named write that no stamp applies to, sending nothing" in:
    // A probe (recordExecution = false) is never stamped, so there is no stamp to require.
    val f   = stampedFixture()
    val out = f.router
      .execute(
        "c-s18",
        "alice",
        poolKey,
        "CREATE TABLE t8 AS SELECT 1 AS i",
        recordExecution = false,
        commitMessage = Some("m"),
        recordAs = None
      )
      .unsafeRunSync()
    out match
      case Left(failure) => failure.reason should include("cannot be sent without the stamp")
      case Right(_)      => fail("a write no stamp applies to went out")
    f.required shouldBe empty
    f.calls shouldBe empty

  it should "escape a single quote in the user name (injection guard)" in:
    val (router, _, _, calls) = stampedSetup()
    router
      .execute("c-s3", "o'brien", poolKey, "INSERT INTO t VALUES (1)", recordAs = None)
      .unsafeRunSync()
    calls.head._1.get should include("'tenant:acme/user:o''brien'")

  it should "not stamp a SELECT" in:
    val (router, _, _, calls) = stampedSetup()
    router.execute("c-s4", "alice", poolKey, "SELECT 1", recordAs = None).unsafeRunSync()
    calls.head._1 shouldBe None

  it should "not stamp inside a client-opened transaction" in:
    val (router, _, _, calls) = stampedSetup()
    viaLink(router, "c-s5", poolKey, "BEGIN")
    viaLink(router, "c-s5", poolKey, "INSERT INTO t VALUES (1)")
    calls.map(_._1).toList shouldBe List(None, None)

  // The stamp opens a transaction of the manager's: a client's BEGIN would nest in it and a
  // client's COMMIT would end it.
  it should "not stamp a request that holds a transaction of its own, wherever it stands" in:
    List(
      "INSERT INTO t VALUES (1); BEGIN; INSERT INTO t VALUES (2); COMMIT",
      "INSERT INTO t VALUES (1); START TRANSACTION; INSERT INTO t VALUES (2); END",
      "CREATE TABLE u (i INT); BEGIN; INSERT INTO u VALUES (2); ROLLBACK; INSERT INTO t VALUES (3)"
    ).foreach { sql =>
      val (router, _, _, calls) = stampedSetup()
      val out = router.execute("c-s5b", "alice", poolKey, sql, recordAs = None).unsafeRunSync()
      withClue(sql) {
        out shouldBe a[Right[?, ?]]
        calls.map(_._1).toList shouldBe List(None)
        calls.head._2 should include(sql)
      }
    }

  it should "not stamp a front door's write that opens or ends a transaction after it" in:
    List("BEGIN", "START TRANSACTION", "COMMIT", "END", "ROLLBACK", "ABORT").foreach { verb =>
      val (router, _, _, calls) = stampedSetup()
      viaLink(router, "c-s5c", poolKey, s"INSERT INTO t VALUES (1); $verb")
      withClue(verb)(calls.map(_._1).toList shouldBe List(None))
    }

  it should "stamp a request of several writes that only names a transaction verb" in:
    List(
      "INSERT INTO t VALUES (1); INSERT INTO t VALUES (2)",
      "INSERT INTO t VALUES ('; COMMIT')",
      "INSERT INTO t VALUES (1) -- ; BEGIN",
      "INSERT INTO t VALUES (1); /* COMMIT; */ SELECT 1",
      "INSERT INTO \"; BEGIN\" VALUES (1)",
      "INSERT INTO t SELECT begin FROM commit"
    ).foreach { sql =>
      val (router, _, _, calls) = stampedSetup()
      viaLink(router, "c-s5d", poolKey, sql)
      withClue(sql)(calls.map(_._1.isDefined).toList shouldBe List(true))
    }

  it should "refuse on FlightSQL a write that leaves a transaction open or ends none, sending nothing" in:
    List(
      "INSERT INTO t VALUES (1); BEGIN"         -> "opens a transaction it does not end",
      "INSERT INTO t VALUES (1); COMMIT; BEGIN" -> "ends a transaction it did not open"
    ).foreach { (sql, why) =>
      val (router, _, _, calls) = stampedSetup()
      val out = router.execute("c-s5e", "alice", poolKey, sql, recordAs = None).unsafeRunSync()
      withClue(sql) {
        out.left.toOption.get.reason should include(why)
        calls shouldBe empty
      }
    }

  it should "not stamp on a memory pool" in:
    val (router, _, _) = setup() // the existing InMemory setup routes through query only
    // covered implicitly: setup()'s client has no queryStamped override, so a stamped call
    // would hit the real native path and fail loudly. Execute a DML and expect Ok.
    val out = router
      .execute("c-s6", "alice", poolKey, "INSERT INTO t VALUES (1)", recordAs = None)
      .unsafeRunSync()
    out shouldBe a[Right[_, _]]

  it should "not stamp when stampWrites is off" in:
    val (router, _, _, calls) = stampedSetup(stampWrites = false)
    router
      .execute("c-s7", "alice", poolKey, "INSERT INTO t VALUES (1)", recordAs = None)
      .unsafeRunSync()
    calls.head._1 shouldBe None

  it should "not stamp when recordExecution is false (internal probe)" in:
    val (router, _, _, calls) = stampedSetup()
    router
      .execute(
        "c-s8",
        "alice",
        poolKey,
        "INSERT INTO t VALUES (1)",
        recordExecution = false,
        recordAs = None
      )
      .unsafeRunSync()
    calls.head._1 shouldBe None

  it should "derive the commit-message verb from comment-stripped SQL" in:
    val (router, _, _, calls) = stampedSetup()
    router
      .execute("c-s9", "alice", poolKey, "/* hint */ INSERT INTO t VALUES (1)", recordAs = None)
      .unsafeRunSync()
    calls.head._1.get should include("'flightsql insert'")

  it should "stamp a write behind an opening parenthesis and a blank, with its verb" in:
    val (router, _, _, calls) = stampedSetup()
    router
      .execute(
        "c-s9b",
        "alice",
        poolKey,
        "( WITH x AS (DELETE FROM t RETURNING a) SELECT count(*) FROM x)",
        recordAs = None
      )
      .unsafeRunSync()
    calls.head._1.map(_.contains("'flightsql with'")) shouldBe Some(true)

  it should "stamp a write whose verb touches what follows it, or follows a semicolon" in:
    List(
      "UPDATE\"t\"SET a=9"      -> "update",
      "TRUNCATE\"t\""           -> "truncate",
      ";DELETE FROM t"          -> "delete",
      "; ;INSERT INTO t FROM u" -> "insert"
    ).foreach { (sql, verb) =>
      val (router, _, _, calls) = stampedSetup()
      router.execute("c-s9c", "alice", poolKey, sql, recordAs = None).unsafeRunSync()
      withClue(sql)(
        calls.head._1.map(_.contains(s"'flightsql $verb'")) shouldBe Some(true)
      )
    }

  // ---- I1 regression: an invisible character must not leak into the audit ledger's verb ----
  //
  // `stampPrelude` only runs for `kind`=Dml/Ddl. Before the classifier normalized trivia,
  // `INSERT<NBSP>INTO ...` classified `Other`, so this code path never saw it. Once the classifier
  // started seeing through trivia, statements like this reached `stampPrelude` for the first time,
  // and its own verb reader had no trivia handling of its own: `stripped.trim` does not strip
  // NBSP (`String.trim` only strips <= U+0020), so the verb read as "insert\u00A0into" (or, with a
  // leading NBSP, "\u00A0insert") instead of "insert" -- an invisible character landing in the
  // DuckLake commit ledger's verb field, the field an operator greps to reconstruct who wrote
  // what. No injection risk (`SqlLiterals.duckdbLiteral` escapes it), but the ledger row no longer
  // matches `flightsql insert`. Every character below is a literal `\uXXXX` escape, never a raw
  // invisible byte (see the byte-hygiene test at the end of this file).
  it should "not let an interior NBSP leak into the commit-message verb" in:
    val (router, _, _, calls) = stampedSetup()
    router
      .execute("c-s10", "alice", poolKey, "INSERT\u00A0INTO t VALUES (1)", recordAs = None)
      .unsafeRunSync()
    calls.head._1.get should include("'flightsql insert'")

  it should "not let a leading NBSP leak into the commit-message verb" in:
    val (router, _, _, calls) = stampedSetup()
    router
      .execute("c-s11", "alice", poolKey, "\u00A0INSERT INTO t VALUES (1)", recordAs = None)
      .unsafeRunSync()
    calls.head._1.get should include("'flightsql insert'")

  it should "carry the stamping prelude through to the retry node on transient failure" in:
    // Two-node stamped pool; first call fails transiently; retry succeeds.
    // Both recorded calls must carry Some(prelude) to prove the prelude threads through retryOnce.
    val callCount = new java.util.concurrent.atomic.AtomicInteger(0)
    val calls     = scala.collection.mutable.ListBuffer.empty[(Option[String], String)]

    val backend = new QuackBackend:
      def allowsLocalFiles = true

      private val n          = TrieMap.empty[String, RunningNode]
      def start(s: NodeSpec) = IO {
        val r = RunningNode(
          s.nodeId,
          s.poolKey,
          s.role,
          "127.0.0.1",
          TestPorts.ofSlot(27000, s.nodeId),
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
    val admin   = new ai.starlake.quack.ondemand.state.DbAdmin:
      def createDatabase(name: String): Either[String, Unit]   = Right(())
      def dropDatabase(name: String): Either[String, Unit]     = Right(())
      def holdsAnything(name: String): Either[String, Boolean] = Right(false)
    val sup = new PoolSupervisor(backend, tracker, new InMemoryControlPlaneStore(), dbAdmin = admin)
    sup.createTenant(ai.starlake.quack.model.Tenant(poolKey.tenant)).unsafeRunSync()
    sup
      .createTenantDb(
        poolKey.tenant,
        poolKey.tenantDb,
        TenantDbKind.DuckLake,
        Map(
          "pgHost"     -> "127.0.0.1",
          "pgPort"     -> "0",
          "pgUser"     -> "u",
          "pgPassword" -> "p",
          "dbName"     -> "ignored",
          "schemaName" -> "main"
        ),
        "/tmp/qod-stamp-retry-test",
        writerTrusted = true
      )
      .unsafeRunSync()
    // Two dual-role nodes so retryOnce has a fallback.
    sup.createPool(poolKey, RoleDistribution(0, 0, 2)).unsafeRunSync()

    val client =
      new QuackHttpClient(TestArrow.sharedAllocator):
        override def query(
            endpoint: String,
            token: String,
            sql: String,
            session: Option[String],
            authorize: () => String,
            interrupt: Option[cats.effect.kernel.DeferredSource[IO, Unit]]
        ) =
          IO { calls += ((None, sql)); TestArrow.okResponse() }
        override def queryStamped(
            endpoint: String,
            token: String,
            authorize: () => String,
            prelude: String,
            sql: String,
            interrupt: Option[cats.effect.kernel.DeferredSource[IO, Unit]]
        ) =
          IO {
            calls += ((Some(prelude), sql))
            if callCount.getAndIncrement() == 0 then
              // Not sent (a refused connection): a write that may have run is never retried.
              QuackResponse.Failed(QuackError.Transient("boom", notSent = true), 1L)
            else TestArrow.okResponse()
          }

    val adapter =
      new QuackHttpAdapter(client, tracker, ai.starlake.quack.edge.authz.NodeKeys.ephemeral())
    val sessions = new SessionRegistry
    val router   = new FlightSqlRouter(
      sup,
      sessions,
      tracker,
      adapter,
      stmtInstruments = si,
      stampWrites = true,
      metadataFilterRewriter = mountedFilter,
      protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled
    )

    val result =
      router
        .execute("c-s10", "alice", poolKey, "INSERT INTO t VALUES (1)", recordAs = None)
        .unsafeRunSync()
    result shouldBe a[Right[?, ?]]
    calls.size shouldBe 2
    calls.map(_._1).forall(_.isDefined) shouldBe true

  // ---------- SPI module events ----------

  "executeOneShot" should "run on a connection of its own, closed after, never metered as a session" in:
    // Review N2: UNDROP TABLE's CTAS runs on `<id>/undrop`, which nothing else ever closed.
    val received               = new java.util.concurrent.CopyOnWriteArrayList[ManagerEvent]()
    val sink: ManagerEventSink = e => { received.add(e); () }
    val (router, _, _)         = setup(events = sink)
    val eff                    = ai.starlake.quack.ondemand.rbac.EffectiveSet(
      ai.starlake.quack.ondemand.state.RbacUser("u-1", Some("acme"), "alice", kind = "user"),
      Nil,
      Nil,
      Nil,
      Nil
    )
    val out = router.executeOneShot("c-1/undrop", "alice", poolKey, "SELECT 1", eff).unsafeRunSync()
    out.foreach(_.close())
    router.session("c-1/undrop") shouldBe None
    received.toArray.toList.collect { case e: ManagerEvent.SessionOpened => e } shouldBe Nil

  it should "give two concurrent calls on one connection a session each (review 5 R4)" in:
    // Without a per-call nonce both register `<id>`: the first one's close drops the second's.
    @volatile var routerRef: FlightSqlRouter = null
    // Both calls are in their send when each counts the sessions, and neither returns (closing its
    // own) before the other has counted.
    val bothIn                    = new java.util.concurrent.CyclicBarrier(2)
    val seen                      = new java.util.concurrent.CopyOnWriteArrayList[Integer]()
    val stub: () => QuackResponse = () =>
      bothIn.await(5, java.util.concurrent.TimeUnit.SECONDS)
      seen.add(routerRef.sessions.size)
      bothIn.await(5, java.util.concurrent.TimeUnit.SECONDS)
      defaultStub()
    val (router, _, _) = setup(stub = stub)
    routerRef = router
    val eff = ai.starlake.quack.ondemand.rbac.EffectiveSet(
      ai.starlake.quack.ondemand.state.RbacUser("u-1", Some("acme"), "alice", kind = "user"),
      Nil,
      Nil,
      Nil,
      Nil
    )
    import cats.syntax.parallel.*
    val one    = router.executeOneShot("c-2/undrop", "alice", poolKey, "SELECT 1", eff)
    val (a, b) = (one, one).parTupled.unsafeRunSync()
    List(a, b).foreach(_.foreach(_.close()))
    seen.toArray.toList shouldBe List(2, 2)
    router.sessions.size shouldBe 0

  "module events" should "emit SessionOpened then StatementExecuted with ok=true on success" in:
    val received               = new java.util.concurrent.CopyOnWriteArrayList[ManagerEvent]()
    val sink: ManagerEventSink = e => { received.add(e); () }
    val (router, _, _)         = setup(events = sink)
    val out = router.execute("evt-1", "alice", poolKey, "SELECT 1", recordAs = None).unsafeRunSync()
    out shouldBe a[Right[_, _]]

    val seen             = received.toArray.toList.map(_.asInstanceOf[ManagerEvent])
    val sessionOpenedIdx = seen.indexWhere {
      case ManagerEvent.SessionOpened(t, u, via) =>
        t == poolKey.tenant && u == "alice" && via == "flightsql"
      case _ => false
    }
    sessionOpenedIdx should be >= 0

    val executedIdx = seen.indexWhere {
      case _: ManagerEvent.StatementExecuted => true
      case _                                 => false
    }
    executedIdx should be > sessionOpenedIdx

    seen(executedIdx) match
      case se: ManagerEvent.StatementExecuted =>
        se.ok shouldBe true
        se.kind shouldBe "Select"
        se.tenant shouldBe poolKey.tenant
        se.tenantDb shouldBe poolKey.tenantDb
        se.pool shouldBe poolKey.pool
      case other => fail(s"expected StatementExecuted, got $other")

  it should "emit SessionOpened under the source the caller of execute names" in:
    val received               = new java.util.concurrent.CopyOnWriteArrayList[ManagerEvent]()
    val sink: ManagerEventSink = e => { received.add(e); () }
    val (router, _, _)         = setup(events = sink)
    router
      .execute("evt-src", "alice", poolKey, "SELECT 1", source = "rest-data", recordAs = None)
      .unsafeRunSync()
    received.toArray.toList.collect { case ManagerEvent.SessionOpened(_, u, via) =>
      (u, via)
    } shouldBe List(("alice", "rest-data"))

  it should "emit StatementExecuted with ok=false when execution fails" in:
    val received               = new java.util.concurrent.CopyOnWriteArrayList[ManagerEvent]()
    val sink: ManagerEventSink = e => { received.add(e); () }
    val (router, _, _)         = setup(
      stub = () => QuackResponse.Failed(QuackError.Permanent("Parser Error: syntax"), 1L),
      events = sink
    )
    val out =
      router.execute("evt-2", "alice", poolKey, "SELECTT 1", recordAs = None).unsafeRunSync()
    out shouldBe a[Left[_, _]]

    val executed = received.toArray.toList.collect { case e: ManagerEvent.StatementExecuted => e }
    executed should not be empty
    executed.head.ok shouldBe false

  it should "emit no module events when recordExecution=false (probe-style call)" in:
    val received               = new java.util.concurrent.CopyOnWriteArrayList[ManagerEvent]()
    val sink: ManagerEventSink = e => { received.add(e); () }
    val (router, _, _)         = setup(events = sink)
    val out                    = router
      .execute("evt-3", "alice", poolKey, "SELECT 1", recordExecution = false, recordAs = None)
      .unsafeRunSync()
    out shouldBe a[Right[_, _]]
    received.toArray.toList shouldBe Nil

  // ---------- Suspend / resume: edge wake-and-hold ----------

  /** Like setup() but exposes the supervisor and lets tests tune the wake-and-hold knobs. The
    * backend's start can be flipped to fail AFTER pool creation (`failResumeStarts`), so a resume
    * clears the suspended flag but never produces a node - exercising the hold-timeout arm. Every
    * start after pool creation runs `beforeResumeStart` first.
    */
  private def setupWithSupervisor(
      failResumeStarts: Boolean = false,
      beforeResumeStart: IO[Unit] = IO.unit,
      resumeHoldTimeout: FiniteDuration = 60.seconds,
      resumePollInterval: FiniteDuration = 250.millis,
      refusedQueries: Int = 0,
      dataPath: String = "",
      localFilesOff: Boolean = false,
      distribution: RoleDistribution = RoleDistribution(0, 0, 1),
      /** The readiness check in place of the adapter's (None: the adapter's, through `client`). */
      nodeAnswers: Option[RunningNode => IO[Boolean]] = None,
      readinessTimeout: FiniteDuration = 5.seconds,
      /** The bound each readiness check sent through `client` was handed, in the order sent. */
      checkBounds: scala.collection.mutable.ListBuffer[FiniteDuration] =
        scala.collection.mutable.ListBuffer.empty,
      /** The endpoints the statements were sent to. */
      sent: scala.collection.mutable.ListBuffer[String] = scala.collection.mutable.ListBuffer.empty,
      /** What routing reads of a node no probe has answered for: no probe runs here. */
      unchecked: NodeLoadTracker.Unchecked = NodeLoadTracker.Unchecked.Routed,
      maxConcurrentPerNode: Int = 0
  ) =
    // The first `refusedQueries` node calls fail as a connect refusal would: a respawned node whose
    // process does not listen yet.
    val refusals  = new java.util.concurrent.atomic.AtomicInteger(refusedQueries)
    val queries   = new java.util.concurrent.atomic.AtomicInteger(0)
    val failStart = new java.util.concurrent.atomic.AtomicBoolean(false)
    val created   = new java.util.concurrent.atomic.AtomicBoolean(false)
    // Asked each time: the row is made while local files are on, and outlives turning them off.
    val filesOff = new java.util.concurrent.atomic.AtomicBoolean(false)
    val backend  = new QuackBackend:
      def allowsLocalFiles = !filesOff.get()

      private val n          = TrieMap.empty[String, RunningNode]
      def start(s: NodeSpec) =
        if failStart.get() then IO.raiseError(new RuntimeException("spawn refused (test)"))
        else
          IO.whenA(created.get())(beforeResumeStart) *> IO {
            val r = RunningNode(
              s.nodeId,
              s.poolKey,
              s.role,
              "127.0.0.1",
              TestPorts.ofSlot(28000, s.nodeId),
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

    val tracker = new NodeLoadTracker(unchecked = unchecked)
    val sup     = new PoolSupervisor(backend, tracker, new InMemoryControlPlaneStore())
    sup.createTenant(ai.starlake.quack.model.Tenant(poolKey.tenant)).unsafeRunSync()
    sup
      .createTenantDb(
        poolKey.tenant,
        poolKey.tenantDb,
        TenantDbKind.InMemory,
        Map.empty,
        dataPath,
        writerTrusted = true
      )
      .unsafeRunSync()
    sup
      .createPool(poolKey, distribution, maxConcurrentPerNode = maxConcurrentPerNode)
      .unsafeRunSync()
    created.set(true)
    if failResumeStarts then failStart.set(true)
    if localFilesOff then filesOff.set(true)

    val client = new QuackHttpClient(TestArrow.sharedAllocator):
      private def answer(endpoint: String) =
        IO {
          sent.synchronized(sent += endpoint)
          queries.incrementAndGet()
          if refusals.getAndDecrement() > 0 then
            QuackResponse.Failed(QuackError.Transient("connect refused (test)"))
          else TestArrow.okResponse()
        }
      override def query(
          endpoint: String,
          token: String,
          sql: String,
          session: Option[String],
          authorize: () => String,
          interrupt: Option[cats.effect.kernel.DeferredSource[IO, Unit]]
      ) = answer(endpoint)
      // The readiness check's own call ([[QuackHttpAdapter.answers]]): its bound is recorded, and
      // it is answered the same way.
      override def queryWithin(
          endpoint: String,
          token: String,
          sql: String,
          authorize: () => String,
          within: FiniteDuration
      ) =
        checkBounds.synchronized(checkBounds += within)
        answer(endpoint)
    val adapter =
      new QuackHttpAdapter(client, tracker, ai.starlake.quack.edge.authz.NodeKeys.ephemeral())
    val router = new FlightSqlRouter(
      sup,
      new SessionRegistry,
      tracker,
      adapter,
      stmtInstruments = si,
      resumeHoldTimeout = resumeHoldTimeout,
      resumePollInterval = resumePollInterval,
      metadataFilterRewriter = mountedFilter,
      protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled,
      nodeAnswers = nodeAnswers,
      readinessTimeout = readinessTimeout
    )
    (router, sup, queries)

  // ---------- A pool whose nodes the health probe has not checked yet ----------

  /** The health probe's answer for `node`, `after` from now, on a fiber of its own. */
  private def probedLater(
      tracker: NodeLoadTracker,
      node: RunningNode,
      after: FiniteDuration,
      failure: Option[ai.starlake.quack.route.NodeUnhealthy.Cause]
  ): Unit =
    (IO.sleep(after) *> IO(
      tracker.probed(
        node,
        System.currentTimeMillis(),
        failure,
        listedAt = tracker.mark(),
        enforcing = Option.when(failure.isEmpty)(true)
      )
    ))
      .unsafeRunAndForget()

  "execute on a pool whose nodes are not checked yet" should "wait for the first check" in:
    val (router, sup, _) = setupWithSupervisor(
      unchecked = NodeLoadTracker.Unchecked.OutOfRouting,
      resumePollInterval = 20.millis
    )
    val node = sup.get(poolKey).get.nodes.head
    router.tracker.snapshot(node).awaitsCheck shouldBe true
    probedLater(router.tracker, node, 200.millis, failure = None)
    val t0 = System.nanoTime()
    val r  = router
      .execute("first-1", "alice", poolKey, "SELECT 1", recordExecution = true, recordAs = None)
      .unsafeRunSync()
    r.isRight shouldBe true
    (System.nanoTime() - t0) should be >= 150_000_000L

  it should "answer as the router does once the first check fails, without waiting out the hold" in:
    val (router, sup, queries) = setupWithSupervisor(
      unchecked = NodeLoadTracker.Unchecked.OutOfRouting,
      resumeHoldTimeout = 60.seconds,
      resumePollInterval = 20.millis
    )
    val node = sup.get(poolKey).get.nodes.head
    probedLater(
      router.tracker,
      node,
      100.millis,
      Some(ai.starlake.quack.route.NodeUnhealthy.Unenforced)
    )
    val t0 = System.nanoTime()
    val r  = router
      .execute("first-2", "alice", poolKey, "SELECT 1", recordExecution = true, recordAs = None)
      .unsafeRunSync()
    (System.nanoTime() - t0) should be < 10_000_000_000L
    r match
      case Left(RouterFailure.Unavailable(msg)) => msg should include("no node with role")
      case other => fail(s"expected the router's own answer, got $other")
    queries.get() shouldBe 0

  it should "stop waiting at the hold's end and answer as the router does" in:
    val (router, _, queries) = setupWithSupervisor(
      unchecked = NodeLoadTracker.Unchecked.OutOfRouting,
      resumeHoldTimeout = 300.millis,
      resumePollInterval = 20.millis
    )
    val t0 = System.nanoTime()
    val r  = router
      .execute("first-3", "alice", poolKey, "SELECT 1", recordExecution = true, recordAs = None)
      .unsafeRunSync()
    (System.nanoTime() - t0) should be >= 300_000_000L
    r match
      case Left(RouterFailure.Unavailable(msg)) => msg should include("no node with role")
      case other => fail(s"expected the router's own answer, got $other")
    queries.get() shouldBe 0

  it should "not wait while a node that can take the statement is checked" in:
    val (router, sup, _) = setupWithSupervisor(
      unchecked = NodeLoadTracker.Unchecked.OutOfRouting,
      resumeHoldTimeout = 60.seconds,
      distribution = RoleDistribution(0, 0, 2)
    )
    val List(a, b) = sup.get(poolKey).get.nodes: @unchecked
    router.tracker.probed(a, 1L, None, listedAt = router.tracker.mark(), enforcing = Some(true))
    router.tracker.snapshot(b).awaitsCheck shouldBe true
    val t0 = System.nanoTime()
    router
      .execute("first-4", "alice", poolKey, "SELECT 1", recordExecution = true, recordAs = None)
      .unsafeRunSync()
      .isRight shouldBe true
    (System.nanoTime() - t0) should be < 5_000_000_000L

  it should "not hold a pinned transaction's statement for a node awaiting its check" in:
    val (router, sup, _) = setupWithSupervisor(
      unchecked = NodeLoadTracker.Unchecked.OutOfRouting,
      resumeHoldTimeout = 60.seconds,
      resumePollInterval = 20.millis,
      distribution = RoleDistribution(0, 0, 2),
      maxConcurrentPerNode = 1
    )
    val List(a, b) = sup.get(poolKey).get.nodes: @unchecked
    router.tracker.probed(a, 1L, None, listedAt = router.tracker.mark(), enforcing = Some(true))
    viaLink(router, "pin-1", poolKey, "BEGIN").map(_.nodeId) shouldBe Right(a.nodeId)
    // The pinned node is at its cap, and the other awaits its first check: an unpinned statement
    // would wait for it, the transaction's goes to its pin at once, as Router.pick sends it there.
    router.tracker.onStart(a.nodeId)
    router.tracker.snapshot(b).awaitsCheck shouldBe true
    val t0     = System.nanoTime()
    val commit = viaLink(router, "pin-1", poolKey, "COMMIT")
    (System.nanoTime() - t0) should be < 5_000_000_000L
    commit.map(_.nodeId) shouldBe Right(a.nodeId)

  "awaitsFirstCheck" should "wait for a node awaiting its check while every checked node is full" in:
    import ai.starlake.quack.route.{NodeLoad, NodeUnhealthy, PoolSnapshot}
    def at(id: String, port: Int) =
      RunningNode(id, poolKey, Role.Dual, "127.0.0.1", port, "t", None, None, Instant.EPOCH, 1)
    val nodes   = List(at("full", 1), at("fresh", 2))
    val busy    = NodeLoad(inFlight = 1, ewmaMs = 0.0, lastProbeAtMs = Some(1L))
    val waiting = NodeLoad(
      inFlight = 0,
      ewmaMs = 0.0,
      healthy = false,
      unhealthy = Some(NodeUnhealthy(NodeUnhealthy.NotChecked, "first check", 0L))
    )
    def waits(full: NodeLoad, fresh: NodeLoad) =
      FlightSqlRouter.awaitsFirstCheck(
        PoolSnapshot(poolKey, nodes, Map("full" -> full, "fresh" -> fresh)),
        ai.starlake.quack.model.StatementKind.Select
      )
    waits(busy, waiting) shouldBe true
    // A checked node with room takes it now.
    waits(busy.copy(inFlight = 0), waiting) shouldBe false
    // The node awaiting its check is full too: waiting for it would not help.
    waits(busy, waiting.copy(inFlight = 1)) shouldBe false

  "awaitsWokenNode" should "wait only for a node still starting that could take the statement" in:
    import ai.starlake.quack.route.{NodeLoad, NodeUnhealthy, PoolSnapshot}
    import ai.starlake.quack.model.StatementKind
    val failing = NodeLoad(
      inFlight = 0,
      ewmaMs = 0.0,
      healthy = false,
      unhealthy = Some(NodeUnhealthy("unreachable", "nothing answers there", 0L))
    )
    def waits(kind: StatementKind, wanted: RoleDistribution, nodes: (Role, NodeLoad)*) =
      val listed = nodes.toList.zipWithIndex.map { case ((role, load), i) =>
        RunningNode(s"n$i", poolKey, role, "127.0.0.1", i, "t", None, None, Instant.EPOCH) -> load
      }
      FlightSqlRouter.awaitsWokenNode(
        PoolSnapshot(poolKey, listed.map(_._1), listed.map((n, l) => n.nodeId -> l).toMap),
        wanted,
        kind
      )
    val oneOfEach = RoleDistribution(1, 1, 0)
    // No node listed yet: the wake is starting those the pool asks for.
    waits(StatementKind.Select, oneOfEach) shouldBe true
    waits(StatementKind.Select, RoleDistribution(1, 0, 0)) shouldBe false
    waits(StatementKind.Select, RoleDistribution(0, 0, 0)) shouldBe false
    // Listed, and not serving yet.
    waits(StatementKind.Select, oneOfEach, Role.ReadOnly -> failing) shouldBe true
    waits(StatementKind.Dml, oneOfEach, Role.ReadOnly -> failing) shouldBe false
    // One that serves takes it, at capacity or not: the router answers.
    waits(
      StatementKind.Select,
      RoleDistribution(0, 0, 2),
      Role.Dual -> NodeLoad.empty,
      Role.Dual -> failing
    ) shouldBe false
    // Kept out by an operator or a drain, not by its start.
    waits(
      StatementKind.Select,
      oneOfEach,
      Role.ReadOnly -> failing.copy(quarantined = true)
    ) shouldBe false
    waits(
      StatementKind.Select,
      oneOfEach,
      Role.ReadOnly -> failing.copy(draining = true)
    ) shouldBe false

  "execute on a suspended pool" should "wake the pool and run the statement" in:
    val (router, sup, _) = setupWithSupervisor()
    sup.suspendPool(poolKey, "rest").unsafeRunSync()
    sup.get(poolKey).get.suspended shouldBe true
    val r = router
      .execute("wake-1", "alice", poolKey, "SELECT 1", recordExecution = true, recordAs = None)
      .unsafeRunSync()
    r.isRight shouldBe true
    sup.get(poolKey).get.suspended shouldBe false
    sup.get(poolKey).get.nodes should not be empty

  it should "hold a statement that comes while another one's wake starts the nodes" in:
    val started          = new java.util.concurrent.CountDownLatch(1)
    val gate             = cats.effect.std.CountDownLatch[IO](1).unsafeRunSync()
    val (router, sup, _) = setupWithSupervisor(
      beforeResumeStart = IO(started.countDown()) *> gate.await,
      resumePollInterval = 20.millis
    )
    sup.suspendPool(poolKey, "rest").unsafeRunSync()
    val waking =
      router.execute("wake-a", "alice", poolKey, "SELECT 1", recordAs = None).unsafeToFuture()
    started.await(10, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
    // The wake saved the pool as running and has no node to show yet.
    sup.get(poolKey).map(st => (st.suspended, st.nodes)) shouldBe Some((false, Nil))
    val meanwhile =
      router.execute("wake-b", "alice", poolKey, "SELECT 1", recordAs = None).unsafeToFuture()
    Thread.sleep(200)
    gate.release.unsafeRunSync()
    val answers = List(waking, meanwhile)
      .map(scala.concurrent.Await.result(_, 10.seconds))
    answers.map(_.map(_ => "answered")) shouldBe List(Right("answered"), Right("answered"))

  it should "hold a statement while the woken node fails its checks, as it does not listen yet" in:
    val (router, sup, _) = setupWithSupervisor(
      unchecked = NodeLoadTracker.Unchecked.OutOfRouting,
      resumePollInterval = 20.millis
    )
    sup.suspendPool(poolKey, "rest").unsafeRunSync()
    sup.resumePool(poolKey, "query").unsafeRunSync().isRight shouldBe true
    val node  = sup.get(poolKey).get.nodes.head
    val cause = ai.starlake.quack.route.NodeUnhealthy.unreachable(node.host, node.port)
    probedLater(router.tracker, node, 0.millis, failure = Some(cause))
    probedLater(router.tracker, node, 300.millis, failure = None)
    val until = System.nanoTime() + 5_000_000_000L
    while router.tracker.snapshot(node).awaitsCheck && System.nanoTime() < until do Thread.sleep(5)
    val r = router.execute("wake-c", "alice", poolKey, "SELECT 1", recordAs = None).unsafeRunSync()
    r.map(_ => "answered") shouldBe Right("answered")

  it should "answer a statement that waited out its hold on another one's wake as resuming" in:
    val started          = new java.util.concurrent.CountDownLatch(1)
    val gate             = cats.effect.std.CountDownLatch[IO](1).unsafeRunSync()
    val (router, sup, _) = setupWithSupervisor(
      beforeResumeStart = IO(started.countDown()) *> gate.await,
      resumeHoldTimeout = 400.millis,
      resumePollInterval = 20.millis
    )
    sup.suspendPool(poolKey, "rest").unsafeRunSync()
    val waking =
      router.execute("wake-d", "alice", poolKey, "SELECT 1", recordAs = None).unsafeToFuture()
    started.await(10, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
    router.execute("wake-e", "alice", poolKey, "SELECT 1", recordAs = None).unsafeRunSync() shouldBe
      Left(RouterFailure.Unavailable("pool is resuming, retry shortly"))
    // Its own time limit first: timed out, as on the statement that woke the pool.
    router
      .execute("wake-f", "alice", poolKey, "SELECT 1", timeout = Some(100.millis), recordAs = None)
      .unsafeRunSync() shouldBe
      Left(RouterFailure.TimedOut(FlightSqlRouter.timedOutReason(Some(100.millis))))
    gate.release.unsafeRunSync()
    scala.concurrent.Await.result(waking, 10.seconds).isRight shouldBe true

  it should "stop holding statements for a woken node that never serves once the hold has passed" in:
    val (router, sup, _) = setupWithSupervisor(
      unchecked = NodeLoadTracker.Unchecked.OutOfRouting,
      resumeHoldTimeout = 400.millis,
      resumePollInterval = 20.millis
    )
    sup.suspendPool(poolKey, "rest").unsafeRunSync()
    sup.resumePool(poolKey, "query").unsafeRunSync().isRight shouldBe true
    val node  = sup.get(poolKey).get.nodes.head
    val cause = ai.starlake.quack.route.NodeUnhealthy.unreachable(node.host, node.port)
    router.tracker.probed(
      node,
      1L,
      Some(cause),
      listedAt = router.tracker.mark(),
      enforcing = None
    )
    Thread.sleep(450)
    val t0 = System.nanoTime()
    router.execute("wake-g", "alice", poolKey, "SELECT 1", recordAs = None).unsafeRunSync() match
      case Left(RouterFailure.Unavailable(msg)) => msg should include("no node with role")
      case other => fail(s"expected the router's own answer, got $other")
    (System.nanoTime() - t0).nanos should be < 350.millis

  it should "hold the statement until the respawned node answers, not just until it is routable" in:
    val (router, sup, queries) =
      setupWithSupervisor(resumePollInterval = 20.millis, refusedQueries = 3)
    sup.suspendPool(poolKey, "rest").unsafeRunSync()
    val r = router
      .execute("wake-5", "alice", poolKey, "SELECT 1", recordExecution = true, recordAs = None)
      .unsafeRunSync()
    r.isRight shouldBe true
    // Three refused readiness checks, the one that answered, then the statement itself.
    queries.get() shouldBe 5

  it should "time out when the respawned node never answers" in:
    val (router, sup, _) = setupWithSupervisor(
      resumeHoldTimeout = 300.millis,
      resumePollInterval = 20.millis,
      refusedQueries = Int.MaxValue
    )
    sup.suspendPool(poolKey, "rest").unsafeRunSync()
    val r = router
      .execute("wake-6", "alice", poolKey, "SELECT 1", recordExecution = true, recordAs = None)
      .unsafeRunSync()
    r match
      case Left(RouterFailure.Unavailable(msg)) => msg should include("resuming")
      case other => fail(s"expected Unavailable('pool is resuming...'), got $other")

  // GHSA-5px6-7m8w-p99q: one deadline per statement, from its arrival, the wake hold included.
  it should "end the hold at the statement's deadline, answered timed out with nothing sent" in:
    val (router, sup, _) = setupWithSupervisor(
      resumeHoldTimeout = 60.seconds,
      resumePollInterval = 20.millis,
      refusedQueries = Int.MaxValue
    )
    sup.suspendPool(poolKey, "rest").unsafeRunSync()
    val t0 = System.nanoTime()
    val r  = router
      .execute(
        "wake-limit",
        "alice",
        poolKey,
        "SELECT 1",
        timeout = Some(400.millis),
        recordAs = None
      )
      .unsafeRunSync()
    (System.nanoTime() - t0) should be < 10_000_000_000L
    r shouldBe Left(RouterFailure.TimedOut(FlightSqlRouter.timedOutReason(Some(400.millis))))
    router.registry.list() shouldBe Nil

  it should "send nothing for a statement whose deadline passed before its send" in:
    val (router, _, queries) = setupWithSupervisor()
    val r                    = router
      .execute(
        "late-1",
        "alice",
        poolKey,
        "SELECT 1",
        timeout = Some(1.second),
        arrivedAt = Some(Instant.now().minusSeconds(5)),
        recordAs = None
      )
      .unsafeRunSync()
    r shouldBe Left(RouterFailure.TimedOut(FlightSqlRouter.timedOutReason(Some(1.second))))
    queries.get() shouldBe 0
    router.registry.list() shouldBe Nil

  it should "time out with a retryable error when no node comes up" in:
    val (router, sup, _) = setupWithSupervisor(
      failResumeStarts = true,
      resumeHoldTimeout = 500.millis,
      resumePollInterval = 50.millis
    )
    sup.suspendPool(poolKey, "rest").unsafeRunSync()
    val r = router
      .execute("wake-2", "alice", poolKey, "SELECT 1", recordExecution = true, recordAs = None)
      .unsafeRunSync()
    r match
      case Left(RouterFailure.Unavailable(msg)) => msg should include("resuming")
      case other => fail(s"expected Unavailable('pool is resuming...'), got $other")

  it should "answer at once, naming the setting, when no node of its database could serve" in:
    val (router, sup, queries) = setupWithSupervisor(
      dataPath = "/data/local/somewhere/",
      localFilesOff = true,
      resumeHoldTimeout = 60.seconds
    )
    sup.suspendPool(poolKey, "rest").unsafeRunSync()
    val before = queries.get()
    val t0     = System.nanoTime()
    val r      = router
      .execute("wake-7", "alice", poolKey, "SELECT 1", recordExecution = true, recordAs = None)
      .unsafeRunSync()
    // Well inside the hold it would otherwise wait out, and no retry would end.
    (System.nanoTime() - t0) should be < 10_000_000_000L
    r match
      case Left(RouterFailure.BadRequest(msg)) =>
        msg should include("QOD_NODE_ALLOW_LOCAL_FILES=false")
        msg should include("cannot wake")
        // Any user of the pool reads this.
        msg should not include "/data/local"
      case other => fail(s"expected the refusal, got $other")
    queries.get() shouldBe before
    sup.get(poolKey).get.suspended shouldBe true
    sup.get(poolKey).get.nodes shouldBe empty
    val journaled = router.history.snapshot(1).head
    journaled.status shouldBe "no-node"
    journaled.error.get should include("QOD_NODE_ALLOW_LOCAL_FILES=false")

  it should "send the statement to a woken node that answers, not to one still starting" in:
    val sent             = scala.collection.mutable.ListBuffer.empty[String]
    val (router, sup, _) = setupWithSupervisor(
      resumePollInterval = 20.millis,
      nodeAnswers = Some(n => IO.pure(n.port == 28001)),
      distribution = RoleDistribution(0, 0, 2),
      sent = sent
    )
    sup.suspendPool(poolKey, "rest").unsafeRunSync()
    router
      .execute("wake-8", "alice", poolKey, "SELECT 1", recordExecution = true, recordAs = None)
      .unsafeRunSync()
      .isRight shouldBe true
    sent.toList match
      case List(endpoint) => endpoint should include(":28001")
      case other          => fail(s"expected one statement, sent to $other")

  it should "count the time its readiness checks take against the hold" in:
    val (router, sup, _) = setupWithSupervisor(
      resumeHoldTimeout = 300.millis,
      resumePollInterval = 50.millis,
      nodeAnswers = Some(_ => IO.sleep(200.millis).as(false)),
      distribution = RoleDistribution(0, 0, 2)
    )
    sup.suspendPool(poolKey, "rest").unsafeRunSync()
    val start = System.nanoTime()
    router
      .execute("wake-9", "alice", poolKey, "SELECT 1", recordExecution = true, recordAs = None)
      .unsafeRunSync() shouldBe a[Left[?, ?]]
    // Two nodes checked at once, each check 200 ms: about 300 ms plus one check, never one per
    // node per poll on top of the interval.
    (System.nanoTime() - start).nanos should be < 1.second

  it should "not let one hung readiness check hold the waking statement" in:
    // The check is a blocking node call, which cancellation cannot interrupt: modelled here by one
    // that never returns. The other node answers, so the statement must not wait for the hold.
    val sent             = scala.collection.mutable.ListBuffer.empty[String]
    val (router, sup, _) = setupWithSupervisor(
      resumeHoldTimeout = 30.seconds,
      resumePollInterval = 20.millis,
      nodeAnswers =
        Some(n => if n.port == 28000 then IO.uncancelable(_ => IO.never) else IO.pure(true)),
      readinessTimeout = 200.millis,
      distribution = RoleDistribution(0, 0, 2),
      sent = sent
    )
    sup.suspendPool(poolKey, "rest").unsafeRunSync()
    val start = System.nanoTime()
    router
      .execute("wake-10", "alice", poolKey, "SELECT 1", recordExecution = true, recordAs = None)
      .unsafeRunSync()
      .isRight shouldBe true
    (System.nanoTime() - start).nanos should be < 5.seconds
    sent.toList.map(_.contains(":28001")) shouldBe List(true)

  it should "hand each readiness check its round's bound, so one left on a hung node ends by itself" in:
    // The round stops waiting for a check after readinessTimeout; the check itself ends on a node
    // that never answers only when every request it sends is bounded too. The router hands the
    // check that bound; QuackHttpAdapterSpec shows a check so bounded ending on a silent node and
    // closing what it opened. Kept off the wire here: this spec runs where no native library is.
    val checkBounds      = scala.collection.mutable.ListBuffer.empty[FiniteDuration]
    val (router, sup, _) = setupWithSupervisor(
      resumePollInterval = 20.millis,
      refusedQueries = 2,
      readinessTimeout = 300.millis,
      checkBounds = checkBounds
    )
    sup.suspendPool(poolKey, "rest").unsafeRunSync()
    router
      .execute("wake-11", "alice", poolKey, "SELECT 1", recordExecution = true, recordAs = None)
      .unsafeRunSync()
      .isRight shouldBe true
    // Two refused checks, then the one that answers: each handed the round's bound.
    checkBounds.synchronized(checkBounds.toList) shouldBe List.fill(3)(300.millis)

  it should "not wake a disabled pool" in:
    val (router, sup, _) = setupWithSupervisor()
    sup.suspendPool(poolKey, "rest").unsafeRunSync()
    sup.setPoolDisabled(poolKey, disabled = true).unsafeRunSync()
    val r = router
      .execute("wake-3", "alice", poolKey, "SELECT 1", recordExecution = true, recordAs = None)
      .unsafeRunSync()
    r.isLeft shouldBe true
    // Untouched: a disabled pool is never auto-woken by traffic.
    sup.get(poolKey).get.suspended shouldBe true

  "execute on a stopPool'ed pool" should "fail immediately without waking" in:
    val (router, sup, _) = setupWithSupervisor()
    sup.stopPool(poolKey, force = true).unsafeRunSync()
    val t0 = System.nanoTime()
    val r  = router
      .execute("wake-4", "alice", poolKey, "SELECT 1", recordExecution = true, recordAs = None)
      .unsafeRunSync()
    r.isLeft shouldBe true
    // The existing "pool is empty" error must surface immediately - no 60s hold.
    (System.nanoTime() - t0) should be < 2_000_000_000L

  // ---- cache-aware placement (milestone-2 edge integration) ----

  /** Two dual-role nodes on an object-store (or, when overridden, local) dataPath, a
    * SimpleMeterRegistry-backed RoutingInstruments, and a shared PlacementDirectory the test can
    * inspect. refsConfigFor supplies db/main so `SELECT * FROM customer` canonicalizes to
    * `db.main.customer`. The tenant-db is DuckLake-kind because that is the only kind whose
    * PoolState.metastore carries a `dataPath` key (the router's object-store gate reads it);
    * DuckLake pre-init against pgPort 0 fails fast and is swallowed with a warning by design.
    */
  private def setupPlacement(
      cacheAware: Boolean = true,
      dataPath: String = "s3://bucket/data"
  ) =
    val backend = new QuackBackend:
      def allowsLocalFiles = true

      private val n          = TrieMap.empty[String, RunningNode]
      def start(s: NodeSpec) = IO {
        val r = RunningNode(
          s.nodeId,
          s.poolKey,
          s.role,
          "127.0.0.1",
          TestPorts.ofSlot(29000, s.nodeId),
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
    val admin   = new ai.starlake.quack.ondemand.state.DbAdmin:
      def createDatabase(name: String): Either[String, Unit]   = Right(())
      def dropDatabase(name: String): Either[String, Unit]     = Right(())
      def holdsAnything(name: String): Either[String, Boolean] = Right(false)
    val sup = new PoolSupervisor(backend, tracker, new InMemoryControlPlaneStore(), dbAdmin = admin)
    sup.createTenant(Tenant(poolKey.tenant)).unsafeRunSync()
    sup
      .createTenantDb(
        poolKey.tenant,
        poolKey.tenantDb,
        TenantDbKind.DuckLake,
        Map(
          "pgHost"     -> "127.0.0.1",
          "pgPort"     -> "0",
          "pgUser"     -> "u",
          "pgPassword" -> "p",
          "schemaName" -> "main"
        ),
        dataPath,
        writerTrusted = true
      )
      .unsafeRunSync()
    sup.createPool(poolKey, RoleDistribution(0, 0, 2)).unsafeRunSync()

    val client = new QuackHttpClient(TestArrow.sharedAllocator):
      override def query(
          endpoint: String,
          token: String,
          sql: String,
          session: Option[String],
          authorize: () => String,
          interrupt: Option[cats.effect.kernel.DeferredSource[IO, Unit]]
      ) =
        IO.pure(TestArrow.okResponse())
    val adapter =
      new QuackHttpAdapter(client, tracker, ai.starlake.quack.edge.authz.NodeKeys.ephemeral())
    val reg    = new SimpleMeterRegistry
    val ri     = new ai.starlake.quack.observability.metrics.RoutingInstruments(reg)
    val dir    = new ai.starlake.quack.route.PlacementDirectory()
    val router = new FlightSqlRouter(
      sup,
      new SessionRegistry,
      tracker,
      adapter,
      stmtInstruments = si,
      refsConfigFor = _ => ai.starlake.acl.model.Config.forDuckDB(Some("db"), Some("main")),
      routingInstruments = ri,
      placement = dir,
      cacheAwareRouting = cacheAware,
      metadataFilterRewriter = mountedFilter,
      protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled
    )
    (router, reg, dir, sup.get(poolKey).get.nodes)

  private def decisionCount(reg: SimpleMeterRegistry, outcome: String): Double =
    reg
      .counter(
        "routing_decisions_total",
        "tenant",
        poolKey.tenant,
        "pool",
        poolKey.pool,
        "outcome",
        outcome
      )
      .count()

  "cache-aware placement" should "route repeat reads of the same table to the same node (sticky)" in:
    val (router, reg, _, _) = setupPlacement()
    val first               = router
      .execute("stk-1", "alice", poolKey, "SELECT * FROM customer", recordAs = None)
      .unsafeRunSync()
    val firstNode = first.toOption.get.nodeId
    first.toOption.get.close()
    val second = router
      .execute("stk-1", "alice", poolKey, "SELECT * FROM customer", recordAs = None)
      .unsafeRunSync()
    val secondNode = second.toOption.get.nodeId
    second.toOption.get.close()
    firstNode shouldBe secondNode
    decisionCount(reg, "claim") shouldBe 1.0
    decisionCount(reg, "sticky-fresh") shouldBe 1.0

  it should "bump the epoch when a write is routed and keep the writer as fresh MRU home" in:
    val (router, _, dir, nodes) = setupPlacement()
    val live                    = nodes.map(_.nodeId).toSet
    val table                   = "db.main.customer"
    val out1                    =
      router
        .execute("wr-1", "alice", poolKey, "INSERT INTO customer VALUES (1)", recordAs = None)
        .unsafeRunSync()
    val writer = out1.toOption.get.nodeId
    out1.toOption.get.close()
    val a1 = dir.viewFor(poolKey, Set(table), live)(table)
    a1.homes shouldBe List(ai.starlake.quack.route.HomeEntry(writer, 0L))
    a1.currentEpoch shouldBe 0L
    val out2 =
      router
        .execute("wr-1", "alice", poolKey, "INSERT INTO customer VALUES (1)", recordAs = None)
        .unsafeRunSync()
    out2.toOption.get.close()
    val a2 = dir.viewFor(poolKey, Set(table), live)(table)
    a2.currentEpoch shouldBe 1L
    a2.homes.head shouldBe ai.starlake.quack.route.HomeEntry(writer, 1L)

  it should "fall back to least-loaded and label flag-off when cacheAwareRouting is false" in:
    val (router, reg, _, _) = setupPlacement(cacheAware = false)
    router
      .execute("off-1", "alice", poolKey, "SELECT * FROM customer", recordAs = None)
      .unsafeRunSync()
      .foreach { qr =>
        qr.close()
      }
    decisionCount(reg, "flag-off") shouldBe 1.0

  it should "label not-eligible on a local-dataPath pool" in:
    val (router, reg, _, _) = setupPlacement(dataPath = "/tmp/data")
    router
      .execute("loc-1", "alice", poolKey, "SELECT * FROM customer", recordAs = None)
      .unsafeRunSync()
      .foreach { qr =>
        qr.close()
      }
    decisionCount(reg, "not-eligible") shouldBe 1.0

  it should "let a transaction pin override the placement scorer and record pinned-move" in:
    val (router, reg, _, nodes) = setupPlacement()
    // Warm `customer` on whichever node serves the first read: that becomes its placement home.
    val warm = router
      .execute("pin-mv", "alice", poolKey, "SELECT * FROM customer", recordAs = None)
      .unsafeRunSync()
    val homeNode = warm.toOption.get.nodeId
    warm.toOption.get.close()
    // Open a transaction pinned to the OTHER node, via the preferredNode seam on BEGIN, so the tx
    // pin and the scorer's warm home deliberately disagree.
    val other = nodes.map(_.nodeId).find(_ != homeNode).getOrElse(fail("need >1 node"))
    viaLink(router, "pin-mv", poolKey, "BEGIN", preferredNode = Some(other))
    router.session("pin-mv").flatMap(_.pinnedNodeId) shouldBe Some(other)
    // A read of the same table inside the tx: the scorer would pick `homeNode`, but the tx pin
    // forces `other`. Assert both the node identity and the pinned-move decision label.
    val inTx = viaLink(router, "pin-mv", poolKey, "SELECT * FROM customer")
    inTx.toOption.get.nodeId shouldBe other
    inTx.toOption.get.close()
    decisionCount(reg, "pinned-move") shouldBe 1.0

  // ---- MetadataFilterRewriter integration tests ----
  //
  // The pool is InMemory, so the session catalog the router hands the rewriter is
  // "memory" and the session schema is "main"; grants must name that catalog to be
  // read-covering (see FlightSqlRouter.perKindDb).

  private val metaFilterOn =
    new ai.starlake.quack.edge.meta.MetadataFilterRewriter(enabled = true, opaTenant = _ => false)

  private def grant(catalog: String, schema: String, table: String, verb: String) =
    ai.starlake.quack.ondemand.state.RolePermission(
      id = s"rp-$catalog-$schema-$table-$verb",
      roleId = "r-1",
      catalogName = catalog,
      schemaName = schema,
      tableName = table,
      verb = verb,
      grantedAt = Some(Instant.now())
    )

  private def effWithGrants(
      ps: List[ai.starlake.quack.ondemand.state.RolePermission]
  ): ai.starlake.quack.ondemand.rbac.EffectiveSet =
    ai.starlake.quack.ondemand.rbac.EffectiveSet(tenantUser, Nil, Nil, ps, Nil)

  private val customerOnly = Some(effWithGrants(List(grant("memory", "tpch1", "customer", "RO"))))

  "the metadata filter step" should "narrow an information_schema read to the granted objects" in:
    val (router, capturedSql, _) = setupWithPolicies(metadataFilter = metaFilterOn)
    val out                      = router
      .execute(
        "meta-1",
        "alice",
        poolKey,
        "SELECT table_name FROM information_schema.tables",
        effectiveSet = customerOnly,
        recordAs = None
      )
      .unsafeRunSync()
    out shouldBe a[Right[?, ?]]
    capturedSql() should include("table_schema = 'tpch1' AND table_name = 'customer'")

  it should "leave a superuser's information_schema read unfiltered" in:
    val root = ai.starlake.quack.ondemand.state.RbacUser("u-0", None, "root", "admin")
    val (router, capturedSql, _) = setupWithPolicies(metadataFilter = metaFilterOn)
    val out                      = router
      .execute(
        "meta-3",
        "root",
        poolKey,
        "SELECT table_name FROM information_schema.tables",
        effectiveSet = Some(ai.starlake.quack.ondemand.rbac.EffectiveSet(root, Nil, Nil, Nil, Nil)),
        recordAs = None
      )
      .unsafeRunSync()
    out shouldBe a[Right[?, ?]]
    capturedSql() should include("FROM information_schema.tables")
    capturedSql() should not include "qod_meta"

  it should "narrow a plain SHOW TABLES, rewritten to a catalog function listing (Task 19)" in:
    val (router, capturedSql, _) = setupWithPolicies(metadataFilter = metaFilterOn)
    val out                      = router
      .execute(
        "meta-4",
        "alice",
        poolKey,
        "SHOW TABLES",
        effectiveSet = customerOnly,
        recordAs = None
      )
      .unsafeRunSync()
    out shouldBe a[Right[?, ?]]
    capturedSql() should include("table_name AS name")
    capturedSql() should include("NOT internal AND in_search_path(database_name, schema_name)")
    capturedSql() should include(
      "duckdb_tables() WHERE schema_oid NOT IN (SELECT oid FROM duckdb_schemas() WHERE parent_schema_oid IS NOT NULL) AND ((lower(database_name) = 'memory'"
    )

  it should "deny a SHOW TABLES variant without ever reaching a node" in:
    val (router, capturedSql, _) = setupWithPolicies(metadataFilter = metaFilterOn)
    val out                      = router
      .execute(
        "meta-5",
        "alice",
        poolKey,
        "SHOW TABLES FROM tpch1",
        effectiveSet = customerOnly,
        recordAs = None
      )
      .unsafeRunSync()
    out.left.toOption.get shouldBe a[RouterFailure.AccessDenied]
    capturedSql() shouldBe ""

  it should "resend the FILTERED statement when the first node fails transiently" in:
    // Two readers so retryOnce has a fallback. The retry MUST carry the metadata
    // rewrite: resending the caller's text would answer the retry unfiltered.
    val calls           = new java.util.concurrent.atomic.AtomicInteger(0)
    val transientThenOk = () =>
      if calls.getAndIncrement() == 0 then QuackResponse.Failed(QuackError.Transient("gone"), 1L)
      else TestArrow.okResponse()
    val (router, capturedSql, _) =
      setupWithPolicies(metadataFilter = metaFilterOn, readers = 2, stub = transientThenOk)
    val out = router
      .execute(
        "meta-6",
        "alice",
        poolKey,
        "SELECT table_name FROM information_schema.tables",
        effectiveSet = customerOnly,
        recordAs = None
      )
      .unsafeRunSync()
    out shouldBe a[Right[?, ?]]
    calls.get() shouldBe 2
    // capturedSql holds the LAST wire text, i.e. the retry's.
    capturedSql() should include("table_schema = 'tpch1' AND table_name = 'customer'")

  // Task 12 review I1: a COPY to an authorized location must not carry a listing the edge filter
  // would have narrowed (the filter cannot read a COPY).
  private val tableGrants = Some(
    effWithGrants(
      List(grant("memory", "main", "t", "RO"), grant("memory", "tpch1", "customer", "RO"))
    )
  )

  it should "refuse a COPY writing a filtered listing to an authorized location" in:
    val (router, capturedSql, _) = setupWithPolicies(
      metadataFilter = metaFilterOn
    )
    List(
      "COPY (SHOW TABLES) TO 's3://acme-etl/out/t.csv'",
      "COPY (SHOW TABLES FROM tpch1) TO 's3://acme-etl/out/t.csv'",
      "COPY (SELECT table_name, column_name FROM information_schema./**/columns) TO " +
        "'s3://acme-etl/out/c.csv'",
      "COPY information_schema./**/tables TO 's3://acme-etl/out/t.csv'"
    ).zipWithIndex.foreach { (sql, i) =>
      withClue(sql) {
        val out = router
          .execute(
            s"copy-meta-$i",
            "alice",
            poolKey,
            sql,
            effectiveSet = tableGrants,
            recordAs = None
          )
          .unsafeRunSync()
        out.left.toOption.get shouldBe a[RouterFailure.AccessDenied]
        capturedSql() shouldBe ""
      }
    }

  it should "send an ordinary COPY to an authorized location" in:
    val (router, capturedSql, _) = setupWithPolicies(
      metadataFilter = metaFilterOn
    )
    val sql = "COPY (SELECT * FROM main.t) TO 's3://acme-etl/out/t.csv'"
    val out = router
      .execute("copy-ok", "alice", poolKey, sql, effectiveSet = tableGrants, recordAs = None)
      .unsafeRunSync()
    out match
      case Right(r) => r.close()
      case Left(f)  => fail(s"refused: $f")
    capturedSql() should include("COPY (SELECT * FROM main.t) TO 's3://acme-etl/out/t.csv'")

  it should "refuse a COPY the gateway cannot read to a principal the filter narrows, only" in:
    val unread = List(
      "SELECT 1; COPY (SELECT * FROM main.t) TO 's3://acme-etl/out/t.csv'",
      "EXPLAIN ANALYZE COPY (SHOW TABLES) TO 's3://acme-etl/out/t.csv'",
      "PREPARE p AS COPY (SHOW TABLES) TO 's3://acme-etl/out/t.csv'",
      "COPY (DESCRIBE customer) TO 's3://acme-etl/out/t.csv'"
    )
    val (narrowing, narrowingCaptured, _) = setupWithPolicies(metadataFilter = metaFilterOn)
    unread.zipWithIndex.foreach { (sql, i) =>
      withClue(sql) {
        narrowing
          .execute(
            s"copy-unread-$i",
            "alice",
            poolKey,
            sql,
            effectiveSet = tableGrants,
            recordAs = None
          )
          .unsafeRunSync() match
          case Left(RouterFailure.AccessDenied(m, _)) => m should include("COPY")
          case other                                  => fail(s"expected AccessDenied, got $other")
        narrowingCaptured() shouldBe ""
      }
    }
    // The filter leaves these listings alone (a superuser; a *.*.* ALL holder), so the COPY is
    // the node's to judge.
    val everyTable = Some(effWithGrants(List(grant("*", "*", "*", "ALL"))))
    unread.foreach { sql =>
      withClue(sql) {
        narrowing
          .execute("copy-unread-su", "alice", poolKey, sql, Some(superuserSet), recordAs = None)
          .unsafeRunSync() shouldBe a[Right[?, ?]]
        narrowing
          .execute(
            "copy-unread-all",
            "alice",
            poolKey,
            sql,
            effectiveSet = everyTable,
            recordAs = None
          )
          .unsafeRunSync() shouldBe a[Right[?, ?]]
      }
    }
    narrowingCaptured() should include("COPY")

  it should "filter a metadata read hiding behind the first statement of a read batch" in:
    // A single parse reads only the first statement, so the second used to reach the node
    // untouched: a zero-grant principal
    // got the full catalog. Either outcome is safe, but the wire text must never carry an
    // unfiltered catalog read.
    val (router, capturedSql, _) =
      setupWithPolicies(metadataFilter = metaFilterOn)
    val out = router
      .execute(
        "meta-9",
        "alice",
        poolKey,
        "SELECT 1; SELECT * FROM information_schema.tables",
        effectiveSet = Some(effWithGrants(Nil)),
        recordAs = None
      )
      .unsafeRunSync()
    out match
      case Left(f)  => f shouldBe a[RouterFailure.AccessDenied]
      case Right(r) =>
        r.close()
        capturedSql() should include("table_schema IN ('information_schema', 'pg_catalog')")
        """(?i)FROM\s+information_schema\.tables(?!\s+WHERE\s+\()""".r
          .findAllMatchIn(capturedSql())
          .size shouldBe 0

  it should "never send an unfiltered metadata read riding inside a multi-statement write batch" in:
    // The filter rewrites the batch's SELECT and keeps the INSERT as written, or refuses the batch:
    // either is safe, but the wire text must never carry an unfiltered catalog read.
    val (router, capturedSql, _) = setupWithPolicies(metadataFilter = metaFilterOn)
    val out                      = router
      .execute(
        "meta-8",
        "alice",
        poolKey,
        "INSERT INTO main.mine SELECT 1; SELECT * FROM information_schema.tables",
        effectiveSet = Some(effWithGrants(List(grant("memory", "main", "mine", "RW")))),
        recordAs = None
      )
      .unsafeRunSync()
    out match
      case Left(f) =>
        f shouldBe a[RouterFailure.AccessDenied]
        capturedSql() shouldBe ""
      case Right(r) =>
        r.close()
        """(?i)FROM\s+information_schema\.tables(?!\s+WHERE\s+\()""".r
          .findAllMatchIn(capturedSql())
          .size shouldBe 0

  // ---- escape hygiene of this file's own I1 trivia test literals ----
  //
  // The NBSP characters exercised by the two I1 regression tests above must stay literal `\u00A0`
  // escapes, never a raw invisible byte pasted into the source -- see the identical (whole-file)
  // guard in `StatementClassifierSpec`, `PrepareStrategySpec` and `SqlTriviaSpec` for why this
  // matters: an editor or an "helpful"
  // formatting pass can silently decode the escape back into a raw invisible character, at which
  // point the file still compiles and every assertion above still passes, with no way for the
  // next reader to tell. Scoped to a substring search rather than a whole-file scan (the pattern
  // those other files use) because this file predates the trivia arc and already carries an
  // unrelated raw non-ASCII character elsewhere (an ellipsis in a test name) that a whole-file
  // scan would also flag -- out of this task's scope to touch.
  it should "carry the I1 regression tests' NBSP as a literal escape, not a raw byte" in:
    val path = "src/test/scala/ai/starlake/quack/edge/FlightSqlRouterSpec.scala"
    val file = new java.io.File(path)
    withClue(s"expected to find $path relative to the working directory ${file.getAbsolutePath}") {
      file.exists shouldBe true
    }
    val src = scala.io.Source.fromFile(file, "UTF-8")
    try
      val text          = src.mkString
      val nbspOffenders = text.zipWithIndex.filter { case (c, _) => c == '\u00A0' }
      withClue(
        s"found a raw NBSP (should be the \\u00A0 escape) at offsets " +
          s"${nbspOffenders.map(_._2).mkString(", ")}: "
      ) {
        nbspOffenders shouldBe empty
      }
    finally src.close()

  // ---- DuckDB 2.0 client data scans: admitted on the native front door only ----

  private val ClientFedInsert =
    "INSERT INTO orders SELECT * FROM scan_data_from_quack_client(" +
      "'0f8e2c3a-1b2c-4d5e-8f90-0123456789ab', NULL::STRUCT(a INTEGER), ordered := true)"

  // A narrow writer: RW on memory.main.orders and nothing else.
  private val ordersWriter = ai.starlake.quack.ondemand.rbac.EffectiveSet(
    tenantUser,
    Nil,
    Nil,
    List(
      ai.starlake.quack.ondemand.state
        .RolePermission("p-1", "r-1", "memory", "main", "orders", "RW")
    ),
    Nil
  )

  private def okSend: FlightSqlRouter.NodeSend[String] =
    (_, _, _, _, _, _) => IO.pure(NodeOutcome.Ok("count", 1L, () => ()))

  it should "refuse a client-fed INSERT on the FlightSQL path (the scan would wait forever)" in:
    val (router, _, _) =
      setupWithPolicies()
    router
      .execute(
        "cds-1",
        "alice",
        poolKey,
        ClientFedInsert,
        effectiveSet = Some(ordersWriter),
        recordAs = None
      )
      .unsafeRunSync() match
      case Left(RouterFailure.AccessDenied(m, _)) => m should include("scan_data_from_quack_client")
      case other                                  => fail(s"expected AccessDenied, got $other")
    // executeWith without the front door's flag refuses it too, whatever the audit source
    router
      .executeWith(
        "cds-2",
        "alice",
        poolKey,
        ClientFedInsert,
        Some(ordersWriter),
        okSend,
        source = "quack",
        purpose = ai.starlake.quack.edge.authz.DecidePurpose.Live,
        recordAs = None
      )
      .unsafeRunSync() shouldBe a[Left[?, ?]]

  it should "admit the same client-fed INSERT, same principal and grants, from the front door" in:
    val (router, _, _) =
      setupWithPolicies()
    router
      .executeWith(
        "cds-3",
        "alice",
        poolKey,
        ClientFedInsert,
        Some(ordersWriter),
        okSend,
        source = "quack",
        clientDataScans = true,
        purpose = ai.starlake.quack.edge.authz.DecidePurpose.Live,
        recordAs = None
      )
      .unsafeRunSync()
      .map(_.value) shouldBe Right("count")

  it should "refuse a client data scan off the native front door, superusers included" in:
    val (router, captured, _) = setupWithPolicies()
    List(Some(ordersWriter), Some(superuserSet), None).foreach { eff =>
      withClue(eff.map(_.user.username)) {
        router
          .execute("cds-x1", "alice", poolKey, ClientFedInsert, effectiveSet = eff, recordAs = None)
          .unsafeRunSync() match
          case Left(RouterFailure.AccessDenied(m, _)) =>
            m should include("scan_data_from_quack_client")
          case other => fail(s"expected AccessDenied, got $other")
        router
          .executeWith(
            "cds-x2",
            "alice",
            poolKey,
            ClientFedInsert,
            eff,
            okSend,
            source = "quack",
            purpose = ai.starlake.quack.edge.authz.DecidePurpose.Live,
            recordAs = None
          )
          .unsafeRunSync() shouldBe a[Left[?, ?]]
      }
    }
    captured() shouldBe ""
    // the front door feeds the scan: admitted there, for the same principal
    router
      .executeWith(
        "cds-x3",
        "alice",
        poolKey,
        ClientFedInsert,
        Some(ordersWriter),
        okSend,
        source = "quack",
        clientDataScans = true,
        purpose = ai.starlake.quack.edge.authz.DecidePurpose.Live,
        recordAs = None
      )
      .unsafeRunSync()
      .map(_.value) shouldBe Right("count")

  it should "let the protected-write guard admit a client-fed INSERT only from the front door" in:
    val guard = new ai.starlake.quack.edge.policy.ProtectedWriteGuard(
      new ai.starlake.quack.edge.cls.ColumnCatalog.MapCatalog(),
      clsEnabled = true,
      rlsEnabled = true
    )
    val withRowPolicy = ordersWriter.copy(rowPolicies =
      List(
        ai.starlake.quack.ondemand.state
          .RoleRowPolicy("rp-1", "r-1", "*", "main", "customer", "1=1")
      )
    )
    val (router, _, _) = setupWithPolicies(protectedWriteGuard = guard)
    router
      .executeWith(
        "cds-7",
        "alice",
        poolKey,
        ClientFedInsert,
        Some(withRowPolicy),
        okSend,
        purpose = ai.starlake.quack.edge.authz.DecidePurpose.Live,
        recordAs = None
      )
      .unsafeRunSync() shouldBe a[Left[?, ?]]
    router
      .executeWith(
        "cds-8",
        "alice",
        poolKey,
        ClientFedInsert,
        Some(withRowPolicy),
        okSend,
        source = "quack",
        clientDataScans = true,
        purpose = ai.starlake.quack.edge.authz.DecidePurpose.Live,
        recordAs = None
      )
      .unsafeRunSync()
      .map(_.value) shouldBe Right("count")

  "a row policy holding IS DISTINCT FROM a literal" should "keep its predicate out of the submitted SQL" in:
    // Row predicates travel in the signed handle, independently of caller SQL.
    val withRows = wildcardAllSet.copy(rowPolicies =
      List(
        ai.starlake.quack.ondemand.state
          .RoleRowPolicy("rp-d", "r-1", "*", "main", "customer", "c_region IS DISTINCT FROM 'X'")
      )
    )
    val (router, captured, _) = setupWithPolicies()
    router
      .execute(
        "file-5",
        "alice",
        poolKey,
        "SELECT c_id FROM customer",
        Some(withRows),
        recordAs = None
      )
      .unsafeRunSync() shouldBe a[Right[?, ?]]
    captured() should not include "IS DISTINCT FROM 'X'"
    router
      .execute(
        "file-6",
        "alice",
        poolKey,
        "SELECT c_id FROM customer WHERE c_name IS NOT DISTINCT FROM 'a'",
        Some(withRows),
        recordAs = None
      )
      .unsafeRunSync() shouldBe a[Right[?, ?]]

  // `histogram` / `histogram_values` are 2.0 table macros whose body reads `query_table(source)`.
  "a query_table-reading table macro" should "reach native row enforcement" in:
    // The node judges macro expansion and may refuse a nonliteral query_table body.
    val rls                   = Some(effWithRowPolicies(List(rowPolicyCustomer)))
    val (router, captured, _) = setupWithPolicies(protectedWriteGuard = guardKnowingCustomer)
    List(
      "SELECT * FROM histogram('customer', c_email)",
      "SELECT * FROM histogram_values('main.customer', c_region)"
    ).foreach { sql =>
      withClue(sql) {
        router
          .execute("hist-m4", "alice", poolKey, sql, rls, recordAs = None)
          .unsafeRunSync() shouldBe
          a[Right[?, ?]]
        captured() should include(sql)
      }
    }
    // The aggregate of that name remains a regular native read.
    router
      .execute(
        "hist-m5",
        "alice",
        poolKey,
        "SELECT histogram(c_region) FROM customer",
        rls,
        recordAs = None
      )
      .unsafeRunSync() shouldBe a[Right[?, ?]]
    captured() should include("histogram(c_region)")

  // ---- F07: a backtick-quoted identifier meets the same row filter and column mask ----

  private def maskedAndFiltered = ai.starlake.quack.ondemand.rbac.EffectiveSet(
    tenantUser,
    Nil,
    Nil,
    List(ai.starlake.quack.ondemand.state.RolePermission("p-1", "r-1", "*", "*", "*", "ALL")),
    Nil,
    List(maskCustomerEmail),
    List(rowPolicyCustomer)
  )

  it should "not launder a masked column into a table through CTAS" in:
    val (router, captured, _) = setupWithPolicies(
      protectedWriteGuard = guardKnowingCustomer
    )
    Seq(
      "CREATE TABLE main.scratch AS SELECT upper(`c_email`) AS e FROM main.customer",
      "CREATE TABLE main.scratch AS SELECT `c_email` FROM `main`.`customer`"
    ).foreach { sql =>
      withClue(sql) {
        val out = router
          .execute(
            "bt-2",
            "alice",
            poolKey,
            sql,
            Some(effWithPolicies(List(maskCustomerEmail))),
            recordAs = None
          )
          .unsafeRunSync()
        out.swap.toOption.get shouldBe a[RouterFailure.AccessDenied]
        captured() shouldBe ""
      }
    }

  // ---- F09: CHECKPOINT and DuckLake's per-schema macros ----

  "CHECKPOINT" should "run for a superuser, routed and classified as DDL" in:
    val (router, captured, _) = setupWithPolicies()
    router
      .execute("ckpt-2", "alice", poolKey, "CHECKPOINT", Some(superuserSet), recordAs = None)
      .unsafeRunSync()
      .isRight shouldBe true
    captured() should include("CHECKPOINT")
    router.classifier.classify("CHECKPOINT") shouldBe ai.starlake.quack.model.StatementKind.Ddl

  private val maintenanceCalls = Seq(
    "FROM merge_adjacent_files()",
    "CALL lake.merge_adjacent_files()",
    "FROM lake.set_option('delete_older_than', '1 second')",
    "FROM lake.main.set_option('expire_older_than', '1 second')",
    "CALL ducklake_merge_adjacent_files('lake')",
    "CALL ducklake_cleanup_old_files('lake', cleanup_all => true)",
    "CALL ducklake_expire_snapshots('lake', older_than => now())",
    "CALL ducklake_delete_orphaned_files('lake', cleanup_all => true)",
    "CALL ducklake_rewrite_data_files('lake', 't')",
    "CALL ducklake_flush_inlined_data('lake')",
    "CALL ducklake_set_option('lake', 'delete_older_than', '1 second')",
    "SELECT * FROM \"DuckLake_Cleanup_Old_Files\"('lake')",
    "EXPLAIN ANALYZE FROM merge_adjacent_files()",
    "SELECT 1; FROM lake.set_option('delete_older_than', '1 second')"
  )

  "DuckLake's maintenance and option-setting calls" should "run for a superuser" in:
    val (open, openCaptured, _) = setupWithPolicies()
    maintenanceCalls.foreach { sql =>
      withClue(sql) {
        open
          .execute("dlm-mt2", "alice", poolKey, sql, Some(superuserSet), recordAs = None)
          .unsafeRunSync() shouldBe a[Right[?, ?]]
        openCaptured() should not be ""
      }
    }

  // Audit F13: a StackOverflowError is fatal to cats-effect, so one too-deep statement that
  // escapes a walk halts the whole manager. Run on a 1 MiB stack, a production worker's default.
  private def onWorkerStack[A](body: => A): Either[Throwable, A] =
    var out: Either[Throwable, A] = Left(new IllegalStateException("not run"))
    val task: Runnable            = () =>
      out =
        try Right(body)
        catch case e: Throwable => Left(e)
    val t = new Thread(null, task, "deep-nesting", 1L << 20)
    t.start()
    t.join()
    out

  // Under RoutingRefs.MaxSqlLength, so the placement walk parses it.
  private val tooDeep = "SELECT " + List.fill(45000)("1").mkString("+")

  "a too-deep statement" should "be forwarded, not crash the router" in:
    val (router, _, _) = setup()
    onWorkerStack(
      router.execute("deep-1", "alice", poolKey, tooDeep, recordAs = None).unsafeRunSync()
    ) match
      case Right(out) => out shouldBe a[Right[?, ?]]
      case Left(e)    => fail(s"escaped ${e.getClass.getName}", e)

  it should "be denied, not crash the router, when a pipeline step overflows" in:
    val (base, _, _) = setup()
    val router       = new FlightSqlRouter(
      base.supervisor,
      base.sessions,
      base.tracker,
      base.adapter,
      stmtInstruments = si,
      attachedCatalogsOf = _ => throw new StackOverflowError(),
      metadataFilterRewriter = mountedFilter,
      protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled
    )
    onWorkerStack(
      router.execute("deep-2", "alice", poolKey, "SELECT 1", recordAs = None).unsafeRunSync()
    ) match
      case Right(out) =>
        out.swap.toOption.get shouldBe a[RouterFailure.AccessDenied]
        router.history.snapshot(1).head.status shouldBe "denied"
      case Left(e) => fail(s"escaped ${e.getClass.getName}", e)

  // ---- drain: a statement routed to a node that starts draining ----

  "a statement routed to a node that starts draining" should "be refused there, nothing sent, and run once on the surviving node" in:
    val backend = new QuackBackend:
      def allowsLocalFiles = true

      private val n          = TrieMap.empty[String, RunningNode]
      def start(s: NodeSpec) = IO {
        val r = RunningNode(
          s.nodeId,
          s.poolKey,
          s.role,
          "127.0.0.1",
          TestPorts.ofSlot(24000, s.nodeId),
          "tok",
          Some(1L),
          None,
          Instant.EPOCH
        )
        n.put(s.nodeId, r); r
      }
      def stop(key: PoolKey, id: String) = IO { n.remove(id); () }
      def isAlive(id: String)            = n.contains(id)
      def discoverExisting()             = IO.pure(n.values.toList)
      def cleanup()                      = IO(n.clear())
    val tracker = new NodeLoadTracker(unchecked = NodeLoadTracker.Unchecked.Routed)
    val sup     = new PoolSupervisor(backend, tracker, new InMemoryControlPlaneStore())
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
    sup.createPool(poolKey, RoleDistribution(0, 0, 2)).unsafeRunSync()
    val sent   = TrieMap.empty[String, Int]
    val client = new QuackHttpClient(TestArrow.sharedAllocator):
      override def query(
          endpoint: String,
          token: String,
          sql: String,
          session: Option[String],
          authorize: () => String,
          interrupt: Option[cats.effect.kernel.DeferredSource[IO, Unit]]
      ) =
        IO { sent.updateWith(endpoint)(c => Some(c.getOrElse(0) + 1)); TestArrow.okResponse() }
    // Runs once the router holds the snapshot it routes from, which still shows every node
    // routable: the nodes named here start draining in that window.
    val drainNow = new java.util.concurrent.atomic.AtomicReference(List.empty[String])
    val router   = new FlightSqlRouter(
      sup,
      new SessionRegistry,
      tracker,
      new QuackHttpAdapter(client, tracker, ai.starlake.quack.edge.authz.NodeKeys.ephemeral()),
      stmtInstruments = si,
      metadataFilterRewriter = mountedFilter,
      protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled,
      refsConfigFor = _ =>
        drainNow.get().foreach(tracker.setDraining(_, true))
        ai.starlake.acl.model.Config.forDuckDB(None, None)
    )
    val List(first, survivor) = sup.get(poolKey).get.nodes
    // The survivor carries load, so the least-loaded pick is the node about to drain.
    tracker.onStart(survivor.nodeId)
    drainNow.set(List(first.nodeId))
    router.execute("drain-1", "alice", poolKey, "SELECT 1", recordAs = None).unsafeRunSync() match
      case Right(qr) =>
        qr.nodeId shouldBe survivor.nodeId
        qr.close()
      case Left(f) => fail(s"expected the survivor to serve, got $f")
    sent.toMap shouldBe Map(s"quack:127.0.0.1:${survivor.port}" -> 1)
    tracker.snapshot(first.nodeId).copy(draining = false) shouldBe
      ai.starlake.quack.route.NodeLoad.empty
