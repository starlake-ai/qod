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
import ai.starlake.quack.ondemand.telemetry.{EventJournal, StatementQuery}
import ai.starlake.quack.ondemand.telemetry.testkit.RecordingTelemetryStore
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant
import scala.collection.concurrent.TrieMap

/** Verifies that [[FlightSqlRouter]] persists every recorded statement to the journal via
  * [[EventJournal.offerStatement]], for all outcome statuses: ok, denied, transient, and that the
  * noop journal path silently discards events. Uses the same no-Flight-wire fixture stack as
  * [[FlightSqlRouterAuditSpec]].
  */
class FlightSqlRouterHistorySpec extends AnyFlatSpec with Matchers {

  private val poolKey: PoolKey = PoolKey("acme", "acme_default", "sales")

  private def defaultStub: () => QuackResponse = () => TestArrow.okResponse()

  private def buildSupervisor(nodes: Int = 1): PoolSupervisor = {
    val backend = new QuackBackend {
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
    }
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
    sup.createPool(poolKey, RoleDistribution(0, 0, nodes)).unsafeRunSync()
    sup
  }

  /** Builds a router wired to a [[RecordingTelemetryStore]]-backed journal. Returns (router,
    * journal, store) so the test can call drainNow() and then assert on store statements via
    * searchStatements.
    */
  private def setupWithJournal(
      stub: () => QuackResponse = defaultStub,
      recordAccess: Boolean = false,
      keys: ai.starlake.quack.edge.authz.NodeKeys =
        ai.starlake.quack.edge.authz.NodeKeys.ephemeral(),
      // Stands in for the node: told the prelude of each statement it is sent.
      node: Option[String => Unit] = None,
      nodes: Int = 1,
      guard: ai.starlake.quack.edge.policy.ProtectedWriteGuard =
        ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled,
      // Given, the router records per tenant as Main wires it, `recordAccess` the default.
      supervisor: Option[PoolSupervisor] = None,
      events: ai.starlake.quack.spi.ManagerEventSink = ai.starlake.quack.spi.ManagerEventSink.noop
  ): (FlightSqlRouter, EventJournal, RecordingTelemetryStore) = {
    val sup     = supervisor.getOrElse(buildSupervisor(nodes))
    val store   = new RecordingTelemetryStore
    val journal = new EventJournal(store)
    val tracker = new NodeLoadTracker(unchecked = NodeLoadTracker.Unchecked.Routed)
    val client  = new QuackHttpClient(TestArrow.sharedAllocator) {
      override def query(
          endpoint: String,
          token: String,
          sql: String,
          session: Option[String],
          authorize: () => String,
          interrupt: Option[cats.effect.kernel.DeferredSource[IO, Unit]]
      ) =
        IO { node.foreach(_(authorize())); stub() }
    }
    val adapter  = new QuackHttpAdapter(client, tracker, keys)
    val sessions = new SessionRegistry
    val router   = new FlightSqlRouter(
      sup,
      sessions,
      tracker,
      adapter,
      journal = journal,
      metadataFilterRewriter = new MetadataFilterRewriter(enabled = true, opaTenant = _ => false),
      protectedWriteGuard = guard,
      events = events,
      recordAccess = tenant =>
        supervisor.fold(recordAccess)(_.recordsAccessDecisions(tenant, recordAccess))
    )
    (router, journal, store)
  }

  "FlightSqlRouter statement journal" should
    "persist an ok SELECT with all fields populated and a real nodeId" in {
      val (router, journal, store) = setupWithJournal()
      router.execute("hist-1", "alice", poolKey, "SELECT 1", recordAs = None).unsafeRunSync()
      journal.drainNow()
      val rows = store.searchStatements(StatementQuery())
      rows should have size 1
      val e = rows.head.event
      e.username shouldBe "alice"
      e.tenant shouldBe "acme"
      e.pool shouldBe "sales"
      e.nodeId should not be "-"
      e.status shouldBe "ok"
      e.durationMs should be >= 0L
    }

  it should "persist a transient node failure with status transient and the error text" in {
    val transientStub: () => QuackResponse =
      () => QuackResponse.Failed(QuackError.Transient("disk full"), 10L)
    val (router, journal, store) = setupWithJournal(stub = transientStub)
    router.execute("hist-3", "alice", poolKey, "SELECT 1", recordAs = None).unsafeRunSync()
    journal.drainNow()
    val rows = store.searchStatements(StatementQuery())
    // One transient row from the first attempt; retry finds no fallback node and returns
    // Unavailable without recording a second event.
    rows should have size 1
    val e = rows.head.event
    e.status shouldBe "transient"
    e.error shouldBe Some("disk full")
  }

  it should "persist a node's authorization refusal with status denied and the node's id" in {
    val refusal: () => QuackResponse = () =>
      QuackResponse.Failed(
        QuackError.Permanent("Permission Error: QoD: user:alice lacks grants"),
        4L
      )
    val (router, journal, store) = setupWithJournal(stub = refusal)
    router
      .execute("hist-5", "alice", poolKey, "SELECT secret FROM forbidden", recordAs = None)
      .unsafeRunSync()
    journal.drainNow()
    val rows = store.searchStatements(StatementQuery())
    rows should have size 1
    val e = rows.head.event
    e.status shouldBe "denied"
    e.nodeId should not be "-"
    e.error shouldBe Some("Permission Error: QoD: user:alice lacks grants")
  }

  it should "record nothing and throw nothing with the default noop journal" in {
    val sup     = buildSupervisor()
    val tracker = new NodeLoadTracker(unchecked = NodeLoadTracker.Unchecked.Routed)
    val client  = new QuackHttpClient(TestArrow.sharedAllocator) {
      override def query(
          endpoint: String,
          token: String,
          sql: String,
          session: Option[String],
          authorize: () => String,
          interrupt: Option[cats.effect.kernel.DeferredSource[IO, Unit]]
      ) =
        IO.pure(defaultStub())
    }
    val adapter =
      new QuackHttpAdapter(client, tracker, ai.starlake.quack.edge.authz.NodeKeys.ephemeral())
    val sessions = new SessionRegistry
    // No journal param -> defaults to EventJournal.noop backed by NoopTelemetryStore
    val router = new FlightSqlRouter(
      sup,
      sessions,
      tracker,
      adapter,
      metadataFilterRewriter = new MetadataFilterRewriter(enabled = true, opaTenant = _ => false),
      protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled
    )
    val result =
      router.execute("hist-4", "alice", poolKey, "SELECT 1", recordAs = None).unsafeRunSync()
    result shouldBe a[Right[?, ?]]
  }

  it should "thread patId from execute() through to the persisted statement row" in {
    val (router, journal, store) = setupWithJournal()
    router
      .execute("hist-6", "alice", poolKey, "SELECT 1", patId = Some("pat-9"), recordAs = None)
      .unsafeRunSync()
    journal.drainNow()
    val rows = store.searchStatements(StatementQuery())
    rows should have size 1
    rows.head.event.patId shouldBe Some("pat-9")
  }

  it should "leave patId at None when execute() is called without one (a session)" in {
    val (router, journal, store) = setupWithJournal()
    router.execute("hist-7", "alice", poolKey, "SELECT 1", recordAs = None).unsafeRunSync()
    journal.drainNow()
    val rows = store.searchStatements(StatementQuery())
    rows should have size 1
    rows.head.event.patId shouldBe None
  }

  it should "cap sql at 500 chars before persisting" in {
    val padding                  = "x" * 600
    val longSql                  = s"SELECT $padding FROM t"
    val (router, journal, store) = setupWithJournal()
    router.execute("hist-5", "alice", poolKey, longSql, recordAs = None).unsafeRunSync()
    journal.drainNow()
    val rows = store.searchStatements(StatementQuery())
    rows should have size 1
    rows.head.event.sql.length shouldBe 500
  }

  private val root = ai.starlake.quack.ondemand.rbac.EffectiveSet(
    ai.starlake.quack.ondemand.state.RbacUser("u-0", None, "root", "admin"),
    Nil,
    Nil,
    Nil,
    Nil
  )

  "the access record" should "be kept on the history row only when recording is on" in
    List(true -> Some("""{"decidedBy":"superuser"}"""), false -> None).foreach { (on, expected) =>
      val (router, journal, store) = setupWithJournal(recordAccess = on)
      router
        .execute("acc-1", "root", poolKey, "SELECT 1", effectiveSet = Some(root), recordAs = None)
        .unsafeRunSync()
      journal.drainNow()
      store.searchStatements(StatementQuery()).map(_.event.accessDecision) shouldBe List(expected)
    }

  it should "be written on every row of a statement, then dropped from its context" in {
    import ai.starlake.quack.edge.authz.*
    val minted = new MintedHandles(maxEntries = 100L)
    val keys   = new NodeKeys(
      NodeKeys.randomSecret(),
      "http://127.0.0.1:20900",
      minted = Some(minted),
      readOnlyCatalogs = ReadOnlyCatalogs.none,
      versions = PolicyVersions.zero
    )
    val alice = ai.starlake.quack.ondemand.rbac.EffectiveSet(
      ai.starlake.quack.ondemand.state.RbacUser("u-1", Some("acme"), "alice", "user"),
      Nil,
      Nil,
      Nil,
      Nil
    )
    val orders = DescribedObject("table", "read", "c", "ducklake", "main", "orders", Nil, None)
    val logs   = scala.collection.mutable.ListBuffer.empty[AccessLog]
    // The node asks on its first call only, as if it then answered from its own cache.
    def node(prelude: String): Unit =
      val nonce = HandleInspector.payload(prelude).hcursor.get[String]("nonce").toOption.get
      minted.get(nonce).flatMap(_.context.access).foreach { log =>
        if logs.isEmpty then log.byGrants(alice, List(orders -> Nil))
        logs += log
      }
    val answers = scala.collection.mutable.Queue[() => QuackResponse](
      () => QuackResponse.Failed(QuackError.Transient("gone", notSent = true)),
      defaultStub
    )
    val (router, journal, store) = setupWithJournal(
      stub = () => answers.dequeue()(),
      recordAccess = true,
      keys = keys,
      node = Some(node),
      nodes = 2
    )
    router
      .execute("acc-2", "alice", poolKey, "SELECT 1", effectiveSet = Some(alice), recordAs = None)
      .unsafeRunSync()
      .foreach(_.close())
    journal.drainNow()
    val rows = store.searchStatements(StatementQuery())
    rows.map(_.event.status).toSet shouldBe Set("transient", "ok")
    rows.foreach(r => r.event.accessDecision.get should include(""""table":"orders""""))
    logs.head.retained shouldBe 0
    logs.head.record() shouldBe None
  }

  private val alice = ai.starlake.quack.ondemand.rbac.EffectiveSet(
    ai.starlake.quack.ondemand.state.RbacUser("u-1", Some("acme"), "alice", "user"),
    Nil,
    Nil,
    Nil,
    Nil
  )

  private val nodeRefusal: () => QuackResponse = () =>
    QuackResponse.Failed(QuackError.Permanent("Permission Error: QoD: user:alice lacks grants"), 4L)

  private val NodeRecord = """{"refusal":{"rule":"node"}}"""

  private def records(journal: EventJournal, store: RecordingTelemetryStore) = {
    journal.drainNow()
    store
      .searchStatements(StatementQuery())
      .sortBy(_.id)
      .map(r => r.event.status -> r.event.accessDecision)
  }

  private def rulesKeys() = {
    import ai.starlake.quack.edge.authz.*
    val minted = new MintedHandles(maxEntries = 100L)
    val keys   = new NodeKeys(
      NodeKeys.randomSecret(),
      "http://127.0.0.1:20900",
      minted = Some(minted),
      readOnlyCatalogs = ReadOnlyCatalogs.none,
      versions = PolicyVersions.zero
    )
    (minted, keys)
  }

  // The access log of the statement a node was sent, found by its handle.
  private def logOf(minted: ai.starlake.quack.edge.authz.MintedHandles, prelude: String) = {
    val nonce = ai.starlake.quack.edge.authz.HandleInspector
      .payload(prelude)
      .hcursor
      .get[String]("nonce")
      .toOption
      .get
    minted.get(nonce).flatMap(_.context.access)
  }

  "a refused statement" should "say the node refused it when the manager's rules did not" in
    List(true -> Some(NodeRecord), false -> None).foreach { (on, expected) =>
      val (router, journal, store) = setupWithJournal(stub = nodeRefusal, recordAccess = on)
      val out                      = router
        .execute("ref-1", "alice", poolKey, "SELECT 1", effectiveSet = Some(alice), recordAs = None)
        .unsafeRunSync()
      records(journal, store) shouldBe List("denied" -> expected)
      val failure = out.left.toOption.get
      // The record travels with the failure for the history row, never in its words.
      FlightSqlRouter.accessOf(failure) shouldBe expected
      failure.reason should not include "refusal"
    }

  it should "say what the manager's rules refused it for" in {
    import ai.starlake.quack.edge.authz.AccessLog
    val (minted, keys) = rulesKeys()
    val why            = AccessLog.Refusal(
      AccessLog.Rule.MissingGrant,
      List(AccessLog.RefusedObject("c", "main", "orders", "table", "read", "read", None))
    )
    val (router, journal, store) = setupWithJournal(
      stub = nodeRefusal,
      recordAccess = true,
      keys = keys,
      node = Some(prelude => logOf(minted, prelude).foreach(_.refused(why)))
    )
    router
      .execute("ref-2", "alice", poolKey, "SELECT 1", effectiveSet = Some(alice), recordAs = None)
      .unsafeRunSync()
    records(journal, store) shouldBe List("denied" -> Some(AccessLog.refusedRecord(why)))
  }

  it should "leave the record on the refused try alone when the first failed in transport" in {
    val answers = scala.collection.mutable.Queue[() => QuackResponse](
      () => QuackResponse.Failed(QuackError.Transient("gone", notSent = true)),
      nodeRefusal
    )
    val (router, journal, store) =
      setupWithJournal(stub = () => answers.dequeue()(), recordAccess = true, nodes = 2)
    router
      .execute("ref-3", "alice", poolKey, "SELECT 1", effectiveSet = Some(alice), recordAs = None)
      .unsafeRunSync()
    records(journal, store) shouldBe List("transient" -> None, "denied" -> Some(NodeRecord))
  }

  it should "keep a refused probe's record for the row the probe's refusal writes" in
    List(true -> Some(NodeRecord), false -> None).foreach { (on, expected) =>
      val (router, journal, store) = setupWithJournal(stub = nodeRefusal, recordAccess = on)
      val failure                  = router
        .execute(
          "ref-4",
          "alice",
          poolKey,
          "SELECT 1",
          effectiveSet = Some(alice),
          recordExecution = false,
          recordAs = None
        )
        .unsafeRunSync()
        .left
        .toOption
        .get
      records(journal, store) shouldBe Nil
      router.recordRefusedProbe("alice", poolKey, "SELECT 1", Some(alice), failure)
      records(journal, store) shouldBe List("denied" -> expected)
    }

  private def rule(name: String) = Some(s"""{"refusal":{"rule":"$name"}}""")

  it should "name the router's own rules" in {
    import ai.starlake.quack.ondemand.state.{RoleRowPolicy, RolePermission}
    val guard = new ai.starlake.quack.edge.policy.ProtectedWriteGuard(
      new ai.starlake.quack.edge.cls.ColumnCatalog.MapCatalog(),
      clsEnabled = true,
      rlsEnabled = true
    )
    val holder = alice.copy(
      permissions = List(RolePermission("p-1", "r-1", "*", "*", "*", "ALL")),
      rowPolicies = List(RoleRowPolicy("rp-1", "r-1", "*", "*", "customer", "c_region = 'X'"))
    )
    List(
      ("clientDataScan", "SELECT * FROM scan_data_from_quack_client(1)", alice),
      (
        "metadataFilter",
        "COPY (SELECT table_name FROM information_schema.tables) TO 's3://acme-etl/out/t.csv'",
        alice
      ),
      ("protectedWrite", "DELETE FROM customer", holder),
      ("protectedRead", "SELECT * FROM customer; SELECT 1", holder),
      ("policyTarget", "DROP TABLE customer", holder),
      ("statementScreen", "SELECT * FROM query_table('customer'); SELECT 1", holder),
      (
        "changeFeed",
        "SELECT * FROM ducklake_table_insertions('c', 'main', 'customer', 0, 1)",
        holder
      )
    ).foreach { (name, sql, who) =>
      val (router, journal, store) = setupWithJournal(recordAccess = true, guard = guard)
      router
        .execute("ref-5", "alice", poolKey, sql, effectiveSet = Some(who), recordAs = None)
        .unsafeRunSync()
      withClue(name)(records(journal, store) shouldBe List("denied" -> rule(name)))
    }
  }

  /** The record of a statement whose node answers `message`; `screened`: with the marker qod-node
    * ends its parse screen's refusals with.
    */
  private def refusedBy(message: String, screened: Boolean = false) = {
    import ai.starlake.quack.edge.authz.{HandleInspector, NodeHandles}
    val (_, keys)                = rulesKeys()
    val marker                   = new java.util.concurrent.atomic.AtomicReference("")
    val (router, journal, store) = setupWithJournal(
      stub = () => QuackResponse.Failed(QuackError.Permanent(message + marker.get), 1L),
      recordAccess = true,
      keys = keys,
      node = Option.when(screened) { prelude =>
        val handle               = HandleInspector.payload(prelude).hcursor
        def field(names: String) = handle.get[String](names).fold(e => throw e, identity)
        marker.set(NodeHandles.refusedMarker(keys.key(field("node")), field("nonce")))
      }
    )
    router
      .execute("ref-6", "alice", poolKey, "SELECT 1", effectiveSet = Some(alice), recordAs = None)
      .unsafeRunSync()
    records(journal, store)
  }

  it should "name the rule of a refusal the node made alone, from its whole text" in {
    val Plain    = "Permission Error: QoD: "
    val Screen   = "Invalid Input Error: Authorization callback failed: Permission Error: QoD: "
    val policies = List(
      "access to a column is denied by a column policy"                       -> "columnPolicy",
      "field_denied: a connector scan uses a column that has a column policy" -> "columnPolicy",
      "conflicting column masks" -> "columnMaskConflict",
      "writes to a row-policy table require write-check policies, which node RLS does not " +
        "yet support"                                                   -> "rowPolicyWrite",
      "writes to a column-policy table are not supported in native CLS" -> "columnPolicyWrite"
    )
    val others = List(
      "catalog lake is read-only"                                         -> "readOnlyCatalog",
      "catalog __qod_x is reserved"                                       -> "reservedCatalog",
      "function duckdb_secrets is superuser-only"                         -> "superuserOnly",
      "function my_fn is not classified"                                  -> "unclassified",
      "s3://other/x.parquet is outside the tenant's authorized locations" -> "fileLocation",
      "a b.csv is a relative path"                                        -> "fileLocation",
      "https://host/x.csv uses a scheme QoD does not admit (only s3:// URLs and absolute " +
        "local paths)"                                                    -> "fileLocation",
      "/data/../x.csv has an empty, '.' or '..' segment"                  -> "fileLocation",
      "ATTACH is reserved to superusers"                                  -> "superuserOnly",
      "secrets are reserved to superusers"                                -> "superuserOnly",
      "query_table is reserved to superusers: it runs SQL no screen sees" -> "superuserOnly",
      "PRAGMA database_list is reserved to superusers"                    -> "superuserOnly",
      "SET and RESET of s3_endpoint are reserved to superusers"           -> "superuserOnly",
      "main.duckdb_logs is reserved to superusers: it lists the objects of every catalog" ->
        "superuserOnly",
      "table function duckdb_secrets is not available to non-superusers" -> "superuserOnly",
      // A table macro.
      "table function whoami is not available to non-superusers" -> "superuserOnly",
      // Known, but as a scalar function only.
      "table function lower is not available to non-superusers" -> "unclassified",
      // A path worded like another refusal is still a path.
      "ATTACH is reserved to superusers is a relative path" -> "fileLocation"
    )
    // The screen knows no policy, so no policy rule is read from its form.
    val expected = policies.map((text, name) => (Plain + text, name)) ++
      policies.map((text, _) => (Screen + text, "node")) ++
      List(Plain, Screen).flatMap(prefix => others.map((text, name) => (prefix + text, name)))
    expected.foreach { (text, name) =>
      withClue(text) {
        refusedBy(text, screened = text.startsWith(Screen)) shouldBe List("denied" -> rule(name))
      }
    }
    // A user's error() can copy the screen's form, but not its marker: no refusal, so no rule.
    others.foreach { (text, _) =>
      withClue(text)(refusedBy(Screen + text) shouldBe List("permanent" -> None))
    }
    // A text that only quotes one, or says more than it, names no rule.
    List(
      "function f: access to a column is denied by a column policy",
      "access to a column is denied by a column policy, says error()",
      "catalog a is read-only\ncatalog b is reserved for me",
      "is a relative path",
      "a\nb.csv is a relative path",
      "ATTACH is reserved to superusers: says error()",
      "the statement does not parse: ATTACH is reserved to superusers",
      "f calls g, and g is reserved to superusers"
    ).foreach { text =>
      withClue(text)(refusedBy(Plain + text) shouldBe List("denied" -> rule("node")))
    }
    // A user's own error is no refusal at all.
    refusedBy("Invalid Input Error: QoD: catalog lake is read-only") shouldBe
      List("permanent" -> None)
  }

  it should "name the one deny policy the node held, and none when it held several" in {
    import ai.starlake.quack.edge.authz.{NodeColumnPolicy, NodePolicySnapshot}
    def deny(id: String, column: String) =
      NodeColumnPolicy(id, "c", "main", "customer", column, "deny", "")
    val mask    = NodeColumnPolicy("cp-m", "c", "main", "customer", "c_phone", "mask", "'x'")
    val refusal =
      "Permission Error: QoD: access to a column is denied by a column policy"
    // Raised for a mask too, so the one deny held may not be the policy behind it.
    val connector =
      "Permission Error: QoD: field_denied: a connector scan uses a column that has a column policy"
    List(
      (
        refusal,
        List(deny("cp-1", "c_name"), mask)
      ) -> ("""{"refusal":{"rule":"columnPolicy","policies":""" +
        """[{"id":"cp-1","catalog":"c","schema":"main","table":"customer","column":"c_name"}]}}"""),
      (refusal, List(deny("cp-1", "c_name"), deny("cp-2", "c_address"))) ->
        """{"refusal":{"rule":"columnPolicy"}}""",
      (connector, List(deny("cp-1", "c_name"), mask)) ->
        """{"refusal":{"rule":"columnPolicy"}}"""
    ).foreach { case ((text, held), expected) =>
      val (minted, keys)           = rulesKeys()
      val (router, journal, store) = setupWithJournal(
        stub = () => QuackResponse.Failed(QuackError.Permanent(text), 1L),
        recordAccess = true,
        keys = keys,
        node = Some(p => logOf(minted, p).foreach(_.applies(NodePolicySnapshot(Nil, held))))
      )
      router
        .execute("ref-7", "alice", poolKey, "SELECT 1", effectiveSet = Some(alice), recordAs = None)
        .unsafeRunSync()
      records(journal, store) shouldBe List("denied" -> Some(expected))
    }
  }

  it should "give a probe its door refused the door's rule, when the tenant records" in
    List(true -> rule("poolAccess"), false -> None).foreach { (on, expected) =>
      val (router, journal, store) = setupWithJournal(recordAccess = on)
      router.recordRefusedProbe(
        "alice",
        poolKey,
        "SELECT 1",
        None,
        RouterFailure.AccessDenied("user 'alice' has no permission on pool 'sales'"),
        door = Some(ai.starlake.quack.edge.authz.AccessLog.Rule.PoolAccess)
      )
      records(journal, store) shouldBe List("denied" -> expected)
    }

  it should "not give a killed probe the door's rule" in {
    val (router, journal, store) = setupWithJournal(recordAccess = true)
    router.recordRefusedProbe(
      "alice",
      poolKey,
      "SELECT 1",
      None,
      RouterFailure.AccessDenied(FlightSqlRouter.KilledReason),
      door = Some(ai.starlake.quack.edge.authz.AccessLog.Rule.PoolAccess)
    )
    records(journal, store) shouldBe List("denied" -> None)
  }

  it should "say a statement too deeply nested to analyze was refused for that" in {
    // A walk overflowing where nothing but executeGuarded's backstop catches it.
    val (router, journal, store) = setupWithJournal(
      recordAccess = true,
      events = _ => throw new StackOverflowError
    )
    router
      .execute("ref-8", "alice", poolKey, "SELECT 1", effectiveSet = Some(alice), recordAs = None)
      .unsafeRunSync()
      .isLeft shouldBe true
    records(journal, store) shouldBe List("denied" -> rule("tooDeep"))
  }

  /** One batch, then `error`: how a node answers a request whose later statement failed once the
    * first ones had begun to answer (GHSA-qqfh-fcq4-6fm9).
    */
  private def endingWith(error: => Throwable): org.apache.arrow.vector.ipc.ArrowReader =
    new org.apache.arrow.vector.ipc.ArrowReader(TestArrow.sharedAllocator) {
      private var answered                  = false
      override def loadNextBatch(): Boolean =
        if answered then throw error
        else {
          answered = true
          true
        }
      override def bytesRead(): Long                                                 = 0L
      override protected def closeReadSource(): Unit                                 = ()
      override protected def readSchema(): org.apache.arrow.vector.types.pojo.Schema =
        new org.apache.arrow.vector.types.pojo.Schema(java.util.List.of())
    }

  private val Batch    = "SELECT * FROM range(3000000); SELECT x FROM secret"
  private val Refusal  = "Permission Error: QoD: user:alice lacks grants on lake.main.secret:read"
  private val Screened = "Invalid Input Error: Authorization callback failed: " + Refusal

  /** What a node's late error comes to: what reading the answer raised, the rows and the audit. */
  private case class LateEnd(
      raised: Throwable,
      rows: List[ai.starlake.quack.ondemand.telemetry.StatementEvent],
      denials: List[ai.starlake.quack.ondemand.telemetry.AuditEvent],
      router: FlightSqlRouter
  ) {
    def outcomes: List[(String, Option[String])] = rows.map(e => e.status -> e.error)
  }

  /** `sql` answered with one batch, then `error`, read to that end and closed. `marker` ends a
    * Permanent error with the marker qod-node would compute for the statement's own handle.
    * `firstTries` answer before the node that answers it, one per node.
    */
  private def lateEnd(
      error: String => Throwable,
      sql: String = Batch,
      marker: (Array[Byte], String) => String = (_, _) => "",
      firstTries: List[() => QuackResponse] = Nil,
      recordExecution: Boolean = true,
      beforeEnd: FlightSqlRouter => Unit = _ => ()
  ): LateEnd = {
    import ai.starlake.quack.edge.authz.HandleInspector
    val (_, keys)                = rulesKeys()
    val suffix                   = new java.util.concurrent.atomic.AtomicReference("")
    val tries                    = scala.collection.mutable.Queue.from(firstTries)
    val (router, journal, store) = setupWithJournal(
      stub = () =>
        if tries.nonEmpty then tries.dequeue()()
        else QuackResponse.Ok(endingWith(error(suffix.get)), 5000L, () => ()),
      keys = keys,
      nodes = 1 + firstTries.size,
      node = Some { prelude =>
        val handle              = HandleInspector.payload(prelude).hcursor
        def field(name: String) = handle.get[String](name).fold(e => throw e, identity)
        suffix.set(marker(keys.key(field("node")), field("nonce")))
      }
    )
    val answer = router
      .execute(
        "late-1",
        "alice",
        poolKey,
        sql,
        effectiveSet = Some(alice),
        recordExecution = recordExecution,
        patId = Some("pat-9"),
        recordAs = None
      )
      .unsafeRunSync()
      .toOption
      .get
    answer.rows.loadNextBatch() shouldBe true
    beforeEnd(router)
    val raised = intercept[Throwable](answer.rows.loadNextBatch())
    answer.close()
    router.registry.list() shouldBe empty
    journal.drainNow()
    LateEnd(
      raised,
      store.searchStatements(StatementQuery()).sortBy(_.id).map(_.event),
      store.events.toList,
      router
    )
  }

  private def nodeError(message: String): String => Throwable =
    marker => QuackWireError.Permanent(message + marker)

  "an answer the node ends with a refusal" should "be recorded and audited as a denial" in {
    val end = lateEnd(nodeError(Refusal))
    end.outcomes shouldBe List("ok" -> None, "denied" -> Some(Refusal))
    end.denials.map(e => (e.action, e.outcome, e.actor)) shouldBe
      List(("sql.denied", "denied", "alice"))
    val row = end.rows.last
    row.sql shouldBe Batch
    row.patId shouldBe Some("pat-9")
    row.nodeId shouldBe end.rows.head.nodeId
    // The time past its first row's, 5 s, which usage adds to it.
    row.durationMs should be < 5000L
    StatementStopped.in(end.raised).map(_.failure.reason) shouldBe Some(s"access denied: $Refusal")
  }

  it should "read as one from the parse screen's marker, never from its words" in {
    val screened = lateEnd(
      nodeError(Screened),
      marker = ai.starlake.quack.edge.authz.NodeHandles.refusedMarker
    )
    screened.outcomes shouldBe List("ok" -> None, "denied" -> Some(Screened))
    screened.raised.getMessage shouldBe s"access denied: $Screened"
    // The same words from a user's error().
    val forged = lateEnd(nodeError(Screened))
    forged.outcomes shouldBe List("ok" -> None, "permanent" -> Some(Screened))
    forged.denials shouldBe Nil
  }

  it should "be a denial on the node that took the retry too" in {
    val end = lateEnd(
      nodeError(Refusal),
      firstTries =
        List(() => QuackResponse.Failed(QuackError.Transient("gone", notSent = true), 1L))
    )
    end.rows.map(_.status) shouldBe List("transient", "ok", "denied")
    end.rows.last.nodeId shouldBe end.rows(1).nodeId
    end.denials should have size 1
    StatementStopped.in(end.raised) should not be empty
  }

  it should "name in the access record the object the later statement was refused" in {
    import ai.starlake.quack.edge.authz.AccessLog
    val (minted, keys) = rulesKeys()
    val why            = AccessLog.Refusal(
      AccessLog.Rule.MissingGrant,
      List(AccessLog.RefusedObject("lake", "main", "secret", "table", "read", "read", None))
    )
    var log                      = Option.empty[AccessLog]
    val (router, journal, store) = setupWithJournal(
      stub = () =>
        QuackResponse.Ok(
          endingWith {
            // The manager's rules refuse the later statement while the first one's rows are read.
            log.foreach(_.refused(why))
            QuackWireError.Permanent(Refusal)
          },
          4L,
          () => ()
        ),
      recordAccess = true,
      keys = keys,
      node = Some(prelude => log = logOf(minted, prelude))
    )
    val answer = router
      .execute("late-2", "alice", poolKey, Batch, effectiveSet = Some(alice), recordAs = None)
      .unsafeRunSync()
      .toOption
      .get
    answer.rows.loadNextBatch() shouldBe true
    intercept[StatementStopped](answer.rows.loadNextBatch())
    answer.close()
    records(journal, store).takeRight(1) shouldBe
      List("denied" -> Some(AccessLog.refusedRecord(why)))
    // Nothing of it outlives the answer.
    log.get.refused(why)
    log.get.refusedRecord(AccessLog.Rule.Node) shouldBe NodeRecord
  }

  "an answer the node ends with another error" should "be recorded as failed, and raise it" in {
    val overflow = "Out of Range Error: Overflow in multiplication of INT32"
    val end      = lateEnd(nodeError(overflow), sql = "SELECT x * x FROM t")
    end.outcomes shouldBe List("ok" -> None, "permanent" -> Some(overflow))
    end.denials shouldBe Nil
    end.raised shouldBe QuackWireError.Permanent(overflow)
  }

  it should "be a transient failure when the node's connection was lost" in {
    val end = lateEnd(_ => QuackWireError.Transient("connection lost"))
    end.outcomes shouldBe List("ok" -> None, "transient" -> Some("connection lost"))
    end.raised shouldBe QuackWireError.Transient("connection lost")
  }

  it should "be an outage, not a denial, when no verdict could be had, and not one to retry in a batch" in {
    val outage = "Permission Error: QoD: authorization unavailable, retry"
    val end    = lateEnd(
      nodeError(outage),
      marker = ai.starlake.quack.edge.authz.NodeHandles.unavailableMarker
    )
    end.outcomes shouldBe List("ok" -> None, "permanent" -> Some(outage))
    end.denials shouldBe Nil
    StatementStopped.in(end.raised).map(_.failure) shouldBe Some(
      RouterFailure.BadRequest(s"permanent failure: $outage (${FlightSqlRouter.BatchNotRetried})")
    )
  }

  it should "be cancelled when the node was asked to interrupt it" in {
    lateEnd(nodeError("INTERRUPT Error: Interrupted!")).outcomes shouldBe
      List("ok" -> None, "cancelled" -> None)
  }

  it should "leave the row of a kill alone" in {
    val end = lateEnd(
      nodeError(Refusal),
      beforeEnd = router => router.registry.kill(router.registry.list().head.id) should not be empty
    )
    end.outcomes shouldBe List("ok" -> None)
    StatementStopped.in(end.raised).map(_.failure.reason) shouldBe Some(
      FlightSqlRouter.KilledReason
    )
  }

  it should "record nothing for a probe" in {
    lateEnd(nodeError(Refusal), recordExecution = false).rows shouldBe Nil
  }

  "an allowed statement" should "keep what was read to compute its file location" in {
    import ai.starlake.quack.edge.authz.DescribedObject
    def table(name: String) =
      DescribedObject("table", "read", "c", "ducklake", "main", name, Nil, None)
    val (minted, keys) = rulesKeys()
    val asked          = Iterator("lookup", "orders")
    val answers        = scala.collection.mutable.Queue[() => QuackResponse](
      () =>
        QuackResponse.Ok(
          TestArrow.readerFor("SELECT 's3://acme-etl/in/x.csv' AS location"),
          1L,
          () => ()
        ),
      defaultStub
    )
    val (router, journal, store) = setupWithJournal(
      stub = () => answers.dequeue()(),
      recordAccess = true,
      keys = keys,
      node =
        Some(p => logOf(minted, p).foreach(_.byGrants(alice, List(table(asked.next()) -> Nil))))
    )
    val evaluate: FlightSqlRouter.NodeSend[NodeRows] = (node, wrapped, _, _, principal, _) =>
      router.adapter.send(node, wrapped, principal, None).map {
        case QuackResponse.Ok(rows, ms, close) =>
          try
            NodeRows.read(rows).fold(NodeOutcome.Permanent(_, ms), NodeOutcome.Ok(_, ms, () => ()))
          finally close()
        case QuackResponse.Failed(e, ms) => NodeOutcome.Permanent(e.toString, ms)
      }
    val relay: FlightSqlRouter.NodeSend[Unit] = (node, wrapped, _, _, principal, _) =>
      router.adapter.send(node, wrapped, principal, None).map {
        case QuackResponse.Ok(_, ms, close) => NodeOutcome.Ok((), ms, close)
        case QuackResponse.Failed(e, ms)    => NodeOutcome.Permanent(e.toString, ms)
      }
    router
      .executeWith(
        "loc-1",
        "alice",
        poolKey,
        "SELECT * FROM read_csv('s3://acme-etl/in/' || 'x.csv')",
        Some(alice),
        relay,
        evaluate = Some(evaluate),
        purpose = ai.starlake.quack.edge.authz.DecidePurpose.Live,
        recordAs = None
      )
      .unsafeRunSync()
      .foreach(_.close())
    val List((status, record)) = records(journal, store): @unchecked
    status shouldBe "ok"
    record.get should include(""""table":"lookup"""")
    record.get should include(""""table":"orders"""")
  }

  it should "keep what a read ahead of it was allowed when that read fails" in {
    import ai.starlake.quack.edge.authz.DescribedObject
    val orders = DescribedObject("table", "read", "c", "ducklake", "main", "orders", Nil, None)
    val (minted, keys)           = rulesKeys()
    val (router, journal, store) = setupWithJournal(
      stub = () => QuackResponse.Failed(QuackError.Permanent("Invalid Input Error: 1=a"), 1L),
      recordAccess = true,
      keys = keys,
      node = Some(p => logOf(minted, p).foreach(_.byGrants(alice, List(orders -> Nil))))
    )
    val evaluate: FlightSqlRouter.NodeSend[NodeRows] = (node, wrapped, _, _, principal, _) =>
      router.adapter.send(node, wrapped, principal, None).map {
        case QuackResponse.Failed(QuackError.Permanent(e), ms) => NodeOutcome.Permanent(e, ms)
        case other                                             => fail(s"unexpected answer $other")
      }
    val relay: FlightSqlRouter.NodeSend[Unit] =
      (_, _, _, _, _, _) => fail("the summary ran after its columns could not be read")
    router
      .executeWith(
        "sum-1",
        "alice",
        poolKey,
        "SUMMARIZE orders",
        Some(alice),
        relay,
        evaluate = Some(evaluate),
        purpose = ai.starlake.quack.edge.authz.DecidePurpose.Live,
        recordAs = None
      )
      .unsafeRunSync()
      .isLeft shouldBe true
    val List((status, record)) = records(journal, store): @unchecked
    status shouldBe "permanent"
    record.get should include(""""table":"orders"""")
  }

  it should "keep what a first file location read when the second one is refused" in {
    import ai.starlake.quack.edge.authz.DescribedObject
    val lookup = DescribedObject("table", "read", "c", "ducklake", "main", "lookup", Nil, None)
    val (minted, keys) = rulesKeys()
    val answers        = scala.collection.mutable.Queue[() => QuackResponse](
      defaultStub,
      () =>
        QuackResponse.Ok(
          TestArrow.readerFor("SELECT 's3://acme-etl/in/x.csv' AS location"),
          1L,
          () => ()
        ),
      nodeRefusal
    )
    val sent                     = new java.util.concurrent.atomic.AtomicInteger
    val (router, journal, store) = setupWithJournal(
      stub = () => answers.dequeue()(),
      recordAccess = true,
      keys = keys,
      // BEGIN, the first location, the second: only the first location reads a table.
      node = Some { p =>
        if sent.incrementAndGet() == 2 then
          logOf(minted, p).foreach(_.byGrants(alice, List(lookup -> Nil)))
      }
    )
    val evaluate: FlightSqlRouter.NodeSend[NodeRows] = (node, wrapped, _, _, principal, _) =>
      router.adapter.send(node, wrapped, principal, None).map {
        case QuackResponse.Ok(rows, ms, close) =>
          try
            NodeRows.read(rows).fold(NodeOutcome.Permanent(_, ms), NodeOutcome.Ok(_, ms, () => ()))
          finally close()
        case QuackResponse.Failed(QuackError.Permanent(e), ms) => NodeOutcome.Permanent(e, ms)
        case QuackResponse.Failed(e, _)                        => fail(s"unexpected answer $e")
      }
    val relay: FlightSqlRouter.NodeSend[Unit] = (node, wrapped, _, _, principal, _) =>
      router.adapter.send(node, wrapped, principal, None).map {
        case QuackResponse.Ok(_, ms, close) => NodeOutcome.Ok((), ms, close)
        case QuackResponse.Failed(e, ms)    => NodeOutcome.Permanent(e.toString, ms)
      }
    def run(sql: String) = router
      .executeWith(
        "loc-2",
        "alice",
        poolKey,
        sql,
        Some(alice),
        relay,
        evaluate = Some(evaluate),
        failInTransaction = Some(_ => cats.effect.IO.unit),
        purpose = ai.starlake.quack.edge.authz.DecidePurpose.Live,
        recordAs = None
      )
      .unsafeRunSync()
    run("BEGIN").foreach(_.close())
    run(
      "SELECT * FROM read_csv('s3://acme-etl/in/' || 'x.csv'), " +
        "read_csv('s3://acme-etl/in/' || 'y.csv')"
    ).isLeft shouldBe true
    sent.get shouldBe 3
    val (status, record) = records(journal, store).last
    status shouldBe "denied"
    record.get should startWith("""{"refusal":{"rule":"node"}""")
    record.get should include(""""table":"lookup"""")
  }

  "a tenant's setting" should "decide whether its own statements are recorded" in
    // (server default, the tenant's setting, recorded)
    List(
      (false, None, false),
      (false, Some(true), true),
      (false, Some(false), false),
      (true, None, true),
      (true, Some(false), false),
      (true, Some(true), true)
    ).foreach { (default, setting, recorded) =>
      withClue(s"default=$default setting=$setting") {
        val sup = buildSupervisor()
        // Another tenant that records changes nothing for this one.
        sup.createTenant(Tenant("other")).unsafeRunSync()
        sup.setTenantAccessDecisions("other", Some(true)).unsafeRunSync()
        sup.setTenantAccessDecisions(poolKey.tenant, setting).unsafeRunSync()
        val (minted, keys) = rulesKeys()
        val logs           = scala.collection.mutable.ListBuffer.empty[Boolean]
        val answers        =
          scala.collection.mutable.Queue[() => QuackResponse](defaultStub, nodeRefusal)
        val (router, journal, store) = setupWithJournal(
          stub = () => answers.dequeue()(),
          recordAccess = default,
          keys = keys,
          node = Some { prelude =>
            val log = logOf(minted, prelude)
            logs += log.isDefined
            log.foreach(_.noGrantNeeded())
          },
          supervisor = Some(sup)
        )
        def run() = router
          .execute(
            "set-1",
            "alice",
            poolKey,
            "SELECT 1",
            effectiveSet = Some(alice),
            recordAs = None
          )
          .unsafeRunSync()
        run()
        run()
        records(journal, store) shouldBe List(
          "ok"     -> Option.when(recorded)("""{"decidedBy":"noGrantNeeded"}"""),
          "denied" -> Option.when(recorded)(NodeRecord)
        )
        // Off, the statement carries no log, so the node's verdict cache is left as it was.
        logs.toList shouldBe List(recorded, recorded)
      }
    }

  it should "apply to the next statement of a running router" in {
    val sup                      = buildSupervisor()
    val (router, journal, store) = setupWithJournal(supervisor = Some(sup))
    def run()                    = router
      .execute("set-2", "root", poolKey, "SELECT 1", effectiveSet = Some(root), recordAs = None)
      .unsafeRunSync()
    run()
    sup.setTenantAccessDecisions(poolKey.tenant, Some(true)).unsafeRunSync()
    run()
    sup.setTenantAccessDecisions(poolKey.tenant, None).unsafeRunSync()
    run()
    records(journal, store).map(_._2) shouldBe
      List(None, Some("""{"decidedBy":"superuser"}"""), None)
  }
}
