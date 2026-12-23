package ai.starlake.quack.edge.quack

import ai.starlake.quack.edge.*
import ai.starlake.quack.edge.adapter.*
import ai.starlake.quack.edge.auth.AuthenticationService
import ai.starlake.quack.edge.authz.HandleInspector
import ai.starlake.quack.edge.config.AuthenticationConfig
import ai.starlake.quack.edge.meta.MetadataFilterRewriter
import ai.starlake.quack.model.*
import ai.starlake.quack.ondemand.PoolSupervisor
import ai.starlake.quack.ondemand.rbac.{AuthorizedHandshake, EffectiveSet}
import ai.starlake.quack.ondemand.runtime.QuackBackend
import ai.starlake.quack.ondemand.state.{InMemoryControlPlaneStore, RbacUser, RoleColumnPolicy}
import ai.starlake.quack.ondemand.telemetry.EventJournal
import ai.starlake.quack.ondemand.telemetry.testkit.RecordingTelemetryStore
import ai.starlake.quack.spi.{ManagerEvent, ManagerEventSink}
import ai.starlake.quack.security.InMemoryAuthService
import ai.starlake.quack.split.*
import ai.starlake.quack.split.engine.{
  EnginePlan,
  EnginePlanned,
  EngineRunRequest,
  EngineRunning,
  ScheduleSpec,
  TpchStageGraphsSpec
}
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.net.URI
import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger
import scala.collection.concurrent.TrieMap
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.duration.*

/** The front door against a scripted node transport: every message type, the statement lifecycle
  * around the relayed node connection, and the policy, audit and kill hooks the pipeline provides.
  */
class QuackFrontDoorSpec extends AnyFlatSpec with Matchers:

  import QuackWire.*

  private val poolKey: PoolKey = PoolKey("acme", "acme_default", "sales")
  private val Token            = "tenant=acme&pool=sales&user=alice&password=pw"

  /** The metastore keys a DuckLake tenant-db needs; the initializer is stubbed, so none is used. */
  private val LakeMetastore = Map(
    "pgHost"     -> "localhost",
    "pgPort"     -> "5432",
    "pgUser"     -> "qod",
    "pgPassword" -> "pw",
    "schemaName" -> "main"
  )

  private def connResp(id: String)       = QuackTestFixtures.serializeSampleConnectionResponse(id)
  private def prepareResp(more: Boolean) =
    QuackTestFixtures.serializeSamplePrepareResponse(java.math.BigInteger.valueOf(5L), more, true)
  private def fetchResp(chunk: Boolean) = QuackTestFixtures.serializeSampleFetchResponse(chunk)
  private val success                   = encodeSuccess()

  /** How a session handle prelude starts, and the author-stamping statement the router sends as a
    * write's first PREPARE (`FlightSqlRouter.stampPrelude`).
    */
  private val HandlePrefix = "CALL system.main.qod_session('"
  private val StampPrefix  = "BEGIN; CALL ducklake_set_commit_message("

  /** Stands for a session handle in [[ScriptedTransport.shape]]: the handle itself never appears in
    * an assertion, so never in a failure message.
    */
  private val HandleMarker = "<session handle>"

  /** DuckDB 2.0's answer to every statement but ROLLBACK and COMMIT, a session handle's CALL
    * included, inside a transaction a failed statement aborted (as the 2.0.0 CLI answers).
    */
  private val TxAbortedError =
    "TransactionContext Error: Current transaction is aborted (please ROLLBACK)"

  /** How [[ScriptedTransport.statementTransportFailures]] fails a statement: a 5xx, after the node
    * received it.
    */
  private val StatementTransportError = "HTTP 503 from Quack node"

  /** The answer to a statement lost that way on its client transaction's link, and the fence's
    * until the client rolls back.
    */
  private val StatementLostAnswer =
    "transaction aborted: a statement could not run on the transaction's node connection " +
      s"($StatementTransportError); ROLLBACK to continue"

  /** A PREPARE a scripted node received: its SQL, the node (URI) it reached and the node connection
    * it rode.
    */
  private final case class Prepared(sql: String, uri: URI, connectionId: String):
    def isHandle: Boolean = sql.startsWith(HandlePrefix)
    def label: String     = if isHandle then HandleMarker else sql
    def verb: String      = sql.trim.takeWhile(_.isLetter).toUpperCase(java.util.Locale.ROOT)

  /** Plays a node: records every request as a decoded frame and answers by message type. A session
    * handle prelude (`CALL system.main.qod_session(...)`) is answered apart and kept out of
    * `posted`, so the sequence of `posted` frames is what it was before handles existed; every
    * PREPARE, the handles included, is listed in arrival order in `prepared`. `preludeError`
    * refuses the next `preludeRefusals` handles (all of them by default) and the node accepts them
    * again after that; `stampError` fails the author-stamping PREPARE only;
    * `statementTransportFailures` fails that many statement PREPAREs (never a handle) in transport,
    * once the node received them. `abortsTx` plays DuckDB's transactions on each node connection:
    * BEGIN opens one, COMMIT, ROLLBACK and DISCONNECT end it, and once a PREPARE failed inside it,
    * every PREPARE but ROLLBACK and COMMIT (which DuckDB runs as a ROLLBACK), a session handle
    * included, answers [[TxAbortedError]].
    */
  /** How a respawned node answers a connection of the process it replaced. */
  private final class DeadConnection extends RuntimeException("Invalid connection id")

  private final class ScriptedTransport extends QuackTransport:
    @volatile var prepareNeedsMore: Boolean       = false
    @volatile var prepareError: Option[String]    = None
    @volatile var preludeError: Option[String]    = None
    @volatile var preludeRefusals: Int            = Int.MaxValue
    @volatile var stampError: Option[String]      = None
    @volatile var statementTransportFailures: Int = 0
    @volatile var abortsTx: Boolean               = false
    @volatile var fetchChunksBeforeEnd: Int       = 1
    @volatile var fetchReply: Option[Array[Byte]] = None
    @volatile var dataReply: Option[Array[Byte]]  = None

    /** Runs once, while the next FETCH is with the node. */
    @volatile var duringFetch: Option[() => Unit] = None

    /** Fails every FETCH in transport. */
    @volatile var losesFetches: Boolean      = false
    val posted: ArrayBuffer[Frame]           = ArrayBuffer.empty
    val prepared: ArrayBuffer[Prepared]      = ArrayBuffer.empty
    val prepareUris: ArrayBuffer[URI]        = ArrayBuffer.empty
    @volatile var unreachablePorts: Set[Int] = Set.empty
    private val connections                  = new AtomicInteger(0)
    private val transactions                 = TrieMap.empty[String, Boolean] // id -> aborted
    private var fetchesServed                = 0
    def types: List[Int]                     = posted.toList.map(_.header.msgType)
    def preludes: List[String]               = prepared.toList.filter(_.isHandle).map(_.sql)

    /** Every PREPARE in arrival order, a session handle shown as [[HandleMarker]]. */
    def shape: List[String] = prepared.toList.map(_.label)

    /** Traffic after a successful handshake, which itself costs one probe connection (a
      * CONNECTION_REQUEST and a DISCONNECT) that takes node connection id NODE1.
      */
    def sinceHandshake: List[Frame]    = posted.toList.drop(2)
    def typesSinceHandshake: List[Int] = sinceHandshake.map(_.header.msgType)

    /** Told every PREPARE as it arrives, before the node answers it. */
    @volatile var onPrepare: Prepared => Unit = _ => ()

    /** The first PREPARE it matches is recorded and never answered (`hung` counts down). */
    @volatile var hangWhen: Prepared => Boolean = _ => false
    val hung                                    = new java.util.concurrent.CountDownLatch(1)

    def post(uri: URI, body: Array[Byte]): IO[Array[Byte]] = IO.defer {
      val hangs = frame(body).toOption
        .filter(_.header.msgType == Type.PrepareRequest)
        .flatMap(f => decodePrepareRequest(f).toOption.map(r => Prepared(r.sql, uri, "")))
        .exists(hangWhen)
      if hangs then
        IO {
          hangWhen = _ => false
          posted.synchronized(prepareUris += uri)
          hung.countDown()
        } *> IO.never
      else answer(uri, body)
    }

    /** Node connections whose process is gone: a respawned node refuses them. */
    @volatile var deadConnections: Set[String] = Set.empty

    /** Told every CANCEL_REQUEST before the node answers it. */
    @volatile var onCancel: () => Unit = () => ()

    /** Told every FETCH before the node answers it. */
    @volatile var onFetch: () => Unit = () => ()

    /** Node connection ids handed out so far. */
    def connectionIds: Set[String] = (1 to connections.get()).map(i => s"NODE$i").toSet

    private def answer(uri: URI, body: Array[Byte]): IO[Array[Byte]] = IO {
      if unreachablePorts.contains(uri.getPort) then
        throw new java.io.IOException(s"connection refused: ${uri.getPort}")
      val f    = frame(body).toOption.get
      val conn = f.header.connectionId
      if deadConnections.contains(conn) then
        posted.synchronized(posted += f)
        throw new DeadConnection
      val sent =
        if f.header.msgType != Type.PrepareRequest then None
        else decodePrepareRequest(f).toOption.map(r => Prepared(r.sql, uri, conn))
      posted.synchronized(sent.foreach(prepared += _))
      sent.foreach(onPrepare)
      // An aborted transaction refuses the statement before anything else looks at it.
      val aborted = sent
        .filter(p => abortsTx && transactions.get(conn).contains(true))
        .filterNot(p => p.verb == "ROLLBACK" || p.verb == "COMMIT")
        .map(_ => encodeError(TxAbortedError))
      val resp = sent.filter(_.isHandle) match
        case Some(_) =>
          aborted.getOrElse {
            val refusal = posted.synchronized {
              preludeError.filter(_ => preludeRefusals > 0).map { m =>
                preludeRefusals -= 1
                encodeError(m)
              }
            }
            refusal.getOrElse(prepareResp(false))
          }
        case None =>
          posted.synchronized(posted += f)
          f.header.msgType match
            case Type.ConnectionRequest => connResp(s"NODE${connections.incrementAndGet()}")
            case Type.PrepareRequest    =>
              posted.synchronized(prepareUris += uri)
              fetchesServed = 0
              val lost = posted.synchronized {
                val fails = statementTransportFailures > 0
                if fails then statementTransportFailures -= 1
                fails
              }
              if lost then throw QuackWireError.Transient(StatementTransportError)
              val failure =
                if sent.exists(_.sql.startsWith(StampPrefix)) then stampError.orElse(prepareError)
                else prepareError
              aborted.getOrElse(failure.map(encodeError).getOrElse(prepareResp(prepareNeedsMore)))
            case Type.FetchRequest =>
              val during = duringFetch
              duringFetch = None
              during.foreach(_())
              fetchesServed += 1
              onFetch()
              if losesFetches then throw QuackWireError.Transient(StatementTransportError)
              fetchReply.getOrElse(
                if fetchesServed <= fetchChunksBeforeEnd then fetchResp(true) else fetchResp(false)
              )
            // Refused, so a spec shows the interrupt is best effort: a node that refuses it still
            // gets its DISCONNECT.
            case Type.CancelRequest =>
              onCancel()
              encodeError("Unsupported message type for server")
            case Type.DataRequest => dataReply.getOrElse(success)
            case _                => success
      if abortsTx then track(f, sent, resp)
      resp
    }

    /** The transaction of the node connection `f` rode, after the node answered `resp`. */
    private def track(f: Frame, sent: Option[Prepared], resp: Array[Byte]): Unit =
      val conn = f.header.connectionId
      if f.header.msgType == Type.Disconnect then transactions.remove(conn)
      sent.foreach { p =>
        // A failure inside a transaction aborts it (DuckDB spares a parse error, which no case
        // here plays), a refused session handle included: the Permission Error qod-node raises
        // at bind aborts it too.
        if messageType(resp) == Type.ErrorResponse then
          transactions.updateWith(conn)(_.map(_ => true))
        else if p.verb == "BEGIN" then transactions.put(conn, false)
        else if p.verb == "COMMIT" || p.verb == "ROLLBACK" then transactions.remove(conn)
      }

  private final case class Fixture(
      door: QuackFrontDoor,
      router: FlightSqlRouter,
      transport: ScriptedTransport,
      sessions: QuackSessionRegistry,
      journal: EventJournal,
      store: RecordingTelemetryStore,
      events: ArrayBuffer[ManagerEvent],
      nodes: List[RunningNode],
      tracker: NodeLoadTracker
  )

  private def setup(
      superuser: Boolean = false,
      withAdmin: Boolean = false,
      ttlSec: Long = 3600,
      maxConcurrent: Int = 0,
      stamping: Boolean = false,
      auth: AuthenticationService = InMemoryAuthService.acceptingAnyPassword(),
      drainTimeout: FiniteDuration = 10.seconds,
      /** Runs once the router holds the pool snapshot it picks from, before it picks: a teardown
        * that starts draining there plays the race of a route chosen just before the drain.
        */
      beforePick: NodeLoadTracker => Unit = _ => (),
      /** Told every manager event as it is emitted, on the emitting fiber. */
      onEvent: ManagerEvent => Unit = _ => (),
      /** The column policies the session's principal holds. */
      columnPolicies: List[RoleColumnPolicy] = Nil,
      /** Managed object storage, as Main hands it to the supervisor. */
      managedStore: Option[ai.starlake.quack.ManagedObjectStoreConfig] = None,
      statementTimeout: Option[FiniteDuration] = None,
      /** Splits every statement, and runs it with this. */
      splitRunner: Option[EngineRunning] = None
  ): Fixture =
    val backend = new QuackBackend:
      def allowsLocalFiles = true

      private val n          = TrieMap.empty[String, RunningNode]
      private val spawns     = new AtomicInteger(0)
      def start(s: NodeSpec) = IO {
        val r = RunningNode(
          s.nodeId,
          s.poolKey,
          s.role,
          "127.0.0.1",
          // Each spawn is a new process, as on a real backend: a port and a start time of its own,
          // under the node id it replaces when it is a respawn.
          21800 + spawns.get(),
          "nodetok",
          Some(1L),
          None,
          Instant.EPOCH.plusSeconds(spawns.getAndIncrement().toLong),
          maxConcurrent = s.maxConcurrent
        )
        n.put(s.nodeId, r); r
      }
      def stop(key: PoolKey, id: String) = IO { n.remove(id); () }
      def isAlive(id: String)            = n.contains(id)
      def discoverExisting()             = IO.pure(n.values.toList)
      def cleanup()                      = IO(n.clear())
    val tracker = new NodeLoadTracker(unchecked = NodeLoadTracker.Unchecked.Routed)
    // The author stamp applies to DuckLake pools only. Creating a DuckLake tenant-db runs a catalog
    // initializer, which must never reach a Postgres from a unit spec.
    val sup = new PoolSupervisor(
      backend,
      tracker,
      new InMemoryControlPlaneStore(),
      duckLakeInitializer = (_, _, _) => (),
      drainTimeout = drainTimeout,
      managedStore = managedStore
    )
    sup.createTenant(Tenant(poolKey.tenant)).unsafeRunSync()
    val (kind, metastore, dataPath) =
      if stamping then (TenantDbKind.DuckLake, LakeMetastore, "/data/acme_default")
      else (TenantDbKind.InMemory, Map.empty[String, String], "")
    sup
      .createTenantDb(
        poolKey.tenant,
        poolKey.tenantDb,
        kind,
        metastore,
        dataPath,
        writerTrusted = true
      )
      .unsafeRunSync()
    sup
      .createPool(poolKey, RoleDistribution(0, 0, 2), maxConcurrentPerNode = maxConcurrent)
      .unsafeRunSync()
    val store                  = new RecordingTelemetryStore
    val journal                = new EventJournal(store)
    val events                 = ArrayBuffer.empty[ManagerEvent]
    val sink: ManagerEventSink = e =>
      onEvent(e)
      events.synchronized(events += e)
    val client =
      new QuackHttpClient(TestArrow.sharedAllocator)
    val router = new FlightSqlRouter(
      sup,
      new SessionRegistry,
      tracker,
      new QuackHttpAdapter(client, tracker, ai.starlake.quack.edge.authz.NodeKeys.ephemeral()),
      journal = journal,
      stampWrites = stamping,
      events = sink,
      adminExecutor =
        if withAdmin then Some(new ai.starlake.quack.edge.admin.AdminStatementExecutor(sup))
        else None,
      metadataFilterRewriter = new MetadataFilterRewriter(enabled = true),
      protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled,
      refsConfigFor = _ =>
        beforePick(tracker)
        ai.starlake.acl.model.Config.forDuckDB(None, None)
      ,
      // The nodes answer through the scripted transport, never the adapter's client, so the wake
      // hold's readiness probe would never see them answer: a respawned node is ready at once.
      nodeAnswers = Some(_ => IO.pure(true)),
      statementTimeout = statementTimeout,
      splitDecisions = splitRunner.fold(SplitDecisions.Off)(_ => SplitsEverything),
      splitRunner = splitRunner.getOrElse(EngineRunning.Off)
    )
    // A tenant-less row binds as a superuser only when its kind is admin (the gate refuses any other).
    val user = RbacUser(
      "u-1",
      if superuser then None else Some("t-1"),
      "alice",
      kind = if superuser then "admin" else "user"
    )
    val eff       = EffectiveSet(user, Nil, Nil, Nil, Nil, columnPolicies = columnPolicies)
    val handshake = new EdgeHandshake(
      auth,
      lookupPool = (t, p) =>
        sup.findPoolKeyByTenantAndPoolName(t, p).map(_.tenantDb).toRight(s"pool '$p' not found"),
      resolveTenant = raw => sup.getTenant(raw),
      authorize = _ => Right(AuthorizedHandshake(poolKey, "t-1", "p-1", user, eff)),
      versions = sup.policyVersions,
      sessionLookup = _ => ai.starlake.quack.ondemand.api.SessionTokenStore.LookupResult.Invalid,
      audit = ai.starlake.quack.ondemand.telemetry.HandshakeAudit.noop
    )
    val transport = new ScriptedTransport
    val sessions  = new QuackSessionRegistry(sessionTtlSec = ttlSec, maxHeartbeatSec = 3600)
    val door      = new QuackFrontDoor(router, handshake, sessions, transport, sink, "test")
    Fixture(
      door,
      router,
      transport,
      sessions,
      journal,
      store,
      events,
      sup.get(poolKey).get.nodes,
      tracker
    )

  private def hello(token: String) =
    ConnectionRequest(token, "v2.0.0", "osx_arm64", 3L, 3L, "qod-test", 0L)

  private def connect(fx: Fixture, token: String = Token): String =
    val resp = fx.door.handle(encodeConnectionRequest(hello(token), 1L)).unsafeRunSync()
    messageType(resp) shouldBe Type.ConnectionResponse
    decodeConnectionResponse(resp).toOption.get._1

  private def prepare(fx: Fixture, connId: String, sql: String): Array[Byte] =
    fx.door
      .handle(encodePrepareRequest(connId, 3L, PrepareRequest(sql, None, None)))
      .unsafeRunSync()

  private def fetch(fx: Fixture, connId: String): Array[Byte] =
    fx.door.handle(encodeFetchRequest(connId, 3L, Hugeint(0L, 5L), 1L)).unsafeRunSync()

  private def bare(msgType: Int, connId: String): Array[Byte] =
    encodeHeader(Header(msgType, connId, InvalidIndex)) ++ Array[Byte](-1, -1)

  private def errorText(resp: Array[Byte]): String =
    messageType(resp) shouldBe Type.ErrorResponse
    decodeErrorMessage(resp).toOption.get

  "CONNECTION_REQUEST" should "bind a session and answer the client's protocol version" in:
    val fx          = setup()
    val resp        = fx.door.handle(encodeConnectionRequest(hello(Token), 1L)).unsafeRunSync()
    val (connId, r) = decodeConnectionResponse(resp).toOption.get
    connId should have length 32
    r.quackVersion shouldBe 3L
    r.serverPlatform shouldBe "quack-on-demand"
    fx.sessions.get(connId).map(_.bound.user) shouldBe Some("alice")
    fx.events.toList should contain(ManagerEvent.SessionOpened("acme", "alice", "quack"))
    // The version probe opened and closed one node connection with the client's own hello.
    fx.transport.types shouldBe List(Type.ConnectionRequest, Type.Disconnect)
    decodeConnectionRequest(fx.transport.posted(0)).toOption.get shouldBe
      hello(Token).copy(authString = "nodetok")

  it should "refuse every client when no authenticator is configured" in:
    val fx = setup(auth =
      new AuthenticationService(AuthenticationConfig.disabled, "x", lockoutStore = None)
    )
    errorText(fx.door.handle(encodeConnectionRequest(hello(Token), 1L)).unsafeRunSync()) should
      include("no authenticator is configured")
    fx.sessions.size shouldBe 0
    fx.transport.types shouldBe Nil

  it should "refuse a malformed token without touching the auth chain" in:
    val fx = setup()
    errorText(fx.door.handle(encodeConnectionRequest(hello("garbage"), 1L)).unsafeRunSync()) should
      include("Authentication failed")
    fx.sessions.size shouldBe 0

  it should "refuse an unknown pool" in:
    val fx   = setup()
    val resp = fx.door
      .handle(encodeConnectionRequest(hello("tenant=acme&pool=nope&user=u&password=p"), 1L))
      .unsafeRunSync()
    errorText(resp) should include("not found")

  it should "refuse a DuckDB 1.5 client with a clear message" in:
    val fx  = setup()
    val old = ConnectionRequest(Token, "v1.5.6", "osx_arm64", 1L, 1L, "", 0L)
    errorText(fx.door.handle(encodeConnectionRequest(old, 1L)).unsafeRunSync()) should
      include("requires a DuckDB 2.0 client")
    fx.sessions.size shouldBe 0

  it should "refuse a client whose range stops short of Quack v3 before authenticating" in:
    val fx  = setup()
    val old = ConnectionRequest("garbage", "v1.5.6", "osx_arm64", 1L, 2L, "", 0L)
    val msg = errorText(fx.door.handle(encodeConnectionRequest(old, 1L)).unsafeRunSync())
    msg shouldBe QuackFrontDoor.clientVersionMessage(old)
    msg should include("v1.5.6")
    fx.transport.posted shouldBe empty

  "PREPARE_REQUEST" should "relay the node's response bytes verbatim through the pipeline" in:
    val fx     = setup()
    val connId = connect(fx)
    val resp   = prepare(fx, connId, "SELECT 1")
    resp shouldBe prepareResp(false)
    val t = fx.transport
    t.typesSinceHandshake shouldBe List(
      Type.ConnectionRequest,
      Type.PrepareRequest,
      Type.Disconnect
    )
    decodeConnectionRequest(t.sinceHandshake(0)).toOption.get.authString shouldBe "nodetok"
    val sent = decodePrepareRequest(t.sinceHandshake(1)).toOption.get.sql
    sent shouldBe "USE memory.main; SELECT 1"
    t.sinceHandshake(1).header.connectionId shouldBe "NODE2"
    fx.sessions.get(connId).get.current.get() shouldBe None
    val rec = fx.router.history.snapshot(10).head
    rec.status shouldBe "ok"
    rec.sql shouldBe "SELECT 1"
    rec.user shouldBe "alice"

  it should "keep the node connection while more batches are pending and release it on the terminal fetch" in:
    val fx = setup()
    fx.transport.prepareNeedsMore = true
    val connId = connect(fx)
    prepare(fx, connId, "SELECT * FROM big") shouldBe prepareResp(true)
    fx.transport.types.last shouldBe Type.PrepareRequest
    fx.sessions.get(connId).get.current.get().isDefined shouldBe true
    fetch(fx, connId) shouldBe fetchResp(true)
    fx.transport.posted.last.header shouldBe Header(Type.FetchRequest, "NODE2", 3L)
    fetch(fx, connId) shouldBe fetchResp(false)
    // The link stays open past the terminal response: the client fetches ahead from several
    // threads, and a late fetch must still reach the node (which answers it empty)
    // rather than a closed link. The sweeper releases the drained statement after a grace.
    fx.transport.types.last shouldBe Type.FetchRequest
    fx.sessions.get(connId).get.current.get().isDefined shouldBe true
    fx.door.sweep(Instant.now().plusSeconds(10)).unsafeRunSync()
    fx.transport.types.last shouldBe Type.Disconnect
    fx.sessions.get(connId).get.current.get() shouldBe None

  it should "answer a fetch with no live statement like a node does" in:
    val fx     = setup()
    val connId = connect(fx)
    errorText(fetch(fx, connId)) shouldBe "Result has been closed"

  it should "supersede a still-open statement" in:
    val fx = setup()
    fx.transport.prepareNeedsMore = true
    val connId = connect(fx)
    prepare(fx, connId, "SELECT 1")
    prepare(fx, connId, "SELECT 2")
    // The superseded statement may still produce on its node: it is interrupted there first
    // (GHSA-5px6-7m8w-p99q).
    fx.transport.typesSinceHandshake shouldBe List(
      Type.ConnectionRequest,
      Type.PrepareRequest,
      Type.CancelRequest,
      Type.Disconnect,
      Type.ConnectionRequest,
      Type.PrepareRequest
    )

  it should "report a node's authorization refusal as an ERROR_RESPONSE journaled as a denial" in:
    val fx     = setup()
    val connId = connect(fx)
    fx.transport.prepareError = Some("Permission Error: QoD: user:alice lacks grants on secret")
    errorText(prepare(fx, connId, "SELECT * FROM secret")) should include(
      "QoD: user:alice lacks grants on secret"
    )
    fx.transport.prepareError = None
    fx.journal.drainNow()
    fx.store.events.map(e => (e.origin, e.outcome)).toList shouldBe List(("quack", "denied"))

  "a FETCH's node error" should "reach a policy holder without the excerpt, others as sent" in:
    // A policy holder's statement is the gateway's rewrite, which DuckDB's excerpt would quote.
    val mask = RoleColumnPolicy("cp-1", "r-1", "*", "*", "t", "email", "mask", Some("'***'"))
    val head = "Binder Error: Referenced column \"nonexist\" not found in FROM clause!"
    val err  = encodeError(
      s"$head\n\nLINE 1: ...FROM t AS __qod_rls WHERE region = 'EU') AS t WHERE nonexist = 1\n" +
        "                                                         ^^^^^^^^"
    )
    def fetched(policies: List[RoleColumnPolicy]): Array[Byte] =
      val fx = setup(columnPolicies = policies)
      fx.transport.prepareNeedsMore = true
      val connId = connect(fx)
      prepare(fx, connId, "SELECT 1") shouldBe prepareResp(true)
      fx.transport.fetchReply = Some(err)
      val resp = fetch(fx, connId)
      fx.sessions.get(connId).get.current.get() shouldBe None
      resp
    errorText(fetched(List(mask))) shouldBe head
    fetched(Nil) shouldBe err

  it should "name the display bucket to a session that is not a superuser's, the real one else" in:
    val cfg = ai.starlake.quack.ManagedObjectStoreConfig(
      enabled = true,
      endpoint = "http://127.0.0.1:19000",
      bucket = "qod-managed"
    )
    val err = encodeError(
      "IO Error: HTTP GET error on 'http://127.0.0.1:19000/qod-managed/acme_x-1/f.parquet'"
    )
    def fetched(superuser: Boolean): Array[Byte] =
      val fx = setup(superuser = superuser, managedStore = Some(cfg))
      fx.transport.prepareNeedsMore = true
      val connId = connect(fx)
      prepare(fx, connId, "SELECT 1") shouldBe prepareResp(true)
      fx.transport.fetchReply = Some(err)
      fetch(fx, connId)
    errorText(fetched(superuser = false)) shouldBe
      "IO Error: HTTP GET error on 's3://managed-storage/acme_x-1/f.parquet'"
    fetched(superuser = true) shouldBe err

  it should "leave in a relayed error what the statement wrote, a correct guess like a wrong one" in:
    val cfg = ai.starlake.quack.ManagedObjectStoreConfig(
      enabled = true,
      endpoint = "http://127.0.0.1:19000",
      bucket = "qod-managed"
    )
    for guess <- List("s3://qod-managed/x", "s3://not-it-at/x", "qod-managed") do
      val sql  = s"SELECT CAST('$guess' AS INT)"
      val echo = s"Conversion Error: Could not convert string '$guess' to INT32\n\nLINE 1: $sql"
      val fx   = setup(managedStore = Some(cfg))
      fx.transport.prepareNeedsMore = true
      val connId = connect(fx)
      prepare(fx, connId, sql) shouldBe prepareResp(true)
      fx.transport.fetchReply = Some(encodeError(echo))
      withClue(guess)(errorText(fetch(fx, connId)) shouldBe echo)

  it should "name the display bucket in a PREPARE's node error to a session that is not a superuser's" in:
    val cfg    = ai.starlake.quack.ManagedObjectStoreConfig(enabled = true, bucket = "qod-managed")
    val fx     = setup(managedStore = Some(cfg))
    val connId = connect(fx)
    fx.transport.prepareError = Some("IO Error: cannot open s3://qod-managed/acme_x-1/f.parquet")
    val text = errorText(prepare(fx, connId, "SELECT 1"))
    text should include("s3://managed-storage/acme_x-1/f.parquet")
    text should not include "qod-managed"

  it should "reach a policy holder without the offsets its extra info carries, others as sent" in:
    // Under errors_as_json a node's error keeps `position` and `location`, offsets into the
    // rewrite, in its extra info (field 3), which the fetch relay copies.
    val mask = RoleColumnPolicy("cp-1", "r-1", "*", "*", "t", "email", "mask", Some("'***'"))
    def str(v: String): Array[Byte] =
      val b = v.getBytes("UTF-8")
      b.length.toByte +: b
    def entry(k: String, v: String): Array[Byte] =
      Array[Byte](0, 0) ++ str(k) ++ Array[Byte](1, 0) ++ str(v) ++ Array[Byte](-1, -1)
    def withExtraInfo(entries: List[Array[Byte]]): Array[Byte] =
      encodeHeader(Header(Type.ErrorResponse, "", InvalidIndex)) ++
        Array[Byte](1, 0) ++ str("Referenced column \"nonexist\" not found") ++
        Array[Byte](2, 0) ++ str("Binder") ++
        Array[Byte](3, 0, entries.length.toByte) ++ entries.flatten ++ Array[Byte](-1, -1)
    val subtype = entry("error_subtype", "COLUMN_NOT_FOUND")
    val err     = withExtraInfo(
      List(entry("location", "[97,8]"), subtype, entry("position", "97"), entry("name", "nonexist"))
    )
    def fetched(policies: List[RoleColumnPolicy]): Array[Byte] =
      val fx = setup(columnPolicies = policies)
      fx.transport.prepareNeedsMore = true
      val connId = connect(fx)
      prepare(fx, connId, "SELECT 1") shouldBe prepareResp(true)
      fx.transport.fetchReply = Some(err)
      val resp = fetch(fx, connId)
      fx.sessions.get(connId).get.current.get() shouldBe None
      resp
    fetched(List(mask)).toList shouldBe
      withExtraInfo(List(subtype, entry("name", "nonexist"))).toList
    fetched(Nil) shouldBe err

  it should "answer a policy holder a fixed text, never the bytes, when it cannot read them" in:
    val mask = RoleColumnPolicy("cp-1", "r-1", "*", "*", "t", "email", "mask", Some("'***'"))
    // An ERROR_RESPONSE whose field 9, unknown to this build, holds the statement's text.
    val secret     = "LINE 1: SELECT 'SECRET'".getBytes("UTF-8")
    val unreadable = encodeHeader(Header(Type.ErrorResponse, "", InvalidIndex)) ++
      Array[Byte](9, 0, secret.length.toByte) ++ secret ++ Array[Byte](-1, -1)
    def fetched(policies: List[RoleColumnPolicy]): Array[Byte] =
      val fx = setup(columnPolicies = policies)
      fx.transport.prepareNeedsMore = true
      val connId = connect(fx)
      prepare(fx, connId, "SELECT 1") shouldBe prepareResp(true)
      fx.transport.fetchReply = Some(unreadable)
      fetch(fx, connId)
    val held = fetched(List(mask))
    errorText(held) shouldBe ai.starlake.quack.edge.policy.StatementExcerpt.Unreadable
    new String(held, "UTF-8") should not include "SECRET"
    fetched(Nil) shouldBe unreadable

  it should "relay a client data scan, which only the front door can feed" in:
    // The front door is the one edge that relays SEND_DATA, so it alone lets a DuckDB 2.0
    // client's scan_data_from_quack_client INSERT reach a node (clientDataScanRefusal).
    val fx     = setup()
    val connId = connect(fx)
    val insert = "INSERT INTO orders SELECT * FROM scan_data_from_quack_client(" +
      "'0f8e2c3a-1b2c-4d5e-8f90-0123456789ab', NULL::STRUCT(a INTEGER), ordered := true)"
    prepare(fx, connId, insert) shouldBe prepareResp(false)
    fx.transport.prepared.toList
      .map(_.sql)
      .exists(_.contains("scan_data_from_quack_client")) shouldBe
      true

  it should "answer an unknown connection id like a node does" in:
    val fx = setup()
    errorText(prepare(fx, "NOPE", "SELECT 1")) shouldBe "Invalid connection id"

  it should "render an admin-dialect result through a node instead of encoding chunks" in:
    val fx     = setup(superuser = true, withAdmin = true)
    val connId = connect(fx)
    prepare(fx, connId, "CREATE ROLE analysts") shouldBe prepareResp(false)
    val rendered = decodePrepareRequest(fx.transport.sinceHandshake(1)).toOption.get.sql
    rendered should include("VALUES")
    rendered should include("'ok'")
    rendered should include("status")

  private def nonceOf(handleSql: String): String =
    HandleInspector.payload(handleSql).hcursor.get[String]("nonce").toOption.get

  "a relayed statement" should "follow a session handle for the session's principal on its node" in:
    val fx     = setup()
    val connId = connect(fx)
    messageType(prepare(fx, connId, "SELECT 1")) shouldBe Type.PrepareResponse
    fx.transport.preludes.size shouldBe 1
    val handle  = fx.transport.prepared.head
    val payload = HandleInspector.payload(handle.sql)
    payload.hcursor.downField("principal").get[String]("id") shouldBe Right("u-1")
    // Minted for the node the statement went to, not for just any node of the pool, and sent over
    // that node's connection.
    payload.hcursor.get[String]("node") shouldBe Right(lastPrepareNode(fx))
    handle.uri shouldBe fx.transport.prepareUris.last

  it should "answer an error, relaying nothing, when every node refuses the handle" in:
    val fx     = setup()
    val connId = connect(fx)
    fx.transport.preludeError = Some("qod-node: session handle refused: handle MAC does not verify")
    val resp = prepare(fx, connId, "SELECT 1")
    messageType(resp) shouldBe Type.ErrorResponse
    errorText(resp) should include("session handle")
    fx.transport.sinceHandshake.exists(_.header.msgType == Type.PrepareRequest) shouldBe false

  "a transaction's link" should "follow a fresh session handle with BEGIN, a statement and COMMIT" in:
    val fx     = setup()
    val connId = connect(fx)
    prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
    prepare(fx, connId, "SELECT 1") shouldBe prepareResp(false)
    prepare(fx, connId, "COMMIT") shouldBe prepareResp(false)
    val t = fx.transport
    t.shape shouldBe List(
      HandleMarker,
      "BEGIN",
      HandleMarker,
      "USE memory.main; SELECT 1",
      HandleMarker,
      "COMMIT"
    )
    // One node connection carried all three, and each PREPARE had a handle of its own.
    t.typesSinceHandshake.count(_ == Type.ConnectionRequest) shouldBe 1
    t.prepared.toList.map(_.uri).distinct.size shouldBe 1
    val handles = t.prepared.toList.filter(_.isHandle).map(h => HandleInspector.payload(h.sql))
    handles.map(_.hcursor.get[String]("nonce")).distinct.size shouldBe 3
    handles.map(_.hcursor.get[String]("node")).distinct.size shouldBe 1
    handles.map(_.hcursor.downField("principal").get[String]("id")).distinct shouldBe
      List(Right("u-1"))

  /** Each frame posted since `from`, by message type and node connection id. */
  private def postedSince(fx: Fixture, from: Int): List[(Int, String)] =
    fx.transport.posted.toList.drop(from).map(p => (p.header.msgType, p.header.connectionId))

  /** The node holding the session's transaction link. */
  private def txNode(fx: Fixture, connId: String): String =
    fx.sessions.get(connId).flatMap(_.txLink.get()).map(_._1).getOrElse(fail("no transaction"))

  "a refused handle inside a transaction" should "relay nothing, end the transaction and leave the node healthy" in:
    val fx     = setup()
    val connId = connect(fx)
    prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
    val node     = txNode(fx, connId)
    val posted   = fx.transport.posted.size
    val prepared = fx.transport.prepared.size
    fx.transport.preludeError = Some("qod-node: session handle refused: handle MAC does not verify")
    fx.transport.preludeRefusals = 1
    val refusal = "transaction aborted: the node refused the statement's session handle " +
      "(qod-node: session handle refused: handle MAC does not verify); ROLLBACK to continue"
    errorText(prepare(fx, connId, "SELECT 1")) shouldBe refusal
    // The refused handle was the only PREPARE the node saw: the statement itself was not relayed,
    // and the transaction's link was DISCONNECTed, which rolls the transaction back.
    fx.transport.prepared.toList.drop(prepared).map(_.isHandle) shouldBe List(true)
    postedSince(fx, posted) shouldBe List((Type.Disconnect, "NODE2"))
    // A Permanent failure: nothing is booked against the node (its own health probe judges it),
    // and the router no longer holds the transaction.
    fx.tracker.snapshot(node).healthy shouldBe true
    fx.router.sessions.get(connId).get.txOpen shouldBe false
    fx.sessions.get(connId).get.txLink.get() shouldBe None
    // The session is fenced until the client rolls back, and runs on after it.
    errorText(prepare(fx, connId, "SELECT 2")) shouldBe refusal
    prepare(fx, connId, "ROLLBACK") shouldBe prepareResp(false)
    prepare(fx, connId, "SELECT 3") shouldBe prepareResp(false)

  "a refused handle outside a transaction" should "stay transient and go to another node" in:
    val fx     = setup()
    val connId = connect(fx)
    fx.transport.preludeError = Some("qod-node: session handle refused: handle expired")
    fx.transport.preludeRefusals = 1
    prepare(fx, connId, "SELECT 1") shouldBe prepareResp(false)
    val refusedOn = fx.transport.prepared.head.uri.getPort
    val refused   = fx.nodes.find(_.port == refusedOn).map(_.nodeId).get
    // A fresh connection is never inside an aborted transaction, so the refusal is the node's
    // problem: booked as a transient failure, and the router took the statement elsewhere.
    lastPrepareNode(fx) should not be refused
    fx.tracker.snapshot(refused).healthy shouldBe false
    fx.tracker.snapshot(lastPrepareNode(fx)).healthy shouldBe true
    // The refusing node's link was released with no statement sent on it.
    fx.transport.typesSinceHandshake shouldBe List(
      Type.ConnectionRequest,
      Type.Disconnect,
      Type.ConnectionRequest,
      Type.PrepareRequest,
      Type.Disconnect
    )

  "a transport failure inside a transaction" should "end the transaction and send nothing elsewhere" in:
    val fx     = setup()
    val connId = connect(fx)
    prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
    val node     = txNode(fx, connId)
    val posted   = fx.transport.posted.size
    val prepared = fx.transport.prepared.size
    fx.transport.statementTransportFailures = 1
    val answer = StatementLostAnswer
    errorText(prepare(fx, connId, "INSERT INTO t VALUES (1)")) shouldBe answer
    // The handle and the write went out on the transaction's connection, and nothing went to
    // another node: the fence keeps every later statement off a fresh link, where it would run
    // outside the client's transaction. The link was DISCONNECTed, which rolls the node's
    // transaction back.
    val sent = fx.transport.prepared.toList.drop(prepared)
    sent.map(p => (p.connectionId, p.isHandle)) shouldBe List(("NODE2", true), ("NODE2", false))
    sent(1).sql should include("INSERT INTO t VALUES (1)")
    postedSince(fx, posted) shouldBe List(
      (Type.PrepareRequest, "NODE2"),
      (Type.Disconnect, "NODE2")
    )
    // Permanent: nothing booked against the node, and the router no longer holds the transaction.
    fx.tracker.snapshot(node).healthy shouldBe true
    fx.router.sessions.get(connId).get.txOpen shouldBe false
    fx.sessions.get(connId).get.txLink.get() shouldBe None
    // Fenced, with nothing sent, until the client rolls back; its ROLLBACK is a genuine response
    // from a fresh link, and the session runs on.
    val fenced = fx.transport.prepared.size
    errorText(prepare(fx, connId, "INSERT INTO t VALUES (2)")) shouldBe answer
    fx.transport.prepared.size shouldBe fenced
    prepare(fx, connId, "ROLLBACK") shouldBe prepareResp(false)
    fx.transport.shape.takeRight(4) shouldBe List(HandleMarker, "BEGIN", HandleMarker, "ROLLBACK")
    fx.sessions.get(connId).get.txAborted.get() shouldBe None
    prepare(fx, connId, "SELECT 3") shouldBe prepareResp(false)

  "a COMMIT lost in transport" should "be answered as of unknown outcome, not as aborted" in:
    val fx     = setup()
    val connId = connect(fx)
    prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
    prepare(fx, connId, "INSERT INTO t VALUES (1)") shouldBe prepareResp(false)
    val node     = txNode(fx, connId)
    val posted   = fx.transport.posted.size
    val prepared = fx.transport.prepared.size
    fx.transport.statementTransportFailures = 1
    // The COMMIT went out after its handle and its answer was lost: it may have run, so the client
    // is told neither that the transaction aborted nor that nothing was committed.
    errorText(prepare(fx, connId, "COMMIT")) shouldBe
      "the transaction's outcome is unknown: its node connection failed during COMMIT " +
      s"($StatementTransportError); check the data before retrying"
    val sent = fx.transport.prepared.toList.drop(prepared)
    sent.map(p => (p.connectionId, p.label)) shouldBe
      List(("NODE2", HandleMarker), ("NODE2", "COMMIT"))
    // Nothing went to another node, and the transaction's link was DISCONNECTed.
    postedSince(fx, posted) shouldBe List(
      (Type.PrepareRequest, "NODE2"),
      (Type.Disconnect, "NODE2")
    )
    // The COMMIT ended the transaction on the client's side whatever the node did: there is no
    // fence to roll back from, nothing is booked against the node, and the session runs on.
    fx.tracker.snapshot(node).healthy shouldBe true
    fx.router.sessions.get(connId).get.txOpen shouldBe false
    fx.sessions.get(connId).get.txLink.get() shouldBe None
    fx.sessions.get(connId).get.txAborted.get() shouldBe None
    prepare(fx, connId, "SELECT 3") shouldBe prepareResp(false)

  it should "keep the aborted answer when its own session handle fails" in:
    val fx     = setup()
    val connId = connect(fx)
    prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
    prepare(fx, connId, "INSERT INTO t VALUES (1)") shouldBe prepareResp(false)
    val prepared = fx.transport.prepared.size
    fx.transport.preludeError = Some("qod-node: session handle refused: handle MAC does not verify")
    fx.transport.preludeRefusals = 1
    errorText(prepare(fx, connId, "COMMIT")) shouldBe
      "transaction aborted: the node refused the statement's session handle " +
      "(qod-node: session handle refused: handle MAC does not verify); ROLLBACK to continue"
    // The refused handle was the only PREPARE: the COMMIT never went out, so nothing was
    // committed. The COMMIT ended the client's transaction, so no fence is left.
    fx.transport.prepared.toList.drop(prepared).map(_.label) shouldBe List(HandleMarker)
    fx.sessions.get(connId).get.txAborted.get() shouldBe None
    prepare(fx, connId, "SELECT 3") shouldBe prepareResp(false)

  it should "keep the aborted answer when it finds the fence up, sending nothing" in:
    val fx     = setup()
    val connId = connect(fx)
    prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
    fx.transport.statementTransportFailures = 1
    errorText(prepare(fx, connId, "INSERT INTO t VALUES (1)")) shouldBe StatementLostAnswer
    // The statement before it had already lost the transaction: the COMMIT is never sent and gets
    // the fence's answer, and it ends the transaction on the client's side too.
    val fenced = fx.transport.prepared.size
    errorText(prepare(fx, connId, "COMMIT")) shouldBe StatementLostAnswer
    fx.transport.prepared.size shouldBe fenced
    fx.sessions.get(connId).get.txAborted.get() shouldBe None
    prepare(fx, connId, "SELECT 3") shouldBe prepareResp(false)

  "QuackFrontDoor.txEndedMessage" should "word a lost statement and an unmintable handle alike" in:
    val mintFailure = "requirement failed: no principal is bound to this statement"
    for failure <- List(
        LinkFailure.Transient(StatementTransportError),
        LinkFailure.Permanent(mintFailure)
      )
    do
      QuackFrontDoor.txEndedMessage(failure, commit = false) shouldBe
        "transaction aborted: a statement could not run on the transaction's node connection " +
        s"(${failure.message}); ROLLBACK to continue"

  // ---- DuckDB 2.0 aborts a transaction on a failed statement and then runs only ROLLBACK ----

  /** BEGIN, then a statement the node fails, on nodes that abort a transaction as DuckDB does. The
    * statement's own error keeps the transaction's link: whether the transaction survived (a parse
    * error does not abort it) is for the node to say on the next statement.
    */
  private def failedInTx(fx: Fixture): String =
    fx.transport.abortsTx = true
    val connId = connect(fx)
    prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
    fx.transport.prepareError = Some("Invalid Input Error: boom")
    errorText(prepare(fx, connId, "SELECT error('boom')")) should include("boom")
    fx.transport.prepareError = None
    fx.sessions.get(connId).get.txLink.get().isDefined shouldBe true
    connId

  "a failed statement inside a transaction" should "leave the client's ROLLBACK a genuine response" in:
    val fx       = setup()
    val connId   = failedInTx(fx)
    val posted   = fx.transport.posted.size
    val prepared = fx.transport.prepared.size
    prepare(fx, connId, "ROLLBACK") shouldBe prepareResp(false)
    // The aborted transaction refused the ROLLBACK's handle, as DuckDB refuses any CALL there; its
    // link was DISCONNECTed, and a fresh one ran BEGIN and the ROLLBACK, each after a handle.
    fx.transport.prepared.toList.drop(prepared).map(p => (p.connectionId, p.label)) shouldBe List(
      ("NODE2", HandleMarker),
      ("NODE3", HandleMarker),
      ("NODE3", "BEGIN"),
      ("NODE3", HandleMarker),
      ("NODE3", "ROLLBACK")
    )
    postedSince(fx, posted) shouldBe List(
      (Type.Disconnect, "NODE2"),
      (Type.ConnectionRequest, ""),
      (Type.PrepareRequest, "NODE3"),
      (Type.PrepareRequest, "NODE3"),
      (Type.Disconnect, "NODE3")
    )
    // Nothing was booked against a node, and the session runs on, transactions included.
    fx.nodes.map(n => fx.tracker.snapshot(n.nodeId).healthy).distinct shouldBe List(true)
    fx.sessions.get(connId).get.txAborted.get() shouldBe None
    prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
    prepare(fx, connId, "SELECT 1") shouldBe prepareResp(false)
    prepare(fx, connId, "COMMIT") shouldBe prepareResp(false)
    fx.transport.shape.takeRight(6) shouldBe List(
      HandleMarker,
      "BEGIN",
      HandleMarker,
      "USE memory.main; SELECT 1",
      HandleMarker,
      "COMMIT"
    )

  it should "answer every other statement with DuckDB's own error until ROLLBACK" in:
    val fx       = setup()
    val connId   = failedInTx(fx)
    val posted   = fx.transport.posted.size
    val prepared = fx.transport.prepared.size
    errorText(prepare(fx, connId, "SELECT 2")) shouldBe TxAbortedError
    // Only the statement's handle reached the node, which refused it; the link was DISCONNECTed.
    fx.transport.prepared.toList.drop(prepared).map(_.isHandle) shouldBe List(true)
    postedSince(fx, posted) shouldBe List((Type.Disconnect, "NODE2"))
    fx.nodes.map(n => fx.tracker.snapshot(n.nodeId).healthy).distinct shouldBe List(true)
    val routerSession = fx.router.sessions.get(connId).get
    routerSession.txOpen shouldBe false
    routerSession.pinnedNodeId shouldBe None
    // Fenced: the same answer, with nothing sent to a node, until ROLLBACK.
    val fenced = fx.transport.prepared.size
    errorText(prepare(fx, connId, "INSERT INTO t VALUES (1)")) shouldBe TxAbortedError
    fx.transport.prepared.size shouldBe fenced
    prepare(fx, connId, "ROLLBACK") shouldBe prepareResp(false)
    fx.transport.shape.takeRight(4) shouldBe List(HandleMarker, "BEGIN", HandleMarker, "ROLLBACK")
    prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
    prepare(fx, connId, "SELECT 3") shouldBe prepareResp(false)
    prepare(fx, connId, "COMMIT") shouldBe prepareResp(false)

  "an admin statement's rendering" should "follow a session handle of the system principal" in:
    val fx     = setup(superuser = true, withAdmin = true)
    val connId = connect(fx)
    prepare(fx, connId, "CREATE ROLE analysts") shouldBe prepareResp(false)
    val log = fx.transport.prepared.toList
    log.map(_.isHandle) shouldBe List(true, false)
    log(1).sql should startWith("SELECT * FROM (VALUES")
    // The result is the manager's own, rendered by a node: never run as the session's user (the
    // superuser u-1 here), or Phase C's verdicts would be asked about the manager's own SQL.
    val principal = HandleInspector.payload(log.head.sql).hcursor.downField("principal")
    principal.get[Boolean]("system") shouldBe Right(true)
    principal.get[String]("id") shouldBe Right("system")

  // ---- an answer the node ends with an error (GHSA-qqfh-fcq4-6fm9) ----

  private val Batch   = "SELECT * FROM range(3000000); SELECT x FROM secret"
  private val Refusal = "Permission Error: QoD: user:alice lacks grants on lake.main.secret:read"

  /** Every history row so far, as its status and error. */
  private def outcomes(fx: Fixture): List[(String, Option[String])] =
    fx.journal.drainNow()
    fx.store
      .searchStatements(ai.starlake.quack.ondemand.telemetry.StatementQuery())
      .sortBy(_.id)
      .map(r => r.event.status -> r.event.error)

  /** A session whose statement `sql` answered its first rows and has more to fetch. */
  private def answering(sql: String): (Fixture, String) =
    val fx = setup()
    fx.transport.prepareNeedsMore = true
    val connId = connect(fx)
    prepare(fx, connId, sql) shouldBe prepareResp(true)
    fetch(fx, connId) shouldBe fetchResp(true)
    outcomes(fx) shouldBe List("ok" -> None)
    (fx, connId)

  "a refusal a FETCH brings" should "be recorded, audited and answered as a denial" in:
    val (fx, connId) = answering(Batch)
    fx.transport.fetchReply = Some(encodeError(Refusal))
    errorText(fetch(fx, connId)) shouldBe s"access denied: $Refusal"
    outcomes(fx) shouldBe List("ok" -> None, "denied" -> Some(Refusal))
    fx.store.events.map(e => (e.action, e.origin, e.outcome)).toList shouldBe
      List(("sql.denied", "quack", "denied"))
    fx.router.registry.list() shouldBe empty
    fx.sessions.get(connId).get.current.get() shouldBe None
    // A client fetches from several threads and shows the first error any of them reads.
    errorText(fetch(fx, connId)) shouldBe s"access denied: $Refusal"
    outcomes(fx) should have size 2

  it should "be recorded whatever the client cancels" in:
    val (fx, connId) = answering(Batch)
    fx.door.handle(bare(Type.CancelRequest, connId)).unsafeRunSync()
    fx.transport.fetchReply = Some(encodeError(Refusal))
    fetch(fx, connId)
    outcomes(fx).map(_._1) shouldBe List("ok", "denied")

  it should "be recorded when a SEND_DATA brings it, plain or as JSON" in:
    val json = """Permission Error: {"exception_type":"Permission","exception_message":""" +
      s""""${Refusal.stripPrefix("Permission Error: ")}"}"""
    for refusal <- List(Refusal, json) do
      val (fx, connId) = answering(
        "INSERT INTO t SELECT * FROM scan_data_from_quack_client('s'); SELECT x FROM secret"
      )
      fx.transport.dataReply = Some(encodeError(refusal))
      errorText(fx.door.handle(bare(Type.DataRequest, connId)).unsafeRunSync()) shouldBe
        s"access denied: $Refusal"
      outcomes(fx) shouldBe List("ok" -> None, "denied" -> Some(Refusal))

  "any other error past the first rows" should "be recorded as a failure, once" in:
    val overflow     = "Out of Range Error: Overflow in multiplication of INT32"
    val (fx, connId) = answering("SELECT x * x FROM t")
    fx.transport.fetchReply = Some(encodeError(overflow))
    errorText(fetch(fx, connId)) shouldBe overflow
    outcomes(fx) shouldBe List("ok" -> None, "permanent" -> Some(overflow))
    fx.store.events.toList shouldBe Nil

  it should "be what the client's other threads read too, until its next statement" in:
    val overflow     = "Out of Range Error: Overflow in multiplication of INT32"
    val (fx, connId) = answering("SELECT x * x FROM t")
    fx.transport.fetchReply = Some(encodeError(overflow))
    errorText(fetch(fx, connId)) shouldBe overflow
    errorText(fetch(fx, connId)) shouldBe overflow
    errorText(fx.door.handle(bare(Type.DataRequest, connId)).unsafeRunSync()) shouldBe overflow
    fx.transport.prepareNeedsMore = false
    prepare(fx, connId, "SELECT 1") shouldBe prepareResp(false)
    errorText(fetch(fx, connId)) shouldBe "Result has been closed"

  it should "be what a FETCH reads that was on its way when another one ended the result" in:
    val overflow     = "Out of Range Error: Overflow in multiplication of INT32"
    val (fx, connId) = answering("SELECT x * x FROM t")
    // The first FETCH's error closes the node connection under the second.
    fx.transport.duringFetch = Some { () =>
      fx.transport.fetchReply = Some(encodeError(overflow))
      errorText(fetch(fx, connId)) shouldBe overflow
      fx.transport.fetchReply = Some(encodeError("Invalid connection id"))
    }
    errorText(fetch(fx, connId)) shouldBe overflow
    outcomes(fx) shouldBe List("ok" -> None, "permanent" -> Some(overflow))

  it should "not be read from a SEND_DATA, as a client can cause one while its statement runs" in:
    val (fx, connId) = answering("INSERT INTO t SELECT * FROM scan_data_from_quack_client('s')")
    val unknown      = "No active data stream 'other'"
    fx.transport.dataReply = Some(encodeError(unknown))
    errorText(fx.door.handle(bare(Type.DataRequest, connId)).unsafeRunSync()) shouldBe unknown
    outcomes(fx) shouldBe List("ok" -> None)
    // Still within reach of an admin's kill and of the time limit.
    fx.router.registry.list() should have size 1

  it should "be recorded when the node's connection is lost, and end the statement" in:
    val (fx, connId) = answering("SELECT * FROM big")
    fx.transport.losesFetches = true
    errorText(fetch(fx, connId)) shouldBe StatementTransportError
    outcomes(fx) shouldBe List("ok" -> None, "transient" -> Some(StatementTransportError))
    // Nothing could stop it any more, so it is stopped now.
    fx.transport.types.takeRight(2) shouldBe List(Type.CancelRequest, Type.Disconnect)
    fx.sessions.get(connId).get.current.get() shouldBe None

  it should "leave a client transaction's statement within reach of a kill when a FETCH is lost" in:
    val fx     = setup()
    val connId = connect(fx)
    prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
    fx.transport.prepareNeedsMore = true
    prepare(fx, connId, "SELECT * FROM big") shouldBe prepareResp(true)
    fx.transport.losesFetches = true
    errorText(fetch(fx, connId)) shouldBe StatementTransportError
    fx.router.registry.list().map(_.sql) shouldBe List("SELECT * FROM big")
    fx.sessions.get(connId).get.txAborted.get() shouldBe None
    fx.transport.types should not contain Type.CancelRequest

  it should "be recorded as cancelled when the client had the node interrupt it" in:
    val (fx, connId) = answering("SELECT * FROM big")
    fx.door.handle(bare(Type.CancelRequest, connId)).unsafeRunSync()
    fx.transport.fetchReply = Some(encodeError("INTERRUPT Error: Interrupted: query was cancelled"))
    fetch(fx, connId)
    outcomes(fx) shouldBe List("ok" -> None, "cancelled" -> None)

  it should "leave the row of a kill alone" in:
    val (fx, connId) = answering(Batch)
    fx.router.registry.kill(fx.router.registry.list().head.id) should not be empty
    fx.transport.fetchReply = Some(encodeError(Refusal))
    fetch(fx, connId)
    outcomes(fx) shouldBe List("ok" -> None)

  // ---- author stamping: the DuckLake pools' writes (BEGIN, stamp, statement, COMMIT) ----

  private val StampedWrite = "INSERT INTO t VALUES (1)"

  "a stamped write" should "send its stamp, the write and the COMMIT each after a session handle" in:
    val fx     = setup(stamping = true)
    val connId = connect(fx)
    prepare(fx, connId, StampedWrite) shouldBe prepareResp(false)
    val log = fx.transport.prepared.toList
    log.map(_.isHandle) shouldBe List(true, false, true, false, true, false)
    log(1).sql should startWith(StampPrefix)
    log(1).sql should include("tenant:acme/user:alice")
    log(3).sql should include(StampedWrite)
    log(5).sql shouldBe "COMMIT"
    // One node connection, three handles of their own.
    log.map(_.uri).distinct.size shouldBe 1
    log.filter(_.isHandle).map(h => nonceOf(h.sql)).distinct.size shouldBe 3

  it should "be recorded as failed when its COMMIT is refused, served in full or fetched" in:
    val conflict = "Transaction conflict: catalog was modified by a concurrent transaction"
    for more <- List(false, true) do
      val fx = setup(stamping = true)
      fx.transport.prepareNeedsMore = more
      fx.transport.fetchChunksBeforeEnd = 0
      fx.transport.onPrepare =
        p => if p.sql == "COMMIT" then fx.transport.prepareError = Some(conflict)
      val connId = connect(fx)
      val answer = prepare(fx, connId, StampedWrite)
      withClue(s"more=$more: ") {
        errorText(if more then fetch(fx, connId) else answer) should include("conflict")
        if more then errorText(fetch(fx, connId)) should include("conflict")
        outcomes(fx) shouldBe List("ok" -> None, "permanent" -> Some(conflict))
        fx.router.registry.list() shouldBe empty
      }

  it should "never go out unstamped when its stamp's handle is refused" in:
    val fx     = setup(stamping = true)
    val connId = connect(fx)
    // Only the first handle, the stamp's on the first node, is refused: the retry on the other
    // node gets its handles.
    fx.transport.preludeError = Some("qod-node: session handle refused: handle expired")
    fx.transport.preludeRefusals = 1
    prepare(fx, connId, StampedWrite) shouldBe prepareResp(false)
    // The write that reached a node is the stamped one. A refused handle is not the stamp SQL
    // failing: falling back to a fresh link would have sent the write alone, with no COMMIT.
    val statements = fx.transport.prepared.toList.filterNot(_.isHandle).map(_.sql)
    statements.size shouldBe 3
    statements.head should startWith(StampPrefix)
    statements(1) should include(StampedWrite)
    statements(2) shouldBe "COMMIT"
    // The first node's link was released without a statement; the second node served the write.
    fx.transport.typesSinceHandshake shouldBe List(
      Type.ConnectionRequest,
      Type.Disconnect,
      Type.ConnectionRequest,
      Type.PrepareRequest,
      Type.PrepareRequest,
      Type.PrepareRequest,
      Type.Disconnect
    )

  it should "answer an error and send no statement when every node refuses its handles" in:
    val fx     = setup(stamping = true)
    val connId = connect(fx)
    fx.transport.preludeError = Some("qod-node: session handle refused: handle expired")
    val resp = prepare(fx, connId, StampedWrite)
    errorText(resp) should include("session handle")
    fx.transport.prepared.toList.exists(!_.isHandle) shouldBe false
    // One link per node the router tried, none reopened to send the write unstamped.
    fx.transport.typesSinceHandshake.count(_ == Type.ConnectionRequest) shouldBe 2
    fx.transport.typesSinceHandshake.count(_ == Type.Disconnect) shouldBe 2

  it should "still go out unstamped when the stamp itself fails" in:
    val fx     = setup(stamping = true)
    val connId = connect(fx)
    fx.transport.stampError = Some("Catalog Error: function ducklake_set_commit_message failed")
    prepare(fx, connId, StampedWrite) shouldBe prepareResp(false)
    // The stamp SQL failed on a good handle: the write proceeds on a fresh link, with its own
    // handle, and without the stamp's COMMIT.
    val log = fx.transport.prepared.toList
    log.map(_.isHandle) shouldBe List(true, false, true, false)
    log(1).sql should startWith(StampPrefix)
    log(3).sql should include(StampedWrite)
    fx.transport.typesSinceHandshake shouldBe List(
      Type.ConnectionRequest,
      Type.PrepareRequest,
      Type.Disconnect,
      Type.ConnectionRequest,
      Type.PrepareRequest,
      Type.Disconnect
    )

  "SEND_DATA_REQUEST" should "answer like a node when no statement is streaming" in:
    val fx     = setup()
    val connId = connect(fx)
    errorText(fx.door.handle(bare(Type.DataRequest, connId)).unsafeRunSync()) shouldBe
      "No active data stream"
    fx.transport.typesSinceHandshake shouldBe Nil

  "HEARTBEAT_REQUEST" should "renew the lease and answer SUCCESS" in:
    val fx     = setup()
    val connId = connect(fx)
    fx.door.handle(bare(Type.HeartbeatRequest, connId)).unsafeRunSync() shouldBe success

  it should "renew the node lease of an open transaction whose statement has drained" in:
    // The node checks its lease when the next message arrives: a client pausing inside a
    // transaction longer than the lease must keep the transaction's node connection alive.
    val fx     = setup()
    val connId = connect(fx)
    prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
    prepare(fx, connId, "SELECT 1") shouldBe prepareResp(false)
    fx.door.sweep(Instant.now().plusSeconds(10)).unsafeRunSync()
    fx.sessions.get(connId).get.current.get() shouldBe None
    fx.door.handle(bare(Type.HeartbeatRequest, connId)).unsafeRunSync() shouldBe success
    val beat = fx.transport.posted.last
    beat.header.msgType shouldBe Type.HeartbeatRequest
    beat.header.connectionId shouldBe "NODE2"

  it should "renew a link once when the statement rides the transaction's connection" in:
    val fx     = setup()
    val connId = connect(fx)
    prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
    fx.transport.prepareNeedsMore = true
    prepare(fx, connId, "SELECT * FROM big") shouldBe prepareResp(true)
    fx.door.handle(bare(Type.HeartbeatRequest, connId)).unsafeRunSync() shouldBe success
    fx.transport.typesSinceHandshake.count(_ == Type.HeartbeatRequest) shouldBe 1

  "CANCEL_REQUEST and ACKNOWLEDGEMENT" should "answer SUCCESS when nothing is running" in:
    val fx     = setup()
    val connId = connect(fx)
    fx.door.handle(bare(Type.CancelRequest, connId)).unsafeRunSync() shouldBe success
    fx.door.handle(bare(Type.Acknowledgement, connId)).unsafeRunSync() shouldBe success
    fx.transport.typesSinceHandshake shouldBe Nil

  "DISCONNECT_MESSAGE" should "release the statement, unbind, and refuse a second disconnect" in:
    val fx = setup()
    fx.transport.prepareNeedsMore = true
    val connId = connect(fx)
    prepare(fx, connId, "SELECT 1")
    fx.door.handle(bare(Type.Disconnect, connId)).unsafeRunSync() shouldBe success
    fx.transport.types.last shouldBe Type.Disconnect
    fx.sessions.get(connId) shouldBe None
    errorText(fx.door.handle(bare(Type.Disconnect, connId)).unsafeRunSync()) shouldBe
      "Invalid connection id"

  "isLive" should "be true after a connect and false after a disconnect" in:
    val fx = setup()
    fx.door.isLive("ghost") shouldBe false
    val connId = connect(fx)
    fx.door.isLive(connId) shouldBe true
    fx.door.handle(bare(Type.Disconnect, connId)).unsafeRunSync() shouldBe success
    fx.door.isLive(connId) shouldBe false

  "an unsupported message" should "be refused like a node does" in:
    val fx     = setup()
    val connId = connect(fx)
    errorText(fx.door.handle(bare(Type.PrepareResponse, connId)).unsafeRunSync()) shouldBe
      "Unsupported message type for server"

  "sweep" should "expire idle sessions past the TTL and release their node connection" in:
    val fx = setup(ttlSec = 1)
    fx.transport.prepareNeedsMore = true
    val connId = connect(fx)
    prepare(fx, connId, "SELECT 1")
    fx.door.sweep(Instant.now().plusSeconds(5)).unsafeRunSync()
    fx.transport.types.last shouldBe Type.Disconnect
    errorText(fetch(fx, connId)) shouldBe "Invalid connection id"

  "an admin kill" should "abort the relayed statement on the node" in:
    val fx = setup()
    fx.transport.prepareNeedsMore = true
    val connId = connect(fx)
    prepare(fx, connId, "SELECT 1")
    val live = fx.router.registry.list()
    live should have size 1
    live.head.user shouldBe "alice"
    fx.router.registry.kill(live.head.id)
    fx.transport.types.last shouldBe Type.Disconnect

  // GHSA-5px6-7m8w-p99q: a DISCONNECT alone does not stop a statement while a FETCH waits on it.
  it should "interrupt the statement on the node before it disconnects" in:
    val fx = setup()
    fx.transport.prepareNeedsMore = true
    val connId = connect(fx)
    prepare(fx, connId, "SELECT 1")
    fx.router.registry.kill(fx.router.registry.list().head.id)
    fx.transport.typesSinceHandshake.takeRight(2) shouldBe List(Type.CancelRequest, Type.Disconnect)

  it should "interrupt a transaction's statement on the node before it disconnects" in:
    val fx     = setup()
    val connId = connect(fx)
    prepare(fx, connId, "BEGIN")
    fx.transport.prepareNeedsMore = true
    prepare(fx, connId, "SELECT 1")
    fx.router.registry.kill(fx.router.registry.list().head.id)
    fx.transport.typesSinceHandshake.takeRight(2) shouldBe List(Type.CancelRequest, Type.Disconnect)

  it should "send no CANCEL_REQUEST for a statement that finished" in:
    val fx     = setup()
    val connId = connect(fx)
    prepare(fx, connId, "SELECT 1")
    fx.router.registry.list() shouldBe Nil
    fx.transport.typesSinceHandshake should not contain Type.CancelRequest

  // GHSA-5px6-7m8w-p99q: a client's DISCONNECT, an expired session and a superseding statement
  // interrupt a statement still producing on its node; a statement served in full is no longer
  // killed or timed out.
  "a client's DISCONNECT" should "interrupt a statement still producing before it disconnects" in:
    val fx = setup()
    fx.transport.prepareNeedsMore = true
    val connId = connect(fx)
    prepare(fx, connId, "SELECT 1")
    fx.door.handle(bare(Type.Disconnect, connId)).unsafeRunSync() shouldBe success
    fx.transport.typesSinceHandshake.takeRight(2) shouldBe List(Type.CancelRequest, Type.Disconnect)
    fx.router.registry.list() shouldBe Nil

  it should "interrupt a transaction's statement before the transaction goes" in:
    val fx     = setup()
    val connId = connect(fx)
    prepare(fx, connId, "BEGIN")
    fx.transport.prepareNeedsMore = true
    prepare(fx, connId, "SELECT 1")
    fx.door.handle(bare(Type.Disconnect, connId)).unsafeRunSync() shouldBe success
    fx.transport.typesSinceHandshake.takeRight(2) shouldBe List(Type.CancelRequest, Type.Disconnect)

  it should "send no CANCEL_REQUEST for a statement served in full" in:
    val fx = setup()
    fx.transport.prepareNeedsMore = true
    val connId = connect(fx)
    prepare(fx, connId, "SELECT 1")
    fetch(fx, connId) shouldBe fetchResp(true)
    fetch(fx, connId) shouldBe fetchResp(false)
    fx.door.handle(bare(Type.Disconnect, connId)).unsafeRunSync() shouldBe success
    fx.transport.typesSinceHandshake should not contain Type.CancelRequest
    fx.transport.types.last shouldBe Type.Disconnect

  "an expired session" should "interrupt a statement still producing before it disconnects" in:
    val fx = setup(ttlSec = 1)
    fx.transport.prepareNeedsMore = true
    val connId = connect(fx)
    prepare(fx, connId, "SELECT 1")
    fx.door.sweep(Instant.now().plusSeconds(5)).unsafeRunSync()
    fx.transport.typesSinceHandshake.takeRight(2) shouldBe List(Type.CancelRequest, Type.Disconnect)

  "a superseding statement" should "interrupt the statement it replaces on a link of its own" in:
    val fx = setup()
    fx.transport.prepareNeedsMore = true
    val connId = connect(fx)
    prepare(fx, connId, "SELECT 1")
    val before = fx.transport.typesSinceHandshake.size
    prepare(fx, connId, "SELECT 2")
    fx.transport.typesSinceHandshake.drop(before).take(2) shouldBe
      List(Type.CancelRequest, Type.Disconnect)

  it should "leave a client transaction's statement to the node, never interrupting it" in:
    val fx     = setup()
    val connId = connect(fx)
    prepare(fx, connId, "BEGIN")
    fx.transport.prepareNeedsMore = true
    prepare(fx, connId, "SELECT 1")
    fx.transport.prepareNeedsMore = false
    prepare(fx, connId, "SELECT 2") shouldBe prepareResp(false)
    fx.transport.typesSinceHandshake should not contain Type.CancelRequest
    fx.sessions.get(connId).get.txLink.get().isDefined shouldBe true
    fx.sessions.get(connId).get.txAborted.get() shouldBe None

  "a statement served in full" should "leave the registry, so a kill or a time limit ends no transaction" in:
    val fx     = setup()
    val connId = connect(fx)
    prepare(fx, connId, "BEGIN")
    fx.transport.prepareNeedsMore = true
    prepare(fx, connId, "SELECT 1") shouldBe prepareResp(true)
    fx.router.registry.list() should have size 1
    fetch(fx, connId) shouldBe fetchResp(true)
    fetch(fx, connId) shouldBe fetchResp(false)
    // Its drain grace keeps its link for late fetches, but nothing is left to stop.
    fx.sessions.get(connId).get.current.get().isDefined shouldBe true
    fx.router.registry.list() shouldBe Nil
    fx.router.registry.expire(Instant.now().plusSeconds(86400)) shouldBe Nil
    fx.transport.typesSinceHandshake should not contain Type.CancelRequest
    fx.sessions.get(connId).get.txAborted.get() shouldBe None
    fx.transport.prepareNeedsMore = false
    prepare(fx, connId, "COMMIT") shouldBe prepareResp(false)

  "BEGIN" should "hand its node connection to the transaction instead of disconnecting it" in:
    val fx     = setup()
    val connId = connect(fx)
    prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
    fx.sessions.get(connId).get.txLink.get().isDefined shouldBe true
    fx.transport.typesSinceHandshake should not contain Type.Disconnect
    // The next statement rides the same node connection: no second CONNECTION_REQUEST.
    prepare(fx, connId, "SELECT 1") shouldBe prepareResp(false)
    fx.transport.typesSinceHandshake.count(_ == Type.ConnectionRequest) shouldBe 1
    fx.transport.typesSinceHandshake should not contain Type.Disconnect
    prepare(fx, connId, "COMMIT") shouldBe prepareResp(false)
    fx.transport.typesSinceHandshake.count(_ == Type.Disconnect) shouldBe 1
    fx.sessions.get(connId).get.txLink.get() shouldBe None

  "an admin statement" should "keep its rendering link open while the result needs FETCH" in:
    val fx = setup(superuser = true, withAdmin = true)
    fx.transport.prepareNeedsMore = true
    val connId = connect(fx)
    prepare(fx, connId, "CREATE ROLE analysts") shouldBe prepareResp(true)
    fx.sessions.get(connId).get.current.get().isDefined shouldBe true
    fetch(fx, connId) shouldBe fetchResp(true)

  "DISCONNECT_MESSAGE" should "close the router session as well as the front door's" in:
    val fx     = setup()
    val connId = connect(fx)
    prepare(fx, connId, "SELECT 1")
    fx.router.sessions.size shouldBe 1
    fx.door.handle(bare(Type.Disconnect, connId)).unsafeRunSync() shouldBe success
    fx.sessions.size shouldBe 0
    fx.router.sessions.size shouldBe 0

  "sweep" should "read the session table when it runs, not when it is built" in:
    val fx   = setup(ttlSec = 1)
    val tick = fx.door.sweep(Instant.now().plusSeconds(5))
    fx.transport.prepareNeedsMore = true
    val connId = connect(fx)
    prepare(fx, connId, "SELECT 1")
    tick.unsafeRunSync()
    fx.transport.types.last shouldBe Type.Disconnect
    fx.sessions.get(connId) shouldBe None

  "closeAll" should "release sessions opened after it was built" in:
    val fx       = setup()
    val shutdown = fx.door.closeAll()
    fx.transport.prepareNeedsMore = true
    val connId = connect(fx)
    prepare(fx, connId, "SELECT 1")
    shutdown.unsafeRunSync()
    fx.transport.types.last shouldBe Type.Disconnect
    fx.sessions.size shouldBe 0

  "an admin kill" should "disconnect a transaction's connection and fence the session until ROLLBACK" in:
    val fx     = setup()
    val connId = connect(fx)
    prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
    fx.transport.prepareNeedsMore = true
    prepare(fx, connId, "SELECT 1") shouldBe prepareResp(true)
    val live = fx.router.registry.list()
    live should have size 1
    fx.router.registry.kill(live.head.id)
    // The statement is interrupted (CANCEL_REQUEST), then the DISCONNECT takes the transaction
    // with it.
    val last = fx.transport.posted.last
    last.header.msgType shouldBe Type.Disconnect
    last.header.connectionId shouldBe "NODE2"
    fx.sessions.get(connId).get.txLink.get() shouldBe None
    // The client still believes it is inside a transaction: nothing may run, and above all
    // nothing may silently auto-commit, until it rolls back.
    fx.transport.prepareNeedsMore = false
    val posted = fx.transport.posted.size
    errorText(prepare(fx, connId, "SELECT 2")) should include("killed by an administrator")
    errorText(prepare(fx, connId, "INSERT INTO t VALUES (1)")) should include("ROLLBACK")
    errorText(prepare(fx, connId, "COMMIT")) should include("killed by an administrator")
    fx.transport.posted.size shouldBe posted

  it should "let the client ROLLBACK after a kill and carry on outside the transaction" in:
    val fx     = setup()
    val connId = connect(fx)
    prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
    fx.transport.prepareNeedsMore = true
    prepare(fx, connId, "SELECT 1") shouldBe prepareResp(true)
    fx.router.registry.kill(fx.router.registry.list().head.id)
    fx.transport.prepareNeedsMore = false
    val before = fx.transport.posted.size
    // The ROLLBACK must answer with a genuine node response: a fresh connection is opened, put
    // into a transaction, rolled back, and released.
    prepare(fx, connId, "ROLLBACK") shouldBe prepareResp(false)
    val recovery = fx.transport.posted.toList.drop(before)
    recovery.map(_.header.msgType) shouldBe List(
      Type.ConnectionRequest,
      Type.PrepareRequest,
      Type.PrepareRequest,
      Type.Disconnect
    )
    decodePrepareRequest(recovery(1)).toOption.get.sql shouldBe "BEGIN"
    decodePrepareRequest(recovery(2)).toOption.get.sql should include("ROLLBACK")
    fx.sessions.get(connId).get.txLink.get() shouldBe None
    prepare(fx, connId, "SELECT 3") shouldBe prepareResp(false)

  /** BEGIN, a streaming SELECT, then an admin kill of that SELECT: the fenced session. */
  private def killedInTx(fx: Fixture): String =
    val connId = connect(fx)
    prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
    fx.transport.prepareNeedsMore = true
    prepare(fx, connId, "SELECT 1") shouldBe prepareResp(true)
    fx.router.registry.kill(fx.router.registry.list().head.id)
    fx.transport.prepareNeedsMore = false
    connId

  "ROLLBACK after a kill" should "keep the fence up when the recovery itself fails" in:
    val fx     = setup()
    val connId = killedInTx(fx)
    fx.transport.prepareError = Some("node went away")
    errorText(prepare(fx, connId, "ROLLBACK")) should include("node went away")
    fx.transport.prepareError = None
    errorText(prepare(fx, connId, "INSERT INTO t VALUES (1)")) should include(
      "killed by an administrator"
    )
    prepare(fx, connId, "ROLLBACK") shouldBe prepareResp(false)
    prepare(fx, connId, "INSERT INTO t VALUES (1)") shouldBe prepareResp(false)

  it should "send a session handle before the reopened BEGIN and before itself" in:
    val fx     = setup()
    val connId = killedInTx(fx)
    val before = fx.transport.prepared.size
    prepare(fx, connId, "ROLLBACK") shouldBe prepareResp(false)
    val recovery = fx.transport.prepared.toList.drop(before)
    recovery.map(_.isHandle) shouldBe List(true, false, true, false)
    recovery(1).sql shouldBe "BEGIN"
    recovery(3).sql should include("ROLLBACK")
    recovery.filter(_.isHandle).map(h => nonceOf(h.sql)).distinct.size shouldBe 2

  "a kill inside a transaction" should "clear the router's transaction state with the fence" in:
    val fx     = setup()
    val connId = killedInTx(fx)
    errorText(prepare(fx, connId, "COMMIT")) should include("killed by an administrator")
    val routerSession = fx.router.sessions.get(connId).get
    routerSession.txOpen shouldBe false
    routerSession.pinnedNodeId shouldBe None
    fx.router.sessions.inTransactionCount shouldBe 0

  "a transaction whose node leaves the pool" should "be fenced until ROLLBACK, never run on another node" in:
    val fx     = setup()
    val connId = connect(fx)
    // The transaction opens on the pool's last node (the first is made busier): the one a scale
    // down to one node removes.
    val first = fx.nodes.head.nodeId
    val last  = fx.nodes.last.nodeId
    fx.tracker.onStart(first)
    prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
    txNode(fx, connId) shouldBe last
    fx.router.supervisor
      .scale(poolKey, 1, RoleDistribution(0, 0, 1), force = true)
      .unsafeRunSync()
    fx.router.supervisor.get(poolKey).get.nodes.map(_.nodeId) shouldBe List(first)
    val posted   = fx.transport.posted.size
    val prepared = fx.transport.prepared.size
    errorText(prepare(fx, connId, "SELECT 1")) shouldBe FlightSqlRouter.PinLostAnswer
    // Nothing ran: the transaction's link was DISCONNECTed and no PREPARE went out.
    fx.transport.prepared.size shouldBe prepared
    postedSince(fx, posted) shouldBe List((Type.Disconnect, "NODE2"))
    fx.sessions.get(connId).get.txLink.get() shouldBe None
    fx.router.sessions.get(connId).get.txOpen shouldBe false
    // Fenced: the next statement gets the same answer instead of autocommitting on the survivor.
    errorText(prepare(fx, connId, "SELECT 2")) shouldBe FlightSqlRouter.PinLostAnswer
    fx.transport.prepared.size shouldBe prepared
    // ROLLBACK lifts the fence (on the surviving node), and the session runs on there.
    prepare(fx, connId, "ROLLBACK") shouldBe prepareResp(false)
    prepare(fx, connId, "SELECT 3") shouldBe prepareResp(false)
    lastPrepareNode(fx) shouldBe first

  "a computed location inside a transaction" should "be refused, never computed, when the transaction's link is on another node" in:
    // The router routes the evaluation to the transaction's pinned node, while the link the front
    // door holds says it is on another (as after the router dropped its pin). A statement of the
    // transaction is never computed outside it: refused before anything is sent (CONTRACT
    // Addendum 4 item 25a; Phase C review T19 N4).
    val fx     = setup()
    val connId = connect(fx)
    prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
    val node      = txNode(fx, connId)
    val session   = fx.sessions.get(connId).get
    val (_, link) = session.txLink.get().get
    session.txLink.set(Some(("quack-elsewhere", link)))
    val posted   = fx.transport.posted.size
    val prepared = fx.transport.prepared.size
    errorText(
      prepare(fx, connId, "SELECT * FROM read_csv('s3://acme-etl/in/' || 'x.csv')")
    ) shouldBe
      "computing the file location: permanent failure: the client transaction's node " +
      s"connection is on quack-elsewhere, not $node: a statement of the transaction is never " +
      "computed outside it"
    // Nothing reached a node: no evaluation, no statement, no fresh link.
    fx.transport.prepared.size shouldBe prepared
    fx.transport.posted.size shouldBe posted

  // The DuckDB 2.0 client's catalog sync (duckdb-quack QuackSchemaSet / QuackTableSet
  // GetLoadQuery, abridged): two statements the client joins on node-local oids.
  private val SchemaSync =
    "WITH RECURSIVE schema_tree AS (SELECT oid, database_name, [schema_name] AS schema_path " +
      "FROM duckdb_schemas() WHERE parent_schema_oid IS NULL) " +
      "SELECT oid, database_name, schema_path, current_database() FROM schema_tree"
  private val TableSync =
    "SELECT schema_oid, sql, 'table' FROM duckdb_tables() " +
      "UNION ALL SELECT schema_oid, view_name, 'view' FROM duckdb_views()"

  private def lastPrepareNode(fx: Fixture): String =
    val port = fx.transport.prepareUris.last.getPort
    fx.nodes.find(_.port == port).map(_.nodeId).getOrElse(fail(s"no node on port $port"))

  "a catalog sync" should "list schemas and tables on the same node even when load moves" in:
    val fx     = setup()
    val connId = connect(fx)
    prepare(fx, connId, SchemaSync) shouldBe prepareResp(false)
    val first = lastPrepareNode(fx)
    val other = fx.nodes.map(_.nodeId).find(_ != first).getOrElse(fail("need two nodes"))
    // Load moves off the node that listed the schemas, so a load-aware pick now prefers the
    // other node: an ordinary read goes there...
    fx.tracker.onStart(first)
    prepare(fx, connId, "SELECT 42") shouldBe prepareResp(false)
    lastPrepareNode(fx) shouldBe other
    // ...but the table listing must not: its schema_oid values would match none of the oids the
    // client holds, and the attached catalog would show every schema and no table.
    prepare(fx, connId, TableSync) shouldBe prepareResp(false)
    lastPrepareNode(fx) shouldBe first

  it should "move to another node when its node stops being routable, then stay there" in:
    val fx     = setup()
    val connId = connect(fx)
    prepare(fx, connId, SchemaSync) shouldBe prepareResp(false)
    val first = lastPrepareNode(fx)
    val other = fx.nodes.map(_.nodeId).find(_ != first).getOrElse(fail("need two nodes"))
    fx.tracker.setHealthy(first, false)
    prepare(fx, connId, SchemaSync) shouldBe prepareResp(false)
    lastPrepareNode(fx) shouldBe other
    // The first node is back and now the less loaded one; the next listing still pairs with
    // the previous one.
    fx.tracker.setHealthy(first, true)
    fx.tracker.onStart(other)
    prepare(fx, connId, TableSync) shouldBe prepareResp(false)
    lastPrepareNode(fx) shouldBe other

  it should "not tie one session's catalog node to another session" in:
    val fx = setup()
    val a  = connect(fx)
    prepare(fx, a, SchemaSync) shouldBe prepareResp(false)
    val first = lastPrepareNode(fx)
    val other = fx.nodes.map(_.nodeId).find(_ != first).getOrElse(fail("need two nodes"))
    fx.tracker.onStart(first)
    val b = connect(fx)
    prepare(fx, b, SchemaSync) shouldBe prepareResp(false)
    lastPrepareNode(fx) shouldBe other

  it should "hold the pin over the node's maxConcurrent cap" in:
    val fx     = setup(maxConcurrent = 1)
    val connId = connect(fx)
    prepare(fx, connId, SchemaSync) shouldBe prepareResp(false)
    val first = lastPrepareNode(fx)
    val other = fx.nodes.map(_.nodeId).find(_ != first).getOrElse(fail("need two nodes"))
    fx.tracker.onStart(first) // at its cap of 1
    prepare(fx, connId, "SELECT 42") shouldBe prepareResp(false)
    lastPrepareNode(fx) shouldBe other
    prepare(fx, connId, TableSync) shouldBe prepareResp(false)
    lastPrepareNode(fx) shouldBe first

  it should "re-pin the session to the node a transient retry actually used" in:
    val fx     = setup()
    val connId = connect(fx)
    prepare(fx, connId, SchemaSync) shouldBe prepareResp(false)
    val first     = lastPrepareNode(fx)
    val other     = fx.nodes.map(_.nodeId).find(_ != first).getOrElse(fail("need two nodes"))
    val firstPort = fx.nodes.find(_.nodeId == first).get.port
    // The next sync starts on the pinned node, which refuses the connection: the router's
    // transient retry serves it on the other node, and the session's catalog node follows.
    fx.transport.unreachablePorts = Set(firstPort)
    prepare(fx, connId, SchemaSync) shouldBe prepareResp(false)
    lastPrepareNode(fx) shouldBe other
    fx.sessions.get(connId).flatMap(_.catalogNode.get()) shouldBe Some(other)
    // The first node is back and the other one is now busier: the table listing still follows
    // the schema listing.
    fx.transport.unreachablePorts = Set.empty
    fx.tracker.setHealthy(first, true)
    fx.tracker.onStart(other)
    prepare(fx, connId, TableSync) shouldBe prepareResp(false)
    lastPrepareNode(fx) shouldBe other

  "QuackFrontDoor.readsCatalog" should "spot a duckdb_* catalog function from lexer tokens" in:
    QuackFrontDoor.readsCatalog(SchemaSync) shouldBe true
    QuackFrontDoor.readsCatalog(TableSync) shouldBe true
    QuackFrontDoor.readsCatalog("select * from main.DUCKDB_TABLES ()") shouldBe true
    QuackFrontDoor.readsCatalog("SELECT * FROM \"duckdb_tables\"()") shouldBe true
    QuackFrontDoor.readsCatalog("SELECT * FROM system.main.\"DuckDB_Schemas\"()") shouldBe true
    QuackFrontDoor.readsCatalog("FROM duckdb_tables") shouldBe true
    QuackFrontDoor.readsCatalog("SELECT * FROM duckdb_views /* listing */ ()") shouldBe true

  it should "ignore literals, comments and names that only resemble one" in:
    QuackFrontDoor.readsCatalog("SELECT count(*) FROM tpch1.lineitem") shouldBe false
    QuackFrontDoor.readsCatalog("SELECT my_duckdb_tables() FROM t") shouldBe false
    QuackFrontDoor.readsCatalog("SELECT 'duckdb_tables()' AS s") shouldBe false
    QuackFrontDoor.readsCatalog("SELECT 1 -- FROM duckdb_tables()") shouldBe false
    QuackFrontDoor.readsCatalog("SELECT 1 /* duckdb_schemas() */") shouldBe false
    QuackFrontDoor.readsCatalog("SELECT duckdb_x.a FROM t") shouldBe false
    QuackFrontDoor.readsCatalog("") shouldBe false

  // -- drain: a non-force teardown waits for the front door's work on the node ------------------

  /** Polls `cond` for up to 3 s. */
  private def awaitTrue(what: String)(cond: => Boolean): Unit =
    val deadline = System.nanoTime() + 3.seconds.toNanos
    while !cond && System.nanoTime() < deadline do Thread.sleep(5)
    withClue(what)(cond shouldBe true)

  /** Whether `fiber` is still running after `wait`. */
  private def stillRunning(fiber: cats.effect.FiberIO[Unit], wait: FiniteDuration): Boolean =
    IO.race(fiber.joinWithNever, IO.sleep(wait)).unsafeRunSync().isRight

  "a non-force teardown" should "wait for a front-door statement whose result the client still reads" in:
    val fx = setup()
    fx.transport.prepareNeedsMore = true
    val connId = connect(fx)
    prepare(fx, connId, "SELECT * FROM big") shouldBe prepareResp(true)
    val served = lastPrepareNode(fx)
    val stop   = fx.router.supervisor.stopPool(poolKey, force = false).start.unsafeRunSync()
    awaitTrue("the statement's node is draining")(fx.tracker.snapshot(served).draining)
    // The PREPARE has answered, but the node still holds the result the client fetches: the
    // drain must not stop it under the client.
    stillRunning(stop, 300.millis) shouldBe true
    fetch(fx, connId) shouldBe fetchResp(true)
    fetch(fx, connId) shouldBe fetchResp(false)
    stillRunning(stop, 200.millis) shouldBe true
    // The client is done and the sweeper releases the drained statement: the stop goes on.
    fx.door.sweep(Instant.now().plusSeconds(10)).unsafeRunSync()
    stop.joinWithNever.timeout(3.seconds).unsafeRunSync()
    fx.router.supervisor.get(poolKey).get.nodes shouldBe empty

  it should "refuse, retryably and before any byte reaches it, a statement routed to a node that started draining" in:
    // Armed with the pool's nodes: every node starts draining after the router took the snapshot
    // it routes from, which still shows them routable.
    val draining = new java.util.concurrent.atomic.AtomicReference(List.empty[String])
    val fx     = setup(beforePick = tracker => draining.get().foreach(tracker.setDraining(_, true)))
    val connId = connect(fx)
    val before = fx.transport.posted.size
    val loads  = fx.nodes.map(n => n.nodeId -> fx.tracker.snapshot(n.nodeId)).toMap
    draining.set(fx.nodes.map(_.nodeId))
    val answer = errorText(prepare(fx, connId, "SELECT 1"))
    answer should include("no fallback node")
    fx.transport.posted.size shouldBe before
    fx.nodes.foreach { n =>
      val after = fx.tracker.snapshot(n.nodeId)
      after.copy(draining = false) shouldBe loads(n.nodeId)
    }
    fx.router.history.snapshot(10).head.error.getOrElse("") should include("is draining")
    // Nothing of the session was spent: once the drain is called off, the same statement runs.
    draining.set(Nil)
    fx.nodes.foreach(n => fx.tracker.setDraining(n.nodeId, false))
    prepare(fx, connId, "SELECT 1") shouldBe prepareResp(false)

  it should "keep running an open transaction's statements on its draining node and stop it after COMMIT" in:
    val fx     = setup()
    val connId = connect(fx)
    prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
    val txNode =
      fx.sessions.get(connId).flatMap(_.txLink.get()).map(_._1).getOrElse(fail("no transaction"))
    val stop = fx.router.supervisor.stopPool(poolKey, force = false).start.unsafeRunSync()
    awaitTrue("the transaction's node is draining")(fx.tracker.snapshot(txNode).draining)
    // The transaction was admitted before the drain: its statements still run, on its link.
    prepare(fx, connId, "SELECT 1") shouldBe prepareResp(false)
    lastPrepareNode(fx) shouldBe txNode
    stillRunning(stop, 300.millis) shouldBe true
    prepare(fx, connId, "COMMIT") shouldBe prepareResp(false)
    stop.joinWithNever.timeout(3.seconds).unsafeRunSync()
    fx.router.supervisor.get(poolKey).get.nodes shouldBe empty

  it should "stop an open transaction's node at the drain timeout, its next statement told the node left" in:
    val fx     = setup(drainTimeout = 300.millis)
    val connId = connect(fx)
    prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
    fx.router.supervisor.stopPool(poolKey, force = false).timeout(5.seconds).unsafeRunSync()
    fx.router.supervisor.get(poolKey).get.nodes shouldBe empty
    errorText(prepare(fx, connId, "SELECT 1")) shouldBe FlightSqlRouter.PinLostAnswer

  /** Front-door holds on every node of the pool. */
  private def held(fx: Fixture): Int = fx.nodes.map(n => fx.tracker.snapshot(n.nodeId).held).sum

  "a statement refused by a node that started draining" should "run once, on the surviving node" in:
    val draining = new java.util.concurrent.atomic.AtomicReference(List.empty[String])
    val fx     = setup(beforePick = tracker => draining.get().foreach(tracker.setDraining(_, true)))
    val connId = connect(fx)
    val List(first, survivor) = fx.nodes
    // The survivor carries load, so the least-loaded pick is the node about to drain.
    fx.tracker.onStart(survivor.nodeId)
    draining.set(List(first.nodeId))
    prepare(fx, connId, "SELECT 1") shouldBe prepareResp(false)
    fx.transport.prepared.toList.filterNot(_.isHandle).map(p => (p.sql, p.uri.getPort)) shouldBe
      List(("USE memory.main; SELECT 1", survivor.port))
    // One node connection, the survivor's: the draining node got no byte.
    fx.transport.typesSinceHandshake shouldBe List(
      Type.ConnectionRequest,
      Type.PrepareRequest,
      Type.Disconnect
    )
    held(fx) shouldBe 0

  "a statement cancelled before its node answers" should "give its node's hold back" in:
    val fx     = setup()
    val connId = connect(fx)
    fx.transport.hangWhen = p => p.sql.contains("SELECT 42")
    val f = fx.door
      .handle(encodePrepareRequest(connId, 3L, PrepareRequest("SELECT 42", None, None)))
      .start
      .unsafeRunSync()
    fx.transport.hung.await(3, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
    held(fx) shouldBe 1
    f.cancel.timeout(3.seconds).unsafeRunSync()
    held(fx) shouldBe 0

  "a stamped write whose fallback link its draining node refuses" should "go once to the other node" in:
    val fx     = setup(stamping = true)
    val connId = connect(fx)
    fx.transport.stampError = Some("Catalog Error: function ducklake_set_commit_message failed")
    // The first stamp's node starts draining once that stamp failed: the fresh link the write
    // falls back to must be admitted again, and is refused there.
    val stampedOn = new java.util.concurrent.atomic.AtomicReference(Option.empty[Int])
    fx.transport.onPrepare = p =>
      if p.sql.startsWith(StampPrefix) && stampedOn.compareAndSet(None, Some(p.uri.getPort)) then
        fx.nodes.find(_.port == p.uri.getPort).foreach(n => fx.tracker.setDraining(n.nodeId, true))
    prepare(fx, connId, StampedWrite) shouldBe prepareResp(false)
    val writes = fx.transport.prepared.toList
      .filterNot(p => p.isHandle || p.sql.startsWith(StampPrefix))
      .filter(_.sql.contains(StampedWrite))
    writes should have size 1
    Some(writes.head.uri.getPort) should not be stampedOn.get()
    held(fx) shouldBe 0

  "a stamped write's fallback link" should "be closed, its hold given back, when the write is cancelled" in:
    val fx     = setup(stamping = true)
    val connId = connect(fx)
    fx.transport.stampError = Some("Catalog Error: function ducklake_set_commit_message failed")
    fx.transport.hangWhen = p =>
      !p.sql.startsWith(StampPrefix) && !p.sql.startsWith(HandlePrefix) &&
        p.sql.contains(StampedWrite)
    val f = fx.door
      .handle(encodePrepareRequest(connId, 3L, PrepareRequest(StampedWrite, None, None)))
      .start
      .unsafeRunSync()
    fx.transport.hung.await(3, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
    held(fx) shouldBe 1
    f.cancel.timeout(3.seconds).unsafeRunSync()
    held(fx) shouldBe 0
    fx.transport.types.last shouldBe Type.Disconnect

  "a statement cancelled between its node's answer and its hand-off to the session" should "release its link" in:
    val armed   = new java.util.concurrent.atomic.AtomicBoolean(false)
    val entered = new java.util.concurrent.CountDownLatch(1)
    val gate    = new java.util.concurrent.CountDownLatch(1)
    val fx      = setup(onEvent = {
      case _: ManagerEvent.StatementExecuted if armed.get() =>
        entered.countDown()
        gate.await(5, java.util.concurrent.TimeUnit.SECONDS)
        ()
      case _ => ()
    })
    fx.transport.prepareNeedsMore = true
    val connId = connect(fx)
    armed.set(true)
    val f = fx.door
      .handle(encodePrepareRequest(connId, 3L, PrepareRequest("SELECT 1", None, None)))
      .start
      .unsafeRunSync()
    // The node answered (its result needs FETCH, so the link must outlive the PREPARE) and the
    // router is reporting the statement: the session does not hold it yet.
    entered.await(3, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
    held(fx) shouldBe 1
    val cancel = f.cancel.start.unsafeRunSync()
    armed.set(false)
    gate.countDown()
    cancel.joinWithNever.timeout(3.seconds).unsafeRunSync()
    held(fx) shouldBe 0
    fx.sessions.get(connId).get.current.get() shouldBe None
    fx.transport.types.last shouldBe Type.Disconnect

  it should "close the router's answer, so the statement leaves the active registry" in:
    val armed   = new java.util.concurrent.atomic.AtomicBoolean(false)
    val entered = new java.util.concurrent.CountDownLatch(1)
    val gate    = new java.util.concurrent.CountDownLatch(1)
    val fx      = setup(onEvent = {
      case _: ManagerEvent.StatementExecuted if armed.get() =>
        entered.countDown()
        gate.await(5, java.util.concurrent.TimeUnit.SECONDS)
        ()
      case _ => ()
    })
    fx.transport.prepareNeedsMore = true
    val connId = connect(fx)
    armed.set(true)
    val f = fx.door
      .handle(encodePrepareRequest(connId, 3L, PrepareRequest("SELECT 1", None, None)))
      .start
      .unsafeRunSync()
    entered.await(3, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
    // The router answered: the statement is registered, its close not yet any statement's.
    fx.router.registry.list() should have size 1
    // The cancel is requested on this thread before the gate opens: the statement's fiber runs
    // (held in the event), so the request sets its cancel at once, acted on at the fiber's next
    // cancelable step, and what is left of it is the wait for the fiber's end.
    val cancelled = f.cancel.syncStep(Int.MaxValue).unsafeRunSync() match
      case Left(rest) => rest
      case Right(_)   => IO.unit
    armed.set(false)
    gate.countDown()
    cancelled.timeout(3.seconds).unsafeRunSync()
    // Its close ran (a split run's would also give its caller and partials back, plan E).
    fx.router.registry.list() shouldBe empty
    held(fx) shouldBe 0
    fx.sessions.get(connId).get.current.get() shouldBe None

  "the evaluation of a value on a fresh link" should "be refused Transient by a draining node, sending nothing" in:
    val fx     = setup()
    val connId = connect(fx)
    val node   = fx.nodes.head
    fx.tracker.setDraining(node.nodeId, true)
    val before = fx.transport.posted.size
    val send   = fx.door.evaluateSend(fx.sessions.get(connId).get, 3L)
    send(
      node,
      "SELECT 1",
      None,
      true,
      ai.starlake.quack.edge.authz.NodePrincipal.System,
      None
    ).unsafeRunSync() match
      case NodeOutcome.Transient(m, _, _) => m should include("is draining")
      case other                          => fail(s"expected Transient, got $other")
    fx.transport.posted.size shouldBe before
    held(fx) shouldBe 0

  "an admin result's rendering" should "be refused, retryably, by a node that started draining" in:
    val fx     = setup(superuser = true, withAdmin = true)
    val connId = connect(fx)
    val node   = fx.nodes.head
    fx.tracker.setDraining(node.nodeId, true)
    val before = fx.transport.posted.size
    val resp   = fx.door
      .renderOn(
        fx.sessions.get(connId).get,
        node,
        PrepareRequest("CREATE ROLE analysts", None, None),
        3L,
        "SELECT 'ok' AS status"
      )
      .unsafeRunSync()
    errorText(resp) should include("is draining; retry")
    fx.transport.posted.size shouldBe before
    held(fx) shouldBe 0

  "a suspend" should "not wait for an open front-door transaction, whose COMMIT is told nothing was committed" in:
    val fx     = setup()
    val connId = connect(fx)
    prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
    // The drain timeout is 10 s: the suspend must not wait for the transaction, whose COMMIT
    // would itself wait for the suspend to resume the pool.
    fx.router.supervisor
      .suspendPool(poolKey, "test")
      .timeout(3.seconds)
      .unsafeRunSync()
      .isRight shouldBe true
    // The COMMIT wakes the pool. A resume respawns the nodes under their node ids, so the pin
    // finds its node id again, but on a new process: the stopped one's connection is never used,
    // the COMMIT is told nothing was committed, and the ROLLBACK runs on a fresh link.
    fx.transport.deadConnections = fx.transport.connectionIds
    val sent = fx.transport.posted.size
    errorText(prepare(fx, connId, "COMMIT")) shouldBe FlightSqlRouter.PinLostCommitAnswer
    // Only a best-effort DISCONNECT reached a stopped process's connection, never a statement.
    fx.transport.posted.toList
      .drop(sent)
      .filter(f => fx.transport.deadConnections.contains(f.header.connectionId))
      .map(_.header.msgType)
      .distinct shouldBe List(Type.Disconnect)
    // The COMMIT ended the transaction: the session runs on, no ROLLBACK needed.
    prepare(fx, connId, "SELECT 1") shouldBe prepareResp(false)

  "an open transaction whose node was respawned under the same id" should "be aborted without a statement to the new process" in:
    val fx     = setup()
    val connId = connect(fx)
    prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
    val txNode =
      fx.sessions.get(connId).flatMap(_.txLink.get()).map(_._1).getOrElse(fail("no transaction"))
    // A crash respawn, a restart, a resume: same node id, new process.
    fx.router.supervisor.restartNode(poolKey, txNode).unsafeRunSync().isRight shouldBe true
    fx.router.supervisor.get(poolKey).get.nodes.map(_.nodeId) should contain(txNode)
    val sent = fx.transport.posted.size
    // Its next statement is not relayed on the old connection: the transaction ends, the session
    // is fenced, and only a best-effort DISCONNECT goes out on it (a random id the new process
    // does not know), so a process that survived its stop would not keep the transaction open.
    val oldConn = fx.sessions.get(connId).get.txLink.get().get._2.nodeConnectionId
    errorText(prepare(fx, connId, "SELECT 1")) shouldBe FlightSqlRouter.PinLostAnswer
    // The COMMIT is told nothing was committed, never that its outcome is unknown, and is not
    // advised to ROLLBACK: the transaction is over.
    errorText(prepare(fx, connId, "COMMIT")) shouldBe FlightSqlRouter.PinLostCommitAnswer
    postedSince(fx, sent) shouldBe List((Type.Disconnect, oldConn))
    held(fx) shouldBe 0
    // Out of the transaction, the session carries on on the new process.
    prepare(fx, connId, "SELECT 2") shouldBe prepareResp(false)

  // ---- a kill or a time limit fences before it talks to the node -----------------------------

  private val Killed   = "killed by an administrator"
  private val Insert   = "INSERT INTO t VALUES (1)"
  private val TimedOut = "time limit"

  /** How a test stops the only listed statement, returning the cancel handles it holds back. */
  private final case class Stop(name: String, run: Fixture => List[() => Unit])

  private val ByKill = Stop(
    "a kill",
    fx =>
      val held = scala.collection.mutable.ListBuffer.empty[() => Unit]
      fx.router.registry
        .kill(fx.router.registry.list().head.id, stop => { held += stop; () }) shouldBe defined
      held.toList
  )

  private val ByTimeLimit = Stop(
    "the time limit",
    fx =>
      val taken = fx.router.registry.takeOverdue(Instant.now().plusSeconds(7200))
      taken should have size 1
      taken.map(_._2)
  )

  private def limited(stamping: Boolean = false, onEvent: ManagerEvent => Unit = _ => ()) =
    setup(stamping = stamping, statementTimeout = Some(1.hour), onEvent = onEvent)

  private def writes(fx: Fixture): List[String] =
    fx.transport.prepared.toList
      .filterNot(_.isHandle)
      .map(_.sql)
      .filter(sql => sql.contains("INSERT INTO t") || sql.startsWith("COMMIT"))

  private def disconnected(fx: Fixture): Set[String] =
    fx.transport.posted.toList
      .filter(_.header.msgType == Type.Disconnect)
      .map(_.header.connectionId)
      .toSet

  /** BEGIN, then a SELECT whose result is not read to its end. */
  private def streamingInTx(fx: Fixture): String =
    val connId = connect(fx)
    prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
    fx.transport.prepareNeedsMore = true
    prepare(fx, connId, "SELECT 1") shouldBe prepareResp(true)
    fx.transport.prepareNeedsMore = false
    connId

  /** A stamped write whose COMMIT waits for the client to read its result. */
  private def pendingWrite(fx: Fixture): String =
    val connId = connect(fx)
    fx.transport.prepareNeedsMore = true
    prepare(fx, connId, StampedWrite) shouldBe prepareResp(true)
    fx.transport.prepareNeedsMore = false
    fetch(fx, connId) shouldBe fetchResp(true)
    connId

  for (stop, reason) <- List(ByKill -> "the statement was killed", ByTimeLimit -> TimedOut) do

    s"${stop.name} whose cancel handle has not run yet" should "fence the transaction before the client's next statement" in {
      val fx     = limited()
      val connId = streamingInTx(fx)
      val held   = stop.run(fx)
      val next   = prepare(fx, connId, Insert)
      held.foreach(_())
      val commit = prepare(fx, connId, "COMMIT")
      withClue("statements the node ran in a stopped transaction: ")(writes(fx) shouldBe Nil)
      errorText(next) should include(Killed)
      errorText(commit) should include(Killed)
      fx.sessions.get(connId).get.txLink.get() shouldBe None
      fx.router.sessions.get(connId).get.txOpen shouldBe false
      fx.transport.types should contain(Type.CancelRequest)
      disconnected(fx) shouldBe fx.transport.connectionIds

    }
    it should "interrupt and disconnect the transaction's connection when it does run" in:
      val fx     = limited()
      val connId = streamingInTx(fx)
      val held   = stop.run(fx)
      // Fenced at once, with nothing said to the node yet.
      fx.sessions.get(connId).get.txLink.get() shouldBe None
      fx.sessions.get(connId).get.txAborted.get() shouldBe Some(QuackFrontDoor.TxKilledMessage)
      fx.transport.types should not contain Type.CancelRequest
      held.foreach(_())
      fx.transport.posted.takeRight(2).map(f => f.header.msgType -> f.header.connectionId) shouldBe
        List(Type.CancelRequest -> "NODE2", Type.Disconnect -> "NODE2")

    it should "relay nothing more for the stopped statement" in:
      val fx     = limited()
      val connId = streamingInTx(fx)
      stop.run(fx)
      val before = fx.transport.posted.size
      errorText(fetch(fx, connId)) should include(Killed)
      // What the client's other threads read.
      errorText(fetch(fx, connId)) should include(Killed)
      fx.door.handle(bare(Type.HeartbeatRequest, connId)).unsafeRunSync() shouldBe success
      // Only the stopped statement's CANCEL_REQUEST and DISCONNECT, never what the client sent.
      fx.transport.posted.toList
        .drop(before)
        .map(_.header.msgType)
        .filterNot(
          Set(Type.CancelRequest, Type.Disconnect)
        ) shouldBe empty

    it should "leave the client's next transaction alone when it runs after ROLLBACK" in:
      val fx     = limited()
      val connId = streamingInTx(fx)
      val held   = stop.run(fx)
      prepare(fx, connId, "ROLLBACK") shouldBe prepareResp(false)
      prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
      val link = fx.sessions.get(connId).get.txLink.get().get._2
      held.foreach(_())
      fx.sessions.get(connId).get.txLink.get().map(_._2) shouldBe Some(link)
      prepare(fx, connId, "COMMIT") shouldBe prepareResp(false)
      disconnected(fx) shouldBe fx.transport.connectionIds

    it should "leak no connection when the client disconnects before it runs" in:
      val fx     = limited()
      val connId = streamingInTx(fx)
      val held   = stop.run(fx)
      fx.door.handle(bare(Type.Disconnect, connId)).unsafeRunSync() shouldBe success
      disconnected(fx) shouldBe fx.transport.connectionIds
      held.foreach(_())
      fx.sessions.size shouldBe 0

    s"${stop.name} while the node is slow to answer the interrupt" should "have fenced the transaction already" in {
      val fx     = limited()
      val connId = streamingInTx(fx)
      val asked  = new java.util.concurrent.CountDownLatch(1)
      val answer = new java.util.concurrent.CountDownLatch(1)
      fx.transport.onCancel = () =>
        asked.countDown()
        answer.await(10, java.util.concurrent.TimeUnit.SECONDS)
        ()
      val stopping = IO.blocking(stop.run(fx).foreach(_())).start.unsafeRunSync()
      asked.await(10, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
      val commit = prepare(fx, connId, "COMMIT")
      answer.countDown()
      stopping.joinWithNever.unsafeRunSync()
      withClue("statements the node ran in a stopped transaction: ")(writes(fx) shouldBe Nil)
      errorText(commit) should include(Killed)

    }
    s"${stop.name} while the node runs a transaction's statement" should "end the transaction, whatever the node answers" in {
      val fx     = limited()
      val connId = connect(fx)
      prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
      var held = List.empty[() => Unit]
      fx.transport.onPrepare = p => if p.sql.contains("INSERT INTO t") then held = stop.run(fx)
      val insert = prepare(fx, connId, Insert)
      held.foreach(_())
      val commit = prepare(fx, connId, "COMMIT")
      errorText(insert) should include(Killed)
      errorText(commit) should include(Killed)
      writes(fx).filter(_.startsWith("COMMIT")) shouldBe Nil
      disconnected(fx) shouldBe fx.transport.connectionIds

    }
    s"${stop.name} of a client's COMMIT already sent to the node" should "leave it alone and record nothing" in {
      val fx     = limited()
      val connId = connect(fx)
      prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
      var found = -1
      fx.transport.onPrepare = p =>
        if p.sql.endsWith("COMMIT") && !p.isHandle then
          found =
            if stop == ByKill then fx.router.registry.kill(fx.router.registry.list().head.id).size
            else fx.router.registry.takeOverdue(Instant.now().plusSeconds(7200)).size
      val commit = prepare(fx, connId, "COMMIT")
      withClue("statements recorded as stopped: ")(found shouldBe 0)
      commit shouldBe prepareResp(false)
      fx.router.history.snapshot(10).head.status shouldBe "ok"

    }
    s"${stop.name} of a stamped write with its COMMIT pending" should "send no COMMIT when the client reads to the end first" in {
      val fx     = limited(stamping = true)
      val connId = pendingWrite(fx)
      val held   = stop.run(fx)
      val end    = fetch(fx, connId)
      held.foreach(_())
      writes(fx).filter(_ == "COMMIT") shouldBe Nil
      errorText(end) should include(reason)
      disconnected(fx) shouldBe fx.transport.connectionIds

    }
    it should "send no COMMIT when it lands as the node answered the write" in:
      var fx: Fixture = null
      var held        = List.empty[() => Unit]
      fx = limited(
        stamping = true,
        onEvent = {
          case _: ManagerEvent.StatementExecuted => held = stop.run(fx)
          case _                                 => ()
        }
      )
      val connId = connect(fx)
      val answer = prepare(fx, connId, StampedWrite)
      held should have size 1
      held.foreach(_())
      writes(fx).filter(_ == "COMMIT") shouldBe Nil
      errorText(answer) should include(reason)
      disconnected(fx) shouldBe fx.transport.connectionIds

    it should "leave a COMMIT already sent to finish" in:
      val fx     = limited(stamping = true)
      val connId = pendingWrite(fx)
      var found  = -1
      fx.transport.onPrepare = p =>
        if p.sql == "COMMIT" then
          found =
            if stop == ByKill then fx.router.registry.kill(fx.router.registry.list().head.id).size
            else fx.router.registry.takeOverdue(Instant.now().plusSeconds(7200)).size
      val end = fetch(fx, connId)
      withClue("statements recorded as stopped: ")(found shouldBe 0)
      end shouldBe fetchResp(false)
      fx.router.registry.list() shouldBe Nil

    it should "record that COMMIT when the node refuses it" in:
      val conflict = "Transaction conflict: catalog was modified by a concurrent transaction"
      val fx       = limited(stamping = true)
      val connId   = pendingWrite(fx)
      var found    = -1
      fx.transport.onPrepare = p =>
        if p.sql == "COMMIT" then
          found =
            if stop == ByKill then fx.router.registry.kill(fx.router.registry.list().head.id).size
            else fx.router.registry.takeOverdue(Instant.now().plusSeconds(7200)).size
          fx.transport.prepareError = Some(conflict)
      errorText(fetch(fx, connId)) should include("conflict")
      found shouldBe 0
      outcomes(fx) shouldBe List("ok" -> None, "permanent" -> Some(conflict))

    s"${stop.name} while a FETCH is answered with an error" should "answer it as stopped and record nothing more" in {
      for lost <- List(false, true) do
        withClue(s"connection lost=$lost: ") {
          val fx     = limited()
          val connId = connect(fx)
          fx.transport.prepareNeedsMore = true
          prepare(fx, connId, "SELECT 1") shouldBe prepareResp(true)
          var held = List.empty[() => Unit]
          fx.transport.onFetch = () => held = stop.run(fx)
          if lost then fx.transport.losesFetches = true
          else fx.transport.fetchReply = Some(encodeError(Refusal))
          errorText(fetch(fx, connId)) should include(reason)
          errorText(fetch(fx, connId)) should include(reason)
          held.foreach(_())
          outcomes(fx) shouldBe List("ok" -> None)
          fx.router.registry.list() shouldBe Nil
          disconnected(fx) shouldBe fx.transport.connectionIds
        }
    }

    s"${stop.name} as a BEGIN is answered" should "open no transaction" in:
      var fx: Fixture = null
      var armed       = false
      fx = limited(onEvent = {
        case _: ManagerEvent.StatementExecuted if armed =>
          armed = false
          stop.run(fx).foreach(_())
        case _ => ()
      })
      val connId = connect(fx)
      armed = true
      errorText(prepare(fx, connId, "BEGIN")) should include(reason)
      fx.sessions.get(connId).get.txLink.get() shouldBe None
      fx.sessions.get(connId).get.txAborted.get() shouldBe None
      disconnected(fx) shouldBe fx.transport.connectionIds

  "a kill as a transaction's write is answered" should "answer it as stopped and fence" in {
    var fx: Fixture = null
    var armed       = false
    fx = limited(onEvent = {
      case _: ManagerEvent.StatementExecuted if armed =>
        armed = false
        ByKill.run(fx).foreach(_())
      case _ => ()
    })
    val connId = connect(fx)
    prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
    armed = true
    errorText(prepare(fx, connId, Insert)) should include(Killed)
    errorText(prepare(fx, connId, "COMMIT")) should include(Killed)
    writes(fx).filter(_.startsWith("COMMIT")) shouldBe Nil
    disconnected(fx) shouldBe fx.transport.connectionIds
  }

  "a kill as a ROLLBACK is answered" should "find nothing left to stop" in {
    var fx: Fixture = null
    var armed       = false
    var found       = -1
    fx = limited(onEvent = {
      case _: ManagerEvent.StatementExecuted if armed =>
        armed = false
        found = fx.router.registry.list().flatMap(s => fx.router.registry.kill(s.id)).size
      case _ => ()
    })
    val connId = connect(fx)
    prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
    armed = true
    prepare(fx, connId, "ROLLBACK") shouldBe prepareResp(false)
    found shouldBe 0
    fx.sessions.get(connId).get.txAborted.get() shouldBe None
  }

  "a batch led by COMMIT" should "stay killable while the node runs it" in {
    val fx     = limited()
    val connId = connect(fx)
    prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
    var found = -1
    fx.transport.onPrepare = p =>
      if p.sql.contains("SELECT 2") then
        found = fx.router.registry.kill(fx.router.registry.list().head.id).size
    errorText(prepare(fx, connId, "COMMIT; SELECT 2")) should include(Killed)
    found shouldBe 1
  }

  "a batch led by ROLLBACK" should "not run again once stopped" in {
    val fx     = limited()
    val connId = connect(fx)
    prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
    val batch = s"ROLLBACK; $Insert"
    var sent  = 0
    fx.transport.onPrepare = p =>
      if p.sql.contains(Insert) then
        sent += 1
        if sent == 1 then ByKill.run(fx).foreach(_())
    errorText(prepare(fx, connId, batch)) should include(Killed)
    sent shouldBe 1
    errorText(prepare(fx, connId, "SELECT 1")) should include(Killed)
    prepare(fx, connId, "ROLLBACK") shouldBe prepareResp(false)
    prepare(fx, connId, "SELECT 1") shouldBe prepareResp(false)
  }

  it should "not run again once its connection is lost" in {
    val fx     = limited()
    val connId = connect(fx)
    prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
    fx.transport.statementTransportFailures = 1
    messageType(prepare(fx, connId, s"ROLLBACK; $Insert")) shouldBe Type.ErrorResponse
    writes(fx).count(_.contains(Insert)) shouldBe 1
    prepare(fx, connId, "ROLLBACK") shouldBe prepareResp(false)
  }

  "a stamped write retried on another node" should "send no COMMIT once killed" in {
    val fx     = limited(stamping = true)
    val connId = connect(fx)
    fx.transport.unreachablePorts = Set(fx.nodes.head.port)
    fx.transport.prepareNeedsMore = true
    prepare(fx, connId, StampedWrite) shouldBe prepareResp(true)
    fx.router.history.snapshot(10).map(_.status) should contain("transient")
    fx.transport.prepareNeedsMore = false
    fetch(fx, connId) shouldBe fetchResp(true)
    val held = ByKill.run(fx)
    errorText(fetch(fx, connId)) should include("the statement was killed")
    held.foreach(_())
    writes(fx).filter(_ == "COMMIT") shouldBe Nil
  }

  // ---- the answer of an engine run ------------------------------------------------------------

  private object SplitsEverything extends SplitDecisions:
    private val plan = EnginePlanned(
      TpchStageGraphsSpec.facts("q01"),
      EnginePlan(ScheduleSpec.golden("q01"), 1.0, Map.empty, 2L << 30),
      Some(7L),
      2
    )
    def wants(key: PoolKey): Boolean                             = true
    def decide(request: SplitRequest): IO[Option[SplitDecision]] = IO.pure(
      Some(
        SplitDecision(
          SplitDecision.Split,
          SplitDecision.WouldSplit,
          Some("default_rate"),
          Some(2L << 30),
          Some(plan),
          pipelineBreaker = true
        )
      )
    )
    def learn(
        key: PoolKey,
        shape: Option[String],
        status: String,
        durationMs: Long,
        decision: SplitDecision
    ): Unit = ()

  /** Answers with its final stage, under a close that counts, run once, as the engine's. */
  private final class AnsweringRunner extends EngineRunning:
    val closes                      = new AtomicInteger(0)
    @volatile var close: () => Unit = () => ()

    def run[A](
        request: EngineRunRequest,
        finalStage: EngineRunning.FinalStage[A]
    ): IO[SplitRunResult[A]] =
      cats.effect
        .Deferred[IO, Unit]
        .flatMap(finalStage(request.preferred, "SELECT 1", request.principal, _))
        .map {
          case NodeOutcome.Ok(value, latency, release) =>
            val done = new java.util.concurrent.atomic.AtomicBoolean(false)
            close = () =>
              if done.compareAndSet(false, true) then
                closes.incrementAndGet()
                release()
            SplitRunResult
              .Answered(value, close, request.preferred, latency, SplitRecord(0, Nil))
          case other => fail(s"the final stage answered $other")
        }

  /** An engine run's answer the client has not read to its end. */
  private def splitAnswer(): (Fixture, AnsweringRunner) =
    val runner = new AnsweringRunner
    val fx     = setup(splitRunner = Some(runner))
    val connId = connect(fx)
    fx.transport.prepareNeedsMore = true
    prepare(fx, connId, "SELECT 1") shouldBe prepareResp(true)
    (fx, runner)

  private def stopsSent(fx: Fixture): List[Int] =
    fx.transport.typesSinceHandshake.filter(Set(Type.CancelRequest, Type.Disconnect))

  "the engine run's close of a live answer" should "interrupt it before it disconnects" in {
    val (fx, runner) = splitAnswer()
    stopsSent(fx) shouldBe Nil
    // What the run's own time limit does to an answer still open (EngineRunner.cutAnswer).
    runner.close()
    stopsSent(fx) shouldBe List(Type.CancelRequest, Type.Disconnect)
  }

  "a kill of an engine run's answer" should "close the run too, and disconnect once" in:
    val (fx, runner) = splitAnswer()
    fx.router.registry.kill(fx.router.registry.list().head.id) shouldBe defined
    runner.closes.get() shouldBe 1
    stopsSent(fx) shouldBe List(Type.CancelRequest, Type.Disconnect)

  "a stop" should "interrupt and disconnect a second link after it released the first" in:
    val fx               = setup()
    val connId           = connect(fx)
    val session          = fx.sessions.get(connId).get
    val stop             = new QuackStop(session, opensTx = false, unpin = () => ())
    def link(id: String) = new QuackNodeLink(
      fx.transport,
      new URI("http://127.0.0.1:21800"),
      id,
      () => "",
      NodeHold.none,
      fx.nodes.head,
      () => true
    )
    stop.runsOn(link("A"))
    stop.release(interrupt = false).unsafeRunSync()
    stop.runsOn(link("B"))
    stop.release(interrupt = true).unsafeRunSync()
    fx.transport.sinceHandshake.map(f => f.header.msgType -> f.header.connectionId) shouldBe
      List(Type.Disconnect -> "A", Type.CancelRequest -> "B", Type.Disconnect -> "B")
