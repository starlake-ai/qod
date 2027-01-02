package ai.starlake.quack.edge.quack

import ai.starlake.quack.edge.*
import ai.starlake.quack.edge.adapter.*
import ai.starlake.quack.edge.auth.AuthenticationService
import ai.starlake.quack.edge.authz.HandleInspector
import ai.starlake.quack.edge.config.AuthenticationConfig
import ai.starlake.quack.edge.meta.MetadataFilterRewriter
import ai.starlake.quack.model.*
import ai.starlake.quack.ondemand.PoolSupervisor
import ai.starlake.quack.ondemand.api.{
  ActiveStatementHandlers,
  KillStatementRequest,
  KillStatementResponse
}
import ai.starlake.quack.ondemand.auth.SessionScope
import ai.starlake.quack.ondemand.rbac.{AuthorizedHandshake, EffectiveSet}
import ai.starlake.quack.ondemand.runtime.QuackBackend
import ai.starlake.quack.ondemand.state.{InMemoryControlPlaneStore, RbacUser, RoleColumnPolicy}
import ai.starlake.quack.ondemand.telemetry.{EventJournal, StatementQuery}
import ai.starlake.quack.ondemand.telemetry.testkit.RecordingTelemetryStore
import ai.starlake.quack.spi.{ManagerEvent, ManagerEventSink}
import ai.starlake.quack.security.InMemoryAuthService
import ai.starlake.quack.split.*
import ai.starlake.quack.split.engine.{
  BytesRead,
  EnginePlan,
  EnginePlanned,
  EngineRunRequest,
  EngineRunning,
  ScheduleSpec,
  TpchStageGraphsSpec
}
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import cats.syntax.all.*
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

  /** DuckDB's answer to a statement a CANCEL_REQUEST interrupted. */
  private val InterruptedError = "INTERRUPT Error: Interrupted!"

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

    /** Takes DISCONNECTs and never answers them, as a server that went away. */
    @volatile var losesDisconnects: Boolean = false

    /** Runs once, while the next FETCH is with the node. */
    @volatile var duringFetch: Option[() => Unit] = None

    /** Fails every FETCH in transport. */
    @volatile var losesFetches: Boolean = false

    /** Fails the statement's FETCHes in transport from this one on, counted from 1. */
    @volatile var losesFetchesFrom: Int      = Int.MaxValue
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

    /** The PREPAREs it matches are held as a node holds a statement it runs: the request ends for
      * no cancel, as the JDK's blocking exchange, but with DuckDB's interrupt once a CANCEL_REQUEST
      * comes on its connection (never while `deaf`), or with `letGo`'s answer.
      */
    @volatile var holdWhen: Prepared => Boolean = _ => false
    @volatile var deaf: Boolean                 = false
    private val holding = TrieMap.empty[String, cats.effect.Deferred[IO, Array[Byte]]]

    /** Statements held now. */
    def held: Int = holding.size

    /** Answers every statement held now. */
    def letGo(answer: Array[Byte]): Unit =
      holding.keys.toList.flatMap(holding.remove).foreach(_.complete(answer).unsafeRunSync())

    private def hold(f: Frame, p: Prepared): IO[Array[Byte]] =
      IO.deferred[Array[Byte]].flatMap { answered =>
        IO {
          posted.synchronized { posted += f; prepared += p }
          holding.put(p.connectionId, answered)
        } *> IO.uncancelable(_ => answered.get)
      }

    /** The first of these CANCEL_REQUESTs stop nothing: the very first is answered once the
      * statement stopped, the others at once, as a node answers them.
      */
    @volatile var losesCancels: Int = 0
    private val stoppedAtLast       = cats.effect.Deferred.unsafe[IO, Unit]

    def post(uri: URI, body: Array[Byte]): IO[Array[Byte]] =
      if losesCancels > 0 && frame(body).exists(_.header.msgType == Type.CancelRequest) then
        IO(posted.synchronized {
          posted += frame(body).toOption.get
          posted.count(_.header.msgType == Type.CancelRequest)
        }).flatMap { n =>
          if n > losesCancels then stoppedAtLast.complete(()).void
          else IO.whenA(n == 1)(stoppedAtLast.get)
        }.as(success)
      else taken(uri, body)

    private def taken(uri: URI, body: Array[Byte]): IO[Array[Byte]] = IO.defer {
      val sent = frame(body).toOption
      val kept = sent
        .filter(_.header.msgType == Type.PrepareRequest)
        .flatMap(f =>
          decodePrepareRequest(f).toOption
            .map(r => (f, Prepared(r.sql, uri, f.header.connectionId)))
        )
        .filter((_, p) => !p.isHandle && holdWhen(p))
      val interrupted = sent
        .filter(f => f.header.msgType == Type.CancelRequest && !deaf)
        .flatMap(f => holding.remove(f.header.connectionId))
      kept match
        case Some((f, p)) => hold(f, p)
        case None         =>
          val lost = losesDisconnects && sent.exists(_.header.msgType == Type.Disconnect)
          // Recorded before it takes effect, so `posted` holds it once the statement ended.
          served(uri, body)
            .flatTap(_ => interrupted.traverse_(_.complete(encodeError(InterruptedError))))
            .flatMap(answer => if lost then IO.never else IO.pure(answer))
    }

    private def served(uri: URI, body: Array[Byte]): IO[Array[Byte]] = IO.defer {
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
              if losesFetches || fetchesServed >= losesFetchesFrom then
                throw QuackWireError.Transient(StatementTransportError)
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
        // Each spawn is a new process, as on a real backend: a port and a start time of its own,
        // under the node id it replaces when it is a respawn. The number is taken in one step, as
        // a pool's nodes start side by side.
        val spawn = spawns.getAndIncrement()
        val r     = RunningNode(
          s.nodeId,
          s.poolKey,
          s.role,
          "127.0.0.1",
          21800 + spawn,
          "nodetok",
          Some(1L),
          None,
          Instant.EPOCH.plusSeconds(spawn.toLong),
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
      metadataFilterRewriter = new MetadataFilterRewriter(enabled = true, opaTenant = _ => false),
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

  private def hello(token: String, leaseSec: Long = 0L) =
    ConnectionRequest(token, "v2.0.0", "osx_arm64", 3L, 3L, "qod-test", leaseSec)

  /** `leaseSec` is the heartbeat lease the client asks for, none by default. */
  private def connect(fx: Fixture, token: String = Token, leaseSec: Long = 0L): String =
    val resp = fx.door.handle(encodeConnectionRequest(hello(token, leaseSec), 1L)).unsafeRunSync()
    messageType(resp) shouldBe Type.ConnectionResponse
    decodeConnectionResponse(resp).toOption.get._1

  /** The uuid of every result the scripted node answers, so the one a client's PREPARE gives. */
  private val ResultUuid = Hugeint(0L, 5L)

  private def prepare(
      fx: Fixture,
      connId: String,
      sql: String,
      uuid: Hugeint = ResultUuid
  ): Array[Byte] =
    fx.door
      .handle(encodePrepareRequest(connId, 3L, PrepareRequest(sql, Some(uuid), None)))
      .unsafeRunSync()

  private def fetch(fx: Fixture, connId: String): Array[Byte] =
    fx.door.handle(encodeFetchRequest(connId, 3L, ResultUuid, 1L)).unsafeRunSync()

  /** A FETCH_REQUEST with these body fields, as a client that writes its own messages sends it. */
  private def fetchOf(connId: String, fields: Array[Byte]*): Array[Byte] =
    encodeHeader(Header(Type.FetchRequest, connId, 3L)) ++ fields.flatten ++ Array[Byte](-1, -1)

  /** The fields of a FETCH of batch 1 of [[ResultUuid]]'s result, each as a client writes it. */
  private val (uuidField, batchField, ackField) =
    val whole        = frame(encodeFetchRequest("C", 3L, ResultUuid, 1L)).toOption.get
    val body         = whole.bytes.drop(whole.bodyStart).dropRight(2)
    val (uuid, rest) = body.splitAt(body.length - 6)
    (uuid, rest.take(3), rest.drop(3))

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

  it should "take a ROLLBACK behind a semicolon as the one that lifts the fence" in:
    val fx     = setup()
    val connId = failedInTx(fx)
    errorText(prepare(fx, connId, "SELECT 2")) shouldBe TxAbortedError
    prepare(fx, connId, ";ROLLBACK") shouldBe prepareResp(false)
    fx.transport.shape.takeRight(4) shouldBe List(HandleMarker, "BEGIN", HandleMarker, ";ROLLBACK")
    fx.sessions.get(connId).get.txAborted.get() shouldBe None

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

  // ---- a FETCH that asks nothing of the running statement ----

  /** A session with a client transaction whose statement still produces on its node. */
  private def runningInTransaction(limitSec: Option[Int] = None): (Fixture, String) =
    val fx = setup()
    fx.router.supervisor
      .setPoolStatementTimeout(poolKey, limitSec, bySuperuser = true)
      .unsafeRunSync()
    val connId = connect(fx)
    prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
    fx.transport.prepareNeedsMore = true
    prepare(fx, connId, "SELECT * FROM big") shouldBe prepareResp(true)
    (fx, connId)

  "a FETCH that asks nothing of the running statement" should "leave it within reach of a kill" in:
    val zero  = Array[Byte](2, 0, 0)
    val cases = List[(String, String => Array[Byte], String)](
      ("another uuid", encodeFetchRequest(_, 3L, Hugeint(0L, 6L), 1L), "Result has been closed"),
      ("batch 0", fetchOf(_, uuidField, zero), "missing its batch index"),
      ("no batch", fetchOf(_, uuidField), "missing its batch index"),
      ("no uuid", fetchOf(_, batchField), "malformed FETCH_REQUEST"),
      ("an unknown field", fetchOf(_, uuidField, Array[Byte](9, 0, 1)), "malformed FETCH_REQUEST")
    )
    for
      (what, bad, answer) <- cases
      inTransaction       <- List(false, true)
    do
      withClue(s"$what, in a transaction: $inTransaction: ") {
        val (fx, connId) = if inTransaction then runningInTransaction() else answering("SELECT 1")
        val before       = fx.transport.posted.size
        errorText(fx.door.handle(bad(connId)).unsafeRunSync()) should include(answer)
        fx.transport.posted should have size before
        fx.router.registry.list() should have size 1
        outcomes(fx).last shouldBe ("ok" -> None)
        fx.router.registry.kill(fx.router.registry.list().head.id) should not be empty
        fx.transport.types.drop(before) shouldBe List(Type.CancelRequest, Type.Disconnect)
      }

  it should "leave it within reach of its time limit" in:
    val (fx, connId) = runningInTransaction(limitSec = Some(60))
    // What a node answers such a FETCH, were it sent there.
    fx.transport.fetchReply = Some(encodeError("Result has been closed"))
    fx.door.handle(encodeFetchRequest(connId, 3L, Hugeint(0L, 6L), 1L)).unsafeRunSync()
    fx.router.registry.expire(Instant.now().plusSeconds(86400)) should have size 1
    fx.transport.types.takeRight(2) shouldBe List(Type.CancelRequest, Type.Disconnect)

  "a late FETCH" should "not end the statement that came after its own" in:
    val fx     = setup()
    val connId = connect(fx)
    fx.transport.prepareNeedsMore = true
    prepare(fx, connId, "SELECT 1") shouldBe prepareResp(true)
    prepare(fx, connId, "SELECT 2", Hugeint(0L, 6L)) shouldBe prepareResp(true)
    errorText(fetch(fx, connId)) shouldBe "Result has been closed"
    fx.router.registry.list().map(_.sql) shouldBe List("SELECT 2")

  "a client's FETCH" should "be written again for the node, which reads its fields in one order" in:
    val (fx, connId) = answering("SELECT * FROM big")
    val third        = Array[Byte](2, 0, 3)
    val acked        = Array[Byte](3, 0, 1)
    fx.door.handle(fetchOf(connId, acked, third, uuidField, uuidField)).unsafeRunSync()
    val sent = fx.transport.posted.last
    sent.header.clientQueryId shouldBe 3L
    decodeFetchRequest(sent) shouldBe Right(FetchRequest(ResultUuid, 3L, 1L))
    sent.bytes.drop(sent.bodyStart).toList shouldBe
      (uuidField ++ third ++ acked ++ Array[Byte](-1, -1)).toList

  "a FETCH the node answers with an error" should "have the statement stopped on its node, in a transaction too" in:
    for inTransaction <- List(false, true) do
      val (fx, connId) = if inTransaction then runningInTransaction() else answering("SELECT 1")
      fx.transport.fetchReply = Some(encodeError("Out of Memory Error: could not allocate"))
      val before = fx.transport.posted.size
      errorText(fetch(fx, connId)) should include("could not allocate")
      fx.router.registry.list() shouldBe Nil
      fx.transport.types.drop(before).take(2) shouldBe List(Type.FetchRequest, Type.CancelRequest)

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

  it should "be answered as of unknown outcome when its COMMIT is lost in transport" in:
    // The COMMIT went out: the rows may be kept, and a client told otherwise loads them twice.
    for more <- List(false, true) do
      val fx = setup(stamping = true)
      fx.transport.prepareNeedsMore = more
      fx.transport.fetchChunksBeforeEnd = 0
      fx.transport.onPrepare =
        p => if p.sql == "COMMIT" then fx.transport.statementTransportFailures = 1
      val connId = connect(fx)
      val answer = prepare(fx, connId, StampedWrite)
      withClue(s"more=$more: ") {
        errorText(if more then fetch(fx, connId) else answer) shouldBe
          "the statement's outcome is unknown: its node connection failed after it was sent " +
          s"($StatementTransportError); it may have run, check the data before retrying"
        outcomes(fx) shouldBe List("ok" -> None, "transient" -> Some(StatementTransportError))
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

  // A DuckDB client that feeds a write its rows (SEND_DATA) reads the one row of its result, the
  // count, and asks for nothing after it: no terminal FETCH ever comes.
  private val FedWrite = "INSERT INTO t SELECT * FROM scan_data_from_quack_client('s')"

  /** A session whose stamped [[FedWrite]] got its rows and waits for its result to be read, the
    * node holding `batches` of it.
    */
  private def fed(batches: Int = 1, limitSec: Option[Int] = None): (Fixture, String) =
    val fx = setup(stamping = true)
    fx.router.supervisor
      .setPoolStatementTimeout(poolKey, limitSec, bySuperuser = true)
      .unsafeRunSync()
    fx.transport.prepareNeedsMore = true
    fx.transport.fetchChunksBeforeEnd = batches
    val connId = connect(fx)
    prepare(fx, connId, FedWrite) shouldBe prepareResp(true)
    fx.door.handle(bare(Type.DataRequest, connId)).unsafeRunSync() shouldBe success
    fx.transport.prepared.map(_.sql) should not contain "COMMIT"
    (fx, connId)

  private def commits(fx: Fixture): Int = fx.transport.prepared.count(_.sql == "COMMIT")

  "a stamped write the client feeds" should "commit once its count is read" in:
    val (fx, connId) = fed()
    val before       = fx.transport.posted.size
    fetch(fx, connId) shouldBe fetchResp(true)
    commits(fx) shouldBe 1
    // The manager asked the node for the batch after the client's, of the same result.
    val asked = fx.transport.posted.toList
      .slice(before, before + 2)
      .map(decodeFetchRequest(_).toOption.get)
    asked.map(_.uuid).distinct should have size 1
    asked.map(_.batchIndex) shouldBe List(asked.head.batchIndex, asked.head.batchIndex + 1)
    fx.router.registry.list() shouldBe empty
    // A client that does ask for the end gets it, not that the result is closed.
    fetch(fx, connId) shouldBe fetchResp(false)
    fx.door.handle(bare(Type.Disconnect, connId)).unsafeRunSync()
    commits(fx) shouldBe 1
    outcomes(fx) shouldBe List("ok" -> None)

  it should "not commit while the node still holds rows of its result" in:
    val (fx, connId) = fed(batches = 3)
    fetch(fx, connId) shouldBe fetchResp(true)
    commits(fx) shouldBe 0
    fx.router.registry.list() should have size 1

  it should "answer the count with the error of a refused COMMIT" in:
    val conflict     = "Transaction conflict: catalog was modified by a concurrent transaction"
    val (fx, connId) = fed()
    fx.transport.onPrepare =
      p => if p.sql == "COMMIT" then fx.transport.prepareError = Some(conflict)
    errorText(fetch(fx, connId)) should include("conflict")
    outcomes(fx) shouldBe List("ok" -> None, "permanent" -> Some(conflict))
    fx.router.registry.list() shouldBe empty

  it should "not commit, nor read as written, when the end of its result is lost" in:
    val (fx, connId) = fed()
    // The count reaches the manager; what follows it does not.
    fx.transport.duringFetch = Some(() => fx.transport.losesFetchesFrom = 2)
    errorText(fetch(fx, connId)) shouldBe StatementTransportError
    commits(fx) shouldBe 0
    outcomes(fx) shouldBe List("ok" -> None, "transient" -> Some(StatementTransportError))

  it should "answer an error, not a count of rows that are not kept, to a FETCH it cannot read" in:
    val (fx, connId) = fed()
    // A field this manager does not know, ahead of the message's terminator.
    val unknown = fetchOf(connId, uuidField, batchField, ackField, Array[Byte](9, 0, 1))
    errorText(fx.door.handle(unknown).unsafeRunSync()) should include("malformed FETCH_REQUEST")
    commits(fx) shouldBe 0
    // The write waits as it did, for a FETCH that reads its count or for the client to go.
    fx.router.registry.list() should have size 1
    fetch(fx, connId) shouldBe fetchResp(true)
    commits(fx) shouldBe 1

  it should "leave its COMMIT to the client inside a transaction" in:
    val fx     = setup(stamping = true)
    val connId = connect(fx)
    prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
    fx.transport.prepareNeedsMore = true
    prepare(fx, connId, FedWrite) shouldBe prepareResp(true)
    fx.door.handle(bare(Type.DataRequest, connId)).unsafeRunSync() shouldBe success
    fetch(fx, connId) shouldBe fetchResp(true)
    commits(fx) shouldBe 0
    fx.transport.types.count(_ == Type.FetchRequest) shouldBe 1

  it should "not commit, nor read as written, once a kill took it" in:
    for whenRead <- List("while the kill stops it", "after the kill") do
      val (fx, connId) = fed()
      var answer       = ""
      val id           = fx.router.registry.list().head.id
      def read(): Unit = answer = errorText(fetch(fx, connId))
      withClue(s"$whenRead: ") {
        // The kill is on record before its handle runs: the client can read its answer in between.
        fx.router.registry.kill(
          id,
          stop => { if whenRead.startsWith("while") then read(); stop() }
        ) should not be empty
        if answer.isEmpty then read()
        answer shouldBe QuackFrontDoor.StoppedWriteMessage
        commits(fx) shouldBe 0
        // Whichever ends the statement, the read or the kill's handle, has the node stop it.
        fx.transport.types.count(_ == Type.CancelRequest) shouldBe 1
        outcomes(fx) shouldBe List("ok" -> None)
        fx.router.registry.list() shouldBe empty
      }

  it should "be recorded timed out alone, and not kept, when its time limit takes it" in:
    val (fx, connId) = fed(limitSec = Some(60))
    var answer       = ""
    val handlers     = new ActiveStatementHandlers(
      fx.router.registry,
      fx.router.history,
      fx.journal,
      new InMemoryControlPlaneStore(),
      haEnabled = false
    )
    val late = Instant.now().plusSeconds(100000)
    // The sweep records every statement past its limit before it stops any.
    handlers.expireOverdue(
      late,
      stop => { answer = errorText(fetch(fx, connId)); stop() }
    ) shouldBe 1
    answer shouldBe QuackFrontDoor.StoppedWriteMessage
    commits(fx) shouldBe 0
    fx.router.history.snapshot(10).map(_.status) shouldBe List("timeout", "ok")
    // The stored history, which the console's filter reads, has both rows too (#630).
    outcomes(fx) shouldBe List("ok" -> None, "timeout" -> None)
    fx.store.searchStatements(StatementQuery()).map(_.event.tenantDb).distinct shouldBe
      List(Some(poolKey.tenantDb))

  "a kill during a stamped write's COMMIT" should "leave the write to finish, and not take it" in:
    for how <- List("fed by its client", "served in full", "fetched") do
      val fx = setup(stamping = true)
      fx.transport.prepareNeedsMore = how != "served in full"
      fx.transport.fetchChunksBeforeEnd = if how == "fed by its client" then 1 else 0
      val connId                                           = connect(fx)
      @volatile var taken: Option[Option[ActiveStatement]] = None
      fx.transport.onPrepare = p =>
        if p.sql == "COMMIT" then
          taken = Some(fx.router.registry.kill(fx.router.registry.list().head.id))
      withClue(s"$how: ") {
        val prepared =
          prepare(fx, connId, if how == "fed by its client" then FedWrite else StampedWrite)
        if how == "fed by its client" then
          fx.door.handle(bare(Type.DataRequest, connId)).unsafeRunSync() shouldBe success
        val answer = if how == "served in full" then prepared else fetch(fx, connId)
        messageType(answer) should not be Type.ErrorResponse
        taken shouldBe Some(None)
        commits(fx) shouldBe 1
        outcomes(fx) shouldBe List("ok" -> None)
        fx.router.registry.list() shouldBe empty
      }

  it should "answer committing, then already-completed once the write ended" in:
    val hows     = List("fed by its client", "served in full", "fetched")
    val statuses = hows.map { how =>
      val fx = setup(stamping = true)
      fx.transport.prepareNeedsMore = how != "served in full"
      fx.transport.fetchChunksBeforeEnd = if how == "fed by its client" then 1 else 0
      val connId   = connect(fx)
      val handlers = new ActiveStatementHandlers(
        fx.router.registry,
        fx.router.history,
        fx.journal,
        new InMemoryControlPlaneStore(),
        haEnabled = false
      )
      def kill(id: String) =
        handlers
          .kill(KillStatementRequest(id), None)(_ => SessionScope.Superuser)
          .unsafeRunTimed(10.seconds)
      @volatile var before = List.empty[String]
      @volatile var after  = List.empty[String]
      @volatile var during = Option.empty[Either[Any, KillStatementResponse]]
      // Runs while the node holds the COMMIT. A failure raised here would read as a lost connection,
      // so everything is checked below.
      fx.transport.onPrepare = p =>
        if p.sql == "COMMIT" then
          before = fx.router.registry.list().map(_.id)
          during = before.headOption.flatMap(kill)
          after = fx.router.registry.list().map(_.id)
      withClue(s"$how: ") {
        val prepared =
          prepare(fx, connId, if how == "fed by its client" then FedWrite else StampedWrite)
        if how == "fed by its client" then
          fx.door.handle(bare(Type.DataRequest, connId)).unsafeRunSync() shouldBe success
        val answer = if how == "served in full" then prepared else fetch(fx, connId)
        messageType(answer) should not be Type.ErrorResponse
        before should have size 1
        after shouldBe before
        commits(fx) shouldBe 1
        outcomes(fx) shouldBe List("ok" -> None)
        fx.router.registry.list() shouldBe empty
        kill(before.head) shouldBe Some(Right(KillStatementResponse("already-completed")))
        outcomes(fx) shouldBe List("ok" -> None)
      }
      how -> during
    }
    statuses shouldBe hows.map(_ -> Some(Right(KillStatementResponse("committing"))))

  /** `check` while the node holds the COMMIT a FETCH of the client's sent, then answers it
    * `answered`; what that FETCH reads.
    */
  private def whileCommitting(
      fx: Fixture,
      connId: String,
      answered: Array[Byte] = prepareResp(false)
  )(check: => Unit): Array[Byte] =
    fx.transport.holdWhen = _.sql == "COMMIT"
    val committing =
      fx.door.handle(encodeFetchRequest(connId, 3L, Hugeint(0L, 5L), 1L)).start.unsafeRunSync()
    try
      val until = System.nanoTime() + 5.seconds.toNanos
      while fx.transport.held == 0 && System.nanoTime() < until do Thread.sleep(10)
      fx.transport.held shouldBe 1
      check
    finally fx.transport.letGo(answered)
    committing.joinWithNever.timeout(5.seconds).unsafeRunSync()

  it should "still answer committing once the client's other FETCH read the end too" in:
    import java.util.concurrent.{CountDownLatch, TimeUnit}
    val fx = setup(stamping = true)
    fx.transport.prepareNeedsMore = true
    fx.transport.fetchChunksBeforeEnd = 0
    val connId = connect(fx)
    prepare(fx, connId, StampedWrite)
    val id       = fx.router.registry.list().head.id
    val handlers = new ActiveStatementHandlers(
      fx.router.registry,
      fx.router.history,
      fx.journal,
      new InMemoryControlPlaneStore(),
      haEnabled = false
    )
    val atNode = new CountDownLatch(1)
    val answer = new CountDownLatch(1)
    fx.transport.duringFetch = Some { () =>
      atNode.countDown(); answer.await(20, TimeUnit.SECONDS); ()
    }
    // At the node before the COMMIT goes out, answered while it runs.
    val other =
      fx.door.handle(encodeFetchRequest(connId, 3L, Hugeint(0L, 5L), 1L)).start.unsafeRunSync()
    val last =
      try
        atNode.await(5, TimeUnit.SECONDS) shouldBe true
        whileCommitting(fx, connId) {
          answer.countDown()
          isTerminalFetch(other.joinWithNever.timeout(5.seconds).unsafeRunSync()) shouldBe true
          fx.router.registry.list().map(_.id) shouldBe List(id)
          handlers
            .kill(KillStatementRequest(id), None)(_ => SessionScope.Superuser)
            .unsafeRunSync() shouldBe Right(KillStatementResponse("committing"))
          ()
        }
      finally answer.countDown()
    isTerminalFetch(last) shouldBe true
    fx.router.registry.list() shouldBe empty
    commits(fx) shouldBe 1
    outcomes(fx) shouldBe List("ok" -> None)

  "a stamped write replaced while a FETCH of it is at the node" should "never send its COMMIT" in:
    for leaves <- List(false, true) do
      val fx = setup(stamping = true)
      fx.transport.prepareNeedsMore = true
      fx.transport.fetchChunksBeforeEnd = 0
      val connId = connect(fx)
      prepare(fx, connId, StampedWrite)
      withClue(s"leaves=$leaves: ") {
        fx.transport.duringFetch = Some { () =>
          fx.transport.prepareNeedsMore = false
          if leaves then fx.door.handle(encodeDisconnect(connId)).unsafeRunSync()
          else prepare(fx, connId, "SELECT 2")
          ()
        }
        errorText(fetch(fx, connId)) shouldBe QuackFrontDoor.CalledOffWriteMessage
        fx.transport.typesSinceHandshake should contain(Type.CancelRequest)
        commits(fx) shouldBe 0
        fx.router.registry.list() shouldBe empty
      }

  it should "not answer a kill committing while the node stops it" in:
    import java.util.concurrent.{CountDownLatch, TimeUnit}
    import java.util.concurrent.atomic.AtomicBoolean
    val fx = setup(stamping = true)
    fx.transport.prepareNeedsMore = true
    fx.transport.fetchChunksBeforeEnd = 0
    val connId = connect(fx)
    prepare(fx, connId, StampedWrite)
    val id       = fx.router.registry.list().head.id
    val handlers = new ActiveStatementHandlers(
      fx.router.registry,
      fx.router.history,
      fx.journal,
      new InMemoryControlPlaneStore(),
      haEnabled = false
    )
    val stopping = new CountDownLatch(1)
    val go       = new CountDownLatch(1)
    val first    = new AtomicBoolean(true)
    fx.transport.onCancel = () =>
      if first.getAndSet(false) then
        stopping.countDown(); go.await(5, TimeUnit.SECONDS); ()
    var leaving = Option.empty[cats.effect.FiberIO[Array[Byte]]]
    fx.transport.duringFetch = Some { () =>
      leaving = Some(fx.door.handle(encodeDisconnect(connId)).start.unsafeRunSync())
      stopping.await(5, TimeUnit.SECONDS)
      ()
    }
    // The node answered this FETCH with the end, after the client left.
    try
      errorText(fetch(fx, connId)) shouldBe QuackFrontDoor.CalledOffWriteMessage
      fx.router.registry.list().map(_.id) shouldBe List(id)
      handlers
        .kill(KillStatementRequest(id), None)(_ => SessionScope.Superuser)
        .unsafeRunSync() shouldBe Right(KillStatementResponse("accepted"))
    finally go.countDown()
    leaving.foreach(_.joinWithNever.timeout(5.seconds).unsafeRunSync())
    commits(fx) shouldBe 0
    fx.router.registry.list() shouldBe empty

  "a stamped write whose client moves on during its COMMIT" should "stay listed, uninterrupted, until the COMMIT ends" in:
    for leaves <- List(false, true); refused <- List(false, true) do
      val fx = setup(stamping = true)
      fx.transport.prepareNeedsMore = true
      fx.transport.fetchChunksBeforeEnd = 0
      val connId = connect(fx)
      prepare(fx, connId, StampedWrite)
      val id       = fx.router.registry.list().head.id
      val conn     = fx.sessions.get(connId).get.current.get().get.link.nodeConnectionId
      val handlers = new ActiveStatementHandlers(
        fx.router.registry,
        fx.router.history,
        fx.journal,
        new InMemoryControlPlaneStore(),
        haEnabled = false
      )
      withClue(s"leaves=$leaves refused=$refused: ") {
        val answered =
          if refused then encodeError("Invalid Input Error: boom") else prepareResp(false)
        val last = whileCommitting(fx, connId, answered) {
          fx.transport.prepareNeedsMore = false
          if leaves then fx.door.handle(encodeDisconnect(connId)).unsafeRunSync()
          else prepare(fx, connId, "SELECT 2") shouldBe prepareResp(false)
          fx.transport.typesSinceHandshake should not contain Type.CancelRequest
          onConnection(fx, conn) should not contain Type.Disconnect
          fx.router.registry.list().map(_.id) shouldBe List(id)
          handlers
            .kill(KillStatementRequest(id), None)(_ => SessionScope.Superuser)
            .unsafeRunSync() shouldBe Right(KillStatementResponse("committing"))
          ()
        }
        if refused then errorText(last) should include("boom")
        else isTerminalFetch(last) shouldBe true
        commits(fx) shouldBe 1
        fx.router.registry.list() shouldBe empty
        onConnection(fx, conn).count(_ == Type.Disconnect) shouldBe 1
        outcomes(fx).map(_._1).filterNot(_ == "ok") shouldBe
          (if refused then List("permanent") else Nil)
      }

  it should "be closed when the FETCH that carries the COMMIT is cancelled" in:
    val fx = setup(stamping = true)
    fx.transport.prepareNeedsMore = true
    fx.transport.fetchChunksBeforeEnd = 0
    val connId = connect(fx)
    prepare(fx, connId, StampedWrite)
    val conn = fx.sessions.get(connId).get.current.get().get.link.nodeConnectionId
    fx.transport.holdWhen = _.sql == "COMMIT"
    val committing =
      fx.door.handle(encodeFetchRequest(connId, 3L, Hugeint(0L, 5L), 1L)).start.unsafeRunSync()
    val cancelled =
      try
        val until = System.nanoTime() + 5.seconds.toNanos
        while fx.transport.held == 0 && System.nanoTime() < until do Thread.sleep(10)
        fx.transport.held shouldBe 1
        fx.door.handle(encodeDisconnect(connId)).unsafeRunSync()
        onConnection(fx, conn) should not contain Type.Disconnect
        val asked = committing.cancel.start.unsafeRunSync()
        // Not over while the node holds the COMMIT, so the cancel has reached the FETCH by then.
        asked.joinWithNever.timeout(300.millis).attempt.unsafeRunSync().isLeft shouldBe true
        asked
      finally fx.transport.letGo(prepareResp(false))
    cancelled.joinWithNever.timeout(5.seconds).unsafeRunSync()
    committing.join.timeout(5.seconds).unsafeRunSync().isCanceled shouldBe true
    fx.router.registry.list() shouldBe empty
    onConnection(fx, conn).count(_ == Type.Disconnect) shouldBe 1

  "an error another FETCH reads during a stamped write's COMMIT" should "leave the write to that COMMIT" in:
    for lost <- List(false, true) do
      val fx = setup(stamping = true)
      fx.transport.prepareNeedsMore = true
      fx.transport.fetchChunksBeforeEnd = 0
      val connId = connect(fx)
      prepare(fx, connId, StampedWrite)
      val id = fx.router.registry.list().head.id
      withClue(s"lost=$lost: ") {
        val last = whileCommitting(fx, connId) {
          if lost then fx.transport.losesFetches = true
          else fx.transport.fetchReply = Some(encodeError("Result has been closed"))
          messageType(fetch(fx, connId)) shouldBe Type.ErrorResponse
          fx.router.registry.list().map(_.id) shouldBe List(id)
          ()
        }
        isTerminalFetch(last) shouldBe true
        commits(fx) shouldBe 1
        fx.router.registry.list() shouldBe empty
        outcomes(fx) shouldBe List("ok" -> None)
      }

  "a stamped write whose FETCH read an error" should "not be committed by another FETCH" in:
    val fx = setup(stamping = true)
    fx.transport.prepareNeedsMore = true
    fx.transport.fetchChunksBeforeEnd = 0
    val connId = connect(fx)
    prepare(fx, connId, StampedWrite)
    fx.transport.duringFetch = Some { () =>
      fx.transport.fetchReply = Some(encodeError("Invalid Input Error: boom"))
      errorText(fetch(fx, connId)) should include("boom")
      fx.transport.fetchReply = None
    }
    errorText(fetch(fx, connId)) should include("boom")
    commits(fx) shouldBe 0
    outcomes(fx).map(_._1) should contain("permanent")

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

  "a client's CANCEL_REQUEST" should "be asked again until the node stopped, though the client gives up" in:
    val fx     = setup()
    val connId = connect(fx)
    fx.transport.prepareNeedsMore = true
    prepare(fx, connId, "SELECT * FROM big") shouldBe prepareResp(true)
    fx.transport.losesCancels = 2
    val cancel = fx.door
      .handle(bare(Type.CancelRequest, connId))
      .timeoutTo(50.millis, IO.pure(success))
    scala.concurrent.Await.result(cancel.unsafeToFuture(), 5.seconds)
    fx.transport.types.count(_ == Type.CancelRequest) shouldBe 3

  it should "keep the node connection until the node stopped, though a FETCH ended the statement" in:
    val fx     = setup()
    val connId = connect(fx)
    fx.transport.prepareNeedsMore = true
    prepare(fx, connId, "SELECT * FROM big") shouldBe prepareResp(true)
    fx.transport.losesCancels = 2
    fx.transport.fetchReply = Some(encodeError("INTERRUPT Error: Interrupted: query was cancelled"))
    val cancel = fx.door.handle(bare(Type.CancelRequest, connId)).unsafeToFuture()
    IO(fx.transport.types.count(_ == Type.CancelRequest))
      .delayBy(10.millis)
      .iterateUntil(_ > 0)
      .timeout(3.seconds)
      .unsafeRunSync()
    messageType(fetch(fx, connId)) shouldBe Type.ErrorResponse
    scala.concurrent.Await.result(cancel, 5.seconds)
    fx.transport.typesSinceHandshake
      .filter(Set(Type.CancelRequest, Type.Disconnect)) shouldBe
      List(Type.CancelRequest, Type.CancelRequest, Type.CancelRequest, Type.Disconnect)

  it should "hold back the next statement of its transaction until the node stopped" in:
    val fx     = setup()
    val connId = connect(fx)
    fx.transport.prepareNeedsMore = true
    prepare(fx, connId, "BEGIN; COMMIT; SELECT * FROM big") shouldBe prepareResp(true)
    fx.transport.losesCancels = 2
    fx.transport.fetchReply = Some(encodeError("INTERRUPT Error: Interrupted: query was cancelled"))
    val cancel = fx.door.handle(bare(Type.CancelRequest, connId)).unsafeToFuture()
    IO(fx.transport.types.count(_ == Type.CancelRequest))
      .delayBy(10.millis)
      .iterateUntil(_ > 0)
      .timeout(3.seconds)
      .unsafeRunSync()
    messageType(fetch(fx, connId)) shouldBe Type.ErrorResponse
    fx.transport.prepareNeedsMore = false
    prepare(fx, connId, "SELECT 1") shouldBe prepareResp(false)
    scala.concurrent.Await.result(cancel, 5.seconds)
    fx.transport.typesSinceHandshake
      .dropWhile(_ != Type.CancelRequest)
      .filter(Set(Type.CancelRequest, Type.PrepareRequest)) shouldBe
      List.fill(3)(Type.CancelRequest) :+ Type.PrepareRequest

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

  it should "interrupt a client transaction's statement on the connection they share" in:
    val (fx, connId) = runningInTransaction()
    val before       = fx.transport.typesSinceHandshake.size
    fx.transport.prepareNeedsMore = false
    prepare(fx, connId, "SELECT 2") shouldBe prepareResp(false)
    fx.transport.typesSinceHandshake.drop(before) shouldBe
      List(Type.CancelRequest, Type.PrepareRequest)
    fx.sessions.get(connId).get.txLink.get().isDefined shouldBe true
    fx.sessions.get(connId).get.txAborted.get() shouldBe None

  it should "wait, in a client transaction, until the node stopped the one it replaces" in:
    val (fx, connId) = runningInTransaction()
    val before       = fx.transport.typesSinceHandshake.size
    fx.transport.losesCancels = 2
    fx.transport.prepareNeedsMore = false
    prepare(fx, connId, "SELECT 2") shouldBe prepareResp(false)
    fx.transport.typesSinceHandshake.drop(before) shouldBe
      List.fill(3)(Type.CancelRequest) :+ Type.PrepareRequest

  it should "end the client transaction when the node never confirms it stopped the one it replaces" in:
    val (fx, connId) = runningInTransaction()
    val before       = fx.transport.typesSinceHandshake.size
    fx.transport.losesCancels = Int.MaxValue
    fx.transport.prepareNeedsMore = false
    val answer = prepare(fx, connId, "SELECT 2")
    messageType(answer) shouldBe Type.ErrorResponse
    fx.transport.typesSinceHandshake.drop(before) should not contain Type.PrepareRequest
    fx.sessions.get(connId).get.txAborted.get() should not be empty

  it should "have the one it replaces stopped, though it never reaches the node itself" in:
    val (fx, connId) = runningInTransaction()
    val before       = fx.transport.typesSinceHandshake.size
    errorText(prepare(fx, connId, "UNDROP TABLE t")) should include("inside a transaction")
    fx.transport.typesSinceHandshake.drop(before) shouldBe List(Type.CancelRequest)
    fx.router.registry.list() shouldBe Nil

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

  "a transaction statement behind a semicolon" should "open and end the client's transaction" in:
    List(";COMMIT", "; ;ROLLBACK").foreach { end =>
      val fx     = setup()
      val connId = connect(fx)
      prepare(fx, connId, ";BEGIN") shouldBe prepareResp(false)
      withClue(end) {
        fx.sessions.get(connId).get.txLink.get().isDefined shouldBe true
        fx.router.sessions.get(connId).get.txOpen shouldBe true
        prepare(fx, connId, end) shouldBe prepareResp(false)
        fx.sessions.get(connId).get.txLink.get() shouldBe None
        fx.router.sessions.get(connId).get.txOpen shouldBe false
        fx.transport.typesSinceHandshake.count(_ == Type.Disconnect) shouldBe 1
      }
    }

  "a transaction verb in parentheses" should "leave the client's transaction open, as it names a table" in:
    val fx     = setup()
    val connId = connect(fx)
    prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
    prepare(fx, connId, "( commit )") shouldBe prepareResp(false)
    fx.sessions.get(connId).get.txLink.get().isDefined shouldBe true
    fx.router.sessions.get(connId).get.txOpen shouldBe true
    prepare(fx, connId, "COMMIT") shouldBe prepareResp(false)
    fx.sessions.get(connId).get.txLink.get() shouldBe None

  // ---- sends of several statements: the last transaction statement decides ----

  private val NoTransactionError =
    "TransactionContext Error: cannot rollback - no transaction is active"
  private val Boom = "Invalid Input Error: boom"

  /** The front door and the router hold a transaction for the session, on the node connection
    * answered.
    */
  private def shouldHoldTransaction(fx: Fixture, connId: String): String =
    val session = fx.sessions.get(connId).get
    val link    = session.txLink.get()
    withClue("the front door's transaction link: ")(link.map(_._1) should not be empty)
    session.txAborted.get() shouldBe None
    val routed = fx.router.sessions.get(connId).get
    withClue("the router's txOpen: ")(routed.txOpen shouldBe true)
    withClue("the router's pin: ")(routed.pinnedNodeId shouldBe link.map(_._1))
    link.get._2.nodeConnectionId

  private def shouldHoldNone(fx: Fixture, connId: String): Unit =
    val session = fx.sessions.get(connId).get
    withClue("the front door's transaction link: ")(
      session.txLink.get().map(_._1) shouldBe None
    )
    withClue("the front door's fence: ")(session.txAborted.get() shouldBe None)
    val routed = fx.router.sessions.get(connId).get
    withClue("the router's txOpen: ")(routed.txOpen shouldBe false)
    withClue("the router's pin: ")(routed.pinnedNodeId shouldBe None)

  /** A session inside a transaction, and the node connection that holds it. */
  private def begun(fx: Fixture): (String, String) =
    val connId = connect(fx)
    prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
    (connId, shouldHoldTransaction(fx, connId))

  /** `sql`'s PREPARE, whose answer leaves rows to FETCH; the statements after it leave none. */
  private def prepareLong(fx: Fixture, connId: String, sql: String): Unit =
    fx.transport.prepareNeedsMore = true
    prepare(fx, connId, sql) shouldBe prepareResp(true)
    fx.transport.prepareNeedsMore = false

  /** The node refuses each PREPARE `errors` answers for, a session handle's CALL included. */
  private def refusing(fx: Fixture)(errors: Prepared => Option[String]): Unit =
    fx.transport.onPrepare = p =>
      val error = errors(p)
      fx.transport.prepareError = error.filterNot(_ => p.isHandle)
      fx.transport.preludeError = error.filter(_ => p.isHandle)

  /** `p`'s SQL without the router's USE, which goes after the ROLLBACK or COMMIT that leads it. */
  private def clientText(p: Prepared): String =
    p.sql.replaceAll("USE \\w+\\.main; ", "")

  private def killRunning(fx: Fixture): Unit =
    fx.router.registry.list().foreach(st => fx.router.registry.kill(st.id))

  /** The node connections that received `sql`, once per PREPARE. */
  private def sentOn(fx: Fixture, sql: String): List[String] =
    fx.transport.prepared.toList.filter(clientText(_) == sql).map(_.connectionId)

  "a send whose last transaction statement is BEGIN" should "open the client's transaction, whatever comes first in it" in:
    List(
      "SELECT 1; BEGIN",
      "INSERT INTO t VALUES (1); START TRANSACTION",
      "BEGIN; INSERT INTO t VALUES (1); COMMIT; BEGIN",
      "SELECT 1; BEGIN TRANSACTION; SELECT 2"
    ).foreach { sql =>
      val fx     = setup()
      val connId = connect(fx)
      prepare(fx, connId, sql) shouldBe prepareResp(false)
      withClue(s"$sql: ") {
        val conn = shouldHoldTransaction(fx, connId)
        prepare(fx, connId, "INSERT INTO t VALUES (2)") shouldBe prepareResp(false)
        prepare(fx, connId, "ROLLBACK") shouldBe prepareResp(false)
        sentOn(fx, "INSERT INTO t VALUES (2)") shouldBe List(conn)
        sentOn(fx, "ROLLBACK") shouldBe List(conn)
        onConnection(fx, conn).count(_ == Type.Disconnect) shouldBe 1
        shouldHoldNone(fx, connId)
      }
    }

  it should "leave the next transaction open on the connection of the one it ended" in:
    List(
      "ROLLBACK; BEGIN",
      "COMMIT; BEGIN",
      "END; START TRANSACTION",
      "INSERT INTO t VALUES (1); COMMIT; BEGIN"
    ).foreach { sql =>
      val fx             = setup()
      val (connId, conn) = begun(fx)
      prepare(fx, connId, sql) shouldBe prepareResp(false)
      withClue(s"$sql: ") {
        shouldHoldTransaction(fx, connId) shouldBe conn
        prepare(fx, connId, "INSERT INTO t VALUES (2)") shouldBe prepareResp(false)
        prepare(fx, connId, "COMMIT") shouldBe prepareResp(false)
        sentOn(fx, "INSERT INTO t VALUES (2)") shouldBe List(conn)
        shouldHoldNone(fx, connId)
      }
    }

  it should "lift the fence and open a transaction when a ROLLBACK leads it" in:
    val fx     = setup()
    val connId = killedInTx(fx)
    prepare(fx, connId, "ROLLBACK; BEGIN") shouldBe prepareResp(false)
    val conn = shouldHoldTransaction(fx, connId)
    sentOn(fx, "ROLLBACK; BEGIN") shouldBe List(conn)
    prepare(fx, connId, "INSERT INTO t VALUES (2)") shouldBe prepareResp(false)
    sentOn(fx, "INSERT INTO t VALUES (2)") shouldBe List(conn)

  it should "open one after a transaction the node aborted" in:
    val fx     = setup()
    val connId = failedInTx(fx)
    // The aborted transaction refuses the send's handle, so the send runs on a fresh connection.
    prepare(fx, connId, "ROLLBACK; BEGIN") shouldBe prepareResp(false)
    shouldHoldTransaction(fx, connId) shouldBe "NODE3"
    sentOn(fx, "ROLLBACK; BEGIN") shouldBe List("NODE3")

  it should "hold its node connection from its PREPARE's answer to the client's ROLLBACK" in:
    val fx     = setup()
    val connId = connect(fx)
    prepareLong(fx, connId, "SELECT * FROM big; BEGIN")
    val conn = shouldHoldTransaction(fx, connId)
    fetch(fx, connId) shouldBe fetchResp(true)
    fetch(fx, connId) shouldBe fetchResp(false)
    shouldHoldTransaction(fx, connId) shouldBe conn
    // Past the grace a drained statement is released after, which spares a transaction's link.
    fx.door.sweep(Instant.now().plusSeconds(10)).unsafeRunSync()
    shouldHoldTransaction(fx, connId) shouldBe conn
    prepare(fx, connId, "ROLLBACK") shouldBe prepareResp(false)
    sentOn(fx, "ROLLBACK") shouldBe List(conn)
    shouldHoldNone(fx, connId)

  it should "fence the session when an admin kills it" in:
    val fx     = setup()
    val connId = connect(fx)
    prepareLong(fx, connId, "SELECT * FROM big; BEGIN")
    fx.router.registry.kill(fx.router.registry.list().head.id)
    val answer = prepare(fx, connId, "INSERT INTO t VALUES (1)")
    sentOn(fx, "INSERT INTO t VALUES (1)") shouldBe Nil
    errorText(answer) should include("killed by an administrator")
    prepare(fx, connId, "ROLLBACK") shouldBe prepareResp(false)
    shouldHoldNone(fx, connId)

  // The node aborts it all the same once the next statement arrives, which may never reach it.
  it should "be interrupted when superseded, sent inside a transaction or not" in:
    for (inside, sql) <- List(
        false -> "SELECT * FROM big; BEGIN",
        true  -> "SELECT * FROM big; COMMIT; BEGIN"
      )
    do
      val fx     = setup()
      val connId = if inside then begun(fx)._1 else connect(fx)
      prepareLong(fx, connId, sql)
      prepare(fx, connId, "SELECT 2") shouldBe prepareResp(false)
      withClue(s"$sql: ") {
        fx.transport.typesSinceHandshake should contain(Type.CancelRequest)
        sentOn(fx, "SELECT 2") shouldBe List(shouldHoldTransaction(fx, connId))
      }

  "a send whose last transaction statement ends one" should "leave the session outside when it opened that one itself" in:
    List("COMMIT", "END", "ROLLBACK", "ABORT", "COMMIT; SELECT 1").foreach { end =>
      val fx     = setup()
      val connId = connect(fx)
      prepare(fx, connId, s"BEGIN; INSERT INTO t VALUES (1); $end") shouldBe prepareResp(false)
      withClue(s"$end: ") {
        shouldHoldNone(fx, connId)
        fx.transport.typesSinceHandshake.count(_ == Type.Disconnect) shouldBe 1
      }
    }

  it should "release the connection of the client's transaction" in:
    List("COMMIT", "END", "ROLLBACK", "ABORT").foreach { end =>
      val fx             = setup()
      val (connId, conn) = begun(fx)
      prepare(fx, connId, s"INSERT INTO t VALUES (1); $end") shouldBe prepareResp(false)
      withClue(s"$end: ") {
        shouldHoldNone(fx, connId)
        onConnection(fx, conn).count(_ == Type.Disconnect) shouldBe 1
        prepare(fx, connId, "INSERT INTO t VALUES (2)") shouldBe prepareResp(false)
        sentOn(fx, "INSERT INTO t VALUES (2)") should not contain conn
      }
    }

  for own <- List(false, true) do
    val opener = if own then "the same send" else "an earlier one"
    it should s"release it once the answer is read to its end, not before, opened by $opener" in:
      val fx     = setup()
      val connId = if own then connect(fx) else begun(fx)._1
      prepareLong(fx, connId, (if own then "BEGIN; " else "") + "SELECT * FROM big; COMMIT")
      withClue(s"own transaction=$own: ") {
        val conn = shouldHoldTransaction(fx, connId)
        fetch(fx, connId) shouldBe fetchResp(true)
        shouldHoldTransaction(fx, connId) shouldBe conn
        fetch(fx, connId) shouldBe fetchResp(false)
        shouldHoldNone(fx, connId)
        fx.door.sweep(Instant.now().plusSeconds(10)).unsafeRunSync()
        onConnection(fx, conn).count(_ == Type.Disconnect) shouldBe 1
      }

  it should "keep the connection when it is superseded, as its COMMIT may not have run" in:
    val fx             = setup()
    val (connId, conn) = begun(fx)
    prepareLong(fx, connId, "SELECT * FROM big; COMMIT")
    prepare(fx, connId, "SELECT 2") shouldBe prepareResp(false)
    shouldHoldTransaction(fx, connId) shouldBe conn
    sentOn(fx, "SELECT 2") shouldBe List(conn)

  it should "leave the node to say whether a failure in a FETCH aborted the transaction" in:
    for aborted <- List(false, true) do
      val fx             = setup()
      val (connId, conn) = begun(fx)
      prepareLong(fx, connId, "SELECT * FROM big; COMMIT")
      fx.transport.fetchReply = Some(encodeError(Boom))
      errorText(fetch(fx, connId)) shouldBe Boom
      withClue(s"aborted=$aborted: ") {
        shouldHoldTransaction(fx, connId) shouldBe conn
        if aborted then
          refusing(fx)(p => Option.when(p.isHandle && p.connectionId == conn)(TxAbortedError))
          errorText(prepare(fx, connId, "INSERT INTO t VALUES (2)")) shouldBe TxAbortedError
          sentOn(fx, "INSERT INTO t VALUES (2)") shouldBe Nil
          prepare(fx, connId, "ROLLBACK") shouldBe prepareResp(false)
          shouldHoldNone(fx, connId)
        else
          prepare(fx, connId, "SELECT 2") shouldBe prepareResp(false)
          sentOn(fx, "SELECT 2") shouldBe List(conn)
      }

  it should "release it whatever the client read when the COMMIT or ROLLBACK leads" in:
    List("COMMIT", "ROLLBACK").foreach { end =>
      val fx             = setup()
      val (connId, conn) = begun(fx)
      prepareLong(fx, connId, s"$end; SELECT * FROM big")
      prepare(fx, connId, "SELECT 2") shouldBe prepareResp(false)
      withClue(s"$end: ") {
        shouldHoldNone(fx, connId)
        sentOn(fx, "SELECT 2") should not contain conn
        onConnection(fx, conn).count(_ == Type.Disconnect) shouldBe 1
      }
    }

  "a transaction verb in a literal or a comment" should "neither open nor end the client's transaction" in:
    val outside = setup()
    val alone   = connect(outside)
    prepare(outside, alone, "SELECT '; BEGIN' -- ; BEGIN") shouldBe prepareResp(false)
    shouldHoldNone(outside, alone)
    val fx             = setup()
    val (connId, conn) = begun(fx)
    prepare(fx, connId, "SELECT '; COMMIT' /* ; COMMIT */") shouldBe prepareResp(false)
    shouldHoldTransaction(fx, connId) shouldBe conn

  /** What the node says of the transaction of a send that failed, asked with a ROLLBACK on the
    * send's connection.
    */
  private enum Asked(val error: Prepared => Option[String]):
    case Aborted extends Asked(p => Option.when(p.isHandle)(TxAbortedError))
    case Ended   extends Asked(_ => None)
    case Unclear extends Asked(p => Option.unless(p.isHandle)("IO Error: disk full"))
    // Without the error's type, as a link reads the node's answer to the manager's own statement.
    case NeverWas
        extends Asked(p => Option.unless(p.isHandle)("cannot rollback - no transaction is active"))

  /** The node fails `sql` with [[Boom]], at its PREPARE or in its first FETCH, then answers `asked`
    * on that connection. What the client read, and the connection.
    */
  private def failing(
      fx: Fixture,
      connId: String,
      sql: String,
      asked: Asked,
      inFetch: Boolean
  ): (String, String) =
    @volatile var failedOn = Option.empty[String]
    refusing(fx) { p =>
      if clientText(p) == sql && failedOn.isEmpty then
        failedOn = Some(p.connectionId)
        Option.unless(inFetch)(Boom)
      else if failedOn.contains(p.connectionId) then asked.error(p)
      else None
    }
    val answer =
      if inFetch then
        prepareLong(fx, connId, sql)
        fx.transport.fetchReply = Some(encodeError(Boom))
        errorText(fetch(fx, connId))
      else
        val resp = prepare(fx, connId, sql)
        withClue(s"after ${fx.transport.shape.mkString(" | ")}, $sql was not answered its error: ")(
          errorText(resp)
        )
    fx.transport.fetchReply = None
    (answer, failedOn.getOrElse(fail(s"$sql never reached the node")))

  /** What a client reads of a lone statement that fails with [[Boom]] at its PREPARE. */
  private def loneFailure: String =
    val fx = setup()
    fx.transport.prepareError = Some(Boom)
    errorText(prepare(fx, connect(fx), "SELECT error('boom')"))

  "a send that fails before the client's transaction is known to be open" should "fence the session when the node had opened it" in:
    for asked <- List(Asked.Aborted, Asked.Ended, Asked.Unclear) do
      val fx             = setup()
      val connId         = connect(fx)
      val sql            = "BEGIN; SELECT error('boom')"
      val (answer, conn) = failing(fx, connId, sql, asked, inFetch = false)
      withClue(s"$asked: ") {
        answer shouldBe loneFailure
        fx.sessions.get(connId).get.txAborted.get() should not be empty
        fx.sessions.get(connId).get.txLink.get().map(_._1) shouldBe None
        fx.router.sessions.get(connId).get.txOpen shouldBe false
        fx.router.sessions.get(connId).get.pinnedNodeId shouldBe None
        onConnection(fx, conn).last shouldBe Type.Disconnect
        errorText(prepare(fx, connId, "INSERT INTO t VALUES (2)")) should include("ROLLBACK")
        sentOn(fx, "INSERT INTO t VALUES (2)") shouldBe Nil
        sentOn(fx, sql) shouldBe List(conn)
        prepare(fx, connId, "ROLLBACK") shouldBe prepareResp(false)
        shouldHoldNone(fx, connId)
        prepare(fx, connId, "INSERT INTO t VALUES (3)") shouldBe prepareResp(false)
      }

  it should "leave the session outside when the node had not" in:
    for sql <- List("SELECT error('boom'); BEGIN", "ROLLBACK; BEGIN") do
      val fx             = setup()
      val connId         = connect(fx)
      val (answer, conn) = failing(fx, connId, sql, Asked.NeverWas, inFetch = false)
      withClue(s"$sql: ") {
        answer shouldBe loneFailure
        shouldHoldNone(fx, connId)
        // Asked on the send's own connection, then closed.
        fx.transport.prepared.toList.filter(_.connectionId == conn).last.sql shouldBe "ROLLBACK"
        onConnection(fx, conn).last shouldBe Type.Disconnect
        sentOn(fx, sql) shouldBe List(conn)
        prepare(fx, connId, "INSERT INTO t VALUES (2)") shouldBe prepareResp(false)
        sentOn(fx, "INSERT INTO t VALUES (2)") should not contain conn
      }

  it should "refuse the next statement when it had, and it failed in a FETCH" in:
    val fx             = setup()
    val connId         = connect(fx)
    val sql            = "BEGIN; SELECT error('boom')"
    val (answer, conn) = failing(fx, connId, sql, Asked.Aborted, inFetch = true)
    answer shouldBe Boom
    errorText(prepare(fx, connId, "INSERT INTO t VALUES (2)")) should include("ROLLBACK")
    sentOn(fx, "INSERT INTO t VALUES (2)") shouldBe Nil
    sentOn(fx, sql) shouldBe List(conn)
    prepare(fx, connId, "ROLLBACK") shouldBe prepareResp(false)
    shouldHoldNone(fx, connId)

  it should "run the next statement outside when it had not, and it failed in a FETCH" in:
    val fx             = setup()
    val connId         = connect(fx)
    val sql            = "SELECT error('boom'); BEGIN"
    val (answer, conn) = failing(fx, connId, sql, Asked.NeverWas, inFetch = true)
    answer shouldBe Boom
    sentOn(fx, sql) shouldBe List(conn)
    refusing(fx)(_ => None)
    prepare(fx, connId, "INSERT INTO t VALUES (2)") shouldBe prepareResp(false)
    shouldHoldNone(fx, connId)

  it should "be sent once, and keep a fenced session fenced when the node had opened it" in:
    val fx             = setup()
    val connId         = killedInTx(fx)
    val sql            = "ROLLBACK; BEGIN; SELECT error('boom')"
    val (answer, conn) = failing(fx, connId, sql, Asked.Aborted, inFetch = false)
    answer shouldBe loneFailure
    sentOn(fx, sql) shouldBe List(conn)
    errorText(prepare(fx, connId, "INSERT INTO t VALUES (2)")) should include("ROLLBACK")
    sentOn(fx, "INSERT INTO t VALUES (2)") shouldBe Nil
    prepare(fx, connId, "ROLLBACK") shouldBe prepareResp(false)
    shouldHoldNone(fx, connId)

  it should "be sent once, and lift the fence when its ROLLBACK ran and its BEGIN did not" in:
    val fx             = setup()
    val connId         = killedInTx(fx)
    val sql            = "ROLLBACK; SELECT error('boom'); BEGIN"
    val (answer, conn) = failing(fx, connId, sql, Asked.NeverWas, inFetch = false)
    answer shouldBe loneFailure
    sentOn(fx, sql) shouldBe List(conn)
    shouldHoldNone(fx, connId)

  "a whole transaction that fails at its PREPARE" should "leave the session outside, asking the node nothing" in:
    val fx        = setup()
    val connId    = connect(fx)
    val sql       = "BEGIN; SELECT error('boom'); COMMIT"
    val (_, conn) = failing(fx, connId, sql, Asked.Aborted, inFetch = false)
    shouldHoldNone(fx, connId)
    clientText(fx.transport.prepared.last) shouldBe sql
    onConnection(fx, conn).last shouldBe Type.Disconnect
    prepare(fx, connId, "INSERT INTO t VALUES (2)") shouldBe prepareResp(false)

  private def unknownOutcome(cause: String): String =
    "the statement's outcome is unknown: its node connection failed after it was sent " +
      s"($cause); it may have run, check the data before retrying"

  "a send whose COMMIT follows other statements" should "be answered as of unknown outcome when lost in transport" in:
    List(
      "INSERT INTO t VALUES (2); COMMIT",
      "INSERT INTO t VALUES (2); END",
      "INSERT INTO t VALUES (2); COMMIT; SELECT 1"
    ).foreach { sql =>
      val fx             = setup()
      val (connId, conn) = begun(fx)
      fx.transport.statementTransportFailures = 1
      val answer = errorText(prepare(fx, connId, sql))
      withClue(s"$sql: ") {
        answer shouldBe unknownOutcome(StatementTransportError)
        outcomes(fx).last._2 shouldBe Some(answer)
        sentOn(fx, sql) shouldBe List(conn)
        shouldHoldNone(fx, connId)
        prepare(fx, connId, "SELECT 3") shouldBe prepareResp(false)
      }
    }

  it should "keep the aborted answer when what is lost holds a ROLLBACK and no COMMIT" in:
    val fx          = setup()
    val (connId, _) = begun(fx)
    fx.transport.statementTransportFailures = 1
    errorText(prepare(fx, connId, "INSERT INTO t VALUES (2); ROLLBACK")) shouldBe
      StatementLostAnswer
    outcomes(fx).last._2 shouldBe Some(StatementLostAnswer)

  it should "keep the session fenced when a kill came once it was sent" in:
    val fx             = setup()
    val (connId, conn) = begun(fx)
    val sql            = "INSERT INTO t VALUES (2); COMMIT"
    fx.transport.statementTransportFailures = 1
    fx.transport.onPrepare = p => if clientText(p) == sql then killRunning(fx)
    errorText(prepare(fx, connId, sql)) shouldBe QuackStop.OutcomeUnknownMessage
    sentOn(fx, sql) shouldBe List(conn)
    errorText(prepare(fx, connId, "SELECT 3")) shouldBe QuackStop.OutcomeUnknownMessage
    prepare(fx, connId, "ROLLBACK") shouldBe prepareResp(false)
    shouldHoldNone(fx, connId)

  it should "keep the session fenced when it was never sent" in:
    val sql = "INSERT INTO t VALUES (2); COMMIT"
    val how = List[(String, Fixture => Unit)](
      "its handle is refused" -> (fx => refusing(fx)(p => Option.when(p.isHandle)(TxAbortedError))),
      "it is killed during its handle" -> (fx =>
        fx.transport.onPrepare = p => if p.isHandle then killRunning(fx)
      )
    )
    for (name, stop) <- how do
      val fx             = setup()
      val (connId, conn) = begun(fx)
      stop(fx)
      val answer = errorText(prepare(fx, connId, sql))
      refusing(fx)(_ => None)
      withClue(s"$name: ") {
        answer should not include "unknown"
        sentOn(fx, sql) shouldBe Nil
        errorText(prepare(fx, connId, "INSERT INTO t VALUES (3)")) should include("ROLLBACK")
        sentOn(fx, "INSERT INTO t VALUES (3)") shouldBe Nil
        prepare(fx, connId, "ROLLBACK") shouldBe prepareResp(false)
        shouldHoldNone(fx, connId)
        onConnection(fx, conn).last shouldBe Type.Disconnect
      }

  it should "be answered so when a FETCH of it is lost, and leave the session where the send was to" in:
    for (sql, fenced) <- List(
        "SELECT * FROM big; COMMIT"        -> false,
        "COMMIT; SELECT * FROM big; BEGIN" -> true
      )
    do
      val fx             = setup()
      val (connId, conn) = begun(fx)
      prepareLong(fx, connId, sql)
      fx.transport.losesFetches = true
      withClue(s"$sql: ") {
        val answer = errorText(fetch(fx, connId))
        answer shouldBe
          unknownOutcome(StatementTransportError) + (if fenced then "; ROLLBACK to continue"
                                                     else "")
        outcomes(fx).last shouldBe ("permanent" -> Some(answer))
        onConnection(fx, conn).takeRight(2) shouldBe List(Type.CancelRequest, Type.Disconnect)
        fx.router.registry.list() shouldBe empty
        if fenced then
          errorText(prepare(fx, connId, "SELECT 1")) shouldBe QuackFrontDoor.TxAbortedMessage
          prepare(fx, connId, "ROLLBACK") shouldBe prepareResp(false)
        shouldHoldNone(fx, connId)
      }

  it should "leave the client's transaction alone when it was replaced before its FETCH is lost" in:
    val fx             = setup()
    val (connId, conn) = begun(fx)
    prepareLong(fx, connId, "COMMIT; BEGIN; SELECT * FROM big")
    fx.transport.duringFetch = Some { () =>
      prepare(fx, connId, "INSERT INTO t VALUES (2)") shouldBe prepareResp(false)
      fx.transport.losesFetches = true
    }
    errorText(fetch(fx, connId)) shouldBe StatementTransportError
    shouldHoldTransaction(fx, connId) shouldBe conn

  it should "not wait for the statement that replaced it when its FETCH is lost" in:
    val fx          = setup()
    val (connId, _) = begun(fx)
    prepareLong(fx, connId, "COMMIT; BEGIN; SELECT * FROM big")
    val next = "INSERT INTO t VALUES (2)"
    fx.transport.holdWhen = clientText(_) == next
    @volatile var running = Option.empty[cats.effect.FiberIO[Array[Byte]]]
    fx.transport.duringFetch = Some { () =>
      running = Some(IO(prepare(fx, connId, next)).start.unsafeRunSync())
      val until = System.nanoTime() + 5.seconds.toNanos
      while fx.transport.held == 0 && System.nanoTime() < until do Thread.sleep(10)
      fx.transport.losesFetches = true
    }
    try
      val lost = fx.door.handle(encodeFetchRequest(connId, 3L, Hugeint(0L, 5L), 1L))
      errorText(lost.timeout(5.seconds).unsafeRunSync()) shouldBe StatementTransportError
      fx.transport.held shouldBe 1
    finally fx.transport.letGo(prepareResp(false))
    running.get.joinWithNever.timeout(5.seconds).unsafeRunSync() shouldBe prepareResp(false)

  it should "be answered so when a kill stops it while its FETCH is lost" in:
    val fx          = setup()
    val (connId, _) = begun(fx)
    prepareLong(fx, connId, "INSERT INTO t VALUES (2); COMMIT; SELECT * FROM big")
    fx.transport.duringFetch = Some { () =>
      killRunning(fx)
      fx.transport.losesFetches = true
    }
    errorText(fetch(fx, connId)) shouldBe QuackStop.OutcomeUnknownMessage
    errorText(prepare(fx, connId, "SELECT 1")) shouldBe QuackStop.OutcomeUnknownMessage

  it should "say nothing of a transaction the client has ended when its FETCH is lost" in:
    val fx          = setup()
    val (connId, _) = begun(fx)
    prepareLong(fx, connId, "COMMIT; BEGIN; SELECT * FROM big")
    fx.transport.duringFetch = Some { () =>
      prepare(fx, connId, "ROLLBACK") shouldBe prepareResp(false)
      fx.transport.losesFetches = true
    }
    errorText(fetch(fx, connId)) shouldBe StatementTransportError
    shouldHoldNone(fx, connId)

  "a send led by a ROLLBACK and lost in transport" should "never be sent again" in:
    for (sql, fenced) <- List(
        "ROLLBACK; INSERT INTO t VALUES (5)"                       -> false,
        "ROLLBACK; BEGIN; INSERT INTO t VALUES (5); COMMIT"        -> false,
        "ROLLBACK; INSERT INTO t VALUES (5); BEGIN"                -> true,
        "ROLLBACK; BEGIN; INSERT INTO t VALUES (5); COMMIT; BEGIN" -> true,
        "INSERT INTO t VALUES (5); COMMIT; BEGIN"                  -> true
      )
    do
      val fx             = setup()
      val (connId, conn) = begun(fx)
      fx.transport.statementTransportFailures = 1
      withClue(s"$sql: ") {
        errorText(prepare(fx, connId, sql)) shouldBe
          unknownOutcome(StatementTransportError) + (if fenced then "; ROLLBACK to continue"
                                                     else "")
        sentOn(fx, sql) shouldBe List(conn)
        if fenced then
          errorText(prepare(fx, connId, "SELECT 1")) shouldBe QuackFrontDoor.TxAbortedMessage
          prepare(fx, connId, "ROLLBACK") shouldBe prepareResp(false)
        shouldHoldNone(fx, connId)
        sentOn(fx, sql) shouldBe List(conn)
      }

  "a FETCH of a replaced send" should "leave the client's transaction alone when it fails" in:
    val fx             = setup()
    val (connId, conn) = begun(fx)
    prepareLong(fx, connId, "COMMIT; BEGIN; SELECT * FROM big")
    fx.transport.duringFetch = Some { () =>
      prepare(fx, connId, "INSERT INTO t VALUES (2)") shouldBe prepareResp(false)
      fx.transport.fetchReply = Some(encodeError("Invalid Input Error: Result has been closed"))
    }
    errorText(fetch(fx, connId)) should include("Result has been closed")
    sentOn(fx, "ROLLBACK") shouldBe Nil
    shouldHoldTransaction(fx, connId) shouldBe conn
    prepare(fx, connId, "COMMIT") shouldBe prepareResp(false)
    sentOn(fx, "COMMIT") shouldBe List(conn)

  "the router" should "go on holding the transaction the front door holds" in:
    val fx             = setup()
    val (connId, conn) = begun(fx)
    prepareLong(fx, connId, "ROLLBACK; SELECT * FROM big; ROLLBACK")
    shouldHoldTransaction(fx, connId) shouldBe conn

  "a session" should "hold no transaction once the node says there is none" in:
    for end <- List("ROLLBACK", "COMMIT") do
      val fx     = setup()
      val connId = connect(fx)
      prepareLong(fx, connId, "SELECT * FROM big; BEGIN")
      val conn = shouldHoldTransaction(fx, connId)
      // Replaced before its BEGIN ran.
      prepare(fx, connId, "SELECT 2") shouldBe prepareResp(false)
      refusing(fx)(p => Option.when(clientText(p) == end)(NoTransactionError))
      withClue(s"$end: ") {
        errorText(prepare(fx, connId, end)) should include(NoTransactionError)
        shouldHoldNone(fx, connId)
        onConnection(fx, conn).count(_ == Type.Disconnect) shouldBe 1
      }

  it should "keep its transaction when an error only quotes those words" in:
    val fx             = setup()
    val (connId, conn) = begun(fx)
    val sql            = "SELECT CAST(m AS INTEGER) FROM log; COMMIT"
    val quoting        = "Conversion Error: Could not convert string " +
      s"'$NoTransactionError' to INT32"
    refusing(fx)(p => Option.when(clientText(p) == sql)(quoting))
    errorText(prepare(fx, connId, sql)) should include(quoting)
    refusing(fx)(_ => None)
    shouldHoldTransaction(fx, connId) shouldBe conn

  "a fenced session" should "be outside a transaction once a ROLLBACK that leads a failed send ran" in:
    val fx        = setup()
    val connId    = killedInTx(fx)
    val sql       = "ROLLBACK; SELECT error('boom')"
    val (_, conn) = failing(fx, connId, sql, Asked.NeverWas, inFetch = false)
    sentOn(fx, sql) shouldBe List(conn)
    shouldHoldNone(fx, connId)

  "a write that shares its send with a transaction statement" should "never be stamped" in:
    List("COMMIT", "ROLLBACK", "BEGIN", "BEGIN; INSERT INTO t VALUES (2); COMMIT").foreach { rest =>
      val fx     = setup(stamping = true)
      val connId = connect(fx)
      val sql    = s"$StampedWrite; $rest"
      prepare(fx, connId, sql) shouldBe prepareResp(false)
      // The send alone: no stamp ahead of it and no COMMIT of the manager's after it.
      withClue(s"$sql: ") {
        fx.transport.prepared.toList.filterNot(_.isHandle).map(clientText) shouldBe List(sql)
      }
    }

  "a write after a whole transaction in one send" should "be stamped, as outside a transaction" in:
    List(false, true).foreach { inside =>
      val fx     = setup(stamping = true)
      val connId = if inside then begun(fx)._1 else connect(fx)
      val sql    = (if inside then "" else "BEGIN; ") + "INSERT INTO t VALUES (7); COMMIT"
      prepare(fx, connId, sql) shouldBe prepareResp(false)
      prepare(fx, connId, StampedWrite) shouldBe prepareResp(false)
      withClue(s"$sql: ") {
        val sent = fx.transport.prepared.toList.filterNot(_.isHandle).map(_.sql).takeRight(3)
        sent.head should startWith(StampPrefix)
        sent(1) should endWith(StampedWrite)
        sent(2) shouldBe "COMMIT"
      }
    }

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
  private def stillRunning(fiber: cats.effect.FiberIO[?], wait: FiniteDuration): Boolean =
    IO.race(fiber.join.void, IO.sleep(wait)).unsafeRunSync().isRight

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

  /** A write, which runs on its request's own fiber (a lone read has one of its own), so a cancel
    * of the request is the statement's at once.
    */
  private val HandedOff = "INSERT INTO t VALUES (1)"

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
      .handle(encodePrepareRequest(connId, 3L, PrepareRequest(HandedOff, None, None)))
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
      .handle(encodePrepareRequest(connId, 3L, PrepareRequest(HandedOff, None, None)))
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

  /** Sends `sql` and returns once its node runs it, held there ([[ScriptedTransport.holdWhen]]). */
  private def running(fx: Fixture, connId: String, sql: String): cats.effect.FiberIO[Array[Byte]] =
    val before = fx.transport.held
    fx.transport.holdWhen = _.sql.contains(sql)
    val f = fx.door
      .handle(encodePrepareRequest(connId, 3L, PrepareRequest(sql, None, None)))
      .start
      .unsafeRunSync()
    awaitTrue(s"the node runs $sql")(fx.transport.held == before + 1)
    f

  private def ended(f: cats.effect.FiberIO[Array[Byte]]): Array[Byte] =
    f.joinWithNever.timeout(3.seconds).unsafeRunSync()

  /** Past the lease of a client that asked for 10 s, within any session's TTL. */
  private def leaseLapsed: Instant = Instant.now().plusSeconds(60)

  /** The messages each node connection received, in order. */
  private def onConnection(fx: Fixture, node: String): List[Int] =
    fx.transport.posted.toList.filter(_.header.connectionId == node).map(_.header.msgType)

  "a client gone while its read runs" should "have the read interrupted, then its session closed" in:
    val fx     = setup()
    val connId = connect(fx, leaseSec = 10)
    val read   = running(fx, connId, "SELECT 42")
    held(fx) shouldBe 1
    fx.door.sweep(leaseLapsed).timeout(3.seconds).unsafeRunSync()
    messageType(ended(read)) shouldBe Type.ErrorResponse
    fx.transport.typesSinceHandshake.takeRight(2) shouldBe List(Type.CancelRequest, Type.Disconnect)
    fx.sessions.get(connId) shouldBe None
    fx.router.registry.list() shouldBe Nil
    held(fx) shouldBe 0
    fx.router.history.snapshot(10).map(_.status) shouldBe List(FlightSqlRouter.CancelledStatus)

  it should "end its transaction uncommitted, as an idle one's" in:
    val fx     = setup()
    val connId = connect(fx, leaseSec = 10)
    prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
    val read = running(fx, connId, "SELECT 42")
    fx.door.sweep(leaseLapsed).timeout(3.seconds).unsafeRunSync()
    ended(read)
    fx.transport.typesSinceHandshake.takeRight(2) shouldBe List(Type.CancelRequest, Type.Disconnect)
    fx.transport.prepared.map(_.verb) should not contain "COMMIT"
    fx.sessions.get(connId) shouldBe None

  it should "get the answer to its next message without waiting for the read" in:
    val fx     = setup()
    val connId = connect(fx, leaseSec = 1)
    val read   = running(fx, connId, "SELECT 42")
    awaitTrue("the lease lapsed")(fx.sessions.get(connId).get.leaseExpired(Instant.now()))
    val answer = fx.door.handle(bare(Type.HeartbeatRequest, connId)).timeout(3.seconds)
    errorText(answer.unsafeRunSync()) shouldBe "Connection heartbeat lease expired"
    ended(read)
    fx.transport.types.last shouldBe Type.Disconnect

  it should "leave nothing open when its node had just answered" in:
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
    val connId = connect(fx, leaseSec = 10)
    armed.set(true)
    val read = fx.door
      .handle(encodePrepareRequest(connId, 3L, PrepareRequest("SELECT 42", None, None)))
      .start
      .unsafeRunSync()
    // The session does not hold the statement yet.
    entered.await(3, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
    val sweep = fx.door.sweep(leaseLapsed).start.unsafeRunSync()
    awaitTrue("the pass closes the session")(fx.sessions.get(connId).get.releasing.get())
    armed.set(false)
    gate.countDown()
    sweep.joinWithNever.timeout(3.seconds).unsafeRunSync()
    errorText(ended(read)) shouldBe "Connection heartbeat lease expired"
    fx.transport.types.last shouldBe Type.Disconnect
    fx.router.registry.list() shouldBe Nil
    held(fx) shouldBe 0
    fx.sessions.get(connId) shouldBe None

  "a client gone while its write runs" should "have the write run to its end, then its session closed" in:
    val fx     = setup()
    val connId = connect(fx, leaseSec = 10)
    val write  = running(fx, connId, "INSERT INTO t VALUES (1)")
    val sweep  = fx.door.sweep(leaseLapsed).start.unsafeRunSync()
    stillRunning(write, 300.millis) shouldBe true
    fx.transport.typesSinceHandshake should not contain Type.CancelRequest
    fx.transport.letGo(prepareResp(false))
    ended(write) shouldBe prepareResp(false)
    sweep.joinWithNever.timeout(3.seconds).unsafeRunSync()
    fx.router.history.snapshot(10).map(_.status) shouldBe List("ok")
    fx.sessions.get(connId) shouldBe None

  "a live client's read that outlasts the session's TTL" should "reach the client, then its session is closed" in:
    val fx     = setup(ttlSec = 30)
    val connId = connect(fx, leaseSec = 3600)
    val read   = running(fx, connId, "SELECT 42")
    val sweep  = fx.door.sweep(Instant.now().plusSeconds(60)).start.unsafeRunSync()
    awaitTrue("the pass closes the session")(fx.sessions.get(connId).get.releasing.get())
    fx.transport.typesSinceHandshake should not contain Type.CancelRequest
    fx.transport.letGo(prepareResp(false))
    ended(read) shouldBe prepareResp(false)
    sweep.joinWithNever.timeout(3.seconds).unsafeRunSync()
    fx.sessions.get(connId) shouldBe None

  "a session whose node does not answer" should "hold back no other session's end nor a finished statement's" in:
    val fx = setup()
    fx.transport.deaf = true
    val stuck = connect(fx, leaseSec = 10)
    val read  = running(fx, stuck, "SELECT 42")
    // A second client gone, inside a transaction.
    val idle = connect(fx, leaseSec = 10)
    prepare(fx, idle, "BEGIN") shouldBe prepareResp(false)
    val txNode = fx.sessions.get(idle).get.txLink.get().get._2.nodeConnectionId
    // A live client whose statement was read to its end.
    val live = connect(fx)
    fx.transport.prepareNeedsMore = true
    prepare(fx, live, "SELECT 7") shouldBe prepareResp(true)
    fetch(fx, live) shouldBe fetchResp(true)
    fetch(fx, live) shouldBe fetchResp(false)
    val liveNode = fx.sessions.get(live).get.current.get().get.link.nodeConnectionId

    val sweep = fx.door.sweep(leaseLapsed).start.unsafeRunSync()
    awaitTrue("the second client's transaction ended")(
      onConnection(fx, txNode).lastOption.contains(Type.Disconnect)
    )
    awaitTrue("the finished statement gave its node connection back")(
      onConnection(fx, liveNode).lastOption.contains(Type.Disconnect)
    )
    awaitTrue("the second client's session is closed")(fx.sessions.get(idle).isEmpty)
    fx.sessions.get(live).isDefined shouldBe true
    // The pass ends without the stuck one, and a next pass leaves it alone.
    sweep.joinWithNever.timeout(10.seconds).unsafeRunSync()
    fx.sessions.get(stuck).isDefined shouldBe true
    fx.door.sweep(leaseLapsed).timeout(1.second).unsafeRunSync()
    // Once its node answers, it is closed with no pass of its own.
    fx.transport.letGo(encodeError(InterruptedError))
    ended(read)
    awaitTrue("the stuck session is closed")(fx.sessions.get(stuck).isEmpty)
    held(fx) shouldBe 0

  "a node that never answers a DISCONNECT" should "not hold the sweep" in:
    val fx     = setup()
    val connId = connect(fx, leaseSec = 10)
    prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
    fx.transport.losesDisconnects = true
    fx.door.sweep(leaseLapsed).timeout(10.seconds).unsafeRunSync()
    awaitTrue("the session is closed")(fx.sessions.get(connId).isEmpty)

  "closeAll" should "interrupt the reads that run, all at once" in:
    val fx    = setup()
    val reads = List.fill(3)(connect(fx)).map(c => running(fx, c, "SELECT 42"))
    fx.door.closeAll().timeout(3.seconds).unsafeRunSync()
    reads.foreach(r => errorText(ended(r)) shouldBe "the manager is stopping; reconnect")
    fx.sessions.size shouldBe 0
    held(fx) shouldBe 0

  it should "wait for a write that runs, and close the other sessions meanwhile" in:
    val fx     = setup()
    val writer = connect(fx)
    val write  = running(fx, writer, "INSERT INTO t VALUES (1)")
    val idle   = connect(fx)
    prepare(fx, idle, "BEGIN") shouldBe prepareResp(false)
    val closing = fx.door.closeAll().start.unsafeRunSync()
    awaitTrue("the idle session is closed")(fx.sessions.get(idle).isEmpty)
    stillRunning(closing, 200.millis) shouldBe true
    fx.transport.letGo(prepareResp(false))
    ended(write) shouldBe prepareResp(false)
    closing.joinWithNever.timeout(3.seconds).unsafeRunSync()
    fx.transport.typesSinceHandshake should not contain Type.CancelRequest
    fx.sessions.size shouldBe 0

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

  "a batch whose last FETCH ends while the next statement stops it" should "leave no transaction behind" in:
    import java.util.concurrent.{CountDownLatch, TimeUnit}
    val fx     = setup()
    val connId = connect(fx)
    prepareLong(
      fx,
      connId,
      "INSERT INTO t VALUES (0); BEGIN; INSERT INTO t VALUES (1); COMMIT; SELECT * FROM big"
    )
    fetch(fx, connId) shouldBe fetchResp(true)
    val atNode    = new CountDownLatch(1)
    val cancelled = new CountDownLatch(1)
    val fetched   = new CountDownLatch(1)
    fx.transport.duringFetch = Some { () =>
      atNode.countDown()
      cancelled.await(5, TimeUnit.SECONDS)
      ()
    }
    fx.transport.onCancel = () =>
      cancelled.countDown()
      fetched.await(1, TimeUnit.SECONDS)
      ()
    val last = IO
      .blocking {
        val r = fetch(fx, connId)
        fetched.countDown()
        r
      }
      .start
      .unsafeRunSync()
    atNode.await(5, TimeUnit.SECONDS) shouldBe true
    prepare(fx, connId, "INSERT INTO t VALUES (2)") shouldBe prepareResp(false)
    last.joinWithNever.unsafeRunSync() shouldBe fetchResp(false)
    fx.sessions.get(connId).get.txLink.get() shouldBe None
    sentOn(fx, "INSERT INTO t VALUES (2)") shouldBe List("NODE3")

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
      var found      = -1
      var committing = false
      fx.transport.onPrepare = p =>
        if p.sql.endsWith("COMMIT") && !p.isHandle then
          committing = fx.router.registry.isCommitting(fx.router.registry.list().head.id)
          found =
            if stop == ByKill then
              fx.router.registry.kill(fx.router.registry.list().head.id).toList.size
            else fx.router.registry.takeOverdue(Instant.now().plusSeconds(7200)).size
      val commit = prepare(fx, connId, "COMMIT")
      withClue("statements recorded as stopped: ")(found shouldBe 0)
      committing shouldBe true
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
      errorText(answer) shouldBe QuackFrontDoor.StoppedWriteMessage
      disconnected(fx) shouldBe fx.transport.connectionIds

    it should "leave a COMMIT already sent to finish" in:
      val fx     = limited(stamping = true)
      val connId = pendingWrite(fx)
      var found  = -1
      fx.transport.onPrepare = p =>
        if p.sql == "COMMIT" then
          found =
            if stop == ByKill then
              fx.router.registry.kill(fx.router.registry.list().head.id).toList.size
            else fx.router.registry.takeOverdue(Instant.now().plusSeconds(7200)).size
      val end = fetch(fx, connId)
      withClue("statements recorded as stopped: ")(found shouldBe 0)
      end shouldBe fetchResp(false)
      fx.router.registry.list() shouldBe Nil
      // The refused stop left no mark: a late FETCH of the kept write does not read as stopped.
      fx.sessions.get(connId).get.current.get().flatMap(_.stopped) shouldBe None
      messageType(fetch(fx, connId)) should not be Type.ErrorResponse

    it should "record that COMMIT when the node refuses it" in:
      val conflict = "Transaction conflict: catalog was modified by a concurrent transaction"
      val fx       = limited(stamping = true)
      val connId   = pendingWrite(fx)
      var found    = -1
      fx.transport.onPrepare = p =>
        if p.sql == "COMMIT" then
          found =
            if stop == ByKill then
              fx.router.registry.kill(fx.router.registry.list().head.id).toList.size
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
          fx.transport.duringFetch = Some(() => held = stop.run(fx))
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
      fx.router.sessions.get(connId).exists(_.txOpen) shouldBe false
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

  for batch <- List(s"BEGIN; $Insert", s"$Insert; BEGIN") do
    s"a kill as `$batch` is answered" should "end its transaction and wait for the ROLLBACK" in {
      var fx: Fixture = null
      var armed       = false
      fx = limited(onEvent = {
        case _: ManagerEvent.StatementExecuted if armed =>
          armed = false
          ByKill.run(fx).foreach(_())
        case _ => ()
      })
      val connId = connect(fx)
      armed = true
      errorText(prepare(fx, connId, batch)) should include("the statement was killed")
      fx.sessions.get(connId).get.txLink.get() shouldBe None
      fx.router.sessions.get(connId).exists(_.txOpen) shouldBe false
      errorText(prepare(fx, connId, Insert)) should include("ROLLBACK to continue")
      prepare(fx, connId, "ROLLBACK") shouldBe prepareResp(false)
      shouldHoldNone(fx, connId)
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

  private enum Moment(val words: String):
    case Running  extends Moment("while the node runs it")
    case Lost     extends Moment("as its connection is lost")
    case Answered extends Moment("as the node answers it")
    case Reading  extends Moment("while the client reads it")

  /** Stops `batch`, sent in the transaction `opened` leaves: the client reads an unknown outcome
    * until its ROLLBACK, which is a genuine one.
    */
  private def readsUnknownOutcome(
      stop: Stop,
      moment: Moment,
      opened: Fixture => String,
      batch: String
  ) =
    var fx: Fixture = null
    var held        = List.empty[() => Unit]
    fx = limited(onEvent = {
      case e: ManagerEvent.StatementExecuted if e.ok && moment == Moment.Answered =>
        if fx.router.registry.list().exists(_.sql == batch) then held = stop.run(fx)
      case _ => ()
    })
    val connId = opened(fx)
    fx.transport.onPrepare = p =>
      val sent = p.sql.contains("SELECT 2")
      fx.transport.prepareNeedsMore = sent && moment == Moment.Reading
      if sent && (moment == Moment.Running || moment == Moment.Lost) then held = stop.run(fx)
      if sent && moment == Moment.Lost then fx.transport.statementTransportFailures = 1
    val prepared = prepare(fx, connId, batch)
    val answer   =
      if moment != Moment.Reading then errorText(prepared)
      else
        messageType(prepared) shouldBe Type.PrepareResponse
        held = stop.run(fx)
        errorText(fetch(fx, connId))
    answer should include("outcome is unknown")
    held should have size 1
    held.foreach(_())
    val before = fx.transport.shape.size
    errorText(prepare(fx, connId, "SELECT 3")) shouldBe answer
    fx.transport.shape should have size before
    prepare(fx, connId, "ROLLBACK") shouldBe prepareResp(false)
    fx.transport.shape.drop(before) shouldBe List(HandleMarker, "BEGIN", HandleMarker, "ROLLBACK")
    prepare(fx, connId, "SELECT 3") shouldBe prepareResp(false)

  private def inTx(fx: Fixture): String = begun(fx)._1

  /** The session after [[failedInTx]] once a statement was refused: only a ROLLBACK runs. */
  private def fencedByAnError(fx: Fixture): String =
    val connId = failedInTx(fx)
    messageType(prepare(fx, connId, "SELECT 1")) shouldBe Type.ErrorResponse
    fx.sessions.get(connId).get.txAborted.get() should not be None
    connId

  for
    stop                   <- List(ByKill, ByTimeLimit)
    (state, opened, batch) <- List(
      ("a transaction", inTx, "COMMIT; SELECT 2"),
      ("a transaction", inTx, s"$Insert; COMMIT; SELECT 2"),
      ("a transaction", inTx, s"ROLLBACK; $Insert; SELECT 2"),
      ("a failed transaction", failedInTx, s"ROLLBACK; $Insert; SELECT 2"),
      ("a fenced session", fencedByAnError, s"ROLLBACK; $Insert; SELECT 2")
    )
    moment <- Moment.values
  do
    s"${stop.name} of `$batch` in $state, ${moment.words}," should "leave an unknown outcome" in
      readsUnknownOutcome(stop, moment, opened, batch)

  "a batch retried on another node" should "leave an unknown outcome once it is stopped there" in {
    for stop <- List(ByKill, ByTimeLimit) do
      withClue(s"${stop.name}: ") {
        val fx     = limited()
        val connId = fencedByAnError(fx)
        val batch  = s"ROLLBACK; $Insert; SELECT 2"
        var ports  = List.empty[Int]
        fx.transport.onPrepare = p =>
          // The first node refuses the batch's own handle, so the batch goes to the other one.
          if p.sql == "BEGIN" && ports.isEmpty then
            ports = List(p.uri.getPort)
            fx.transport.preludeError = Some("Permission Error: refused")
            fx.transport.preludeRefusals = 1
          if p.sql.contains(Insert) then
            ports = ports :+ p.uri.getPort
            stop.run(fx).foreach(_())
        errorText(prepare(fx, connId, batch)) shouldBe QuackStop.OutcomeUnknownMessage
        ports.distinct should have size 2
        errorText(prepare(fx, connId, "SELECT 3")) shouldBe QuackStop.OutcomeUnknownMessage
      }
  }

  "a stopped batch that only quotes or names a COMMIT" should "end the transaction as aborted" in {
    for batch <- List(
        "SELECT '; COMMIT; '; SELECT 2",
        "SELECT $$; COMMIT; $$; SELECT 2",
        "SELECT 1 AS \"; COMMIT; \"; SELECT 2",
        "SELECT 1 -- ; COMMIT;\n; SELECT 2",
        "SELECT 1 /* ; COMMIT; */; SELECT 2",
        "SELECT commit, rollback FROM t; SELECT 2"
      )
    do
      withClue(s"$batch: ") {
        val fx     = limited()
        val connId = inTx(fx)
        fx.transport.onPrepare = p => if p.sql.contains("SELECT 2") then ByKill.run(fx).foreach(_())
        errorText(prepare(fx, connId, batch)) shouldBe QuackFrontDoor.TxKilledMessage
        errorText(prepare(fx, connId, "SELECT 3")) shouldBe QuackFrontDoor.TxKilledMessage
      }
  }

  "a lone ROLLBACK" should "still end the transaction when it is stopped" in {
    val fx     = limited()
    val connId = inTx(fx)
    var held   = List.empty[() => Unit]
    fx.transport.onPrepare = p => if p.sql == "ROLLBACK" && held.isEmpty then held = ByKill.run(fx)
    prepare(fx, connId, "ROLLBACK") shouldBe prepareResp(false)
    held should have size 1
    held.foreach(_())
    prepare(fx, connId, "SELECT 3") shouldBe prepareResp(false)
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

  it should "run at once, and only once, when the transaction failed before it" in {
    for rest <- List("SELECT 3", Insert) do
      withClue(s"ROLLBACK; $rest: ") {
        val fx     = setup()
        val connId = failedInTx(fx)
        prepare(fx, connId, s"ROLLBACK; $rest") shouldBe prepareResp(false)
        fx.transport.shape.count(s => s.contains("ROLLBACK") && s.endsWith(rest)) shouldBe 1
        fx.sessions.get(connId).get.txAborted.get() shouldBe None
      }
  }

  it should "run at once when its transaction's node was replaced" in {
    val fx     = limited()
    val connId = connect(fx)
    prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
    val txNode = fx.sessions.get(connId).get.txLink.get().get._1
    fx.router.supervisor.restartNode(poolKey, txNode).unsafeRunSync().isRight shouldBe true
    prepare(fx, connId, s"ROLLBACK; $Insert") shouldBe prepareResp(false)
    fx.transport.shape.count(_.contains(Insert)) shouldBe 1
  }

  it should "not run at all when it is stopped before the node has it" in {
    for stop <- List(ByKill, ByTimeLimit) do
      withClue(s"${stop.name}: ") {
        val fx     = limited()
        val connId = connect(fx)
        prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
        // The node refuses the batch's session handle as the stop lands, so the batch never goes.
        fx.transport.preludeError = Some("Permission Error: refused")
        fx.transport.preludeRefusals = 1
        var held = List.empty[() => Unit]
        fx.transport.onPrepare = p => if p.isHandle && held.isEmpty then held = stop.run(fx)
        errorText(prepare(fx, connId, s"ROLLBACK; $Insert")) should include(Killed)
        held.foreach(_())
        fx.transport.onPrepare = _ => ()
        fx.transport.shape.count(_.contains(Insert)) shouldBe 0
        prepare(fx, connId, "ROLLBACK") shouldBe prepareResp(false)
      }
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

  "a read retried on another node" should "relay nothing more once killed" in {
    val fx     = limited()
    val connId = connect(fx)
    fx.transport.unreachablePorts = Set(fx.nodes.head.port)
    fx.transport.prepareNeedsMore = true
    prepare(fx, connId, "SELECT 1") shouldBe prepareResp(true)
    fx.router.history.snapshot(10).map(_.status) should contain("transient")
    val held = ByKill.run(fx)
    val sent = fx.transport.types.count(_ == Type.FetchRequest)
    errorText(fetch(fx, connId)) should include("the statement was killed")
    fx.transport.types.count(_ == Type.FetchRequest) shouldBe sent
    held.foreach(_())
  }

  for stop <- List(ByKill, ByTimeLimit) do
    s"${stop.name} whose cancel handle has not run yet, as the node runs a transaction's statement" should "disconnect the transaction before the client is answered" in {
      val fx     = limited()
      val connId = connect(fx)
      prepare(fx, connId, "BEGIN") shouldBe prepareResp(false)
      val txLink = fx.sessions.get(connId).get.txLink.get().get._2.nodeConnectionId
      var held   = List.empty[() => Unit]
      fx.transport.onPrepare = p =>
        if p.sql.contains("INSERT INTO t") then
          held = stop.run(fx)
          fx.transport.prepareError = Some(InterruptedError)
      errorText(prepare(fx, connId, Insert)) should include(Killed)
      disconnected(fx) should contain(txLink)
      held.foreach(_())
      disconnected(fx) shouldBe fx.transport.connectionIds
    }

  "a kill of a transaction's read on a pool that splits its reads" should "fence the transaction at once" in {
    val fx     = setup(splitRunner = Some(new AnsweringRunner))
    val connId = streamingInTx(fx)
    val held   = ByKill.run(fx)
    val next   = prepare(fx, connId, Insert)
    held.foreach(_())
    writes(fx) shouldBe Nil
    errorText(next) should include(Killed)
    errorText(prepare(fx, connId, "COMMIT")) should include(Killed)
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
          Some(BytesRead(2L << 30, 2L << 30)),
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
