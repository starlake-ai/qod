package ai.starlake.quack.it

import ai.starlake.quack.edge.*
import ai.starlake.quack.edge.adapter.*
import ai.starlake.quack.edge.authz.{MintedHandles, NodeKeys, PolicyVersions, ReadOnlyCatalogs}
import ai.starlake.quack.edge.meta.MetadataFilterRewriter
import ai.starlake.quack.edge.quack.*
import ai.starlake.quack.model.*
import ai.starlake.quack.ondemand.PoolSupervisor
import ai.starlake.quack.ondemand.rbac.{AuthorizedHandshake, EffectiveSet}
import ai.starlake.quack.ondemand.runtime.{LiveQodNode, QodNodeTestBinary, QuackBackend}
import ai.starlake.quack.ondemand.state.{InMemoryControlPlaneStore, RbacUser}
import ai.starlake.quack.spi.ManagerEventSink
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Path}
import java.time.Instant
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import scala.collection.concurrent.TrieMap

/** Sends of several statements through the front door to a real qod-node: which rows are kept, what
  * the client reads, and whether the session holds a transaction afterwards. Cancelled without a
  * qod-node build.
  */
class BatchTransactionLiveSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll:

  import QuackWire.*

  private val nodeReady = QodNodeTestBinary.path.nonEmpty
  private val poolKey   = PoolKey("acme", "acme_mem", "bi")
  private val root      = RbacUser("u-root", None, "root", "admin")
  private val rootSet   = EffectiveSet(root, Nil, Nil, Nil, Nil)
  private val Token     = "tenant=acme&pool=bi&user=root&password=x"

  private val NoTransaction = "no transaction is active"

  /** Rows that take several FETCHes: a bare range is compressed, and fits in the PREPARE's answer
    * whatever its length.
    */
  private val LongRead = "SELECT hash(range) FROM range(5000000)"

  /** The error names the row, so that DuckDB cannot evaluate it before it reads any. */
  private def failsAt(row: Int, of: Int): String =
    s"SELECT CASE WHEN range = $row THEN error('late ' || range) ELSE hash(range) END FROM range($of)"

  private var dir: Path                      = null
  private var live: LiveQodNode              = null
  private var sup: PoolSupervisor            = null
  private var router: FlightSqlRouter        = null
  private var sessions: QuackSessionRegistry = null
  private var door: QuackFrontDoor           = null

  override def beforeAll(): Unit =
    if nodeReady then
      dir = Files.createTempDirectory("qod-batch-tx-live")
      // Superuser and system statements never ask the replica for a verdict: no decide server.
      val keys = new NodeKeys(
        NodeKeys.randomSecret(),
        "http://127.0.0.1:9",
        minted = Some(new MintedHandles(maxEntries = 10_000L)),
        paths = key =>
          Option(sup).flatMap(_.get(key)).flatMap(FlightSqlRouter.usePath).getOrElse(""),
        readOnlyCatalogs = ReadOnlyCatalogs.none,
        versions = PolicyVersions.zero
      )
      val backend = new QuackBackend:
        def allowsLocalFiles   = true
        private val n          = TrieMap.empty[String, RunningNode]
        def start(s: NodeSpec) = IO {
          live = LiveQodNode.start(dir, "", nodeId = s.nodeId, keys = keys)
          val r = RunningNode(
            s.nodeId,
            s.poolKey,
            s.role,
            "127.0.0.1",
            live.port,
            live.token,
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
      sup = new PoolSupervisor(backend, tracker, new InMemoryControlPlaneStore())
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
      sup.createPool(poolKey, RoleDistribution(0, 0, 1)).unsafeRunSync()
      val client = new QuackHttpClient(new org.apache.arrow.memory.RootAllocator())
      router = new FlightSqlRouter(
        sup,
        new SessionRegistry,
        tracker,
        new QuackHttpAdapter(client, tracker, keys),
        metadataFilterRewriter =
          new MetadataFilterRewriter(enabled = false, opaTenant = _ => false),
        protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled
      )
      val handshake = new EdgeHandshake(
        ai.starlake.quack.security.InMemoryAuthService.acceptingAnyPassword(),
        lookupPool = (t, p) =>
          sup.findPoolKeyByTenantAndPoolName(t, p).map(_.tenantDb).toRight(s"pool '$p' not found"),
        resolveTenant = raw => sup.getTenant(raw),
        authorize = _ => Right(AuthorizedHandshake(poolKey, "t-1", "p-1", root, rootSet)),
        versions = sup.policyVersions,
        sessionLookup = _ => ai.starlake.quack.ondemand.api.SessionTokenStore.LookupResult.Invalid,
        audit = ai.starlake.quack.ondemand.telemetry.HandshakeAudit.noop
      )
      sessions = new QuackSessionRegistry(3600, 3600)
      door = new QuackFrontDoor(
        router,
        handshake,
        sessions,
        new QuackProtocol.JdkHttpTransport(java.net.http.HttpClient.newHttpClient()),
        ManagerEventSink.noop,
        "test"
      )

  override def afterAll(): Unit =
    try if door != null then door.closeAll().unsafeRunSync()
    finally
      try if live != null then live.stop()
      finally
        if dir != null then
          Thread.sleep(200)
          scala.util.Try(
            Files
              .walk(dir)
              .sorted(java.util.Comparator.reverseOrder())
              .forEach(p => Files.delete(p))
          )

  private val queryIds = new AtomicLong(0)
  private val tables   = new AtomicInteger(0)

  private def errorIn(resp: Array[Byte]): Option[String] =
    Option.when(messageType(resp) == Type.ErrorResponse)(
      decodeErrorMessage(resp).fold(e => fail(e.toString), identity)
    )

  /** What a client that reads its answer to the end learns: the error, and the message that brought
    * it.
    */
  private enum Answer:
    case Done(fetches: Int)
    case Failed(message: String, inFetch: Boolean)

    def error: Option[String] = this match
      case Failed(m, _) => Some(m)
      case Done(_)      => None

  private final class Client:
    val connId: String =
      // The node refuses a connection that asks for no lease.
      val hello = ConnectionRequest(Token, "v2.0.1", "osx_arm64", 3L, 3L, "qod-test", 600L)
      decodeConnectionResponse(
        door.handle(encodeConnectionRequest(hello, queryIds.incrementAndGet())).unsafeRunSync()
      ).fold(e => fail(e.toString), _._1)

    /** One PREPARE, its answer read to the end. */
    def send(sql: String): Answer =
      val query = queryIds.incrementAndGet()
      val resp  = door
        .handle(encodePrepareRequest(connId, query, PrepareRequest(sql, None, None)))
        .unsafeRunSync()
      errorIn(resp) match
        case Some(m) => Answer.Failed(m, inFetch = false)
        case None    =>
          // Without the native, an answer with more rows would read as a finished one.
          val more = QuackNodeLink.nativeNeedsMore(resp).getOrElse(cancel("no libquackwire"))
          if !more then Answer.Done(0)
          else
            val uuid = QuackNodeLink.nativeResultUuid(resp).getOrElse(cancel("no libquackwire"))
            Iterator
              .from(1)
              .map { batch =>
                val r = door
                  .handle(encodeFetchRequest(connId, query, uuid, batch.toLong))
                  .unsafeRunSync()
                errorIn(r)
                  .map(Answer.Failed(_, inFetch = true))
                  .orElse(Option.when(isTerminalFetch(r))(Answer.Done(batch)))
              }
              .collectFirst { case Some(end) => end }
              .get

    def ok(sql: String): Answer.Done = send(sql) match
      case d: Answer.Done      => d
      case Answer.Failed(m, _) => fail(s"$sql: $m")

    def fails(sql: String): String =
      send(sql).error.getOrElse(fail(s"$sql was answered without an error"))

    def failsInFetch(sql: String): String = send(sql) match
      case Answer.Failed(m, true) => m
      case other                  => fail(s"$sql did not fail in a FETCH: $other")

    /** Neither the front door nor the router holds a transaction for this session. */
    def shouldBeOutside(): Unit =
      withClue("the front door's transaction link: ")(
        sessions.get(connId).get.txLink.get().map(_._1) shouldBe None
      )
      val routed = router.sessions.get(connId).get
      withClue("the router's txOpen: ")(routed.txOpen shouldBe false)
      withClue("the router's pin: ")(routed.pinnedNodeId shouldBe None)

  /** Runs `body` as a new session on a new table. */
  private def onTable[A](body: (Client, String) => A): String =
    assume(nodeReady, "no qod-node binary (QOD_NODE_BIN or a local build)")
    val t = s"t${tables.incrementAndGet()}"
    new Client().ok(s"CREATE TABLE $t (x INTEGER)")
    body(new Client(), t)
    rows(t)

  /** The values of `t` as another session reads them, "none" when it is empty. The error carries
    * them: rows would need a chunk decoder.
    */
  private def rows(t: String): String =
    val sql =
      s"SELECT error('ROWS=' || coalesce((SELECT string_agg(x::VARCHAR, ',' ORDER BY x) FROM $t), 'none') || ';')"
    val text = new Client().send(sql).error.getOrElse(fail("no rows read"))
    "ROWS=([^;]*);".r.findFirstMatchIn(text).map(_.group(1)).getOrElse(fail(text))

  /** The answer to a statement in a transaction the node aborted, or the fence's. */
  private def refusedUntilRollback(answer: String): Unit =
    answer should include("aborted")
    answer should include("ROLLBACK")
    ()

  "the front door" should "relay a statement, its rows and its error to a real node" in {
    val left = onTable { (c, t) =>
      c.ok("SELECT 1")
      c.ok(s"INSERT INTO $t VALUES (1), (2)")
      c.ok(LongRead).fetches should be > 1
      c.fails("SELECT nosuch") should include("nosuch")
      c.shouldBeOutside()
    }
    left shouldBe "1,2"
  }

  it should "undo or keep a transaction sent one statement at a time" in
    List("ROLLBACK" -> "none", "COMMIT" -> "1").foreach { (end, left) =>
      withClue(end) {
        onTable { (c, t) =>
          c.ok("BEGIN")
          c.ok(s"INSERT INTO $t VALUES (1)")
          c.ok(end)
          c.shouldBeOutside()
        } shouldBe left
      }
    }

  "a transaction that follows ROLLBACK in one send" should "be undone by the client's ROLLBACK" in {
    onTable { (c, t) =>
      c.ok("BEGIN")
      c.ok(s"INSERT INTO $t VALUES (1)")
      c.ok("ROLLBACK; BEGIN")
      c.ok(s"INSERT INTO $t VALUES (2)")
      c.ok("ROLLBACK")
      c.shouldBeOutside()
    } shouldBe "none"
  }

  it should "open after a statement failed in the transaction before it" in {
    onTable { (c, t) =>
      c.ok("BEGIN")
      c.ok(s"INSERT INTO $t VALUES (1)")
      c.fails("SELECT nosuch") should include("nosuch")
      c.ok("ROLLBACK; BEGIN")
      c.ok(s"INSERT INTO $t VALUES (2)")
      c.ok("ROLLBACK")
      c.shouldBeOutside()
    } shouldBe "none"
  }

  it should "not open when there was none to roll back" in {
    onTable { (c, t) =>
      c.fails("ROLLBACK; BEGIN") should include(NoTransaction)
      c.ok(s"INSERT INTO $t VALUES (2)")
      c.shouldBeOutside()
    } shouldBe "2"
  }

  "a transaction that follows COMMIT in one send" should "be undone by the client's ROLLBACK" in {
    onTable { (c, t) =>
      c.ok("BEGIN")
      c.ok(s"INSERT INTO $t VALUES (1)")
      c.ok("COMMIT; BEGIN")
      c.ok(s"INSERT INTO $t VALUES (2)")
      c.ok("ROLLBACK")
      c.shouldBeOutside()
    } shouldBe "1"
  }

  it should "be kept by the client's COMMIT" in {
    onTable { (c, t) =>
      c.ok("BEGIN")
      c.ok(s"INSERT INTO $t VALUES (1)")
      c.ok("COMMIT; BEGIN")
      c.ok(s"INSERT INTO $t VALUES (2)")
      c.ok("COMMIT")
      c.shouldBeOutside()
    } shouldBe "1,2"
  }

  "a transaction that follows a write in one send" should "leave that write out of the client's ROLLBACK" in {
    onTable { (c, t) =>
      c.ok(s"INSERT INTO $t VALUES (1); BEGIN")
      c.ok(s"INSERT INTO $t VALUES (2)")
      c.ok("ROLLBACK")
      c.shouldBeOutside()
    } shouldBe "1"
  }

  "a transaction that follows a read in one send" should "be undone by the client's ROLLBACK" in {
    onTable { (c, t) =>
      c.ok("SELECT 1; BEGIN")
      c.ok(s"INSERT INTO $t VALUES (2)")
      c.ok("ROLLBACK")
      c.shouldBeOutside()
    } shouldBe "none"
  }

  it should "be undone by it too when the read's rows fit in one answer" in {
    onTable { (c, t) =>
      c.ok("SELECT * FROM range(100000); BEGIN")
      c.ok(s"INSERT INTO $t VALUES (2)")
      c.ok("ROLLBACK")
      c.shouldBeOutside()
    } shouldBe "none"
  }

  it should "be undone by it too when the read's rows took several fetches" in {
    onTable { (c, t) =>
      c.ok(s"$LongRead; BEGIN").fetches should be > 1
      c.ok(s"INSERT INTO $t VALUES (2)")
      c.ok("ROLLBACK")
      c.shouldBeOutside()
    } shouldBe "none"
  }

  it should "not open when the read failed" in {
    onTable { (c, t) =>
      c.fails("SELECT nosuch; BEGIN") should include("nosuch")
      c.ok(s"INSERT INTO $t VALUES (2)")
      c.fails("ROLLBACK") should include(NoTransaction)
      c.shouldBeOutside()
    } shouldBe "2"
  }

  "a whole transaction in one send" should "leave the session outside a transaction" in {
    onTable { (c, t) =>
      c.ok(s"BEGIN; INSERT INTO $t VALUES (1); COMMIT")
      c.shouldBeOutside()
      c.ok(s"INSERT INTO $t VALUES (2)")
      c.fails("ROLLBACK") should include(NoTransaction)
      c.shouldBeOutside()
    } shouldBe "1,2"
  }

  it should "leave it outside too when a statement in it failed" in {
    onTable { (c, t) =>
      c.fails("BEGIN; SELECT nosuch; COMMIT") should include("nosuch")
      c.ok(s"INSERT INTO $t VALUES (2)")
      c.shouldBeOutside()
    } shouldBe "2"
  }

  "a send that ends the client's transaction last" should "leave the session outside after a COMMIT" in {
    onTable { (c, t) =>
      c.ok("BEGIN")
      c.ok(s"INSERT INTO $t VALUES (1); COMMIT")
      c.shouldBeOutside()
      c.ok(s"INSERT INTO $t VALUES (2)")
    } shouldBe "1,2"
  }

  it should "leave the session outside after a ROLLBACK" in {
    onTable { (c, t) =>
      c.ok("BEGIN")
      c.ok(s"INSERT INTO $t VALUES (1); ROLLBACK")
      c.shouldBeOutside()
      c.ok(s"INSERT INTO $t VALUES (2)")
    } shouldBe "2"
  }

  it should "leave the session outside once rows that fit in one answer are read" in {
    onTable { (c, t) =>
      c.ok("BEGIN")
      c.ok(s"INSERT INTO $t VALUES (1)")
      c.ok("SELECT * FROM range(100000); COMMIT")
      c.shouldBeOutside()
      c.ok(s"INSERT INTO $t VALUES (2)")
    } shouldBe "1,2"
  }

  it should "leave the session outside once a long answer is read to its end" in {
    onTable { (c, t) =>
      c.ok("BEGIN")
      c.ok(s"INSERT INTO $t VALUES (1)")
      c.ok(s"$LongRead; COMMIT").fetches should be > 1
      c.shouldBeOutside()
      c.ok(s"INSERT INTO $t VALUES (2)")
    } shouldBe "1,2"
  }

  "a send that opens a transaction and fails in it" should "refuse every statement until ROLLBACK" in {
    onTable { (c, t) =>
      c.fails("BEGIN; SELECT nosuch") should include("nosuch")
      refusedUntilRollback(c.fails(s"INSERT INTO $t VALUES (2)"))
      c.ok("ROLLBACK")
      c.shouldBeOutside()
      c.ok(s"INSERT INTO $t VALUES (3)")
    } shouldBe "3"
  }

  it should "refuse them too when a read fails at one of its last rows" in {
    onTable { (c, t) =>
      c.fails(s"BEGIN; ${failsAt(90000, of = 100000)}") should include("late")
      refusedUntilRollback(c.fails(s"INSERT INTO $t VALUES (2)"))
      c.ok("ROLLBACK")
      c.shouldBeOutside()
    } shouldBe "none"
  }

  it should "refuse them too when the failure comes in a FETCH" in {
    onTable { (c, t) =>
      c.failsInFetch(s"BEGIN; ${failsAt(4900000, of = 5000000)}") shouldBe "late 4900000"
      refusedUntilRollback(c.fails(s"INSERT INTO $t VALUES (2)"))
      c.ok("ROLLBACK")
      c.shouldBeOutside()
    } shouldBe "none"
  }

  "a read that fails in a FETCH ahead of a BEGIN" should "leave the session outside a transaction" in {
    onTable { (c, t) =>
      c.failsInFetch(s"${failsAt(4900000, of = 5000000)}; BEGIN") shouldBe "late 4900000"
      c.ok(s"INSERT INTO $t VALUES (2)")
      c.shouldBeOutside()
      c.fails("ROLLBACK") should include(NoTransaction)
    } shouldBe "2"
  }
