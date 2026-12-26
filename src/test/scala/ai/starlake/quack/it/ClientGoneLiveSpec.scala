package ai.starlake.quack.it

import ai.starlake.quack.edge.*
import ai.starlake.quack.edge.adapter.*
import ai.starlake.quack.edge.authz.{MintedHandles, NodeKeys, PolicyVersions, ReadOnlyCatalogs}
import ai.starlake.quack.edge.meta.MetadataFilterRewriter
import ai.starlake.quack.model.*
import ai.starlake.quack.ondemand.PoolSupervisor
import ai.starlake.quack.ondemand.rbac.EffectiveSet
import ai.starlake.quack.ondemand.runtime.{LiveQodNode, QodNodeTestBinary, QuackBackend}
import ai.starlake.quack.ondemand.state.{InMemoryControlPlaneStore, RbacUser}
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import com.google.protobuf.{Any => ProtoAny, ByteString}
import org.apache.arrow.flight.*
import org.apache.arrow.flight.auth2.CallHeaderAuthenticator
import org.apache.arrow.flight.sql.impl.FlightSql
import org.apache.arrow.memory.RootAllocator
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Path}
import java.time.Instant
import scala.collection.concurrent.TrieMap
import scala.concurrent.duration.*

/** A FlightSQL client that goes away while a cross join runs on a real qod-node, through a real
  * Flight server and router: the node's own CPU time shows it busy before and idle after, and the
  * statement leaves the active statements. Cancelled without a qod-node build.
  */
class ClientGoneLiveSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll:

  private val nodeReady = QodNodeTestBinary.path.nonEmpty
  private val poolKey   = PoolKey("acme", "acme_mem", "bi")
  private val root      =
    EffectiveSet(RbacUser("u-root", None, "root", "admin"), Nil, Nil, Nil, Nil)
  private val peer = s"peer-${java.util.UUID.randomUUID()}"

  /** About 1e14 rows: hours on one core, so only an interrupt ends it in this spec. */
  private val CountSql =
    "SELECT count(*) FROM range(10000000) a CROSS JOIN range(10000000) b"

  /** The same join answering every row, each costly enough that the node, not the client's reading,
    * sets the pace: a node waiting for its client to read is idle, however well the stream runs.
    */
  private val RowsSql =
    "SELECT length(sha256(sha256((a.range + b.range)::VARCHAR))) AS s " +
      "FROM range(10000000) a CROSS JOIN range(10000000) b"

  private var dir: Path                                  = null
  private var live: LiveQodNode                          = null
  private var sup: PoolSupervisor                        = null
  private var router: FlightSqlRouter                    = null
  private var allocator: RootAllocator                   = null
  private var server: FlightServer                       = null
  private var pool: java.util.concurrent.ExecutorService = null
  private var grpc: java.util.concurrent.ExecutorService = null

  override def beforeAll(): Unit =
    if nodeReady then
      dir = Files.createTempDirectory("qod-client-gone-live")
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
      val adapter =
        new QuackHttpAdapter(new QuackHttpClient(new RootAllocator()), tracker, keys)
      router = new FlightSqlRouter(
        sup,
        new SessionRegistry,
        tracker,
        adapter,
        metadataFilterRewriter =
          new MetadataFilterRewriter(enabled = false, opaTenant = _ => false),
        protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled
      )
      ConnectionContext.bind(
        peer,
        poolKey,
        s"conn-${java.util.UUID.randomUUID()}",
        "root",
        grants = Some(SessionGrants.fixed(root)),
        pat = None,
        workloadMappingId = None
      )
      allocator = new RootAllocator()
      pool = FlightEdgeServer.boundedExecutor(16, () => "client-gone-live")
      grpc = FlightEdgeServer.grpcExecutor(() => "client-gone-live")
      val tune          = FlightRelay.edgeExecutors(pool, grpc)
      val authenticator = new CallHeaderAuthenticator:
        override def authenticate(headers: CallHeaders): CallHeaderAuthenticator.AuthResult =
          new CallHeaderAuthenticator.AuthResult:
            override def getPeerIdentity(): String                            = peer
            override def appendToOutgoingHeaders(outgoing: CallHeaders): Unit = ()
      server = FlightServer
        .builder(
          allocator,
          Location.forGrpcInsecure("127.0.0.1", 0),
          new FlightProducerImpl(
            router,
            preparedIdleTtlSec = 3600L,
            answerThreads = scala.concurrent.ExecutionContext.fromExecutor(pool)
          )
        )
        .headerAuthenticator(authenticator)
        .executor(pool)
        .transportHint("grpc.builderConsumer", tune)
        .build()
      server.start()

  override def afterAll(): Unit =
    try if server != null then server.shutdown()
    finally
      try if grpc != null then grpc.shutdownNow()
      catch case _: Throwable => ()
      try if pool != null then pool.shutdownNow()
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

  private def ticket(sql: String): Ticket =
    val statement = FlightSql.TicketStatementQuery
      .newBuilder()
      .setStatementHandle(ByteString.copyFromUtf8(sql))
      .build()
    new Ticket(ProtoAny.pack(statement).toByteArray)

  private def connect(): (FlightRelay, FlightClient) =
    val through = new FlightRelay(server.getPort)
    (
      through,
      FlightClient.builder(allocator, Location.forGrpcInsecure("127.0.0.1", through.port)).build()
    )

  private def cpuNanos(): Long =
    ProcessHandle
      .of(live.pid)
      .flatMap(_.info().totalCpuDuration())
      .map(_.toNanos)
      .orElse(psCpuNanos(live.pid))

  /** The CPU time `ps` reports for `pid`, `[[dd-]hh:]mm:ss.cc`, or -1: macOS gives `ProcessHandle`
    * no CPU time for another process.
    */
  private def psCpuNanos(pid: Long): Long =
    scala.util
      .Try {
        val out = scala.sys.process.Process(Seq("ps", "-o", "time=", "-p", pid.toString)).!!.trim
        val (days, clock) = out.split("-", 2) match
          case Array(d, c) => (d.toLong, c)
          case _           => (0L, out)
        val fields  = clock.split(":").toList.reverse
        val seconds = fields.head.toDouble
        val minutes = fields.lift(1).fold(0L)(_.toLong)
        val hours   = fields.lift(2).fold(0L)(_.toLong)
        ((((days * 24 + hours) * 60 + minutes) * 60).toDouble + seconds) * 1e9
      }
      .map(_.toLong)
      .getOrElse(-1L)

  /** The cores the node kept busy over `window`. */
  private def cores(window: FiniteDuration = 1.second): Double =
    val c0 = cpuNanos()
    val t0 = System.nanoTime()
    Thread.sleep(window.toMillis)
    val c1 = cpuNanos()
    assume(c0 >= 0 && c1 >= 0, "this system does not report a process's CPU time")
    (c1 - c0).toDouble / (System.nanoTime() - t0)

  private def eventually(within: FiniteDuration)(cond: => Boolean): Boolean =
    val deadline = System.nanoTime() + within.toNanos
    var ok       = cond
    while !ok && System.nanoTime() < deadline do
      Thread.sleep(200)
      ok = cond
    ok

  private def busyThenIdle(label: String)(goAway: => Unit): Unit =
    var before = 0.0
    eventually(20.seconds) { before = cores(); before > 0.5 }
    withClue(s"$label: the cores the node kept busy before: ")(before should be > 0.5)
    router.registry.list().map(_.sql).size shouldBe 1
    goAway
    var after = before
    // The node answers the interrupt within a vector or two; idle is under a tenth of a core.
    eventually(15.seconds) { after = cores(); after < 0.1 }
    eventually(5.seconds)(router.registry.list().isEmpty)
    val remaining = router.registry.list().size
    info(
      f"$label: node busy at $before%.2f cores before, $after%.2f after; " +
        s"$remaining active statements after"
    )
    after should be < 0.1
    remaining shouldBe 0

  private def stillServes(): Unit =
    val out = router
      .execute("c-after", "root", poolKey, "SELECT 42", Some(root), recordAs = None)
      .unsafeRunSync()
    out.isRight shouldBe true
    out.foreach(_.close())

  private def startReading(client: FlightClient, sql: String): FlightStream =
    val stream = client.getStream(ticket(sql))
    val reader = new Thread(
      new Runnable:
        def run(): Unit =
          try
            stream.next()
            ()
          catch case _: Throwable => ()
    )
    reader.setDaemon(true)
    reader.start()
    stream

  "a FlightSQL client that cancels a cross join" should "stop it on the node" in {
    assume(nodeReady, "no qod-node binary (QOD_NODE_BIN or a local build)")
    val (through, client) = connect()
    try
      val stream = startReading(client, CountSql)
      busyThenIdle("client cancels")(stream.cancel("abort", null))
      stillServes()
    finally
      through.drop(reset = false)
      client.close()
  }

  "a FlightSQL client that sends the cancel action" should "stop its cross join on the node" in {
    assume(nodeReady, "no qod-node binary (QOD_NODE_BIN or a local build)")
    List(CountSql, RowsSql).foreach { sql =>
      val (through, client) = connect()
      val ended             = scala.concurrent.Promise[FlightStatusCode]()
      val rowsRead          = new java.util.concurrent.atomic.AtomicLong(0)
      val reader            = new Thread(
        new Runnable:
          def run(): Unit =
            try
              val stream = client.getStream(ticket(sql))
              try while stream.next() do rowsRead.addAndGet(stream.getRoot.getRowCount)
              finally stream.close()
              ended.success(FlightStatusCode.OK)
            catch
              case e: FlightRuntimeException => ended.success(e.status().code())
              case t: Throwable              => ended.failure(t)
      )
      reader.setDaemon(true)
      reader.start()
      try
        val statement = new FlightInfo(
          new org.apache.arrow.vector.types.pojo.Schema(java.util.List.of()),
          FlightDescriptor.command(Array.emptyByteArray),
          java.util.List.of(new FlightEndpoint(ticket(sql))),
          -1L,
          -1L
        )
        // The second one is cancelled while its rows are read, however long the node takes to them.
        if sql == RowsSql then eventually(60.seconds)(rowsRead.get > 0) shouldBe true
        busyThenIdle("cancel action") {
          val asked  = System.nanoTime()
          val status = client.cancelFlightInfo(new CancelFlightInfoRequest(statement)).getStatus
          val took   = (System.nanoTime() - asked) / 1000000L
          info(s"$status after $took ms")
          status shouldBe CancelStatus.CANCELLED
          took should be < 5000L
          scala.concurrent.Await.result(ended.future, 5.seconds) shouldBe FlightStatusCode.CANCELLED
          // The node had answered the second one, whose rows were being read.
          val rows = router.history.snapshot(100).filter(_.sql == sql).map(_.status)
          rows.head shouldBe "cancelled"
          if sql == RowsSql then rows.take(2) shouldBe List("cancelled", "ok")
        }
        stillServes()
      finally
        through.drop(reset = false)
        client.close()
    }
  }

  "a FlightSQL client whose connection is cut" should "stop a cross join on the node" in {
    assume(nodeReady, "no qod-node binary (QOD_NODE_BIN or a local build)")
    val (through, client) = connect()
    try
      startReading(client, CountSql)
      busyThenIdle("connection reset")(through.drop(reset = true))
      stillServes()
    finally client.close()
  }

  "a FlightSQL client that cancels while it reads rows" should "stop the cross join on the node" in {
    assume(nodeReady, "no qod-node binary (QOD_NODE_BIN or a local build)")
    val (through, client) = connect()
    val rows              = new java.util.concurrent.atomic.AtomicLong(0)
    val stream            = client.getStream(ticket(RowsSql))
    val reader            = new Thread(
      new Runnable:
        def run(): Unit =
          try while stream.next() do rows.addAndGet(stream.getRoot.getRowCount)
          catch case _: Throwable => ()
    )
    reader.setDaemon(true)
    reader.start()
    try
      eventually(10.seconds)(rows.get > 0) shouldBe true
      busyThenIdle("client cancels while reading")(stream.cancel("abort", null))
      info(s"the client had read ${rows.get} rows")
      stillServes()
    finally
      reader.join(5000)
      try stream.close()
      catch case _: Throwable => ()
      through.drop(reset = false)
      client.close()
  }
