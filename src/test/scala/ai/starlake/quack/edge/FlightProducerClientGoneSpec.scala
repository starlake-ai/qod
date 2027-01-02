package ai.starlake.quack.edge

import ai.starlake.quack.ondemand.runtime.testkit.TestPorts
import ai.starlake.quack.edge.adapter.*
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
import ai.starlake.quack.ondemand.runtime.testkit.LogCapture
import ai.starlake.quack.ondemand.state.InMemoryControlPlaneStore
import cats.effect.IO
import cats.effect.kernel.DeferredSource
import cats.effect.unsafe.implicits.global
import com.google.protobuf.{Any => ProtoAny, ByteString}
import org.apache.arrow.flight.*
import org.apache.arrow.flight.auth2.CallHeaderAuthenticator
import org.apache.arrow.flight.sql.FlightSqlClient
import org.apache.arrow.flight.sql.impl.FlightSql
import org.apache.arrow.memory.RootAllocator
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicLong
import scala.collection.concurrent.TrieMap

/** A FlightSQL client that goes away while its statement runs on a node: over a real Flight server
  * with the edge's executor setup, the real producer and router, and a node client that blocks like
  * a node computing inside PREPARE, or like one that answers and then produces no first batch. A
  * read's node call is interrupted within a second, its node slot is released and its entry leaves
  * the active statements; a write's node call is not interrupted. The cancel action stops a read
  * the same way, for the session that runs it only.
  */
class FlightProducerClientGoneSpec extends AnyFlatSpec with Matchers:

  private val poolKey = PoolKey("acme", "acme_default", "sales")
  private val Unset   = -1L

  /** The header that names the session a test client calls as; none is the edge's own `peer`. */
  private val PeerHeader = "x-test-peer"

  private final class Edge(
      threads: Int = 16,
      cancelWait: scala.concurrent.duration.FiniteDuration = FlightProducerImpl.DefaultCancelWait
  ):
    val allocator     = new RootAllocator()
    val interruptedAt = new AtomicLong(Unset)
    val entered       = new CountDownLatch(1)
    val enteredCount  = new java.util.concurrent.atomic.AtomicInteger(0)
    val writeDone     = new CountDownLatch(1)
    val inserting     = new CountDownLatch(1)
    val connId        = s"conn-${java.util.UUID.randomUUID()}"
    val stallWake     = new java.util.concurrent.atomic.AtomicBoolean(false)
    val wakeGate      = new CountDownLatch(1)
    val stallProbe    = new java.util.concurrent.atomic.AtomicBoolean(false)
    val deafGate      = new CountDownLatch(1)
    val endlessRows   = new AtomicLong(0)
    val endlessClosed = new CountDownLatch(1)
    val historyFails  = new java.util.concurrent.atomic.AtomicBoolean(false)
    val historyFailed = new CountDownLatch(1)

    private val backend = new QuackBackend:
      def allowsLocalFiles = true

      private val n = TrieMap.empty[String, RunningNode]
      // A stalled wake holds its node start until `wakeGate` opens; a cancel of the start is
      // recorded in `interruptedAt`.
      def start(s: NodeSpec) =
        if stallWake.get then
          IO(entered.countDown()) *>
            IO.interruptible(wakeGate.await())
              .onCancel(IO(interruptedAt.set(System.nanoTime())))
              .flatMap(_ => started(s))
        else started(s)
      private def started(s: NodeSpec) = IO {
        val r = RunningNode(
          s.nodeId,
          s.poolKey,
          s.role,
          "127.0.0.1",
          TestPorts.ofSlot(24500, s.nodeId),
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
    // A held flip stops a wake right before it saves the pool as no longer suspended, so another
    // statement that comes meanwhile still finds the pool suspended and waits on the same wake.
    val holdFlip      = new java.util.concurrent.atomic.AtomicBoolean(false)
    val flipReached   = new CountDownLatch(1)
    val flipGate      = new CountDownLatch(1)
    private val store = new InMemoryControlPlaneStore():
      override def upsertPool(p: ai.starlake.quack.model.Pool): Unit =
        if holdFlip.get && !p.suspended then
          flipReached.countDown()
          flipGate.await()
        super.upsertPool(p)
    val sup = new PoolSupervisor(backend, tracker, store)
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

    /** A node's answer that has no first batch: its read blocks until the node is asked to
      * interrupt the statement, then ends with the node's error.
      */
    private final class BlockedAnswer
        extends org.apache.arrow.vector.ipc.ArrowReader(TestArrow.sharedAllocator)
        with CommitOnClose
        with InterruptsNode:
      private val interrupted              = new CountDownLatch(1)
      def disarm(): Unit                   = ()
      override def committedAtEnd: Boolean = false
      def interruptNode(): Unit = { interruptedAt.set(System.nanoTime()); interrupted.countDown() }
      override def loadNextBatch(): Boolean =
        entered.countDown()
        interrupted.await()
        throw new RuntimeException("INTERRUPT Error: Interrupted!")
      override def bytesRead(): Long                                                 = 0L
      override protected def closeReadSource(): Unit                                 = ()
      override protected def readSchema(): org.apache.arrow.vector.types.pojo.Schema =
        TestArrow.oneRowReader().getVectorSchemaRoot.getSchema

    /** A node's answer that never ends: one row per batch until the node is asked to interrupt the
      * statement.
      */
    private final class EndlessAnswer
        extends org.apache.arrow.vector.ipc.ArrowReader(TestArrow.sharedAllocator)
        with CommitOnClose
        with InterruptsNode:
      private val root = TestArrow.oneRowReader()
      root.loadNextBatch()
      @volatile private var interrupted    = false
      def disarm(): Unit                   = ()
      override def committedAtEnd: Boolean = false
      def interruptNode(): Unit = { interruptedAt.set(System.nanoTime()); interrupted = true }
      override def getVectorSchemaRoot      = root.getVectorSchemaRoot
      override def loadNextBatch(): Boolean =
        if interrupted then throw new RuntimeException("INTERRUPT Error: Interrupted!")
        entered.countDown()
        endlessRows.incrementAndGet()
        true
      override def bytesRead(): Long                                                 = 0L
      override protected def closeReadSource(): Unit                                 = root.close()
      override protected def readSchema(): org.apache.arrow.vector.types.pojo.Schema =
        root.getVectorSchemaRoot.getSchema

    /** A node's answer that fails by itself after its first row. */
    private final class BrokenAnswer
        extends org.apache.arrow.vector.ipc.ArrowReader(TestArrow.sharedAllocator):
      private val root                      = TestArrow.oneRowReader()
      private var answered                  = false
      override def getVectorSchemaRoot      = root.getVectorSchemaRoot
      override def loadNextBatch(): Boolean =
        if answered then throw new RuntimeException("Out of Memory Error")
        answered = true
        root.loadNextBatch()
      override def bytesRead(): Long                                                 = 0L
      override protected def closeReadSource(): Unit                                 = root.close()
      override protected def readSchema(): org.apache.arrow.vector.types.pojo.Schema =
        root.getVectorSchemaRoot.getSchema

    /** `blockedInPrepare`: the node call itself never answers, as a statement computing inside
      * PREPARE; it ends only when its fiber is cancelled, which is what interrupts the statement on
      * a real node.
      */
    private val nodeClient = new QuackHttpClient(TestArrow.sharedAllocator):
      override def query(
          endpoint: String,
          token: String,
          sql: String,
          session: Option[String],
          authorize: () => String,
          interrupt: Option[DeferredSource[IO, Unit]]
      ) =
        if sql.contains("INSERT") then
          IO(inserting.countDown()) *>
            IO.sleep(scala.concurrent.duration.DurationInt(1500).millis) *>
            IO { writeDone.countDown(); TestArrow.okResponse() }
        else if sql.contains("SELECT 1") then IO.pure(TestArrow.okResponse())
        else if sql.contains("_qod_probe") && stallProbe.get then
          IO(entered.countDown()) *> IO
            .never[QuackResponse]
            .onCancel(
              IO(interruptedAt.set(System.nanoTime()))
            )
        else if sql.contains("_qod_probe") then IO.pure(TestArrow.okResponse())
        else if sql.contains("deaf_node") then
          IO(entered.countDown()) *> IO.uncancelable(_ => IO.blocking(deafGate.await())) *>
            IO.pure(TestArrow.okResponse())
        else if sql.contains("endless_answer") then
          IO.pure(QuackResponse.Ok(new EndlessAnswer, 1L, () => endlessClosed.countDown()))
        else if sql.contains("broken_answer") then
          IO.pure(QuackResponse.Ok(new BrokenAnswer, 1L, () => ()))
        else if sql.contains("blocked_answer") then
          IO.pure(QuackResponse.Ok(new BlockedAnswer, 1L, () => ()))
        else
          IO { entered.countDown(); enteredCount.incrementAndGet() } *> IO
            .never[QuackResponse]
            .onCancel(
              IO(interruptedAt.set(System.nanoTime()))
            )

    val router = new FlightSqlRouter(
      sup,
      new SessionRegistry,
      tracker,
      new QuackHttpAdapter(
        nodeClient,
        tracker,
        ai.starlake.quack.edge.authz.NodeKeys.ephemeral()
      ),
      metadataFilterRewriter =
        new ai.starlake.quack.edge.meta.MetadataFilterRewriter(true, _ => false),
      protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled,
      // A woken pool's nodes answer their readiness check, which the node client above would hold.
      nodeAnswers = Some(_ => IO.pure(true)),
      history = new StatementHistoryStore(serverOf = _ =>
        if historyFails.get then
          historyFailed.countDown()
          throw new IllegalStateException("no server lookup")
        None)
    )
    // The edge's executors (FlightEdgeServer.edgeExecutors): each call's work on `pool`, gRPC's own
    // tasks, the close of a call whose client left among them, on `grpc`.
    private val pool = FlightEdgeServer.boundedExecutor(threads, () => "client-gone")
    private val grpc = FlightEdgeServer.grpcExecutor(() => "client-gone")
    val producer     = new FlightProducerImpl(
      router,
      preparedIdleTtlSec = 3600L,
      answerThreads = scala.concurrent.ExecutionContext.fromExecutor(pool),
      cancelWait = cancelWait
    )
    private val peer = s"peer-${java.util.UUID.randomUUID()}"
    val otherPeer    = s"peer-${java.util.UUID.randomUUID()}"
    private def bind(session: String, connection: String): Unit =
      ConnectionContext.bind(
        session,
        poolKey,
        connection,
        "alice",
        grants = None,
        pat = None,
        workloadMappingId = None
      )
    bind(peer, connId)
    bind(otherPeer, s"$connId-other")

    private val tune: java.util.function.Consumer[io.grpc.netty.NettyServerBuilder] =
      nb => FlightEdgeServer.edgeExecutors(nb, pool, grpc)
    private val authenticator = new CallHeaderAuthenticator:
      override def authenticate(headers: CallHeaders): CallHeaderAuthenticator.AuthResult =
        new CallHeaderAuthenticator.AuthResult:
          override def getPeerIdentity(): String = Option(headers.get(PeerHeader)).getOrElse(peer)
          override def appendToOutgoingHeaders(outgoing: CallHeaders): Unit = ()
    private val server = FlightServer
      .builder(allocator, Location.forGrpcInsecure("127.0.0.1", 0), producer)
      .headerAuthenticator(authenticator)
      .executor(pool)
      .transportHint("grpc.builderConsumer", tune)
      .build()
    server.start()
    val relay  = new FlightRelay(server.getPort)
    val client = FlightClient
      .builder(allocator, Location.forGrpcInsecure("127.0.0.1", relay.port))
      .build()

    def statementTicket(sql: String): Ticket =
      val ticket = FlightSql.TicketStatementQuery
        .newBuilder()
        .setStatementHandle(ByteString.copyFromUtf8(sql))
        .build()
      new Ticket(ProtoAny.pack(ticket).toByteArray)

    /** Sends `sql` as a literal update over DoPut and half-closes at once, as JDBC and ADBC do. */
    def startUpdate(sql: String): Unit =
      val command    = FlightSql.CommandStatementUpdate.newBuilder().setQuery(sql).build()
      val descriptor = FlightDescriptor.command(ProtoAny.pack(command).toByteArray)
      val root       = org.apache.arrow.vector.VectorSchemaRoot.create(
        new org.apache.arrow.vector.types.pojo.Schema(java.util.List.of()),
        allocator
      )
      val writer = client.startPut(descriptor, root, new AsyncPutListener())
      writer.completed()
      root.close()

    /** The FlightInfo of a statement whose ticket is `ticket`, as the edge gives it. */
    def infoOf(ticket: Ticket*): FlightInfo =
      val endpoints = ticket.map(new FlightEndpoint(_))
      new FlightInfo(
        new org.apache.arrow.vector.types.pojo.Schema(java.util.List.of()),
        FlightDescriptor.command(Array.emptyByteArray),
        java.util.List.of(endpoints*),
        -1L,
        -1L
      )

    /** Sends the cancel action for `ticket`, as the session `as` when given. */
    def cancel(ticket: Ticket, as: Option[String] = None): CancelStatus =
      val headers = new FlightCallHeaders()
      as.foreach(headers.insert(PeerHeader, _))
      client
        .cancelFlightInfo(
          new CancelFlightInfoRequest(infoOf(ticket)),
          new HeaderCallOption(headers),
          CallOptions.timeout(20, TimeUnit.SECONDS)
        )
        .getStatus

    def preparedTicket(sql: String): Ticket =
      val prepared = new FlightSqlClient(client).prepare(sql)
      prepared.execute().getEndpoints.get(0).getTicket

    def close(): Unit =
      wakeGate.countDown()
      flipGate.countDown()
      deafGate.countDown()
      try relay.drop(reset = false)
      catch case _: Throwable => ()
      try client.close()
      catch case _: Throwable => ()
      try server.shutdown()
      catch case _: Throwable => ()
      server.awaitTermination(5, TimeUnit.SECONDS)
      pool.shutdownNow()
      grpc.shutdownNow()
      allocator.close()

  private val Read          = "SELECT count(*) FROM range(1000000) a(x), range(1000000) b(y)"
  private val BlockedAnswer = "SELECT count(*) FROM range(1000000) blocked_answer(x)"

  private def startReading(edge: Edge, ticket: Ticket): FlightStream =
    val stream = edge.client.getStream(ticket)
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

  /** A statement the node answers at once, with one row. */
  private val Answered = "SELECT 1 AS answered"

  /** Whether `sql`, sent as a statement ticket, gives its client a first batch within 10 s. */
  private def answered(edge: Edge, sql: String): Boolean =
    scala.concurrent.Await.result(answering(edge, sql), scala.concurrent.duration.Duration(10, "s"))

  /** Sends `sql` as a statement ticket on a thread of its own: true once its first batch came,
    * false when its stream ended or failed first.
    */
  private def answering(edge: Edge, sql: String): scala.concurrent.Future[Boolean] =
    answering(edge.client, edge.statementTicket(sql))

  /** The same for `ticket`, on the connection of `client`. */
  private def answering(client: FlightClient, ticket: Ticket): scala.concurrent.Future[Boolean] =
    val answer = scala.concurrent.Promise[Boolean]()
    val reader = new Thread(
      new Runnable:
        def run(): Unit =
          try
            val stream = client.getStream(ticket)
            try answer.success(stream.next())
            finally stream.close()
          catch case _: Throwable => answer.trySuccess(false)
    )
    reader.setDaemon(true)
    reader.start()
    answer.future

  /** Waits until the edge sends no more rows of the [[Endless]] answers it streams: their
    * connection takes no more of them, as nobody reads them.
    */
  private def untilNoneSent(edge: Edge): Unit =
    val held = System.nanoTime() + 20000000000L
    var seen = 0L
    while (seen == 0L || edge.endlessRows.get != seen) && System.nanoTime() < held do
      seen = edge.endlessRows.get
      Thread.sleep(300)
    edge.endlessRows.get shouldBe seen

  /** How many nodes the pool holds once it holds any, waiting up to `bound` ms. */
  private def nodesWithin(edge: Edge, bound: Long): Int =
    val deadline = System.nanoTime() + bound * 1000000L
    def nodes    = edge.sup.snapshot(poolKey).map(_.nodes.size).getOrElse(0)
    while nodes == 0 && System.nanoTime() < deadline do Thread.sleep(20)
    nodes

  private def interruptedWithin(edge: Edge, abortAt: Long): Long =
    val deadline = System.nanoTime() + 5000000000L
    while edge.interruptedAt.get == Unset && System.nanoTime() < deadline do Thread.sleep(20)
    edge.interruptedAt.get should not be Unset
    (edge.interruptedAt.get - abortAt) / 1000000L

  private def releasedWithin(edge: Edge, bound: Long): Unit =
    val deadline = System.nanoTime() + bound * 1000000L
    def released =
      edge.tracker.snapshotAll.values.forall(_.inFlight == 0) && edge.router.registry.list().isEmpty
    while !released && System.nanoTime() < deadline do Thread.sleep(20)
    edge.tracker.snapshotAll.values.map(_.inFlight).sum shouldBe 0
    edge.router.registry.list() shouldBe Nil

  "the FlightSQL edge" should "interrupt a read that blocks in PREPARE when its client cancels the stream" in:
    val edge = new Edge
    try
      val stream = startReading(edge, edge.statementTicket(Read))
      edge.entered.await(10, TimeUnit.SECONDS) shouldBe true
      edge.router.registry.list().map(_.sql) shouldBe List(Read)
      val abortAt = System.nanoTime()
      stream.cancel("abort", null)
      interruptedWithin(edge, abortAt) should be < 3000L
      releasedWithin(edge, 3000L)
    finally edge.close()

  it should "interrupt a read that blocks in PREPARE when its client's connection is reset" in:
    val edge = new Edge
    try
      startReading(edge, edge.statementTicket(Read))
      edge.entered.await(10, TimeUnit.SECONDS) shouldBe true
      val abortAt = System.nanoTime()
      edge.relay.drop(reset = true)
      interruptedWithin(edge, abortAt) should be < 3000L
      releasedWithin(edge, 3000L)
    finally edge.close()

  it should "interrupt a read that blocks in PREPARE when its client's connection is closed" in:
    val edge = new Edge
    try
      startReading(edge, edge.statementTicket(Read))
      edge.entered.await(10, TimeUnit.SECONDS) shouldBe true
      val abortAt = System.nanoTime()
      edge.relay.drop(reset = false)
      interruptedWithin(edge, abortAt) should be < 3000L
      releasedWithin(edge, 3000L)
    finally edge.close()

  it should "interrupt a read whose client cancels while every Flight thread is held by another read" in:
    val threads = 4
    val edge    = new Edge(threads)
    try
      val streams = List.fill(threads)(startReading(edge, edge.statementTicket(Read)))
      val held    = System.nanoTime() + 10000000000L
      while edge.enteredCount.get < threads && System.nanoTime() < held do Thread.sleep(20)
      edge.enteredCount.get shouldBe threads
      edge.interruptedAt.get shouldBe Unset
      val abortAt = System.nanoTime()
      streams.head.cancel("abort", null)
      interruptedWithin(edge, abortAt) should be < 3000L
    finally edge.close()

  it should "interrupt an executed prepared read when its client cancels" in:
    val edge = new Edge
    try
      val stream = startReading(edge, edge.preparedTicket(Read))
      edge.entered.await(10, TimeUnit.SECONDS) shouldBe true
      val abortAt = System.nanoTime()
      stream.cancel("abort", null)
      interruptedWithin(edge, abortAt) should be < 3000L
      releasedWithin(edge, 3000L)
    finally edge.close()

  it should "interrupt a read that the node answered but gave no first batch when its client cancels" in:
    val edge = new Edge
    try
      val stream = startReading(edge, edge.statementTicket(BlockedAnswer))
      edge.entered.await(10, TimeUnit.SECONDS) shouldBe true
      val abortAt = System.nanoTime()
      stream.cancel("abort", null)
      interruptedWithin(edge, abortAt) should be < 3000L
      releasedWithin(edge, 3000L)
    finally edge.close()

  it should "interrupt a read sent over DoPut when its client's connection is closed" in:
    val edge = new Edge
    try
      edge.startUpdate(s"EXPLAIN ANALYZE $Read")
      edge.entered.await(10, TimeUnit.SECONDS) shouldBe true
      val abortAt = System.nanoTime()
      edge.relay.drop(reset = false)
      interruptedWithin(edge, abortAt) should be < 3000L
      releasedWithin(edge, 3000L)
    finally edge.close()

  it should "not interrupt a write sent over DoPut when its client's connection is closed" in:
    val edge = new Edge
    try
      edge.startUpdate("INSERT INTO t VALUES (1)")
      edge.inserting.await(10, TimeUnit.SECONDS) shouldBe true
      edge.relay.drop(reset = false)
      edge.writeDone.await(5, TimeUnit.SECONDS) shouldBe true
    finally edge.close()

  it should "not interrupt a write when its client cancels the stream" in:
    val edge = new Edge
    try
      val stream = startReading(edge, edge.statementTicket("INSERT INTO t VALUES (1)"))
      edge.inserting.await(10, TimeUnit.SECONDS) shouldBe true
      stream.cancel("abort", null)
      edge.writeDone.await(5, TimeUnit.SECONDS) shouldBe true
    finally edge.close()

  it should "let a suspended pool's wake run on when the client that started it cancels its stream" in:
    val edge = new Edge
    try
      edge.sup.suspendPool(poolKey, "rest").unsafeRunSync()
      edge.stallWake.set(true)
      val stream = startReading(edge, edge.statementTicket(Read))
      edge.entered.await(10, TimeUnit.SECONDS) shouldBe true
      stream.cancel("abort", null)
      Thread.sleep(500)
      edge.wakeGate.countDown()
      nodesWithin(edge, 5000L) shouldBe 1
      edge.interruptedAt.get shouldBe Unset
      edge.sup.get(poolKey).map(_.suspended) shouldBe Some(false)
      answered(edge, Answered) shouldBe true
    finally edge.close()

  it should "hand the woken pool to another statement waiting on the same wake when the first one's client cancels" in:
    val edge = new Edge
    try
      edge.sup.suspendPool(poolKey, "rest").unsafeRunSync()
      edge.holdFlip.set(true)
      val first = startReading(edge, edge.statementTicket(Read))
      edge.flipReached.await(10, TimeUnit.SECONDS) shouldBe true
      // The pool still reads suspended: this statement waits for the wake under way.
      val second = answering(edge, Answered)
      Thread.sleep(300)
      first.cancel("abort", null)
      Thread.sleep(500)
      edge.flipGate.countDown()
      scala.concurrent.Await
        .result(second, scala.concurrent.duration.Duration(10, "s")) shouldBe true
      edge.sup.snapshot(poolKey).map(_.nodes.size) shouldBe Some(1)
    finally edge.close()

  it should "answer a prepared read while more clients than the host has cores read nothing of theirs" in:
    // An answer nobody reads holds the thread that sends it. A pool with a thread per core, shared
    // by every executed prepared read, is all held then, and no other client gets a row.
    val unread = Runtime.getRuntime.availableProcessors() + 1
    val edge   = new Edge(threads = unread + 16)
    // On a connection of its own, as the unread answers fill theirs.
    val other = FlightClient
      .builder(edge.allocator, Location.forGrpcInsecure("127.0.0.1", edge.relay.port))
      .build()
    val streams = scala.collection.mutable.ListBuffer.empty[FlightStream]
    try
      val prompt = edge.preparedTicket(Answered)
      val slow   = List.fill(unread)(edge.preparedTicket(Endless))
      slow.foreach(ticket => streams += edge.client.getStream(ticket))
      untilNoneSent(edge)
      scala.concurrent.Await.result(
        answering(other, prompt),
        scala.concurrent.duration.Duration(10, "s")
      ) shouldBe true
    finally
      streams.foreach(_.close())
      other.close()
      edge.close()

  it should "interrupt the probe of a Prepare that blocks when its client's connection is closed" in:
    val edge = new Edge
    try
      edge.stallProbe.set(true)
      val preparing = new Thread(
        new Runnable:
          def run(): Unit =
            try new FlightSqlClient(edge.client).prepare(Read)
            catch case _: Throwable => ()
      )
      preparing.setDaemon(true)
      preparing.start()
      edge.entered.await(10, TimeUnit.SECONDS) shouldBe true
      val abortAt = System.nanoTime()
      edge.relay.drop(reset = false)
      interruptedWithin(edge, abortAt) should be < 3000L
      releasedWithin(edge, 3000L)
    finally edge.close()

  private val Endless = "SELECT * FROM endless_answer"
  private val Deaf    = "SELECT * FROM deaf_node"

  /** Reads `ticket`'s stream to its end on a thread of its own: how it ended, None when it ended as
    * complete.
    */
  private def ending(
      edge: Edge,
      ticket: Ticket
  ): scala.concurrent.Future[Option[FlightStatusCode]] =
    val end    = scala.concurrent.Promise[Option[FlightStatusCode]]()
    val reader = new Thread(
      new Runnable:
        def run(): Unit =
          try
            val stream = edge.client.getStream(ticket)
            try
              while stream.next() do ()
              end.success(None)
            finally stream.close()
          catch
            case e: FlightRuntimeException => end.trySuccess(Some(e.status().code()))
            case t: Throwable              => end.tryFailure(t)
    )
    reader.setDaemon(true)
    reader.start()
    end.future

  private def ended(end: scala.concurrent.Future[Option[FlightStatusCode]]) =
    scala.concurrent.Await.result(end, scala.concurrent.duration.Duration(5, "s"))

  private def notFound(cancel: => Any): String =
    val e = intercept[FlightRuntimeException](cancel)
    e.status().code() shouldBe FlightStatusCode.NOT_FOUND
    e.getMessage

  private def noneRunning(edge: Edge): Unit =
    val deadline = System.nanoTime() + 3000000000L
    while edge.producer.runningCount != 0 && System.nanoTime() < deadline do Thread.sleep(20)
    edge.producer.runningCount shouldBe 0

  /** Starts `ticket`, sends its cancel action once the node runs it, and checks that it stopped. */
  private def stoppedByAction(edge: Edge, ticket: Ticket)(cancel: => Any): Unit =
    val end = ending(edge, ticket)
    edge.entered.await(10, TimeUnit.SECONDS) shouldBe true
    val abortAt = System.nanoTime()
    cancel
    interruptedWithin(edge, abortAt) should be < 3000L
    ended(end) shouldBe Some(FlightStatusCode.CANCELLED)
    releasedWithin(edge, 3000L)
    noneRunning(edge)

  /** The history rows of `sql`, oldest first, once there are `count` or 3 s passed. */
  private def rowsOf(edge: Edge, sql: String, count: Int): List[StatementRecord] =
    val deadline = System.nanoTime() + 3000000000L
    def rows     = edge.router.history.snapshot(100).filter(_.sql == sql).reverse
    while rows.size < count && System.nanoTime() < deadline do Thread.sleep(20)
    // A row too many would come right after.
    Thread.sleep(200)
    rows

  "statement history" should "say cancelled after ok for a read whose client left while reading" in:
    val leaves = List[(String, (Edge, FlightStream) => Unit)](
      "cancel"            -> ((_, stream) => stream.cancel("enough", null)),
      "closed connection" -> ((edge, _) => edge.relay.drop(reset = false)),
      "reset connection"  -> ((edge, _) => edge.relay.drop(reset = true))
    )
    // Several times each: either the watch or the thread sending the rows sees it first.
    for (how, leave) <- leaves; _ <- 1 to 5 do
      withClue(how) {
        val edge = new Edge
        try
          val stream = edge.client.getStream(edge.statementTicket(Endless))
          stream.next() shouldBe true
          leave(edge, stream)
          stream.close()
          val rows = rowsOf(edge, Endless, 2)
          rows.map(_.status) shouldBe List("ok", "cancelled")
          rows.map(_.user).distinct shouldBe List("alice")
          rows.map(_.nodeId).distinct should have size 1
          rows.last.durationMs should be >= rows.head.durationMs
          releasedWithin(edge, 3000L)
        finally edge.close()
      }

  it should "say cancelled after ok for a read the cancel action stopped" in:
    val edge = new Edge
    try
      val ticket = edge.statementTicket(Endless)
      val stream = edge.client.getStream(ticket)
      stream.next() shouldBe true
      edge.cancel(ticket) shouldBe CancelStatus.CANCELLED
      stream.close()
      rowsOf(edge, Endless, 2).map(_.status) shouldBe List("ok", "cancelled")
    finally edge.close()

  it should "say only ok for a read its client took to the end" in:
    val edge = new Edge
    try
      (1 to 20).foreach(_ => answered(edge, Answered) shouldBe true)
      val stream = edge.client.getStream(edge.statementTicket(Answered))
      while stream.next() do ()
      stream.close()
      rowsOf(edge, Answered, 21).map(_.status).distinct shouldBe List("ok")
    finally edge.close()

  it should "not say cancelled for a read whose node failed part way" in:
    val edge = new Edge
    try
      val broken = "SELECT * FROM broken_answer"
      (1 to 20).foreach { _ =>
        val stream = edge.client.getStream(edge.statementTicket(broken))
        an[Exception] should be thrownBy { while stream.next() do () }
        stream.close()
      }
      // Each read's own end: the node's failure, never the client's leaving after it.
      rowsOf(edge, broken, 40).map(_.status) shouldBe List.fill(20)(List("ok", "permanent")).flatten
    finally edge.close()

  it should "say cancelled after ok for a prepared read whose client left while reading" in:
    val edge = new Edge
    try
      val stream = edge.client.getStream(edge.preparedTicket(Endless))
      stream.next() shouldBe true
      stream.cancel("enough", null)
      stream.close()
      // The probe of its Prepare is not recorded.
      rowsOf(edge, Endless, 2).map(_.status) shouldBe List("ok", "cancelled")
    finally edge.close()

  it should "say only ok for a batch whose client left while reading, as it may have committed" in:
    val edge = new Edge
    try
      val batch  = s"SELECT 2; $Endless"
      val stream = edge.client.getStream(edge.statementTicket(batch))
      stream.next() shouldBe true
      stream.cancel("enough", null)
      stream.close()
      releasedWithin(edge, 3000L)
      rowsOf(edge, batch, 2).map(_.status) shouldBe List("ok")
    finally edge.close()

  it should "say cancelled after ok for a read sent over DoPut whose client left" in:
    val edge = new Edge
    try
      val sql = s"EXPLAIN ANALYZE $Endless"
      edge.startUpdate(sql)
      edge.entered.await(10, TimeUnit.SECONDS) shouldBe true
      edge.relay.drop(reset = false)
      rowsOf(edge, sql, 2).map(_.status) shouldBe List("ok", "cancelled")
    finally edge.close()

  /** Runs `body`, which leaves a read whose row cannot be recorded, and checks that the read is
    * released and the failure logged once.
    */
  private def releasedAndLogged(edge: Edge)(body: => Unit): Unit =
    val (_, events) = LogCapture.logged(classOf[FlightProducerImpl].getName) {
      body
      edge.historyFailed.await(10, TimeUnit.SECONDS) shouldBe true
      edge.endlessClosed.await(3, TimeUnit.SECONDS) shouldBe true
      noneRunning(edge)
    }
    events
      .filter(_.getLevel == ch.qos.logback.classic.Level.WARN)
      .map(_.getFormattedMessage) shouldBe
      List("could not record in history that a client left its read")

  it should "still release a read whose row could not be recorded" in:
    val tickets = List[(String, Edge => Ticket)](
      "literal"  -> (_.statementTicket(Endless)),
      "prepared" -> (_.preparedTicket(Endless))
    )
    for (kind, ticketOf) <- tickets do
      withClue(kind) {
        val edge = new Edge
        try
          val stream = edge.client.getStream(ticketOf(edge))
          stream.next() shouldBe true
          releasedAndLogged(edge) {
            edge.historyFails.set(true)
            stream.cancel("enough", null)
            stream.close()
          }
        finally edge.close()
      }

  it should "still release a read sent over DoPut whose row could not be recorded" in:
    val edge = new Edge
    try
      edge.startUpdate(s"EXPLAIN ANALYZE $Endless")
      edge.entered.await(10, TimeUnit.SECONDS) shouldBe true
      rowsOf(edge, s"EXPLAIN ANALYZE $Endless", 1) should have size 1
      releasedAndLogged(edge) {
        edge.historyFails.set(true)
        edge.relay.drop(reset = false)
      }
    finally edge.close()

  it should "leave the row to the kill when an admin killed the read before its client left" in:
    val edge = new Edge
    try
      val stream = edge.client.getStream(edge.statementTicket(Endless))
      stream.next() shouldBe true
      val killed = edge.router.registry.list().flatMap(s => edge.router.registry.kill(s.id))
      killed should have size 1
      edge.relay.drop(reset = false)
      stream.close()
      // The kill's own row is its caller's (ActiveStatementHandlers).
      rowsOf(edge, Endless, 2).map(_.status) shouldBe List("ok")
    finally edge.close()

  "the cancel action" should "stop a read that blocks in PREPARE and end its stream as cancelled" in:
    val edge = new Edge
    try
      val ticket = edge.statementTicket(Read)
      stoppedByAction(edge, ticket)(edge.cancel(ticket) shouldBe CancelStatus.CANCELLED)
      edge.router.history.snapshot(10).map(r => (r.sql, r.status)) shouldBe List(
        (Read, "cancelled")
      )
    finally edge.close()

  /** Runs `sql` as `otherPeer` on a thread of its own: how many reads were registered when its
    * stream got its error.
    */
  private def runningAtError(edge: Edge, sql: String): scala.concurrent.Future[Int] =
    val running  = scala.concurrent.Promise[Int]()
    val listener = new FlightProducer.ServerStreamListener:
      def isCancelled(): Boolean                      = false
      def setOnCancelHandler(handler: Runnable): Unit = ()
      def isReady(): Boolean                          = true
      def start(
          root: org.apache.arrow.vector.VectorSchemaRoot,
          dictionaries: org.apache.arrow.vector.dictionary.DictionaryProvider,
          option: org.apache.arrow.vector.ipc.message.IpcOption
      ): Unit = ()
      def putNext(): Unit                                               = ()
      def putNext(metadata: org.apache.arrow.memory.ArrowBuf): Unit     = ()
      def putMetadata(metadata: org.apache.arrow.memory.ArrowBuf): Unit = ()
      def completed(): Unit                                             = ()
      def error(t: Throwable): Unit = running.success(edge.producer.runningCount)
    val context = new FlightProducer.CallContext:
      def peerIdentity(): String = edge.otherPeer
      def isCancelled(): Boolean = false
      def getMiddleware[T <: FlightServerMiddleware](key: FlightServerMiddleware.Key[T]): T =
        null.asInstanceOf[T]
      def getMiddleware(): java.util.Map[FlightServerMiddleware.Key[?], FlightServerMiddleware] =
        java.util.Map.of()
    val command = FlightSql.TicketStatementQuery
      .newBuilder()
      .setStatementHandle(ByteString.copyFromUtf8(sql))
      .build()
    val reader = new Thread(() => edge.producer.getStreamStatement(command, context, listener))
    reader.setDaemon(true)
    reader.start()
    running.future

  it should "answer only once the stopped read's stream has its error" in:
    val edge = new Edge
    try
      val running = runningAtError(edge, Read)
      edge.entered.await(10, TimeUnit.SECONDS) shouldBe true
      edge.cancel(edge.statementTicket(Read), as = Some(edge.otherPeer)) shouldBe
        CancelStatus.CANCELLED
      // Still registered when its stream got the error, so the action had not answered yet.
      scala.concurrent.Await
        .result(running, scala.concurrent.duration.Duration(5, "s")) shouldBe 1
      noneRunning(edge)
    finally edge.close()

  it should "find a read until its stream has its error, when its execution throws" in:
    val edge = new Edge
    try
      edge.historyFails.set(true)
      scala.concurrent.Await
        .result(
          runningAtError(edge, Answered),
          scala.concurrent.duration.Duration(5, "s")
        ) shouldBe 1
      edge.historyFailed.getCount shouldBe 0
      noneRunning(edge)
    finally edge.close()

  it should "stop a read through the older CancelQuery action" in:
    val edge = new Edge
    try
      val ticket = edge.statementTicket(Read)
      stoppedByAction(edge, ticket) {
        new FlightSqlClient(edge.client).cancelQuery(edge.infoOf(ticket)) shouldBe
          org.apache.arrow.flight.sql.CancelResult.CANCELLED
      }
    finally edge.close()

  it should "stop a read by the FlightInfo the edge gave for it" in:
    val edge = new Edge
    try
      val info = new FlightSqlClient(edge.client).execute(Read)
      stoppedByAction(edge, info.getEndpoints.get(0).getTicket) {
        edge.client
          .cancelFlightInfo(new CancelFlightInfoRequest(info))
          .getStatus shouldBe CancelStatus.CANCELLED
      }
    finally edge.close()

  it should "stop an executed prepared read" in:
    val edge = new Edge
    try
      val ticket = edge.preparedTicket(Read)
      stoppedByAction(edge, ticket)(edge.cancel(ticket) shouldBe CancelStatus.CANCELLED)
    finally edge.close()

  it should "stop a read that the node answered but gave no first batch" in:
    val edge = new Edge
    try
      val ticket = edge.statementTicket(BlockedAnswer)
      stoppedByAction(edge, ticket)(edge.cancel(ticket) shouldBe CancelStatus.CANCELLED)
    finally edge.close()

  it should "stop a read whose client is reading its rows" in:
    val edge = new Edge
    try
      val ticket = edge.statementTicket(Endless)
      stoppedByAction(edge, ticket)(edge.cancel(ticket) shouldBe CancelStatus.CANCELLED)
    finally edge.close()

  it should "stop a read whose client stopped reading its rows" in:
    val edge = new Edge
    try
      val ticket = edge.statementTicket(Endless)
      val stream = edge.client.getStream(ticket)
      stream.next() shouldBe true
      untilNoneSent(edge)
      edge.cancel(ticket) shouldBe CancelStatus.CANCELLED
      edge.interruptedAt.get should not be Unset
      releasedWithin(edge, 3000L)
      noneRunning(edge)
      val end = intercept[FlightRuntimeException](while stream.next() do ())
      end.status().code() shouldBe FlightStatusCode.CANCELLED
      stream.close()
    finally edge.close()

  it should "stop a read that waits for its suspended pool, and let the wake run on" in:
    val edge = new Edge
    try
      edge.sup.suspendPool(poolKey, "rest").unsafeRunSync()
      edge.stallWake.set(true)
      val ticket = edge.statementTicket(Read)
      val end    = ending(edge, ticket)
      edge.entered.await(10, TimeUnit.SECONDS) shouldBe true
      edge.cancel(ticket) shouldBe CancelStatus.CANCELLED
      ended(end) shouldBe Some(FlightStatusCode.CANCELLED)
      edge.wakeGate.countDown()
      nodesWithin(edge, 5000L) shouldBe 1
      edge.interruptedAt.get shouldBe Unset
      noneRunning(edge)
    finally edge.close()

  it should "stop every run of a statement that one session runs twice at once" in:
    val edge = new Edge
    try
      val ticket = edge.statementTicket(Read)
      val ends   = List.fill(2)(ending(edge, ticket))
      val held   = System.nanoTime() + 10000000000L
      while edge.enteredCount.get < 2 && System.nanoTime() < held do Thread.sleep(20)
      edge.producer.runningCount shouldBe 2
      edge.cancel(ticket) shouldBe CancelStatus.CANCELLED
      ends.map(ended) shouldBe List.fill(2)(Some(FlightStatusCode.CANCELLED))
      releasedWithin(edge, 3000L)
      noneRunning(edge)
    finally edge.close()

  it should "leave another session's statement running and answer as for one that never ran" in:
    val edge = new Edge
    try
      val ticket = edge.statementTicket(Read)
      val end    = ending(edge, ticket)
      edge.entered.await(10, TimeUnit.SECONDS) shouldBe true
      val others = notFound(edge.cancel(ticket, as = Some(edge.otherPeer)))
      val none   = notFound(edge.cancel(edge.statementTicket("SELECT 2"), Some(edge.otherPeer)))
      others shouldBe none
      Thread.sleep(300)
      edge.interruptedAt.get shouldBe Unset
      end.isCompleted shouldBe false
      edge.cancel(ticket) shouldBe CancelStatus.CANCELLED
      ended(end) shouldBe Some(FlightStatusCode.CANCELLED)
    finally edge.close()

  it should "not stop another session's prepared statement" in:
    val edge = new Edge
    try
      val ticket = edge.preparedTicket(Read)
      startReading(edge, ticket)
      edge.entered.await(10, TimeUnit.SECONDS) shouldBe true
      notFound(edge.cancel(ticket, as = Some(edge.otherPeer)))
      Thread.sleep(300)
      edge.interruptedAt.get shouldBe Unset
    finally edge.close()

  it should "answer that a write or a batch cannot be cancelled and let it run" in:
    List("INSERT INTO t VALUES (1)", "SELECT 2; INSERT INTO t VALUES (1)").foreach { sql =>
      withClue(s"$sql: ") {
        val edge = new Edge
        try
          val ticket = edge.statementTicket(sql)
          val end    = ending(edge, ticket)
          edge.inserting.await(10, TimeUnit.SECONDS) shouldBe true
          edge.cancel(ticket) shouldBe CancelStatus.NOT_CANCELLABLE
          edge.writeDone.await(5, TimeUnit.SECONDS) shouldBe true
          ended(end) shouldBe None
          noneRunning(edge)
        finally edge.close()
      }
    }

  it should "find nothing before a statement starts, after it ended and once it was cancelled" in:
    val edge = new Edge
    try
      val quick = edge.statementTicket(Answered)
      notFound(edge.cancel(quick))
      // A cancel that came first is not kept: the statement runs.
      ended(ending(edge, quick)) shouldBe None
      noneRunning(edge)
      notFound(edge.cancel(quick))
      val ticket = edge.statementTicket(Read)
      stoppedByAction(edge, ticket)(edge.cancel(ticket) shouldBe CancelStatus.CANCELLED)
      notFound(edge.cancel(ticket))
    finally edge.close()

  it should "answer that it is cancelling while the node has not stopped yet, and again when asked twice" in:
    val edge = new Edge(cancelWait = scala.concurrent.duration.DurationInt(300).millis)
    try
      val ticket = edge.statementTicket(Deaf)
      val end    = ending(edge, ticket)
      edge.entered.await(10, TimeUnit.SECONDS) shouldBe true
      edge.cancel(ticket) shouldBe CancelStatus.CANCELLING
      edge.cancel(ticket) shouldBe CancelStatus.CANCELLING
      edge.deafGate.countDown()
      ended(end) shouldBe Some(FlightStatusCode.CANCELLED)
      noneRunning(edge)
      notFound(edge.cancel(ticket))
    finally edge.close()

  it should "refuse a metadata call's ticket as not cancellable and an unknown one as invalid" in:
    val edge = new Edge
    try
      val catalogs = FlightSql.CommandGetCatalogs.newBuilder().build()
      edge.cancel(new Ticket(ProtoAny.pack(catalogs).toByteArray)) shouldBe
        CancelStatus.NOT_CANCELLABLE
      List("nonsense".getBytes, Array.emptyByteArray).foreach { bytes =>
        intercept[FlightRuntimeException](edge.cancel(new Ticket(bytes)))
          .status()
          .code() shouldBe FlightStatusCode.INVALID_ARGUMENT
      }
      intercept[FlightRuntimeException](
        edge.client.cancelFlightInfo(new CancelFlightInfoRequest(edge.infoOf()))
      ).status().code() shouldBe FlightStatusCode.INVALID_ARGUMENT
    finally edge.close()

  it should "refuse an anonymous peer" in:
    val edge = new Edge
    try
      intercept[FlightRuntimeException](
        edge.cancel(
          edge.statementTicket(Read),
          as = Some(s"${FlightEdgeServer.AnonymousPeerPrefix}1")
        )
      ).status().code() shouldBe FlightStatusCode.UNAUTHENTICATED
    finally edge.close()

  it should "be among the actions and the server's capabilities" in:
    val edge = new Edge
    try
      val actions = scala.jdk.CollectionConverters
        .IterableHasAsScala(edge.client.listActions())
        .asScala
        .map(_.getType)
        .toList
      actions should contain allOf ("CancelFlightInfo", "CancelQuery", "CreatePreparedStatement")
      val sqlClient = new FlightSqlClient(edge.client)
      val cancels   = FlightSql.SqlInfo.FLIGHT_SQL_SERVER_CANCEL
      val stream    =
        sqlClient.getStream(sqlClient.getSqlInfo(cancels).getEndpoints.get(0).getTicket)
      try
        stream.next() shouldBe true
        stream.getRoot.getVector("value").getObject(0).toString shouldBe "true"
      finally stream.close()
    finally edge.close()
