package ai.starlake.quack.edge

import ai.starlake.quack.ondemand.runtime.testkit.TestPorts
import ai.starlake.quack.edge.adapter.*
import ai.starlake.quack.model.{NodeSpec, PoolKey, RunningNode}
import ai.starlake.quack.ondemand.PoolSupervisor
import ai.starlake.quack.ondemand.runtime.QuackBackend
import ai.starlake.quack.ondemand.state.InMemoryControlPlaneStore
import cats.effect.IO
import org.apache.arrow.flight.*
import org.apache.arrow.memory.{BufferAllocator, RootAllocator}
import org.apache.arrow.vector.BigIntVector
import org.apache.arrow.vector.ipc.ArrowReader
import org.apache.arrow.vector.types.pojo.{ArrowType, Field, Schema}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger
import scala.collection.concurrent.TrieMap

/** streamArrow holds a node's answer back while its client reads slower than the node answers: over
  * a real Flight server with the edge's executors, the stream sends a batch only when gRPC can take
  * it without queueing it, so a client that stops reading keeps the rest of the answer unread on
  * the node instead of in the manager's direct memory (gRPC queues whatever `putNext` sends, and
  * Arrow's server listener waits for nothing). While it waits, the stream ends when its client
  * cancels it and when its statement is stopped.
  */
class StreamArrowBackpressureSpec extends AnyFlatSpec with Matchers:

  private val RowsPerBatch = 1024

  /** 8000 batches of 8 KiB: 64 MiB, far more than a flow control window holds. */
  private val Batches = 8000

  private def producer(): FlightProducerImpl =
    val backend = new QuackBackend:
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
    val client  = new QuackHttpClient(TestArrow.sharedAllocator)
    val adapter =
      new QuackHttpAdapter(client, tracker, ai.starlake.quack.edge.authz.NodeKeys.ephemeral())
    val router = new FlightSqlRouter(
      sup,
      new SessionRegistry,
      tracker,
      adapter,
      metadataFilterRewriter =
        new ai.starlake.quack.edge.meta.MetadataFilterRewriter(true, _ => false),
      protectedWriteGuard = ai.starlake.quack.edge.policy.ProtectedWriteGuard.disabled
    )
    new FlightProducerImpl(
      router,
      preparedIdleTtlSec = 3600L,
      answerThreads = scala.concurrent.ExecutionContext.global
    )

  /** A node's answer of `batches` batches of [[RowsPerBatch]] BIGINT rows, counting those read. */
  private final class CountingReader(batches: Int, alloc: BufferAllocator)
      extends ArrowReader(alloc):
    val loaded                            = new AtomicInteger(0)
    override def loadNextBatch(): Boolean =
      if loaded.get >= batches then false
      else
        val root   = getVectorSchemaRoot
        val vector = root.getVector(0).asInstanceOf[BigIntVector]
        vector.allocateNew(RowsPerBatch)
        var i = 0
        while i < RowsPerBatch do
          vector.set(i, i.toLong)
          i += 1
        vector.setValueCount(RowsPerBatch)
        root.setRowCount(RowsPerBatch)
        loaded.incrementAndGet()
        true
    override def bytesRead(): Long                 = 0L
    override protected def closeReadSource(): Unit = ()
    override protected def readSchema(): Schema    =
      new Schema(java.util.List.of(Field.nullable("x", new ArrowType.Int(64, true))))

  /** A Flight server whose DoGet streams `answer` as the edge does, over the edge's executors. */
  private final class Edge(answer: ArrowReader):
    val allocator = new RootAllocator()
    val returned  = new CountDownLatch(1)

    private val impl     = producer()
    private val streamer = new NoOpFlightProducer:
      override def getStream(
          context: FlightProducer.CallContext,
          ticket: Ticket,
          listener: FlightProducer.ServerStreamListener
      ): Unit =
        try impl.streamArrow(answer, listener)
        catch
          case t: Throwable =>
            listener.error(impl.commitConflictOrInternal("streaming Arrow batches", t))
        finally returned.countDown()

    private val pool = FlightEdgeServer.boundedExecutor(16, () => "backpressure")
    private val grpc = FlightEdgeServer.grpcExecutor(() => "backpressure")
    private val tune: java.util.function.Consumer[io.grpc.netty.NettyServerBuilder] =
      nb => FlightEdgeServer.edgeExecutors(nb, pool, grpc)
    private val server = FlightServer
      .builder(allocator, Location.forGrpcInsecure("127.0.0.1", 0), streamer)
      .executor(pool)
      .transportHint("grpc.builderConsumer", tune)
      .build()
    server.start()
    val client = FlightClient
      .builder(allocator, Location.forGrpcInsecure("127.0.0.1", server.getPort))
      .build()

    private val opened = new java.util.concurrent.ConcurrentLinkedQueue[FlightStream]()

    def stream(): FlightStream =
      val s = client.getStream(new Ticket(Array[Byte](1)))
      opened.add(s)
      s

    def close(): Unit =
      opened.forEach { s =>
        try s.close()
        catch case _: Throwable => ()
      }
      try client.close()
      catch case _: Throwable => ()
      try server.shutdown()
      catch case _: Throwable => ()
      server.awaitTermination(5, TimeUnit.SECONDS)
      pool.shutdownNow()
      grpc.shutdownNow()

  /** How many batches `reader` loaded once the count held still for 300 ms (at most 10 s). */
  private def settled(reader: CountingReader): Int =
    val deadline = System.nanoTime() + 10_000_000_000L
    var last     = -1
    var seen     = reader.loaded.get
    while seen != last && System.nanoTime() < deadline do
      last = seen
      Thread.sleep(300)
      seen = reader.loaded.get
    seen

  "streamArrow" should "load no more of a node's answer than a client that stopped reading takes" in:
    val alloc  = new RootAllocator()
    val reader = new CountingReader(Batches, alloc)
    val edge   = new Edge(reader)
    try
      val stream = edge.stream()
      stream.next() shouldBe true
      // The client reads nothing more for now: the stream must stop well short of the answer.
      settled(reader) should be < Batches / 4
      edge.returned.getCount shouldBe 1L
      var rows = stream.getRoot.getRowCount.toLong
      while stream.next() do rows += stream.getRoot.getRowCount
      rows shouldBe Batches.toLong * RowsPerBatch
      edge.returned.await(10, TimeUnit.SECONDS) shouldBe true
    finally edge.close()

  it should "stop waiting for a client that cancels the stream" in:
    val alloc  = new RootAllocator()
    val reader = new CountingReader(Batches, alloc)
    val edge   = new Edge(reader)
    try
      val stream = edge.stream()
      stream.next() shouldBe true
      settled(reader) should be < Batches / 4
      edge.returned.getCount shouldBe 1L
      val cancelledAt = System.nanoTime()
      stream.cancel("the client went away", null)
      edge.returned.await(10, TimeUnit.SECONDS) shouldBe true
      ((System.nanoTime() - cancelledAt) / 1000000L) should be < 2000L
      reader.loaded.get should be < Batches
    finally edge.close()

  it should "end with the stop's status a statement stopped while it waits for its client" in:
    val alloc   = new RootAllocator()
    val counted = new CountingReader(Batches, alloc)
    val reader  = new StoppableReader(counted)
    val edge    = new Edge(reader)
    try
      val stream = edge.stream()
      stream.next() shouldBe true
      settled(counted) should be < Batches / 4
      edge.returned.getCount shouldBe 1L
      val stoppedAt = System.nanoTime()
      reader.stop(RouterFailure.TimedOut("statement timed out")) shouldBe true
      // The stream ends before its client reads on, which a stop's grace of 30 s requires: past it
      // the answer is closed under a stream still holding it.
      edge.returned.await(10, TimeUnit.SECONDS) shouldBe true
      ((System.nanoTime() - stoppedAt) / 1000000L) should be < 2000L
      val failure = intercept[FlightRuntimeException] {
        while stream.next() do ()
      }
      failure.status().code() shouldBe FlightStatusCode.TIMED_OUT
    finally edge.close()
