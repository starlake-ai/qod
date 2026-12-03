package ai.starlake.quack.edge.quack

import ai.starlake.quack.edge.adapter.{
  NodeLoadTracker,
  QuackTestFixtures,
  QuackTransport,
  SystemAnswer
}
import ai.starlake.quack.edge.authz.NodePrincipal
import ai.starlake.quack.model.{PoolKey, Role, RunningNode}
import ai.starlake.quack.split.{SplitDecider, Transfer, TransferResult}
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.net.URI
import java.time.Instant
import java.util.concurrent.{ConcurrentHashMap, ConcurrentLinkedQueue}
import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

class QuackSplitNodesSpec extends AnyFlatSpec with Matchers:

  import QuackWire.Type

  private val Key                          = PoolKey("acme", "acme_lake", "bi")
  private def node(port: Int): RunningNode =
    RunningNode(s"n$port", Key, Role.Dual, "127.0.0.1", port, "tok", None, None, Instant.EPOCH)
  // The fixture types every error `Invalid Input`, which is how a node's authorization callback
  // words its refusal.
  private val Refusal = "Authorization callback failed: Permission Error: QoD: no grant on t"
  private val Worker  = node(21901)
  private val Loader  = node(21902)

  /** Two nodes that hold each connection to its lease as a node does: a message arriving more than
    * `lease` after the connection's previous one is answered as an expired connection. The
    * fragment's PREPARE answers a QoD refusal after `fragmentFor`; the loader's heartbeats answer
    * after `loaderBeat`. Records each message's type and the heartbeats' arrival, per node.
    */
  private final class LeasedNodes(
      lease: FiniteDuration,
      fragmentFor: FiniteDuration,
      loaderBeat: IO[Unit]
  ) extends QuackTransport:
    val types        = new ConcurrentHashMap[Int, ConcurrentLinkedQueue[Int]]()
    val beats        = new ConcurrentHashMap[Int, ConcurrentLinkedQueue[Long]]()
    val expired      = new AtomicBoolean(false)
    private val last = new ConcurrentHashMap[String, java.lang.Long]()
    private def in[A](m: ConcurrentHashMap[Int, ConcurrentLinkedQueue[A]], port: Int) =
      m.computeIfAbsent(port, _ => new ConcurrentLinkedQueue[A]())
    def post(uri: URI, body: Array[Byte]): IO[Array[Byte]] = IO.defer {
      val f    = QuackWire.frame(body).toOption.get
      val port = uri.getPort
      val now  = System.nanoTime()
      in(types, port).add(f.header.msgType)
      val conn =
        if f.header.msgType == Type.ConnectionRequest then s"c$port" else f.header.connectionId
      val prev   = Option(last.put(conn, now)).map(_.longValue)
      val ending = f.header.msgType == Type.CancelRequest || f.header.msgType == Type.Disconnect
      if prev.exists(now - _ > lease.toNanos) && !ending then
        expired.set(true)
        IO.pure(QuackTestFixtures.serializeSampleErrorResponse("connection expired"))
      else
        f.header.msgType match
          case Type.ConnectionRequest =>
            IO.pure(QuackTestFixtures.serializeSampleConnectionResponse(s"c$port"))
          case Type.HeartbeatRequest =>
            in(beats, port).add(now)
            (if port == Loader.port then loaderBeat else IO.unit).as(QuackWire.encodeSuccess())
          case Type.PrepareRequest =>
            val sql = QuackWire.decodePrepareRequest(f).toOption.get.sql
            if sql.startsWith("CALL ") then
              IO.pure(
                QuackTestFixtures.serializeSamplePrepareResponse(
                  java.math.BigInteger.ONE,
                  false,
                  false
                )
              )
            else
              IO.sleep(fragmentFor)
                .as(QuackTestFixtures.serializeSampleErrorResponse(Refusal))
          case _ => IO.pure(QuackWire.encodeSuccess())
    }
    def gaps(port: Int): List[Long] =
      val at = in(beats, port).asScala.toList
      at.zip(at.drop(1)).map((a, b) => (b - a) / 1000000L)

  private def nodesOver(t: QuackTransport, leaseSec: Int): QuackSplitNodes =
    new QuackSplitNodes(
      new NodeLoadTracker,
      (_, _) => () => "CALL system.main.qod_session('h')",
      (_, _, _, _, _) => IO.pure(SystemAnswer.Answered(None)),
      t,
      _ => true,
      leaseSec,
      RelayBudget(RelayBudget.StepBytes),
      SplitDecider.FailureLog.run
    )

  private val Move = Transfer(
    Worker,
    Loader,
    NodePrincipal("u-1", "alice", Some("acme"), superuser = false, system = false),
    None,
    "SELECT 1",
    "CREATE",
    "LOAD",
    "p_run_0"
  )

  "QuackSplitNodes.transfer" should "keep each link inside a 1 s lease while a statement waits, a slow beat on one holding back no other" in {
    // The loader answers its heartbeats in 400 ms: one round of both beats then a full lease's
    // sleep would leave the worker's connection silent past its lease.
    val nodes = new LeasedNodes(1.second, 3500.millis, IO.sleep(400.millis))
    val moved = nodesOver(nodes, 1).transfer(Move).unsafeRunSync()
    // No connection went silent past its lease less the slack, the worker's beats not waiting on
    // the loader's.
    nodes.expired.get shouldBe false
    nodes.beats.get(Worker.port).size should be >= 6
    nodes.gaps(Worker.port).max should be < 950L
    nodes.gaps(Loader.port).max should be < 950L
    // The move ended on the fragment's own answer, not on a lapsed lease.
    moved shouldBe TransferResult.Refused
    // A move that did not load ends each link with a CANCEL, then the DISCONNECT.
    for port <- List(Worker.port, Loader.port) do
      nodes.types.get(port).asScala.toList.takeRight(2) shouldBe List(
        Type.CancelRequest,
        Type.Disconnect
      )
  }

  "QuackSplitNodes.beatBound" should "leave the next beat a slack inside the lease, with the interval strictly below it" in {
    QuackSplitNodes.beatEvery(1.second).toMillis shouldBe 333L
    QuackSplitNodes.beatBound(1.second).toMillis shouldBe 616L
    QuackSplitNodes.beatEvery(30.seconds) shouldBe 10.seconds
    QuackSplitNodes.beatBound(30.seconds) shouldBe 19950.millis
    for sec <- 1 to 600 do
      val lease = sec.seconds
      val every = QuackSplitNodes.beatEvery(lease)
      val bound = QuackSplitNodes.beatBound(lease)
      withClue(lease) {
        every should be < lease
        bound should be >= QuackSplitNodes.MinBeatBound
        (every + bound) shouldBe (lease - QuackSplitNodes.BeatSlack)
      }
  }

  "QuackSplitNodes.transfer" should "end the move as failed at the first heartbeat a node does not answer in time" in {
    val nodes   = new LeasedNodes(1.second, 10.seconds, IO.never)
    val started = System.nanoTime()
    nodesOver(nodes, 1).transfer(Move).unsafeRunSync() shouldBe TransferResult.Failed
    (System.nanoTime() - started).nanos should be < 5.seconds
  }

  "QuackSplitNodes.classify" should "read a node's QoD refusal of the caller's fragment as refused" in {
    QuackSplitNodes.classify("Permission Error: QoD: no grant on t") shouldBe TransferResult.Refused
    QuackSplitNodes.classify(
      "Invalid Input Error: Authorization callback failed: Permission Error: QoD: no grant on t"
    ) shouldBe TransferResult.Refused
  }

  it should "read anything else as failed, a user's text quoting the words included" in {
    QuackSplitNodes.classify(
      "Out of Memory Error: could not allocate"
    ) shouldBe TransferResult.Failed
    QuackSplitNodes.classify(
      "Invalid Input Error: QoD: Permission Error"
    ) shouldBe TransferResult.Failed
    QuackSplitNodes.classify("node error") shouldBe TransferResult.Failed
  }

  "QuackSplitNodes.hello" should "ask the node for the manager's lease on protocol 3" in {
    val h = QuackSplitNodes.hello(30)
    h.minVersion shouldBe QuackFrontDoor.ProtocolVersion
    h.maxVersion shouldBe QuackFrontDoor.ProtocolVersion
    h.heartbeatTimeoutSec shouldBe 30L
    h.clientId shouldBe "qod-split"
    h.authString shouldBe ""
  }
