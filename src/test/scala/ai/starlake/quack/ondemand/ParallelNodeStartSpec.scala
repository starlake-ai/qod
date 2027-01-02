package ai.starlake.quack.ondemand

import ai.starlake.quack.edge.adapter.NodeLoadTracker
import ai.starlake.quack.model.{
  NodeSpec,
  PoolKey,
  Role,
  RoleDistribution,
  RunningNode,
  Tenant,
  TenantDbKind
}
import ai.starlake.quack.ondemand.runtime.QuackBackend
import ai.starlake.quack.ondemand.state.InMemoryControlPlaneStore
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import scala.collection.concurrent.TrieMap
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** A pool's nodes start side by side, at most [[PoolSupervisor.MaxInParallel]] at a time, and a
  * node that started is still recorded or stopped (#409) when another start fails or the caller is
  * cancelled.
  */
class ParallelNodeStartSpec extends AnyFlatSpec with Matchers:

  /** Each start waits `delayOf(id)` (cancelable, as a fleet wait for running is), then fails for an
    * id in `failIds` or runs the node. `slowFailIds` fail after `slowFailAfter`, and that wait
    * cannot be cancelled. Counts the starts in flight.
    */
  private final class SlowBackend extends QuackBackend:
    val running                                     = TrieMap.empty[String, RunningNode]
    val stopped                                     = new ConcurrentLinkedQueue[String]()
    val inFlight                                    = new AtomicInteger(0)
    val mostInFlight                                = new AtomicInteger(0)
    private val starts                              = new AtomicInteger(0)
    @volatile var delayOf: String => FiniteDuration = _ => Duration.Zero
    @volatile var failIds: Set[String]              = Set.empty
    @volatile var slowFailIds: Set[String]          = Set.empty
    @volatile var slowFailAfter: FiniteDuration     = 300.millis
    // A start whose id has a gate waits for it to open first (that wait cannot be cancelled).
    @volatile var gateOf: String => Option[java.util.concurrent.CountDownLatch] = _ => None
    def allowsLocalFiles                                                        = true
    def start(spec: NodeSpec): IO[RunningNode]                                  =
      val begin = IO.delay {
        val now = inFlight.incrementAndGet()
        mostInFlight.accumulateAndGet(now, math.max)
        ()
      }
      val body: IO[RunningNode] =
        if slowFailIds(spec.nodeId) then
          IO.uncancelable(_ =>
            IO.sleep(slowFailAfter) *> IO.raiseError(new RuntimeException(s"boom ${spec.nodeId}"))
          )
        else
          gateOf(spec.nodeId).fold(IO.unit)(gate => IO.blocking(gate.await())) *>
            IO.sleep(delayOf(spec.nodeId)) *> IO.defer {
              if failIds(spec.nodeId) then
                IO.raiseError(new RuntimeException(s"boom ${spec.nodeId}"))
              else
                IO {
                  val n = RunningNode(
                    spec.nodeId,
                    spec.poolKey,
                    spec.role,
                    s"${spec.nodeId}.svc",
                    8080,
                    s"tok-${spec.nodeId}-${starts.incrementAndGet()}",
                    None,
                    Some(spec.nodeId),
                    Instant.EPOCH,
                    maxConcurrent = spec.maxConcurrent
                  )
                  running.put(spec.nodeId, n)
                  n
                }
            }
      begin *> body.guarantee(IO.delay { inFlight.decrementAndGet(); () })
    // Each stop waits `stopDelay`, which cannot be cancelled, as a pod delete waits for its pod.
    @volatile var stopDelay: FiniteDuration      = Duration.Zero
    val stopsInFlight                            = new AtomicInteger(0)
    val mostStopsInFlight                        = new AtomicInteger(0)
    def stop(key: PoolKey, id: String): IO[Unit] =
      IO.uncancelable { _ =>
        IO.delay {
          val now = stopsInFlight.incrementAndGet()
          mostStopsInFlight.accumulateAndGet(now, math.max)
          ()
        } *> IO.sleep(stopDelay) *>
          IO { stopped.add(id); running.remove(id); stopsInFlight.decrementAndGet(); () }
      }
    def isAlive(id: String): Boolean              = running.contains(id)
    def discoverExisting(): IO[List[RunningNode]] = IO.pure(Nil)
    def cleanup(): IO[Unit]                       = IO.unit
    // A failed listing: the one listing of every pool raises, and each pool's answers None.
    @volatile var listingFails = false
    // A backend with no listing of every pool at once, as the local one.
    @volatile var noListing                                         = false
    override def liveNodeIds(key: PoolKey): IO[Option[Set[String]]] =
      IO(Option.when(!listingFails)(running.values.filter(_.poolKey == key).map(_.nodeId).toSet))
    override def liveListing(): IO[Option[QuackBackend.LiveListing]] =
      IO.defer {
        if listingFails then IO.raiseError(new RuntimeException("listing failed"))
        else if noListing then IO.pure(None)
        else
          val seen = running.values.toList
          IO.pure(Some(new QuackBackend.LiveListing:
            def live(key: PoolKey): Set[String] =
              seen.filter(_.poolKey == key).map(_.nodeId).toSet
            def atRecorded(node: RunningNode): Boolean = true))
      }

  private final class Fx:
    val backend = new SlowBackend
    val store   = new InMemoryControlPlaneStore()
    val locks   = new TallyPoolLocker
    val sup     = new PoolSupervisor(backend, new NodeLoadTracker, store, locks = locks)
    val key     = PoolKey("acme", "acme_db", "bi")
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb("acme", "db", TenantDbKind.InMemory, Map.empty, "", writerTrusted = true)
      .unsafeRunSync()

    def id(i: Int): String        = PoolSupervisor.nodeId(key, i)
    def ids(n: Int): List[String] = (1 to n).map(id).toList
    def rowIds: List[String]      =
      sup.poolId(key).toList.flatMap(pid => store.listNodes(pid).map(_.nodeId)).sorted
    def runningIds: Set[String] = backend.running.keySet.toSet
    def cacheIds: List[String]  = sup.get(key).toList.flatMap(_.nodes.map(_.nodeId))
    def stoppedIds: Set[String] = backend.stopped.asScala.toSet

    /** Running nodes no row records, by id and token. */
    def unrecorded: Set[(String, String)] =
      backend.running.values.map(n => (n.nodeId, n.token)).toSet --
        sup.poolId(key).toList.flatMap(store.listNodes).map(n => (n.nodeId, n.token)).toSet

    def timed[A](io: IO[A]): (A, FiniteDuration) =
      val t0 = System.nanoTime()
      val a  = io.unsafeRunSync()
      (a, (System.nanoTime() - t0).nanos)

    /** Waits (wall clock) for `cond`, at most 10 s. */
    def eventually(cond: => Boolean): Unit =
      val deadline = System.nanoTime() + 10.seconds.toNanos
      while !cond && System.nanoTime() < deadline do Thread.sleep(10)
      cond shouldBe true

  "a create of eight nodes" should "start them side by side" in {
    val fx = new Fx
    fx.backend.delayOf = _ => 1.second
    val nodes = fx.sup.createPool(fx.key, RoleDistribution(0, 0, 8)).unsafeRunSync()
    fx.backend.mostInFlight.get shouldBe 8
    nodes.map(_.nodeId) shouldBe fx.ids(8)
    fx.rowIds shouldBe fx.ids(8).sorted
    fx.cacheIds shouldBe fx.ids(8)
  }

  "a create of ten nodes" should "start at most eight at a time" in {
    val fx = new Fx
    fx.backend.delayOf = _ => 300.millis
    val nodes = fx.sup.createPool(fx.key, RoleDistribution(0, 0, 10)).unsafeRunSync()
    fx.backend.mostInFlight.get shouldBe PoolSupervisor.MaxInParallel
    nodes.map(_.nodeId) shouldBe fx.ids(10)
    fx.rowIds shouldBe fx.ids(10).sorted
  }

  it should "list the nodes by slot whatever order they came up in" in {
    val fx = new Fx
    // The first slot comes up last.
    fx.backend.delayOf = id => if id == fx.id(1) then 600.millis else 50.millis
    val nodes = fx.sup.createPool(fx.key, RoleDistribution(0, 0, 4)).unsafeRunSync()
    nodes.map(_.nodeId) shouldBe fx.ids(4)
    fx.cacheIds shouldBe fx.ids(4)
  }

  "a create whose start fails" should
    "stop the nodes that started and those still starting, and leave no row" in {
      val fx = new Fx
      fx.backend.delayOf = id =>
        if id == fx.id(1) then Duration.Zero
        else if id == fx.id(2) then 200.millis
        else 30.seconds
      fx.backend.failIds = Set(fx.id(2))
      val (answer, took) = fx.timed(fx.sup.createPool(fx.key, RoleDistribution(0, 0, 4)).attempt)
      answer.left.toOption.map(_.getMessage) shouldBe Some(s"boom ${fx.id(2)}")
      // The starts still waiting were cancelled, not waited for to their end.
      took should be < 20.seconds
      fx.runningIds shouldBe empty
      fx.rowIds shouldBe empty
      fx.unrecorded shouldBe empty
      // -1 was up: it is stopped, as no row records it.
      fx.stoppedIds should contain(fx.id(1))
      fx.backend.inFlight.get shouldBe 0
    }

  it should "answer the lowest slot's error when several fail" in {
    val fx = new Fx
    // -3 fails first; -2 fails later, and its start cannot be cancelled, so it fails too.
    fx.backend.delayOf = id => if id == fx.id(3) then 50.millis else 30.seconds
    fx.backend.failIds = Set(fx.id(3))
    fx.backend.slowFailIds = Set(fx.id(2))
    val answer = fx.sup.createPool(fx.key, RoleDistribution(0, 0, 4)).attempt.unsafeRunSync()
    answer.left.toOption.map(_.getMessage) shouldBe Some(s"boom ${fx.id(2)}")
    fx.runningIds shouldBe empty
    fx.rowIds shouldBe empty
  }

  "a create cancelled while its nodes start" should "stop every node and leave no row" in {
    val fx = new Fx
    fx.backend.delayOf = id => if id == fx.id(1) then Duration.Zero else 30.seconds
    val run = fx.sup.createPool(fx.key, RoleDistribution(0, 0, 4)).start.unsafeRunSync()
    fx.eventually(fx.backend.inFlight.get == 3 && fx.runningIds == Set(fx.id(1)))
    run.cancel.unsafeRunSync()
    fx.backend.inFlight.get shouldBe 0
    fx.runningIds shouldBe empty
    fx.rowIds shouldBe empty
    fx.unrecorded shouldBe empty
    fx.cacheIds shouldBe empty
  }

  "a scale-up" should "start the new nodes side by side and list them by slot" in {
    val fx = new Fx
    fx.sup.createPool(fx.key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    // The first new slot comes up last.
    fx.backend.delayOf = id => if id == fx.id(2) then 1200.millis else 1.second
    fx.backend.mostInFlight.set(0)
    fx.sup.scale(fx.key, 5, RoleDistribution(0, 0, 5), force = true).unsafeRunSync()
    fx.backend.mostInFlight.get shouldBe 4
    fx.cacheIds shouldBe fx.ids(5)
    fx.rowIds shouldBe fx.ids(5).sorted
  }

  "a scale-down of eight nodes" should "stop them side by side and remove their rows" in {
    val fx = new Fx
    fx.sup.createPool(fx.key, RoleDistribution(0, 0, 9)).unsafeRunSync()
    fx.backend.stopDelay = 1.second
    fx.sup.scale(fx.key, 1, RoleDistribution(0, 0, 1), force = true).unsafeRunSync()
    fx.backend.mostStopsInFlight.get shouldBe 8
    fx.runningIds shouldBe Set(fx.id(1))
    fx.rowIds shouldBe List(fx.id(1))
    fx.cacheIds shouldBe List(fx.id(1))
  }

  it should "do the same when it drains them first" in {
    val fx = new Fx
    fx.sup.createPool(fx.key, RoleDistribution(0, 0, 9)).unsafeRunSync()
    fx.backend.stopDelay = 1.second
    fx.sup.scale(fx.key, 1, RoleDistribution(0, 0, 1), force = false).unsafeRunSync()
    fx.backend.mostStopsInFlight.get shouldBe 8
    fx.runningIds shouldBe Set(fx.id(1))
    fx.rowIds shouldBe List(fx.id(1))
  }

  "a delete of ten nodes" should "stop at most eight at a time, then remove every row" in {
    val fx = new Fx
    fx.sup.createPool(fx.key, RoleDistribution(0, 0, 10)).unsafeRunSync()
    val poolId = fx.sup.poolId(fx.key).get
    fx.backend.stopDelay = 300.millis
    fx.sup.deletePool(fx.key, force = true).unsafeRunSync()
    fx.backend.mostStopsInFlight.get shouldBe PoolSupervisor.MaxInParallel
    fx.runningIds shouldBe empty
    fx.store.listNodes(poolId) shouldBe empty
    fx.sup.get(fx.key) shouldBe None
  }

  "a suspend of eight nodes" should "stop them side by side and keep the pool's target" in {
    val fx = new Fx
    fx.sup.createPool(fx.key, RoleDistribution(0, 0, 8)).unsafeRunSync()
    fx.backend.stopDelay = 1.second
    fx.sup.suspendPool(fx.key, "rest").unsafeRunSync()
    fx.backend.mostStopsInFlight.get shouldBe 8
    fx.runningIds shouldBe empty
    fx.rowIds shouldBe empty
    fx.sup.get(fx.key).map(_.distribution) shouldBe Some(RoleDistribution(0, 0, 8))
  }

  "a drained stop" should "not be cancelled once the drain has ended" in {
    val fx = new Fx
    fx.sup.createPool(fx.key, RoleDistribution(0, 0, 4)).unsafeRunSync()
    fx.backend.stopDelay = 500.millis
    val deleting = fx.sup.deletePool(fx.key, force = false).start.unsafeRunSync()
    fx.eventually(fx.backend.stopsInFlight.get > 0)
    deleting.cancel.unsafeRunSync()
    // Every stop ran to its end: none of the nodes is left running.
    fx.runningIds shouldBe empty
    fx.backend.stopsInFlight.get shouldBe 0
  }

  "a wake" should "list a node that came up while another is still starting" in {
    val fx = new Fx
    fx.sup
      .createPool(fx.key, RoleDistribution(0, 0, 2), startSuspended = true)
      .unsafeRunSync()
    fx.backend.delayOf = id => if id == fx.id(1) then 2.seconds else Duration.Zero
    val waking = fx.sup.resumePool(fx.key, "query").start.unsafeRunSync()
    fx.eventually(fx.cacheIds.contains(fx.id(2)))
    fx.rowIds shouldBe List(fx.id(2))
    fx.backend.inFlight.get shouldBe 1
    waking.joinWithNever.unsafeRunSync().isRight shouldBe true
    fx.cacheIds shouldBe fx.ids(2)
    fx.rowIds shouldBe fx.ids(2).sorted
  }

  "two nodes of one batch that come up together" should
    "be listed in turn, so an older list never replaces a newer one" in {
      val fx = new Fx
      fx.sup
        .createPool(fx.key, RoleDistribution(0, 0, 2), startSuspended = true)
        .unsafeRunSync()
      // -1 comes up at once, -2 once -1's list is under way. -1's list, the older one, is then
      // held back until -2's list was made, or for 1 s when -2 cannot list before it ends.
      val secondMayStart = new java.util.concurrent.CountDownLatch(1)
      val secondListed   = new java.util.concurrent.CountDownLatch(1)
      fx.backend.gateOf = id => Option.when(id == fx.id(2))(secondMayStart)
      val first = new java.util.concurrent.atomic.AtomicBoolean(true)
      val lists = new ConcurrentLinkedQueue[List[String]]()
      // A list takes effect as it ends, as a put into the cache does: the newer one before it
      // lets the older one go on, the older one once it may.
      def listed(nodes: List[RunningNode]): IO[Unit] =
        IO.blocking {
          if first.getAndSet(false) then
            secondMayStart.countDown()
            secondListed.await(1, java.util.concurrent.TimeUnit.SECONDS)
            lists.add(nodes.map(_.nodeId))
          else
            lists.add(nodes.map(_.nodeId))
            secondListed.countDown()
          ()
        }
      val specs = fx.ids(2).map(id => NodeSpec(fx.key, id, Role.Dual, Map.empty, Map.empty))
      fx.sup
        .spawnListedAnew(fx.key, specs, fx.sup.poolId(fx.key), listed)
        .unsafeRunSync()
        .map(_.nodeId) shouldBe fx.ids(2)
      lists.asScala.toList shouldBe List(List(fx.id(1)), fx.ids(2))
    }

  "a wake" should "keep a change made to the pool while its nodes come up" in {
    val fx = new Fx
    fx.sup
      .createPool(fx.key, RoleDistribution(0, 0, 2), startSuspended = true)
      .unsafeRunSync()
    val secondMayStart = new java.util.concurrent.CountDownLatch(1)
    fx.backend.gateOf = id => Option.when(id == fx.id(2))(secondMayStart)
    val waking = fx.sup.resumePool(fx.key, "query").start.unsafeRunSync()
    fx.eventually(fx.cacheIds == List(fx.id(1)))
    // Between the two nodes, an admin disables the pool: that takes no pool lock.
    fx.sup.setPoolDisabled(fx.key, disabled = true).unsafeRunSync().isRight shouldBe true
    secondMayStart.countDown()
    waking.joinWithNever.unsafeRunSync().isRight shouldBe true
    fx.cacheIds shouldBe fx.ids(2)
    fx.sup.get(fx.key).map(_.disabled) shouldBe Some(true)
  }

  "a repair pass" should "start the dead nodes of a pool side by side" in {
    val fx = new Fx
    fx.sup.createPool(fx.key, RoleDistribution(0, 0, 4)).unsafeRunSync()
    // Three of the four are gone; their rows stay.
    List(2, 3, 4).foreach(i => fx.backend.running.remove(fx.id(i)))
    fx.backend.delayOf = _ => 1.second
    fx.backend.mostInFlight.set(0)
    fx.sup.reconcile().unsafeRunSync()
    fx.backend.mostInFlight.get shouldBe 3
    fx.runningIds shouldBe fx.ids(4).toSet
    fx.unrecorded shouldBe empty
    fx.cacheIds shouldBe fx.ids(4)
  }

  it should "list a node it started again while another is still starting" in {
    val fx = new Fx
    fx.sup.createPool(fx.key, RoleDistribution(0, 0, 3)).unsafeRunSync()
    List(2, 3).foreach(i => fx.backend.running.remove(fx.id(i)))
    val before = fx.sup.get(fx.key).get.nodes.find(_.nodeId == fx.id(3)).get.token
    fx.backend.delayOf = id => if id == fx.id(2) then 2.seconds else Duration.Zero
    val pass = fx.sup.reconcile().start.unsafeRunSync()
    fx.eventually(
      fx.sup.get(fx.key).exists(_.nodes.exists(n => n.nodeId == fx.id(3) && n.token != before))
    )
    fx.backend.inFlight.get shouldBe 1
    pass.joinWithNever.unsafeRunSync()
    fx.runningIds shouldBe fx.ids(3).toSet
    fx.unrecorded shouldBe empty
    fx.cacheIds shouldBe fx.ids(3)
  }

  it should "start missing slots side by side and list each as it comes up" in {
    val fx = new Fx
    fx.sup.createPool(fx.key, RoleDistribution(0, 0, 3)).unsafeRunSync()
    // -2 and -3 are gone with their rows: missing slots, which the fill starts.
    List(2, 3).foreach { i =>
      fx.backend.running.remove(fx.id(i))
      fx.store.deleteNode(fx.id(i))
    }
    fx.backend.delayOf = id => if id == fx.id(2) then 2.seconds else Duration.Zero
    val pass = fx.sup.reconcile().start.unsafeRunSync()
    fx.eventually(fx.rowIds.contains(fx.id(3)) && fx.cacheIds.contains(fx.id(3)))
    fx.backend.inFlight.get shouldBe 1
    pass.joinWithNever.unsafeRunSync()
    fx.runningIds shouldBe fx.ids(3).toSet
    fx.unrecorded shouldBe empty
    fx.cacheIds shouldBe fx.ids(3)
  }

  it should "keep the nodes it recorded and stop the others when one start fails" in {
    val fx = new Fx
    fx.sup.createPool(fx.key, RoleDistribution(0, 0, 3)).unsafeRunSync()
    List(1, 2, 3).foreach(i => fx.backend.running.remove(fx.id(i)))
    // -1 is recorded at once, -2 fails at 100 ms, -3 is still starting then.
    fx.backend.delayOf = id =>
      if id == fx.id(2) then 100.millis else if id == fx.id(3) then 30.seconds else Duration.Zero
    fx.backend.failIds = Set(fx.id(2))
    val (_, took) = fx.timed(fx.sup.reconcile())
    // -3's start was cancelled, not waited for to its end.
    took should be < 20.seconds
    fx.runningIds shouldBe Set(fx.id(1))
    fx.unrecorded shouldBe empty
    fx.backend.inFlight.get shouldBe 0
    fx.backend.failIds = Set.empty
    fx.backend.delayOf = _ => Duration.Zero
    fx.sup.reconcile().unsafeRunSync()
    fx.runningIds shouldBe fx.ids(3).toSet
    fx.unrecorded shouldBe empty
    fx.cacheIds shouldBe fx.ids(3)
  }

  "a repair pass over several pools" should "repair one while another's repair is stuck" in {
    val fx    = new Fx
    val other = PoolKey("acme", "acme_db", "bi2")
    fx.sup.createPool(fx.key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    fx.sup.createPool(other, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val stuck = fx.id(1)
    val fixed = PoolSupervisor.nodeId(other, 1)
    List(stuck, fixed).foreach(fx.backend.running.remove)
    fx.backend.delayOf = id => if id == stuck then 1.hour else 300.millis
    val pass = fx.sup.reconcile().start.unsafeRunSync()
    try
      fx.eventually(fx.backend.inFlight.get == 2)
      fx.eventually(fx.backend.running.contains(fixed))
      fx.sup.get(other).toList.flatMap(_.nodes.map(_.nodeId)) shouldBe List(fixed)
      fx.backend.running.contains(stuck) shouldBe false
    finally pass.cancel.unsafeRunSync()
    fx.backend.inFlight.get shouldBe 0
    fx.backend.running.keySet.toSet shouldBe Set(fixed)
  }

  "a repair pass" should "take no lock of a pool whose nodes all run as its target says" in {
    val fx    = new Fx
    val other = PoolKey("acme", "acme_db", "bi2")
    fx.sup.createPool(fx.key, RoleDistribution(0, 0, 2)).unsafeRunSync()
    fx.sup.createPool(other, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val (mine, theirs) = (fx.locks.of(fx.key), fx.locks.of(other))
    fx.sup.reconcile().unsafeRunSync()
    (fx.locks.of(fx.key), fx.locks.of(other)) shouldBe (mine, theirs)
    // A node dies: its pool alone is locked, and repaired.
    fx.backend.running.remove(fx.id(2))
    fx.sup.reconcile().unsafeRunSync()
    (fx.locks.of(fx.key), fx.locks.of(other)) shouldBe (mine + 1, theirs)
    fx.runningIds shouldBe Set(fx.id(1), fx.id(2), PoolSupervisor.nodeId(other, 1))
    fx.rowIds shouldBe fx.ids(2)
  }

  it should "repair a pool whose stored target is above its rows, whatever this replica's cache says" in {
    val fx = new Fx
    fx.sup.createPool(fx.key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    // Another replica raised the target; this one's cache still reads one node.
    val pid = fx.sup.poolId(fx.key).get
    fx.store.upsertPool(
      fx.sup.poolEntity(pid).get.copy(size = 2, distribution = RoleDistribution(0, 0, 2))
    )
    fx.sup.get(fx.key).get.distribution.total shouldBe 1
    val before = fx.locks.of(fx.key)
    fx.sup.reconcile().unsafeRunSync()
    fx.locks.of(fx.key) shouldBe before + 1
    fx.rowIds shouldBe fx.ids(2)
  }

  "a repair pass whose listing fails" should "remove no node and repair every pool as before" in {
    val fx = new Fx
    fx.sup.createPool(fx.key, RoleDistribution(0, 0, 2)).unsafeRunSync()
    // A dead row over a lowered target: a listing that answers would have it pruned.
    val pid = fx.sup.poolId(fx.key).get
    fx.store.upsertPool(
      fx.sup.poolEntity(pid).get.copy(size = 1, distribution = RoleDistribution(0, 0, 1))
    )
    fx.backend.running.remove(fx.id(2))
    fx.backend.listingFails = true
    val before = fx.locks.of(fx.key)
    fx.sup.reconcile().unsafeRunSync()
    fx.locks.of(fx.key) shouldBe before + 1
    fx.rowIds shouldBe fx.ids(2)
    fx.stoppedIds shouldBe empty
    // Once the listing answers, the dead row goes.
    fx.backend.listingFails = false
    fx.sup.reconcile().unsafeRunSync()
    fx.rowIds shouldBe fx.ids(1)
  }

  "a repair pass on a backend with no listing" should "not read every pool's rows at once" in {
    val backend = new SlowBackend
    backend.noListing = true
    val views = new AtomicInteger(0)
    val store = new InMemoryControlPlaneStore():
      override def reconcileView() =
        views.incrementAndGet()
        super.reconcileView()
    val sup = new PoolSupervisor(backend, new NodeLoadTracker, store)
    val key = PoolKey("acme", "acme_db", "bi")
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb("acme", "db", TenantDbKind.InMemory, Map.empty, "", writerTrusted = true)
      .unsafeRunSync()
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    sup.reconcile().unsafeRunSync()
    views.get shouldBe 0
    backend.running.keySet.toSet shouldBe Set(PoolSupervisor.nodeId(key, 1))
  }

  "a repair pass whose store view fails" should "repair every pool as before" in {
    val backend = new SlowBackend
    val store   = new InMemoryControlPlaneStore():
      override def reconcileView() = throw new java.sql.SQLException("view failed")
    val locks = new TallyPoolLocker
    val sup   = new PoolSupervisor(backend, new NodeLoadTracker, store, locks = locks)
    val key   = PoolKey("acme", "acme_db", "bi")
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb("acme", "db", TenantDbKind.InMemory, Map.empty, "", writerTrusted = true)
      .unsafeRunSync()
    sup.createPool(key, RoleDistribution(0, 0, 1)).unsafeRunSync()
    val before = locks.of(key)
    sup.reconcile().unsafeRunSync()
    locks.of(key) shouldBe before + 1
    backend.running.keySet.toSet shouldBe Set(PoolSupervisor.nodeId(key, 1))
  }
