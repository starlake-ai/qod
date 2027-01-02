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
import java.util.concurrent.atomic.AtomicInteger
import scala.collection.concurrent.TrieMap

/** What a repair pass and a delete do about what another holder of the pool left: a pool deleted
  * while the pass waited for its lock is not started again, and a node no row names, left by a
  * manager killed while it started the pool's nodes, is stopped.
  */
class ReconcileLeftoversSpec extends AnyFlatSpec with Matchers:

  /** Refuses the start of an id that runs already, as Kubernetes does for a pod's name. `onPass`
    * runs once, as a repair pass has read what runs and before it repairs any pool.
    */
  private final class NamedBackend extends QuackBackend:
    val running                                = TrieMap.empty[String, RunningNode]
    private val starts                         = new AtomicInteger(0)
    @volatile var onPass: IO[Unit]             = IO.unit
    @volatile var listingFails                 = false
    def allowsLocalFiles                       = true
    def start(spec: NodeSpec): IO[RunningNode] = IO {
      val n = node(spec.poolKey, spec.nodeId, spec.role)
      if running.putIfAbsent(spec.nodeId, n).isDefined then
        throw new RuntimeException(s"pods \"${spec.nodeId}\" already exists")
      n
    }
    def node(key: PoolKey, id: String, role: Role = Role.Dual): RunningNode =
      RunningNode(
        id,
        key,
        role,
        s"$id.svc",
        8080,
        s"tok-${starts.incrementAndGet()}",
        None,
        Some(id),
        Instant.EPOCH,
        maxConcurrent = 0
      )
    def stop(key: PoolKey, id: String): IO[Unit]                    = IO { running.remove(id); () }
    def isAlive(id: String): Boolean                                = running.contains(id)
    def discoverExisting(): IO[List[RunningNode]]                   = IO.pure(Nil)
    def cleanup(): IO[Unit]                                         = IO.unit
    override def liveNodeIds(key: PoolKey): IO[Option[Set[String]]] =
      IO(Option.when(!listingFails)(running.values.filter(_.poolKey == key).map(_.nodeId).toSet))
    override def liveListing(): IO[Option[QuackBackend.LiveListing]] = IO.defer {
      val seen = running.values.toList
      val once = onPass
      onPass = IO.unit
      once.as(Option.when(!listingFails)(new QuackBackend.LiveListing:
        def live(key: PoolKey): Set[String] = seen.filter(_.poolKey == key).map(_.nodeId).toSet
        def atRecorded(node: RunningNode): Boolean = true))
    }

  private final class Fx(size: Int):
    val backend = new NamedBackend
    val store   = new InMemoryControlPlaneStore()
    val locks   = new TallyPoolLocker
    val sup     = new PoolSupervisor(backend, new NodeLoadTracker, store, locks = locks)
    val key     = PoolKey("acme", "acme_db", "bi")
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb("acme", "db", TenantDbKind.InMemory, Map.empty, "", writerTrusted = true)
      .unsafeRunSync()
    sup.createPool(key, RoleDistribution(0, 0, size)).unsafeRunSync()
    val pid: String = sup.poolId(key).get

    def id(i: Int): String                 = PoolSupervisor.nodeId(key, i)
    def ids(n: Int): Set[String]           = (1 to n).map(id).toSet
    def runningTokens: Map[String, String] =
      backend.running.readOnlySnapshot().map((i, n) => i -> n.token).toMap
    def rowTokens: Map[String, String] =
      store.listNodes(pid).map(n => n.nodeId -> n.token).toMap

    /** `is` run as pods of the pool that no row names. */
    def leave(is: Int*): Unit =
      is.foreach(i => backend.running.put(id(i), backend.node(key, id(i))))

    /** What a manager killed before it recorded any node of a wake leaves: pods and no row. */
    def killedBeforeAnyRow(size: Int): Unit =
      store.deleteNodesForPool(pid)
      backend.running.clear()
      leave((1 to size)*)
      sup.restore()

  "a pool deleted while a repair pass waits for it" should "not be started again" in {
    val fx = new Fx(2)
    fx.backend.onPass = fx.sup.deletePool(fx.key, force = true)
    fx.sup.reconcile().unsafeRunSync()
    fx.sup.get(fx.key) shouldBe None
    fx.backend.running.keySet shouldBe empty
  }

  it should "not be started again when another replica deleted it" in {
    val fx = new Fx(2)
    // The peer's delete: nodes stopped, rows gone. This replica's cache still lists the pool.
    fx.backend.onPass = IO {
      fx.backend.running.clear()
      fx.store.deleteNodesForPool(fx.pid)
      fx.store.deletePool(fx.pid)
    }
    fx.sup.reconcile().unsafeRunSync()
    fx.backend.running.keySet shouldBe empty
  }

  "a node no row names" should "be stopped by the next repair pass, and the pool's own nodes kept" in {
    val fx  = new Fx(2)
    val own = fx.rowTokens
    fx.leave(7, 9)
    fx.sup.reconcile().unsafeRunSync()
    fx.runningTokens shouldBe own
    fx.rowTokens shouldBe own
    // Nothing is left to repair: the next pass leaves the pool alone again.
    val before = fx.locks.of(fx.key)
    fx.sup.reconcile().unsafeRunSync()
    fx.locks.of(fx.key) shouldBe before
  }

  it should "not keep the pool from starting when it holds a slot's name" in {
    val fx = new Fx(4)
    fx.killedBeforeAnyRow(4)
    fx.sup.reconcile().unsafeRunSync()
    fx.rowTokens.keySet shouldBe fx.ids(4)
    fx.runningTokens shouldBe fx.rowTokens
  }

  it should "be stopped when the pool is suspended" in {
    val fx = new Fx(2)
    fx.sup.suspendPool(fx.key, "rest").unsafeRunSync().isRight shouldBe true
    fx.leave(1, 2)
    fx.sup.reconcile().unsafeRunSync()
    fx.backend.running.keySet shouldBe empty
    fx.sup.get(fx.key).map(_.suspended) shouldBe Some(true)
  }

  it should "go with the pool on a delete" in {
    val fx = new Fx(2)
    fx.leave(7)
    fx.sup.deletePool(fx.key, force = false).unsafeRunSync()
    fx.backend.running.keySet shouldBe empty
  }

  it should "stay while what runs cannot be listed" in {
    val fx = new Fx(2)
    fx.leave(7)
    fx.backend.listingFails = true
    fx.sup.reconcile().unsafeRunSync()
    fx.backend.running.keySet shouldBe fx.ids(2) + fx.id(7)
  }

  it should "be left alone when it is another pool's, a merge node's included" in {
    val fx    = new Fx(1)
    val merge = PoolKey("acme", "acme_db", "__merge")
    fx.backend.running.put("merge-1", fx.backend.node(merge, "merge-1"))
    fx.leave(7)
    fx.sup.reconcile().unsafeRunSync()
    fx.backend.running.keySet shouldBe fx.ids(1) + "merge-1"
  }
