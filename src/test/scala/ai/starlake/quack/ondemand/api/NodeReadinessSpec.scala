package ai.starlake.quack.ondemand.api

import ai.starlake.quack.edge.adapter.NodeLoadTracker
import ai.starlake.quack.model.{PoolKey, RoleDistribution, Tenant, TenantDbKind}
import ai.starlake.quack.ondemand.PoolSupervisor
import ai.starlake.quack.ondemand.runtime.testkit.StubQuackBackend
import ai.starlake.quack.ondemand.state.InMemoryControlPlaneStore
import ai.starlake.quack.security.{ManagerServerHarness, SecurityFixtures, SecurityHttpHelpers}
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import sttp.model.StatusCode

import scala.concurrent.duration.*

class NodeReadinessSpec extends AnyFlatSpec with Matchers with SecurityHttpHelpers:

  private val sales = PoolKey("acme", "acme_default", "sales")
  private val ops   = PoolKey("acme", "acme_default", "ops")

  /** A tenant with a database and no pool. Nodes count as healthy until a test says otherwise. */
  private class Fixture(wakeHold: FiniteDuration = 0.seconds):
    val tracker = new NodeLoadTracker(unchecked = NodeLoadTracker.Unchecked.Routed)
    val sup     = new PoolSupervisor(
      new StubQuackBackend(tokenFor = StubQuackBackend.PerNodeToken),
      tracker,
      new InMemoryControlPlaneStore()
    )
    sup.createTenant(Tenant("acme")).unsafeRunSync()
    sup
      .createTenantDb("acme", "default", TenantDbKind.InMemory, Map.empty, "", writerTrusted = true)
      .unsafeRunSync()

    private val nodes = new NodeReadiness(sup, tracker.snapshot, wakeHold)

    def pool(key: PoolKey, dual: Int = 1): Unit =
      sup.createPool(key, RoleDistribution(0, 0, dual)).unsafeRunSync()
      ()

    def ids(key: PoolKey): List[String] = sup.get(key).get.nodes.map(_.nodeId)

    def fail(key: PoolKey): Unit = ids(key).foreach(tracker.setHealthy(_, false))

    def ready(dbHealthy: Boolean = true): Either[StatusCode, HealthResponse] =
      new HealthHandler(sup, () => dbHealthy, () => nodes.servesPool()).readyNodes.unsafeRunSync()

  private val unavailable = Left(StatusCode.ServiceUnavailable)

  "/ready/nodes" should "answer 200 while a pool has a healthy node" in {
    val f = new Fixture
    f.pool(sales)
    f.ready() shouldBe Right(HealthResponse("ok", 1, 1))
  }

  it should "answer 503 while the only node is unhealthy, and 200 once it is back" in {
    val f = new Fixture
    f.pool(sales)
    f.fail(sales)
    f.ready() shouldBe unavailable
    f.ids(sales).foreach(f.tracker.setHealthy(_, true))
    f.ready().isRight shouldBe true
  }

  it should "answer 200 while one node of a pool is still healthy" in {
    val f = new Fixture
    f.pool(sales, dual = 2)
    f.tracker.setHealthy(f.ids(sales).head, false)
    f.ready().isRight shouldBe true
  }

  it should "answer 200 while one of two pools has no healthy node, and 503 once neither has" in {
    val f = new Fixture
    f.pool(sales)
    f.pool(ops)
    f.fail(sales)
    f.ready().isRight shouldBe true
    f.fail(ops)
    f.ready() shouldBe unavailable
  }

  it should "answer 503 while the only node is quarantined" in {
    val f = new Fixture
    f.pool(sales)
    f.ids(sales).foreach(f.tracker.setQuarantined(_, true))
    f.ready() shouldBe unavailable
  }

  it should "answer 503 until the health probe has checked the node" in {
    val f       = new Fixture
    val tracker = new NodeLoadTracker
    f.pool(sales)
    val nodes = new NodeReadiness(f.sup, tracker.snapshot, 0.seconds)
    nodes.servesPool() shouldBe false
  }

  it should "answer 200 with no pool at all" in {
    (new Fixture).ready().isRight shouldBe true
  }

  it should "answer 200 while every pool is suspended, so that a query can wake one" in {
    val f = new Fixture
    f.pool(sales)
    f.sup.suspendPool(sales, "test").unsafeRunSync().isRight shouldBe true
    f.ready().isRight shouldBe true
  }

  it should "count a pool woken less than the hold ago, and then only by its nodes" in {
    def woken(hold: FiniteDuration) =
      val f = new Fixture(hold)
      f.pool(sales)
      f.sup.suspendPool(sales, "test").unsafeRunSync().isRight shouldBe true
      f.sup.resumePool(sales, "query").unsafeRunSync().isRight shouldBe true
      f.fail(sales)
      f.ready()
    woken(1.hour).isRight shouldBe true
    woken(0.seconds) shouldBe unavailable
  }

  it should "leave out a disabled pool, a disabled tenant's pool and a pool of size 0" in {
    val disabledPool = new Fixture
    disabledPool.pool(sales)
    disabledPool.fail(sales)
    disabledPool.sup.setPoolDisabled(sales, true).unsafeRunSync().isRight shouldBe true
    disabledPool.ready().isRight shouldBe true

    val disabledTenant = new Fixture
    disabledTenant.pool(sales)
    disabledTenant.fail(sales)
    disabledTenant.sup.setTenantDisabled("acme", true).unsafeRunSync().isRight shouldBe true
    disabledTenant.ready().isRight shouldBe true

    val empty = new Fixture
    empty.pool(sales)
    empty.sup.scale(sales, 0, RoleDistribution(0, 0, 0), force = true).unsafeRunSync()
    empty.ready().isRight shouldBe true
  }

  it should "answer 200 while a pool is suspended beside a broken one" in {
    val f = new Fixture
    f.pool(sales)
    f.pool(ops)
    f.sup.suspendPool(ops, "test").unsafeRunSync().isRight shouldBe true
    f.fail(sales)
    f.ready().isRight shouldBe true
  }

  it should "answer 200 while a pool just woken serves beside a broken one" in {
    val f = new Fixture(1.hour)
    f.pool(sales)
    f.pool(ops)
    f.sup.suspendPool(ops, "test").unsafeRunSync().isRight shouldBe true
    f.sup.resumePool(ops, "query").unsafeRunSync().isRight shouldBe true
    f.fail(sales)
    f.ready().isRight shouldBe true
  }

  it should "answer 503 while the database is down, whatever the nodes" in {
    val f = new Fixture
    f.pool(sales)
    f.ready(dbHealthy = false) shouldBe unavailable
  }

  "/ready and /health" should "stay 200 while no node is healthy" in {
    val f = new Fixture
    f.pool(sales)
    f.fail(sales)
    val h = new HealthHandler(f.sup, () => true, () => false)
    h.ready.unsafeRunSync().isRight shouldBe true
    h.health.unsafeRunSync().isRight shouldBe true
  }

  "GET /ready/nodes" should "answer 503 without a credential while a pool has no node, and /ready 200" in {
    val h = ManagerServerHarness.boot(SecurityFixtures.freshStore().store)
    try
      def status(path: String) = get(h.httpClient, h.baseUrl + path, None).statusCode()
      h.supervisor.list().map(_.nodes.size) shouldBe List(0)
      status("/ready/nodes") shouldBe 503
      status("/ready") shouldBe 200
      status("/health") shouldBe 200
      val key = h.supervisor.list().head.key
      h.supervisor.setPoolDisabled(key, true).unsafeRunSync().isRight shouldBe true
      status("/ready/nodes") shouldBe 200
    finally h.shutdown()
  }
