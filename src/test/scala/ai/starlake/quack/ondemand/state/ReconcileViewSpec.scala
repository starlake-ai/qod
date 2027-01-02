package ai.starlake.quack.ondemand.state

import ai.starlake.quack.model.{
  Pool,
  PoolKey,
  Role,
  RoleDistribution,
  RunningNode,
  Tenant,
  TenantDb,
  TenantDbKind
}
import ai.starlake.quack.ondemand.state.testkit.TestPostgres
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant
import scala.util.Try

/** [[PostgresControlPlaneStore.reconcileView]]: what reconcile reads before it takes any pool's
  * lock, in one read.
  */
class ReconcileViewSpec extends AnyFlatSpec with Matchers:

  TestPostgres.dropStrayTestDatabases("qodrv")

  private def withStore(test: PostgresControlPlaneStore => Unit): Unit =
    TestPostgres.ensureReachable()
    val dbName = s"qodrv_test_${System.nanoTime()}"
    TestPostgres.psql("postgres", s"""CREATE DATABASE "$dbName"""")
    try
      val url = TestPostgres.dbUrl(dbName)
      new LiquibaseRunner(url, TestPostgres.pgUser, TestPostgres.pgPass).run()
      val store = new PostgresControlPlaneStore(url, TestPostgres.pgUser, TestPostgres.pgPass)
      try test(store)
      finally store.close()
    finally Try(TestPostgres.dropDatabase(dbName))

  private def pool(id: String, name: String, dist: RoleDistribution): Pool =
    Pool(
      id = id,
      tenantId = "t1",
      tenantDbId = "td1",
      name = name,
      size = dist.total,
      distribution = dist,
      maxConcurrentPerNode = 0
    )

  private def node(pool: String, id: String, role: Role): RunningNode =
    RunningNode(
      id,
      PoolKey("t1", "db", pool),
      role,
      s"$id.svc",
      21900,
      s"tok-$id",
      None,
      Some(id),
      Instant.parse("2026-12-30T10:00:00Z"),
      maxConcurrent = 4,
      serverName = Some(s"srv-$id")
    )

  "reconcileView" should "read every pool's stored target and its node rows, ordered by node id" in withStore {
    store =>
      store.upsertTenant(Tenant(id = "t1", displayName = "acme"))
      store.upsertTenantDb(
        TenantDb(
          id = "td1",
          tenantId = "t1",
          name = "db",
          kind = TenantDbKind.InMemory,
          metastore = Map.empty,
          dataPath = ""
        )
      )
      store.upsertPool(pool("p1", "bi", RoleDistribution(1, 0, 1)))
      store.upsertPool(pool("p2", "etl", RoleDistribution(0, 0, 1)))
      store.upsertPool(pool("p3", "idle", RoleDistribution(0, 0, 2)))
      val bi2 = node("bi", "n-bi-2", Role.Dual)
      val bi1 = node("bi", "n-bi-1", Role.WriteOnly)
      val etl = node("etl", "n-etl-1", Role.Dual)
      List(bi2 -> "p1", bi1 -> "p1", etl -> "p2").foreach((n, p) => store.upsertNode(n, p))
      val view = store.reconcileView().get
      view.targets shouldBe Map(
        "p1" -> RoleDistribution(1, 0, 1),
        "p2" -> RoleDistribution(0, 0, 1),
        "p3" -> RoleDistribution(0, 0, 2)
      )
      view.nodes shouldBe Map("p1" -> store.listNodes("p1"), "p2" -> store.listNodes("p2"))
      view.nodes("p1").map(_.nodeId) shouldBe List("n-bi-1", "n-bi-2")
  }
