package ai.starlake.quack.ondemand.manifest

import ai.starlake.quack.ondemand.state.{
  LiquibaseRunner,
  PostgresControlPlaneStore,
  RowPolicyCommand
}
import ai.starlake.quack.ondemand.state.testkit.TestPostgres
import io.circe.yaml.v12.parser
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant
import scala.io.Source
import scala.util.{Try, Using}

/** A manifest import with row policies on real Postgres: migration 0062's CHECK refuses a blank
  * name, so an entry without one (an old backup) must be named by the importer.
  */
class ManifestRowPolicyPostgresSpec extends AnyFlatSpec with Matchers:
  TestPostgres.dropStrayTestDatabases("qodrowpol")

  private def withStore(test: PostgresControlPlaneStore => Unit): Unit =
    TestPostgres.ensureReachable()
    val dbName = s"qodrowpol_test_${java.util.UUID.randomUUID().toString.take(8)}"
    TestPostgres.psql("postgres", s"""CREATE DATABASE "$dbName"""")
    try
      val url = TestPostgres.dbUrl(dbName)
      new LiquibaseRunner(url, TestPostgres.pgUser, TestPostgres.pgPass).run()
      val store = new PostgresControlPlaneStore(url, TestPostgres.pgUser, TestPostgres.pgPass)
      try test(store)
      finally store.close()
    finally Try(TestPostgres.dropDatabase(dbName))

  private def manifest(policies: List[ManifestRoleRowPolicy]) = ConfigManifest(
    apiVersion = ConfigManifest.ApiVersion,
    kind = ConfigManifest.Kind,
    exportedAt = Instant.EPOCH,
    exportedFrom = ExportedFrom("0.2.0", "test"),
    tenants = List(ManifestTenant(name = "acme")),
    roles = List(ManifestRole(tenant = "acme", name = "analyst", rowPolicies = policies))
  )

  private def bundled(resource: String): ConfigManifest =
    val stream = getClass.getClassLoader.getResourceAsStream(resource)
    val yaml   = Using.resource(Source.fromInputStream(stream, "UTF-8"))(_.mkString)
    parser.parse(yaml).flatMap(_.as[ConfigManifest]).toOption.get

  "A manifest import on Postgres" should "store an unnamed and a named row policy" in withStore {
    store =>
      val unnamed = ManifestRoleRowPolicy("*", "main", "docs", "owner = ${user}")
      val named   = ManifestRoleRowPolicy(
        "*",
        "main",
        "docs",
        "true",
        command = "select",
        name = Some("docs_read")
      )
      ManifestImporter.apply(
        manifest(List(unnamed, named)),
        store,
        requireEncryption = false
      ) shouldBe Right(())
      val role     = store.listRoles("acme").find(_.name == "analyst").get
      val policies = store.listRowPolicies(role.id)
      policies.map(p => (p.name, p.command)).toSet shouldBe
        Set(("analyst_all", RowPolicyCommand.All), ("docs_read", RowPolicyCommand.Select))
  }

  it should "import the minimal demo bootstrap manifest" in withStore { store =>
    ManifestImporter.apply(
      bundled("bootstrap-demo-minimal.yaml"),
      store,
      requireEncryption = false
    ) shouldBe Right(())
    val role = store.listRoles("acme").find(_.name == "analyst").get
    store.listRowPolicies(role.id).map(_.name) shouldBe List("analyst_all")
  }
