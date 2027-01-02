package ai.starlake.quack.ondemand.manifest

import ai.starlake.quack.edge.adapter.NodeLoadTracker
import ai.starlake.quack.model.{Tenant, WorkloadIssuer, WorkloadKind, WorkloadMapping}
import ai.starlake.quack.ondemand.PoolSupervisor
import ai.starlake.quack.ondemand.api.ManifestHandlers
import ai.starlake.quack.ondemand.auth.SessionScope
import ai.starlake.quack.ondemand.runtime.testkit.StubQuackBackend
import ai.starlake.quack.ondemand.state.{
  ControlPlaneStore,
  InMemoryControlPlaneStore,
  LiquibaseRunner,
  PostgresControlPlaneStore
}
import ai.starlake.quack.ondemand.state.testkit.TestPostgres
import cats.effect.unsafe.implicits.global
import io.circe.Json
import io.circe.syntax.*
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant
import scala.util.Try

class ManifestWorkloadIssuerSpec extends AnyFlatSpec with Matchers:
  TestPostgres.dropStrayTestDatabases("qodmwi")

  // Subjects as the store holds them (WorkloadRules.subject: no path, the role name lowercased).
  private val Reader               = "arn:aws:iam::123456789012:role/examplereader"
  private val Writer               = "arn:aws:iam::123456789012:role/examplewriter"
  private def regions(rs: String*) = Json.obj("regions" -> Json.fromValues(rs.map(Json.fromString)))
  private val Hash                 = "$2a$10$" + "a" * 53

  private def seeded(): (InMemoryControlPlaneStore, String) =
    val store = new InMemoryControlPlaneStore()
    store.upsertTenant(Tenant("acme"))
    store.upsertTenant(Tenant("globex"))
    val alice = store.upsertUserWithHash(Some("acme"), "alice", Hash, "user")
    store.upsertUserWithHash(Some("acme"), "bob", "$2a$10$" + "b" * 53, "user")
    store.insertWorkloadIssuer(
      WorkloadIssuer(
        "1" * 32,
        "acme",
        "corp-aws",
        WorkloadKind.Aws,
        regions("us-east-1"),
        "aws:aws",
        Some("wh.example.com"),
        1L,
        1L
      )
    )
    store.insertWorkloadMapping(WorkloadMapping("2" * 32, "1" * 32, alice, Reader, 1L))
    (store, alice)

  private def exported(store: ControlPlaneStore): ConfigManifest =
    ManifestExporter.build(store, Instant.EPOCH, "test", "host").toOption.get

  private def withIssuers(m: ConfigManifest, is: Option[List[ManifestWorkloadIssuer]]) =
    m.copy(tenants =
      m.tenants.map(t => if t.name == "acme" then t.copy(workloadIssuers = is) else t)
    )

  private def run(m: ConfigManifest, store: ControlPlaneStore) =
    ManifestImporter.apply(m, store, requireEncryption = false)

  private def issuer(mappings: ManifestWorkloadMapping*) =
    ManifestWorkloadIssuer(
      "corp-aws",
      "aws",
      regions("us-east-1"),
      Some("wh.example.com"),
      mappings.toList
    )

  "export" should "carry a tenant's issuers and mappings, and nothing for a tenant without" in {
    val (store, _) = seeded()
    val m          = exported(store)
    m.tenants.find(_.name == "acme").get.workloadIssuers shouldBe
      Some(List(issuer(ManifestWorkloadMapping(Reader, "alice"))))
    m.tenants.find(_.name == "globex").get.workloadIssuers shouldBe None
  }

  it should "survive the YAML the CLI prints" in {
    val (store, _) = seeded()
    val m          = exported(store)
    val yaml = io.circe.yaml.v12.Printer.builder.withDropNullKeys(true).build().pretty(m.asJson)
    yaml should include("workloadIssuers")
    io.circe.yaml.v12.parser.parse(yaml).flatMap(_.as[ConfigManifest]) shouldBe Right(m)
  }

  "import" should "keep an unchanged issuer, its id and its mapping" in {
    val (store, _) = seeded()
    run(exported(store), store) shouldBe Right(())
    store.listWorkloadIssuers("acme").map(_.id) shouldBe List("1" * 32)
    store.listWorkloadMappings("acme").map(_.mapping.id) shouldBe List("2" * 32)
  }

  it should "write nothing when the export is imported again" in {
    val (store, _) = seeded()
    val before     = store.policyVersions()("acme")
    run(exported(store), store) shouldBe Right(())
    store.listWorkloadIssuers("acme").map(_.updatedAt) shouldBe List(1L)
    store.listWorkloadMappings("acme").map(_.mapping.createdAt) shouldBe List(1L)
    store.policyVersions()("acme") shouldBe before
  }

  it should "make the issuers and mappings equal the listed ones, and leave them alone when absent" in {
    val (store, _) = seeded()
    val base       = exported(store)
    run(
      withIssuers(base, Some(List(issuer(ManifestWorkloadMapping(Writer, "bob"))))),
      store
    ) shouldBe
      Right(())
    store.listWorkloadIssuers("acme").map(_.id) shouldBe List("1" * 32)
    store.listWorkloadMappings("acme").map(v => (v.mapping.subject, v.username)) shouldBe
      List((Writer, "bob"))
    run(withIssuers(base, None), store) shouldBe Right(())
    store.listWorkloadMappings("acme").map(_.username) shouldBe List("bob")
    run(withIssuers(base, Some(Nil)), store) shouldBe Right(())
    store.listWorkloadIssuers("acme") shouldBe Nil
    store.listWorkloadMappings("acme") shouldBe Nil
  }

  it should "update an issuer's regions and audience in place, keeping its id and mappings" in {
    val (store, _) = seeded()
    val changed    = issuer(ManifestWorkloadMapping(Reader, "alice"))
      .copy(config = regions("eu-west-3", "us-east-1"), audience = None)
    run(withIssuers(exported(store), Some(List(changed))), store) shouldBe Right(())
    val stored = store.listWorkloadIssuers("acme")
    stored.map(i => (i.id, i.awsRegions, i.audience)) shouldBe
      List(("1" * 32, List("eu-west-3", "us-east-1"), None))
    store.listWorkloadMappings("acme").map(_.mapping.id) shouldBe List("2" * 32)
  }

  it should "store a subject in the form the REST path stores it" in {
    val (store, _) = seeded()
    val raw        = issuer(
      ManifestWorkloadMapping(" arn:aws:iam::123456789012:role/team/ExampleWriter ", " bob ")
    )
    run(withIssuers(exported(store), Some(List(raw))), store) shouldBe Right(())
    store.listWorkloadMappings("acme").map(v => (v.mapping.subject, v.username)) shouldBe
      List((Writer, "bob"))
  }

  it should "replace an issuer whose issuer key moved, its mappings with it" in {
    val (store, _) = seeded()
    val moved      = ManifestWorkloadIssuer(
      "corp-aws",
      "aws",
      regions("cn-north-1"),
      None,
      List(ManifestWorkloadMapping("arn:aws-cn:iam::123456789012:role/R", "alice"))
    )
    run(withIssuers(exported(store), Some(List(moved))), store) shouldBe Right(())
    val stored = store.listWorkloadIssuers("acme")
    stored.map(i => (i.issuerKey, i.audience)) shouldBe List(("aws:aws-cn", None))
    stored.map(_.id) should not be List("1" * 32)
    store.listWorkloadMappings("acme").map(_.mapping.subject) shouldBe
      List("arn:aws-cn:iam::123456789012:role/r")
  }

  it should "refuse an issuer or mapping the REST rules refuse, and write nothing" in {
    val (store, _)                           = seeded()
    def refused(is: ManifestWorkloadIssuer*) =
      run(withIssuers(exported(store), Some(is.toList)), store).left.toOption.get.mkString("; ")
    refused(issuer().copy(kind = "azure")) should include("invalid_config")
    refused(
      issuer(ManifestWorkloadMapping(Reader, "alice")).copy(
        kind = "azure",
        config =
          Json.obj("entraTenantId" -> Json.fromString("0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"))
      )
    ) should include("invalid_subject")
    refused(issuer().copy(kind = "gcp")) should include("invalid_config")
    refused(
      issuer(ManifestWorkloadMapping(Reader, "alice")).copy(kind = "gcp", config = Json.obj())
    ) should include("invalid_subject")
    refused(issuer().copy(kind = "oidc")) should include("invalid_config")
    refused(issuer().copy(kind = "ldap")) should include("invalid_kind")
    refused(issuer().copy(name = "9lives")) should include("invalid_name")
    refused(issuer().copy(audience = Some("not an audience"))) should include("invalid_audience")
    refused(issuer().copy(config = Json.obj())) should include("invalid_config")
    refused(issuer().copy(config = regions("us-east-1", "cn-north-1"))) should
      include("invalid_config")
    refused(issuer(ManifestWorkloadMapping("arn:aws:iam::123456789012:root", "alice"))) should
      include("invalid_subject")
    refused(issuer(ManifestWorkloadMapping("arn:aws-cn:iam::123456789012:role/R", "alice"))) should
      include("invalid_subject")
    refused(issuer(ManifestWorkloadMapping(Reader, "nobody"))) should include("user 'nobody'")
    refused(issuer(), issuer().copy(name = "CORP-AWS", config = regions("eu-west-3"))) should
      include("duplicate")
    refused(
      issuer(ManifestWorkloadMapping(Reader, "alice"), ManifestWorkloadMapping(Reader, "bob"))
    ) should include("duplicate")
    store.listWorkloadIssuers("acme").map(i => (i.id, i.updatedAt)) shouldBe List(("1" * 32, 1L))
    store.listWorkloadMappings("acme").map(_.mapping.id) shouldBe List("2" * 32)
  }

  it should "round-trip an Azure issuer and its object-id mappings" in {
    val (store, _) = seeded()
    val tid        = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
    val oid        = "5e6f7a8b-9c0d-4e1f-a2b3-c4d5e6f7a8b9"
    val azure      = ManifestWorkloadIssuer(
      "corp-azure",
      "azure",
      Json.obj("entraTenantId" -> Json.fromString(tid.toUpperCase)),
      Some("api://wh.example.com"),
      List(ManifestWorkloadMapping(oid.toUpperCase, "bob"))
    )
    val both = Some(List(issuer(ManifestWorkloadMapping(Reader, "alice")), azure))
    run(withIssuers(exported(store), both), store) shouldBe Right(())
    val stored = store.listWorkloadIssuers("acme").find(_.name == "corp-azure").get
    (stored.kind, stored.issuerKey, stored.config) shouldBe
      ((WorkloadKind.Azure, s"azure:$tid", Json.obj("entraTenantId" -> Json.fromString(tid))))
    store.listWorkloadMappings("acme").map(_.mapping.subject) should contain(oid)
    exported(store).tenants
      .find(_.name == "acme")
      .get
      .workloadIssuers
      .get
      .find(_.name == "corp-azure") shouldBe Some(
      azure.copy(
        config = Json.obj("entraTenantId" -> Json.fromString(tid)),
        mappings = List(ManifestWorkloadMapping(oid, "bob"))
      )
    )
  }

  it should "round-trip a gcp issuer and its unique-id mappings" in {
    val (store, _) = seeded()
    val gcp        = ManifestWorkloadIssuer(
      "corp-gcp",
      "gcp",
      Json.obj(),
      None,
      List(ManifestWorkloadMapping("112233445566778899001", "bob"))
    )
    val both = Some(List(issuer(ManifestWorkloadMapping(Reader, "alice")), gcp))
    run(withIssuers(exported(store), both), store) shouldBe Right(())
    val stored = store.listWorkloadIssuers("acme").find(_.name == "corp-gcp").get
    (stored.kind, stored.issuerKey, stored.config) shouldBe ((WorkloadKind.Gcp, "gcp", Json.obj()))
    exported(store).tenants
      .find(_.name == "acme")
      .get
      .workloadIssuers
      .get
      .find(_.name == "corp-gcp") shouldBe Some(gcp)
  }

  it should "round-trip an oidc issuer holding its keys, and its service account mappings" in {
    val (store, _) = seeded()
    val url        = "https://k8s.example.com"
    val keys       = ai.starlake.quack.edge.workload.JwtWorkloadVerifierSpec
      .jwksJson(ai.starlake.quack.edge.workload.JwtWorkloadVerifierSpec.Key)
    val k8s = ManifestWorkloadIssuer(
      "corp-k8s",
      "oidc",
      Json.obj("issuerUrl" -> Json.fromString(url), "jwks" -> keys),
      None,
      List(ManifestWorkloadMapping(" system:serviceaccount:etl:loader ", "bob"))
    )
    val both = Some(List(issuer(ManifestWorkloadMapping(Reader, "alice")), k8s))
    run(withIssuers(exported(store), both), store) shouldBe Right(())
    val stored = store.listWorkloadIssuers("acme").find(_.name == "corp-k8s").get
    (stored.kind, stored.issuerKey, stored.oidcIssuerUrl, stored.oidcJwks.isDefined) shouldBe
      ((WorkloadKind.Oidc, s"oidc:$url", url, true))
    store.listWorkloadMappings("acme").map(_.mapping.subject) should
      contain("system:serviceaccount:etl:loader")
    val before = store.listWorkloadIssuers("acme").map(i => (i.id, i.updatedAt))
    run(exported(store), store) shouldBe Right(())
    store.listWorkloadIssuers("acme").map(i => (i.id, i.updatedAt)) shouldBe before
  }

  it should "map only a user of the issuer's own tenant, never another tenant's or a tenant-less row" in {
    val (store, _) = seeded()
    store.upsertUserWithHash(Some("globex"), "gina", Hash, "user")
    store.upsertUserWithHash(None, "root", Hash, "admin")
    store.upsertUserWithHash(None, "ops", Hash, "staff")
    val base                       = exported(store)
    def refused(m: ConfigManifest) = run(m, store).left.toOption.get.mkString("; ")
    for user <- List("gina", "root", "ops") do
      val err =
        refused(withIssuers(base, Some(List(issuer(ManifestWorkloadMapping(Writer, user))))))
      err should include(s"tenant 'acme' workload issuer 'corp-aws' subject '$Writer'")
      err should include(s"user '$user' is not a user of the tenant")
    // Nor a user the same manifest creates elsewhere: in another tenant, or tenant-less.
    val elsewhere = base.copy(users =
      base.users ++ List(
        ManifestUser(Some("globex"), "carl", password = Some("x"), kind = "user"),
        ManifestUser(None, "zed", password = Some("x"), kind = "admin")
      )
    )
    for user <- List("carl", "zed") do
      refused(
        withIssuers(elsewhere, Some(List(issuer(ManifestWorkloadMapping(Writer, user)))))
      ) should include(s"user '$user' is not a user of the tenant")
    store.listWorkloadMappings("acme").map(v => (v.mapping.id, v.username)) shouldBe
      List(("2" * 32, "alice"))
    store.findUser(Some("globex"), "carl") shouldBe None
  }

  it should "map a user the same manifest creates" in {
    val (store, _) = seeded()
    val base       = exported(store)
    val withCarol  = base.copy(users =
      base.users :+ ManifestUser(Some("acme"), "carol", password = Some("x"), kind = "user")
    )
    run(
      withIssuers(withCarol, Some(List(issuer(ManifestWorkloadMapping(Reader, "carol"))))),
      store
    ) shouldBe
      Right(())
    store.listWorkloadMappings("acme").map(_.username) shouldBe List("carol")
  }

  it should "leave the supervisor's issuer cache current after a REST import" in {
    val store = new InMemoryControlPlaneStore()
    store.upsertTenant(Tenant("acme"))
    store.upsertUserWithHash(Some("acme"), "alice", Hash, "user")
    val sup = new PoolSupervisor(StubQuackBackend.noop(), new NodeLoadTracker, store)
    sup.restore()
    sup.workloadIssuers("acme") shouldBe Nil
    val handlers = new ManifestHandlers(
      store,
      sup,
      managerVersion = "test",
      hostname = "host",
      requireEncryption = false,
      mcpOAuthRevoked = _ => ()
    )
    val yaml =
      """apiVersion: quack-on-demand/v1
        |kind: ConfigManifest
        |exportedAt: '2026-06-05T12:00:00Z'
        |exportedFrom: { managerVersion: test, hostname: host }
        |tenants:
        |  - name: acme
        |    workloadIssuers:
        |      - name: corp-aws
        |        kind: aws
        |        config: {regions: [us-east-1]}
        |        mappings:
        |          - {subject: "arn:aws:iam::123456789012:role/ExampleReader", user: alice}
        |""".stripMargin
    handlers.importYaml(yaml, None)(_ => SessionScope.Superuser).unsafeRunSync().isRight shouldBe
      true
    sup.workloadIssuers("acme").map(i => (i.name, i.issuerKey, i.awsRegions, i.audience)) shouldBe
      List(("corp-aws", "aws:aws", List("us-east-1"), None))
    store.listWorkloadMappings("acme").map(v => (v.mapping.subject, v.username)) shouldBe
      List((Reader, "alice"))
  }

  "import into Postgres" should "keep ids on a re-import, write no issuer or mapping, and cascade a removal" in {
    TestPostgres.ensureReachable()
    val dbName = s"qodmwi_test_${java.util.UUID.randomUUID().toString.take(8)}"
    TestPostgres.psql("postgres", s"""CREATE DATABASE "$dbName"""")
    try
      val url = TestPostgres.dbUrl(dbName)
      new LiquibaseRunner(url, TestPostgres.pgUser, TestPostgres.pgPass).run()
      val store = new PostgresControlPlaneStore(url, TestPostgres.pgUser, TestPostgres.pgPass)
      try
        store.upsertTenant(Tenant("acme"))
        store.upsertUserWithHash(Some("acme"), "alice", Hash, "user")
        val first = issuer(
          ManifestWorkloadMapping("arn:aws:iam::123456789012:role/ExampleReader", "alice")
        ).copy(config = regions("us-east-1", "eu-west-3"))
        run(withIssuers(exported(store), Some(List(first))), store) shouldBe Right(())
        def rows =
          (
            store.listWorkloadIssuers("acme").map(i => (i.id, i.updatedAt, i.config)),
            store.listWorkloadMappings("acme").map(v => (v.mapping.id, v.mapping.createdAt))
          )
        val written = rows
        written._1.map(_._3) shouldBe List(regions("eu-west-3", "us-east-1"))
        written._2.size shouldBe 1
        run(exported(store), store) shouldBe Right(())
        rows shouldBe written
        run(withIssuers(exported(store), Some(Nil)), store) shouldBe Right(())
        store.listWorkloadIssuers("acme") shouldBe Nil
        store.listWorkloadMappings("acme") shouldBe Nil
      finally store.close()
    finally Try(TestPostgres.dropDatabase(dbName))
  }
