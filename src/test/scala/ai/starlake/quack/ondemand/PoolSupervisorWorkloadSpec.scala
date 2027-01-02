package ai.starlake.quack.ondemand

import ai.starlake.quack.edge.adapter.NodeLoadTracker
import ai.starlake.quack.model.{Tenant, WorkloadKind}
import ai.starlake.quack.ondemand.runtime.testkit.StubQuackBackend
import ai.starlake.quack.ondemand.state.InMemoryControlPlaneStore
import cats.effect.unsafe.implicits.global
import io.circe.Json
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class PoolSupervisorWorkloadSpec extends AnyFlatSpec with Matchers:

  private val Audience = Some("warehouse.example.com")

  private def regions(rs: String*): Json =
    Json.obj("regions" -> Json.fromValues(rs.map(Json.fromString)))

  private def fixture() =
    val store = new InMemoryControlPlaneStore()
    val sup   = new PoolSupervisor(StubQuackBackend.noop(), new NodeLoadTracker, store)
    sup.restore()
    List("acme", "globex").foreach(t => sup.createTenant(Tenant(t)).unsafeRunSync())
    store.upsertUserWithHash(Some("acme"), "alice", "x", "user")
    store.upsertUserWithHash(Some("globex"), "gina", "x", "user")
    store.upsertUserWithHash(None, "root", "x", "admin")
    (sup, store)

  private def code[A](e: Either[SupervisorError, A]): String =
    e.left.toOption.get.message.takeWhile(_ != ':')

  private def create(
      sup: PoolSupervisor,
      name: String = "corp-aws",
      config: Json = regions("us-east-1"),
      audience: Option[String] = None,
      deployment: Option[String] = Audience
  ) =
    sup.createWorkloadIssuer("acme", name, "aws", config, audience, deployment).unsafeRunSync()

  "createWorkloadIssuer" should "store the issuer, cache it, and move the tenant's policy version" in {
    val (sup, store) = fixture()
    val before       = store.policyVersions()("acme")
    val i            = create(sup, config = regions("us-west-2", "us-east-1")).toOption.get
    i.issuerKey shouldBe "aws:aws"
    i.awsRegions shouldBe List("us-east-1", "us-west-2")
    sup.workloadIssuers("acme") shouldBe List(i)
    sup.workloadIssuers("globex") shouldBe Nil
    store.policyVersions()("acme") should be > before
    store.deleteWorkloadIssuer("acme", i.id)
    sup.workloadIssuers("acme") shouldBe List(i)
    sup.restore()
    sup.workloadIssuers("acme") shouldBe Nil
  }

  it should "need an audience when the deployment sets none" in {
    val (sup, _) = fixture()
    code(create(sup, deployment = None)) shouldBe "audience_required"
    code(create(sup, deployment = Some(" "))) shouldBe "audience_required"
    create(
      sup,
      audience = Some("qod.example.com"),
      deployment = None
    ).toOption.get.audience shouldBe
      Some("qod.example.com")
  }

  it should "refuse a second name (ignoring case) or a second issuer of one partition" in {
    val (sup, _) = fixture()
    create(sup).isRight shouldBe true
    code(create(sup, name = "CORP-AWS", config = regions("cn-north-1"))) shouldBe "issuer_exists"
    code(create(sup, name = "other", config = regions("eu-west-3"))) shouldBe "issuer_key_taken"
    create(sup, name = "china", config = regions("cn-north-1")).isRight shouldBe true
    sup
      .createWorkloadIssuer("globex", "corp-aws", "aws", regions("us-east-1"), None, Audience)
      .unsafeRunSync()
      .isRight shouldBe true
  }

  it should "refuse what the rules refuse, naming the code" in {
    val (sup, _) = fixture()
    code(create(sup, name = "1x")) shouldBe "invalid_name"
    code(
      sup.createWorkloadIssuer("acme", "x", "ldap", Json.obj(), None, Audience).unsafeRunSync()
    ) shouldBe "invalid_kind"
    code(create(sup, config = regions("us-iso-east-1"))) shouldBe "invalid_config"
    code(create(sup, audience = Some("a b"))) shouldBe "invalid_audience"
    sup
      .createWorkloadIssuer("nope", "x", "aws", regions("us-east-1"), None, Audience)
      .unsafeRunSync() shouldBe
      Left(SupervisorError.NotFound("tenant not found: nope"))
  }

  it should "take an Azure issuer keyed by its Entra tenant, once per tenant, and its object ids" in {
    val (sup, _)         = fixture()
    val tid              = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
    def entra(t: String) = Json.obj("entraTenantId" -> Json.fromString(t))
    val i                = sup
      .createWorkloadIssuer("acme", "corp-azure", "azure", entra(tid.toUpperCase), None, Audience)
      .unsafeRunSync()
      .toOption
      .get
    (i.issuerKey, i.config) shouldBe ((s"azure:$tid", entra(tid)))
    code(
      sup.createWorkloadIssuer("acme", "again", "azure", entra(tid), None, Audience).unsafeRunSync()
    ) shouldBe "issuer_key_taken"
    sup
      .createWorkloadIssuer("globex", "corp-azure", "azure", entra(tid), None, Audience)
      .unsafeRunSync()
      .isRight shouldBe true
    code(
      sup
        .updateWorkloadIssuer(
          "acme",
          "corp-azure",
          Some(entra("00000000-0000-4000-8000-000000000000")),
          None,
          Audience
        )
        .unsafeRunSync()
    ) shouldBe "issuer_key_fixed"
    val oid = "5e6f7a8b-9c0d-4e1f-a2b3-c4d5e6f7a8b9"
    sup
      .createWorkloadMapping("acme", "corp-azure", oid.toUpperCase, "alice")
      .unsafeRunSync()
      .toOption
      .get
      .mapping
      .subject shouldBe oid
    code(
      sup.createWorkloadMapping("acme", "corp-azure", "not-a-guid", "alice").unsafeRunSync()
    ) shouldBe "invalid_subject"
  }

  it should "take one gcp issuer per tenant, with an empty config, and unique-id subjects" in {
    val (sup, _) = fixture()
    val i        = sup
      .createWorkloadIssuer("acme", "corp-gcp", "gcp", Json.obj(), None, Audience)
      .unsafeRunSync()
      .toOption
      .get
    (i.kind, i.issuerKey, i.config) shouldBe ((WorkloadKind.Gcp, "gcp", Json.obj()))
    code(
      sup.createWorkloadIssuer("acme", "again", "gcp", Json.obj(), None, Audience).unsafeRunSync()
    ) shouldBe "issuer_key_taken"
    code(
      sup
        .createWorkloadIssuer(
          "acme",
          "x",
          "gcp",
          Json.obj("projectId" -> Json.fromString("p")),
          None,
          Audience
        )
        .unsafeRunSync()
    ) shouldBe "invalid_config"
    sup
      .createWorkloadIssuer("globex", "corp-gcp", "gcp", Json.obj(), None, Audience)
      .unsafeRunSync()
      .isRight shouldBe true
    sup
      .createWorkloadMapping("acme", "corp-gcp", " 112233445566778899001 ", "alice")
      .unsafeRunSync()
      .toOption
      .get
      .mapping
      .subject shouldBe "112233445566778899001"
    code(
      sup
        .createWorkloadMapping("acme", "corp-gcp", "loader@acme.iam.gserviceaccount.com", "alice")
        .unsafeRunSync()
    ) shouldBe "invalid_subject"
  }

  it should "take an oidc issuer keyed by its URL, its URL and keys changing within that key" in {
    val (sup, _)                                     = fixture()
    def oidc(url: String, jwks: Option[Json] = None) =
      Json.fromFields(("issuerUrl" -> Json.fromString(url)) :: jwks.map("jwks" -> _).toList)
    val url  = "https://westeurope.oic.prod-aks.azure.com/t/u"
    val keys = ai.starlake.quack.edge.workload.JwtWorkloadVerifierSpec
      .jwksJson(ai.starlake.quack.edge.workload.JwtWorkloadVerifierSpec.Key)
    val i = sup
      .createWorkloadIssuer("acme", "aks", "oidc", oidc(url), None, Audience)
      .unsafeRunSync()
      .toOption
      .get
    (i.kind, i.issuerKey, i.oidcIssuerUrl, i.oidcJwks) shouldBe
      ((WorkloadKind.Oidc, s"oidc:$url", url, None))
    // The authority's case and one trailing '/' do not move the key (the scheme and the path's
    // case do: an uppercase scheme is refused, and a path is compared as written).
    val alike = "https://WestEurope.OIC.Prod-AKS.Azure.com/t/u"
    code(
      sup
        .createWorkloadIssuer("acme", "aks2", "oidc", oidc(alike + "/"), None, Audience)
        .unsafeRunSync()
    ) shouldBe "issuer_key_taken"
    // The URL the tokens carry (a trailing '/') and stored keys change within the same key.
    val fixed = sup
      .updateWorkloadIssuer("acme", "aks", Some(oidc(url + "/", Some(keys))), None, Audience)
      .unsafeRunSync()
      .toOption
      .get
    (fixed.issuerKey, fixed.oidcIssuerUrl, fixed.oidcJwks.isDefined) shouldBe
      ((s"oidc:$url", url + "/", true))
    code(
      sup
        .updateWorkloadIssuer("acme", "aks", Some(oidc("https://k8s.example.com")), None, Audience)
        .unsafeRunSync()
    ) shouldBe "issuer_key_fixed"
    sup
      .createWorkloadMapping("acme", "aks", " system:serviceaccount:etl:loader ", "alice")
      .unsafeRunSync()
      .toOption
      .get
      .mapping
      .subject shouldBe "system:serviceaccount:etl:loader"
  }

  "updateWorkloadIssuer" should "change regions within the partition and the audience" in {
    val (sup, _) = fixture()
    create(sup)
    val i = sup
      .updateWorkloadIssuer(
        "acme",
        "Corp-Aws",
        Some(regions("eu-west-3")),
        Some("x.example.com"),
        Audience
      )
      .unsafeRunSync()
      .toOption
      .get
    (i.awsRegions, i.audience) shouldBe ((List("eu-west-3"), Some("x.example.com")))
    sup.workloadIssuers("acme") shouldBe List(i)
    sup
      .updateWorkloadIssuer("acme", "corp-aws", None, Some(""), Audience)
      .unsafeRunSync()
      .toOption
      .get
      .audience shouldBe None
  }

  it should "refuse another partition, a cleared audience with none to fall back on, an unknown issuer" in {
    val (sup, _) = fixture()
    create(sup)
    code(
      sup
        .updateWorkloadIssuer("acme", "corp-aws", Some(regions("cn-north-1")), None, Audience)
        .unsafeRunSync()
    ) shouldBe
      "issuer_key_fixed"
    code(
      sup.updateWorkloadIssuer("acme", "corp-aws", None, Some(" "), None).unsafeRunSync()
    ) shouldBe
      "audience_required"
    code(
      sup.updateWorkloadIssuer("acme", "corp-aws", None, Some(" "), Some("")).unsafeRunSync()
    ) shouldBe
      "audience_required"
    code(sup.updateWorkloadIssuer("acme", "other", None, None, Audience).unsafeRunSync()) shouldBe
      "issuer_not_found"
  }

  "mappings" should "map a role of the tenant's issuer to a user of the tenant only" in {
    val (sup, store) = fixture()
    val i            = create(sup).toOption.get
    val v            = sup
      .createWorkloadMapping(
        "acme",
        "corp-aws",
        "arn:aws:iam::123456789012:role/etl/Loader",
        "alice"
      )
      .unsafeRunSync()
      .toOption
      .get
    (v.issuerName, v.username, v.mapping.subject) shouldBe
      (("corp-aws", "alice", "arn:aws:iam::123456789012:role/loader"))
    sup.findWorkloadMapping(i.id, v.mapping.subject) shouldBe Some(v.mapping)
    sup.workloadMappingLive(v.mapping.id, v.mapping.userId) shouldBe true
    sup.workloadMappingLive(v.mapping.id, "someone-else") shouldBe false
    sup.listWorkloadMappings("acme") shouldBe Right(List(v))
    code(
      sup
        .createWorkloadMapping("acme", "corp-aws", "arn:aws:iam::123456789012:role/loader", "alice")
        .unsafeRunSync()
    ) shouldBe
      "mapping_exists"
    List("gina", "root", "nobody").foreach(u =>
      withClue(u)(
        code(
          sup
            .createWorkloadMapping("acme", "corp-aws", "arn:aws:iam::123456789012:role/other", u)
            .unsafeRunSync()
        ) shouldBe
          "user_not_found"
      )
    )
    code(
      sup
        .createWorkloadMapping("acme", "corp-aws", "arn:aws-cn:iam::123456789012:role/x", "alice")
        .unsafeRunSync()
    ) shouldBe
      "invalid_subject"
    code(
      sup
        .createWorkloadMapping("acme", "other", "arn:aws:iam::123456789012:role/x", "alice")
        .unsafeRunSync()
    ) shouldBe
      "issuer_not_found"
    val gone = sup
      .deleteWorkloadMapping(
        "acme",
        "corp-aws",
        "arn:aws:sts::123456789012:assumed-role/LOADER/i-1"
      )
      .unsafeRunSync()
    gone.map(_.mapping.id) shouldBe Right(v.mapping.id)
    sup.workloadMappingLive(v.mapping.id, v.mapping.userId) shouldBe false
    code(
      sup
        .deleteWorkloadMapping("acme", "corp-aws", "arn:aws:iam::123456789012:role/loader")
        .unsafeRunSync()
    ) shouldBe
      "mapping_not_found"
    store.listWorkloadMappings("acme") shouldBe Nil
  }

  they should "stay within the tenant that names the issuer" in {
    val (sup, store) = fixture()
    create(sup)
    sup
      .createWorkloadIssuer("globex", "corp-aws", "aws", regions("us-east-1"), None, Audience)
      .unsafeRunSync()
      .isRight shouldBe true
    val role = "arn:aws:iam::123456789012:role/loader"
    val v    =
      sup.createWorkloadMapping("acme", "corp-aws", role, "alice").unsafeRunSync().toOption.get
    // globex's issuer of the same name reaches neither acme's user nor acme's mapping.
    code(sup.createWorkloadMapping("globex", "corp-aws", role, "alice").unsafeRunSync()) shouldBe
      "user_not_found"
    code(sup.deleteWorkloadMapping("globex", "corp-aws", role).unsafeRunSync()) shouldBe
      "mapping_not_found"
    sup.listWorkloadMappings("globex") shouldBe Right(Nil)
    store.listWorkloadMappings("acme") shouldBe List(v)
    sup.workloadMappingLive(v.mapping.id, v.mapping.userId) shouldBe true
    // An issuer of another tenant is not found by name either: acme's "china" issuer exists, and
    // a lookup across tenants would map one of its roles to globex's user.
    create(sup, name = "china", config = regions("cn-north-1")).isRight shouldBe true
    code(
      sup
        .createWorkloadMapping("globex", "china", "arn:aws-cn:iam::123456789012:role/x", "gina")
        .unsafeRunSync()
    ) shouldBe "issuer_not_found"
    sup.listWorkloadMappings("acme") shouldBe Right(List(v))
  }

  they should "move the tenant's policy version on create and on delete" in {
    val (sup, store) = fixture()
    create(sup)
    val role = "arn:aws:iam::123456789012:role/loader"
    // The store's version (the trigger's) and the one this replica publishes, which handles carry
    // and open sessions follow.
    def versions              = (store.policyVersions()("acme"), sup.policyVersions.current("acme"))
    val (stored0, published0) = versions
    sup.createWorkloadMapping("acme", "corp-aws", role, "alice").unsafeRunSync().isRight shouldBe
      true
    val (stored1, published1) = versions
    stored1 should be > stored0
    published1 should be > published0
    sup.deleteWorkloadMapping("acme", "corp-aws", role).unsafeRunSync().isRight shouldBe true
    val (stored2, published2) = versions
    stored2 should be > stored1
    published2 should be > published1
  }

  "deleteWorkloadIssuer" should "take its mappings with it and leave the cache in step" in {
    val (sup, store) = fixture()
    create(sup)
    sup
      .createWorkloadMapping("acme", "corp-aws", "arn:aws:iam::123456789012:role/loader", "alice")
      .unsafeRunSync()
    sup.deleteWorkloadIssuer("acme", "CORP-AWS").unsafeRunSync().map(_.name) shouldBe Right(
      "corp-aws"
    )
    sup.workloadIssuers("acme") shouldBe Nil
    store.listWorkloadMappings("acme") shouldBe Nil
    code(sup.deleteWorkloadIssuer("acme", "corp-aws").unsafeRunSync()) shouldBe "issuer_not_found"
  }

  "deleting the tenant" should "drop its issuers from the cache" in {
    val (sup, _) = fixture()
    create(sup)
    sup.deleteTenant("acme").unsafeRunSync()
    sup.workloadIssuers("acme") shouldBe Nil
  }
