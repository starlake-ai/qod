package ai.starlake.quack.ondemand.api

import ai.starlake.quack.edge.adapter.NodeLoadTracker
import ai.starlake.quack.edge.config.{WorkloadIdentityConfig, WorkloadPreset}
import ai.starlake.quack.edge.workload.{
  AwsWorkloadVerifier,
  AwsWorkloadVerifierSpec,
  JwtWorkloadVerifierSpec,
  WorkloadCategory,
  WorkloadDirectory,
  WorkloadSignIn
}
import ai.starlake.quack.model.Tenant
import ai.starlake.quack.ondemand.PoolSupervisor
import ai.starlake.quack.ondemand.auth.SessionScope
import ai.starlake.quack.ondemand.runtime.testkit.{LogCapture, StubQuackBackend}
import ai.starlake.quack.ondemand.state.InMemoryControlPlaneStore
import ai.starlake.quack.ondemand.telemetry.testkit.RecordingTelemetryStore
import ai.starlake.quack.ondemand.telemetry.{AuditActions, AuditRecorder, WorkloadAudit}
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import com.typesafe.config.ConfigFactory
import io.circe.Json
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import sttp.model.StatusCode

import java.net.http.HttpRequest
import java.util.concurrent.atomic.AtomicInteger

class WorkloadIdentityHandlersSpec extends AnyFlatSpec with Matchers:
  import AwsWorkloadVerifierSpec.*

  private val Regions = Json.obj("regions" -> Json.arr(Json.fromString(Region)))

  private final class Fixture(
      audience: String = Audience,
      sts: HttpRequest => Either[String, (Int, String)] = stsAnswering(identity())
  ):
    val store = new InMemoryControlPlaneStore()
    val sup   = new PoolSupervisor(StubQuackBackend.noop(), new NodeLoadTracker, store)
    sup.restore()
    List("acme", "globex").foreach(t => sup.createTenant(Tenant(t)).unsafeRunSync())
    store.upsertUserWithHash(Some("acme"), "alice", "x", "user")
    store.upsertUserWithHash(Some("globex"), "gina", "x", "user")
    val config = WorkloadIdentityConfig.default.copy(
      audience = audience,
      awsRegions = "us-east-1,eu-west-3",
      presets = List(
        WorkloadPreset(
          "corp-aws",
          "aws",
          ConfigFactory.parseString("""regions = ["us-east-1"]""").root(),
          None
        )
      )
    )
    val stsCalls  = new AtomicInteger()
    val telemetry = new RecordingTelemetryStore
    val signIn    = new WorkloadSignIn(
      config,
      WorkloadDirectory(sup),
      new AwsWorkloadVerifier(
        Now,
        request =>
          stsCalls.incrementAndGet()
          sts(request)
      ),
      JwtWorkloadVerifierSpec.noKeys(),
      tlsEnabled = true,
      WorkloadAudit.noop
    )
    val h =
      new WorkloadIdentityHandlers(sup, config, signIn, new AuditRecorder(telemetry, _ => None))

    def createIssuer(
        scope: SessionScope.Resolver,
        tenant: String = "acme",
        audience: Option[String] = None
    ) =
      h.createIssuer(
        WorkloadIssuerCreateRequest(tenant, "corp-aws", "aws", Regions, audience),
        None
      )(
        scope
      ).unsafeRunSync()

    /** (action, outcome, tenant, target, detail) of every audit row, in order. */
    def audited =
      telemetry.events.toList.map(e => (e.action, e.outcome, e.tenant, e.target, e.detail))

  private val Su: SessionScope.Resolver        = _ => SessionScope.Superuser
  private val AcmeAdmin: SessionScope.Resolver = _ => SessionScope(false, Set("acme"))
  private val NoGrant: SessionScope.Resolver   = _ => SessionScope.NoAccess
  // A tenant user's session holds no admin grant (AuthHandlers.mintSessionFor); a staff session's
  // scope is built from its row: never a tenant, only platform permissions.
  private val TenantUser: SessionScope.Resolver = _ => SessionScope(false, Set.empty)
  private val Staff: SessionScope.Resolver      =
    _ => SessionScope(false, Set.empty, Set("hosted.tenant.read"))

  private def error[A](r: Either[(StatusCode, ErrorResponse), A]) =
    r.left.map((s, e) => (s, e.error))

  "issuers" should "be created and listed by the tenant's admin, with the deployment's defaults" in {
    val f = new Fixture
    val i = f.createIssuer(AcmeAdmin).toOption.get.issuer
    (i.name, i.kind, i.issuerKey, i.audience, i.effectiveAudience) shouldBe
      (("corp-aws", "aws", "aws:aws", None, Some(Audience)))
    val listed =
      f.h
        .listIssuers(WorkloadIssuerListRequest("acme"), None)(AcmeAdmin)
        .unsafeRunSync()
        .toOption
        .get
    listed.issuers.map(_.name) shouldBe List("corp-aws")
    listed.defaults shouldBe WorkloadDefaultsDto(
      enabled = true,
      audience = Some(Audience),
      awsRegions = List("us-east-1", "eu-west-3"),
      presets = List(WorkloadPresetDto("corp-aws", "aws", Regions, None)),
      kinds = List("aws", "azure", "gcp", "oidc")
    )
  }

  it should "create an Azure issuer for its Entra tenant" in {
    val f   = new Fixture
    val tid = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
    val i   = f.h
      .createIssuer(
        WorkloadIssuerCreateRequest(
          "acme",
          "corp-azure",
          "azure",
          Json.obj("entraTenantId" -> Json.fromString(tid)),
          Some("api://warehouse.example.com")
        ),
        None
      )(AcmeAdmin)
      .unsafeRunSync()
      .toOption
      .get
      .issuer
    (i.kind, i.issuerKey, i.effectiveAudience) shouldBe
      (("azure", s"azure:$tid", Some("api://warehouse.example.com")))
  }

  it should "create a gcp issuer on the deployment's audience" in {
    val f = new Fixture
    val i = f.h
      .createIssuer(WorkloadIssuerCreateRequest("acme", "corp-gcp", "gcp", Json.obj(), None), None)(
        AcmeAdmin
      )
      .unsafeRunSync()
      .toOption
      .get
      .issuer
    (i.kind, i.issuerKey, i.audience, i.effectiveAudience) shouldBe
      (("gcp", "gcp", None, Some(Audience)))
  }

  it should "stay within the caller's tenant" in {
    val f = new Fixture
    error(f.createIssuer(AcmeAdmin, tenant = "globex")) shouldBe
      Left((StatusCode.Forbidden, "tenant_forbidden"))
    error(f.createIssuer(NoGrant)).isLeft shouldBe true
    error(
      f.h.listIssuers(WorkloadIssuerListRequest("globex"), None)(AcmeAdmin).unsafeRunSync()
    ) shouldBe
      Left((StatusCode.Forbidden, "tenant_forbidden"))
  }

  it should "answer the supervisor's refusals with their codes" in {
    error(new Fixture(audience = "").createIssuer(Su)) shouldBe
      Left((StatusCode.BadRequest, "audience_required"))
    val f = new Fixture
    f.createIssuer(Su).isRight shouldBe true
    error(f.createIssuer(Su)) shouldBe Left((StatusCode.Conflict, "issuer_exists"))
    error(f.createIssuer(Su, tenant = "nope")) shouldBe Left((StatusCode.NotFound, "not_found"))
    error(
      f.h
        .createIssuer(WorkloadIssuerCreateRequest("acme", "oi", "ldap", Json.obj(), None), None)(
          Su
        )
        .unsafeRunSync()
    ) shouldBe Left((StatusCode.BadRequest, "invalid_kind"))
    error(
      f.h
        .updateIssuer(
          WorkloadIssuerUpdateRequest(
            "acme",
            "corp-aws",
            Some(Json.obj("regions" -> Json.arr(Json.fromString("cn-north-1")))),
            None
          ),
          None
        )(Su)
        .unsafeRunSync()
    ) shouldBe Left((StatusCode.BadRequest, "issuer_key_fixed"))
  }

  it should "be held to the deployment's audience on create and on update" in {
    // The handler hands the supervisor QOD_WORKLOAD_AUDIENCE: with one, an issuer needs none of
    // its own and may clear its own; with none, it needs its own and may not clear it.
    val withDeployment = new Fixture
    withDeployment.createIssuer(Su, audience = Some("own.example.com")).isRight shouldBe true
    withDeployment.h
      .updateIssuer(WorkloadIssuerUpdateRequest("acme", "corp-aws", None, Some("")), None)(Su)
      .unsafeRunSync()
      .map(r => (r.issuer.audience, r.issuer.effectiveAudience)) shouldBe Right(
      (None, Some(Audience))
    )
    val without = new Fixture(audience = "")
    val own     = without.createIssuer(Su, audience = Some("own.example.com")).toOption.get.issuer
    (own.audience, own.effectiveAudience) shouldBe
      ((Some("own.example.com"), Some("own.example.com")))
    error(
      without.h
        .updateIssuer(WorkloadIssuerUpdateRequest("acme", "corp-aws", None, Some("")), None)(Su)
        .unsafeRunSync()
    ) shouldBe Left((StatusCode.BadRequest, "audience_required"))
  }

  "mappings" should "be created, listed by issuer and removed" in {
    val f = new Fixture
    f.createIssuer(AcmeAdmin)
    val m = f.h
      .createMapping(
        WorkloadMappingCreateRequest(
          "acme",
          "corp-aws",
          "arn:aws:iam::123456789012:role/ExampleReader",
          "alice"
        ),
        None
      )(AcmeAdmin)
      .unsafeRunSync()
      .toOption
      .get
      .mapping
    (m.issuer, m.subject, m.user) shouldBe (("corp-aws", Subject, "alice"))
    f.h
      .listMappings(WorkloadMappingListRequest("acme", Some("CORP-AWS")), None)(AcmeAdmin)
      .unsafeRunSync()
      .map(_.mappings.map(_.id)) shouldBe Right(List(m.id))
    f.h
      .listMappings(WorkloadMappingListRequest("acme", Some("other")), None)(AcmeAdmin)
      .unsafeRunSync()
      .map(_.mappings) shouldBe Right(Nil)
    // gina is a user of globex: not a user of acme.
    error(
      f.h
        .createMapping(WorkloadMappingCreateRequest("acme", "corp-aws", Subject, "gina"), None)(
          AcmeAdmin
        )
        .unsafeRunSync()
    ) shouldBe Left((StatusCode.NotFound, "user_not_found"))
    f.h
      .deleteMapping(WorkloadMappingDeleteRequest("acme", "corp-aws", Subject), None)(AcmeAdmin)
      .unsafeRunSync()
      .map(_.mapping.id) shouldBe Right(m.id)
  }

  "check" should "explain a proof's outcome without opening a session" in {
    val f = new Fixture
    f.createIssuer(AcmeAdmin)
    val unmapped =
      f.h.check(WorkloadCheckRequest("acme", proof()), None)(AcmeAdmin).unsafeRunSync().toOption.get
    (unmapped.ok, unmapped.reason, unmapped.subject, unmapped.caller) shouldBe
      ((false, Some(WorkloadCategory.NoMapping), Some(Subject), Some(CallerArn)))
    unmapped.explanation shouldBe Some(WorkloadCategory.explain(WorkloadCategory.NoMapping))
    f.h
      .createMapping(WorkloadMappingCreateRequest("acme", "corp-aws", Subject, "alice"), None)(
        AcmeAdmin
      )
      .unsafeRunSync()
    val ok = f.h
      .check(WorkloadCheckRequest("acme", s"Bearer ${proof()}"), None)(AcmeAdmin)
      .unsafeRunSync()
      .toOption
      .get
    (ok.ok, ok.reason, ok.user) shouldBe ((true, None, Some("alice")))
    error(
      f.h.check(WorkloadCheckRequest("globex", proof()), None)(AcmeAdmin).unsafeRunSync()
    ) shouldBe
      Left((StatusCode.Forbidden, "tenant_forbidden"))
  }

  it should "never record, log or answer the proof" in {
    val secrets = List(
      proof(),
      proof().stripPrefix(AwsWorkloadVerifier.Prefix),
      Query,
      "example%2B%2F%3D",
      "example+/=",
      "a" * 64,
      "EXAMPLEACCESSKEY0001"
    )
    val answering: List[HttpRequest => Either[String, (Int, String)]] =
      List(stsAnswering(identity()), _ => Right(403 -> "no"), _ => Left("down"))
    val (answers, log) = LogCapture.logged("ai.starlake.quack") {
      answering.flatMap { sts =>
        val f = new Fixture(sts = sts)
        f.createIssuer(AcmeAdmin)
        val checked = List(
          f.h.check(WorkloadCheckRequest("acme", s"Bearer ${proof()}"), None)(AcmeAdmin),
          f.h.check(WorkloadCheckRequest("globex", proof()), None)(AcmeAdmin)
        ).map(_.unsafeRunSync().toString)
        checked ++ f.telemetry.events.map(_.toString)
      }
    }
    // The request itself too, should anything print it.
    val texts = WorkloadCheckRequest("acme", s"Bearer ${proof()}").toString :: answers
    // The STS outage is logged (WARN), so the capture saw what the check logs.
    log should not be empty
    for
      text   <- texts ++ log.map(_.getFormattedMessage)
      secret <- secrets
    do withClue(s"${secret.take(20)} in $text")(text should not include secret)
  }

  "every route" should "refuse a caller who does not administer the tenant, before the store or STS" in {
    val f = new Fixture
    // globex holds an issuer and a mapping that a call slipping past the gate would reach.
    f.createIssuer(Su, tenant = "globex").isRight shouldBe true
    f.h
      .createMapping(WorkloadMappingCreateRequest("globex", "corp-aws", Subject, "gina"), None)(Su)
      .unsafeRunSync()
      .isRight shouldBe true
    val issuersBefore  = f.sup.listWorkloadIssuers("globex")
    val mappingsBefore = f.sup.listWorkloadMappings("globex")
    val rowsBefore     = f.telemetry.events.size
    type Call = SessionScope.Resolver => IO[Either[(StatusCode, ErrorResponse), Any]]
    def routes(tenant: String): List[(String, Call)] =
      List[(String, Call)](
        ("issuer/list", s => f.h.listIssuers(WorkloadIssuerListRequest(tenant), None)(s)),
        (
          "issuer/create",
          s =>
            f.h.createIssuer(WorkloadIssuerCreateRequest(tenant, "other", "aws", Regions), None)(s)
        ),
        (
          "issuer/update",
          s =>
            f.h.updateIssuer(
              WorkloadIssuerUpdateRequest(tenant, "corp-aws", None, Some("x.example.com")),
              None
            )(s)
        ),
        (
          "issuer/delete",
          s => f.h.deleteIssuer(WorkloadIssuerDeleteRequest(tenant, "corp-aws"), None)(s)
        ),
        ("mapping/list", s => f.h.listMappings(WorkloadMappingListRequest(tenant), None)(s)),
        (
          "mapping/create",
          s =>
            f.h.createMapping(
              WorkloadMappingCreateRequest(
                tenant,
                "corp-aws",
                Subject.replace("reader", "x"),
                "gina"
              ),
              None
            )(s)
        ),
        (
          "mapping/delete",
          s => f.h.deleteMapping(WorkloadMappingDeleteRequest(tenant, "corp-aws", Subject), None)(s)
        ),
        ("check", s => f.h.check(WorkloadCheckRequest(tenant, proof()), None)(s))
      )
    val callers = List(
      ("acme's admin", AcmeAdmin, "globex"),
      ("a tenant user", TenantUser, "globex"),
      ("a tenant user", TenantUser, "acme"),
      ("staff", Staff, "globex"),
      ("staff", Staff, "acme"),
      ("no credential", NoGrant, "globex")
    )
    for
      (who, scope, tenant) <- callers
      (route, call)        <- routes(tenant)
    do
      withClue(s"$who on $route of $tenant: ") {
        error(call(scope).unsafeRunSync()) shouldBe Left((StatusCode.Forbidden, "tenant_forbidden"))
      }
    f.stsCalls.get shouldBe 0
    f.sup.listWorkloadIssuers("globex") shouldBe issuersBefore
    f.sup.listWorkloadMappings("globex") shouldBe mappingsBefore
    // One denied row per refused write and per refused check; a refused list writes none.
    val denied = f.telemetry.events.drop(rowsBefore).toList
    denied.map(_.outcome).distinct shouldBe List("denied")
    denied.size shouldBe callers.size * 6
  }

  "the audit" should "record every write, a refusal of the supervisor's included" in {
    val f = new Fixture
    f.createIssuer(AcmeAdmin)
    f.createIssuer(AcmeAdmin)
    f.createIssuer(AcmeAdmin, tenant = "globex")
    f.h
      .updateIssuer(
        WorkloadIssuerUpdateRequest("acme", "corp-aws", None, Some("x.example.com")),
        None
      )(
        AcmeAdmin
      )
      .unsafeRunSync()
    f.h.listIssuers(WorkloadIssuerListRequest("acme"), None)(AcmeAdmin).unsafeRunSync()
    f.h
      .createMapping(WorkloadMappingCreateRequest("acme", "corp-aws", Subject, "alice"), None)(
        AcmeAdmin
      )
      .unsafeRunSync()
    f.h
      .createMapping(WorkloadMappingCreateRequest("acme", "corp-aws", Subject, "alice"), None)(
        AcmeAdmin
      )
      .unsafeRunSync()
    f.h.listMappings(WorkloadMappingListRequest("acme"), None)(AcmeAdmin).unsafeRunSync()
    f.h.check(WorkloadCheckRequest("acme", proof()), None)(AcmeAdmin).unsafeRunSync()
    f.h
      .deleteMapping(WorkloadMappingDeleteRequest("acme", "corp-aws", Subject), None)(AcmeAdmin)
      .unsafeRunSync()
    f.h
      .deleteMapping(WorkloadMappingDeleteRequest("acme", "corp-aws", Subject), None)(AcmeAdmin)
      .unsafeRunSync()
    f.h
      .deleteIssuer(WorkloadIssuerDeleteRequest("acme", "corp-aws"), None)(AcmeAdmin)
      .unsafeRunSync()
    f.h
      .deleteIssuer(WorkloadIssuerDeleteRequest("acme", "corp-aws"), None)(AcmeAdmin)
      .unsafeRunSync()
    val acme   = Some("acme")
    val issuer = Some("corp-aws")
    val map    = Map("issuer" -> "corp-aws", "user" -> "alice")
    f.audited shouldBe List(
      (AuditActions.TenantWorkloadIssuerCreate, "ok", acme, issuer, Map("kind" -> "aws")),
      (
        AuditActions.TenantWorkloadIssuerCreate,
        "denied",
        acme,
        issuer,
        Map("kind" -> "aws", "reason" -> "issuer_exists")
      ),
      (AuditActions.TenantWorkloadIssuerCreate, "denied", Some("globex"), None, Map.empty),
      (AuditActions.TenantWorkloadIssuerUpdate, "ok", acme, issuer, Map.empty),
      (AuditActions.TenantWorkloadMappingCreate, "ok", acme, Some(Subject), map),
      (
        AuditActions.TenantWorkloadMappingCreate,
        "denied",
        acme,
        Some(Subject),
        map + ("reason" -> "mapping_exists")
      ),
      (AuditActions.TenantWorkloadCheck, "ok", acme, issuer, Map("result" -> "ok")),
      (AuditActions.TenantWorkloadMappingDelete, "ok", acme, Some(Subject), map),
      (
        AuditActions.TenantWorkloadMappingDelete,
        "denied",
        acme,
        Some(Subject),
        Map("issuer" -> "corp-aws", "reason" -> "mapping_not_found")
      ),
      (AuditActions.TenantWorkloadIssuerDelete, "ok", acme, issuer, Map.empty),
      (
        AuditActions.TenantWorkloadIssuerDelete,
        "denied",
        acme,
        issuer,
        Map("reason" -> "issuer_not_found")
      )
    )
  }

  it should "record a superuser's write under the tenant's id" in {
    val f = new Fixture
    f.createIssuer(Su, tenant = "ACME").isRight shouldBe true
    f.audited.map(_._3) shouldBe List(Some("acme"))
  }
