package ai.starlake.quack.edge.workload

import ai.starlake.quack.edge.BoundedHttp
import ai.starlake.quack.edge.config.WorkloadIdentityConfig
import ai.starlake.quack.model.{WorkloadIssuer, WorkloadKind, WorkloadMapping}
import ai.starlake.quack.ondemand.runtime.testkit.LogCapture
import ai.starlake.quack.ondemand.state.RbacUser
import ai.starlake.quack.ondemand.telemetry.{
  AuditEvent,
  AuditRateLimiter,
  HandshakeAudit,
  WorkloadAudit
}
import ch.qos.logback.classic.Level
import io.circe.Json
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.net.http.HttpRequest
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import scala.jdk.CollectionConverters.*

class WorkloadSignInSpec extends AnyFlatSpec with Matchers:
  import AwsWorkloadVerifierSpec.*

  private val Issuer = WorkloadIssuer(
    "1" * 32,
    "acme",
    "corp-aws",
    WorkloadKind.Aws,
    Json.obj("regions" -> Json.arr(Json.fromString(Region))),
    "aws:aws",
    None,
    0L,
    0L
  )
  private val Alice   = RbacUser("u-alice", Some("acme"), "alice", "user")
  private val Mapping = WorkloadMapping("2" * 32, Issuer.id, Alice.id, Subject, 0L)

  private val Jwt = JwtWorkloadVerifierSpec
  // The issuer's own audience: Azure tokens name the resource app, never the deployment's host.
  private val AzureIssuer  = Jwt.azureIssuer(audience = Some(Jwt.Audience))
  private val AzureMapping = WorkloadMapping("4" * 32, AzureIssuer.id, Alice.id, Jwt.Oid, 0L)
  private def azureDir(mappings: List[WorkloadMapping] = List(Mapping, AzureMapping)) =
    Dir(issuerRows = List(Issuer, AzureIssuer), mappingRows = mappings)

  // No audience of its own: Google mints a token for any audience, so the deployment's applies.
  private val GcpIssuer  = Jwt.gcpIssuer()
  private val GcpMapping = WorkloadMapping("5" * 32, GcpIssuer.id, Alice.id, Jwt.GcpUniqueId, 0L)
  private def gcpDir(mappings: List[WorkloadMapping] = List(Mapping, GcpMapping)) =
    Dir(issuerRows = List(Issuer, GcpIssuer), mappingRows = mappings)
  private def gcpProof(c: com.nimbusds.jwt.JWTClaimsSet = Jwt.gcpClaims(aud = List(Audience))) =
    Jwt.proof(c)

  // No audience of its own: a projected token names the deployment's.
  private val OidcIssuer  = Jwt.oidcIssuer()
  private val OidcMapping = WorkloadMapping("6" * 32, OidcIssuer.id, Alice.id, Jwt.K8sSubject, 0L)
  private def oidcDir(mappings: List[WorkloadMapping] = List(Mapping, OidcMapping)) =
    Dir(issuerRows = List(Issuer, OidcIssuer), mappingRows = mappings)
  private def oidcProof(c: com.nimbusds.jwt.JWTClaimsSet = Jwt.k8sClaims(aud = List(Audience))) =
    Jwt.proof(c)
  private def oidcKeys() = new Jwt.Keys(documents = Map(Jwt.K8sDiscovery -> Jwt.discovery()))

  private final class Dir(
      issuerRows: List[WorkloadIssuer] = List(Issuer),
      mappingRows: List[WorkloadMapping] = List(Mapping),
      userRows: List[RbacUser] = List(Alice)
  ) extends WorkloadDirectory:
    def tenantId(name: String) =
      Option.when(Set("acme", "globex")(name.toLowerCase))(name.toLowerCase)
    def issuers(tenantId: String)                  = issuerRows.filter(_.tenantId == tenantId)
    def mapping(issuerId: String, subject: String) =
      mappingRows.find(m => m.issuerId == issuerId && m.subject == subject)
    def mappingLive(mappingId: String, userId: String) =
      mappingRows.exists(m => m.id == mappingId && m.userId == userId)
    def user(userId: String) = userRows.find(_.id == userId)

  private def signIn(
      dir: WorkloadDirectory = Dir(),
      config: WorkloadIdentityConfig = WorkloadIdentityConfig.default.copy(audience = Audience),
      sts: HttpRequest => Either[String, (Int, String)] = stsAnswering(identity()),
      keys: JwtWorkloadVerifierSpec.Keys = new JwtWorkloadVerifierSpec.Keys(),
      tls: Boolean = true,
      events: ConcurrentLinkedQueue[AuditEvent] = new ConcurrentLinkedQueue()
  ) =
    new WorkloadSignIn(
      config,
      dir,
      new AwsWorkloadVerifier(Now, sts),
      JwtWorkloadVerifierSpec.verifier(keys),
      tls,
      new WorkloadAudit(events.add(_), new AuditRateLimiter())
    )

  private val calls                                                  = new AtomicInteger()
  private val counting: HttpRequest => Either[String, (Int, String)] = request => {
    calls.incrementAndGet()
    Right(200 -> identity())
  }

  private def category(s: WorkloadSignIn, p: String = proof(), tenant: String = "acme") =
    s.signIn(p, Some(tenant), Some("sales"), superuser = false) match
      case Left(WorkloadRefusal.Credential(c)) => c
      case other                               => fail(other.toString)

  private val LoggerName = classOf[WorkloadSignIn].getName

  "signIn" should "check the request before the proof, in order, with no STS call" in {
    calls.set(0)
    def run(
        s: WorkloadSignIn,
        tenant: Option[String] = Some("acme"),
        pool: Option[String] = Some("sales"),
        su: Boolean = false
    ) =
      s.signIn(proof(), tenant, pool, su)
    run(
      signIn(config = WorkloadIdentityConfig.default.copy(enabled = false), sts = counting)
    ) shouldBe
      Left(
        WorkloadRefusal.Request(WorkloadSignIn.DisabledMessage, HandshakeAudit.InvalidCredentials)
      )
    run(signIn(tls = false, sts = counting)) shouldBe
      Left(WorkloadRefusal.Request(WorkloadSignIn.NeedsTls, HandshakeAudit.InvalidCredentials))
    run(signIn(sts = counting), su = true) shouldBe
      Left(
        WorkloadRefusal.Request(WorkloadSignIn.NotForSuperusers, HandshakeAudit.InvalidCredentials)
      )
    run(signIn(sts = counting), tenant = Some(" ")) shouldBe
      Left(WorkloadRefusal.Request(WorkloadSignIn.NoTenant, HandshakeAudit.UnknownTarget))
    run(signIn(sts = counting), pool = None) shouldBe
      Left(WorkloadRefusal.Request(WorkloadSignIn.NoPool, HandshakeAudit.UnknownTarget))
    calls.get() shouldBe 0
  }

  it should "sign in the mapped user, sending the deployment's audience" in {
    var sent = ""
    val s    = signIn(sts = request => {
      sent = request.headers().firstValue(AwsWorkloadVerifier.AudienceHeader).orElseThrow()
      Right(200 -> identity())
    })
    s.signIn(proof(), Some("ACME"), Some(" sales "), superuser = false) shouldBe
      Right((WorkloadIdentity(Issuer, Subject, CallerArn, Mapping, Alice), "sales"))
    sent shouldBe Audience
  }

  it should "prefer the issuer's own audience" in {
    var sent = ""
    val own  = Issuer.copy(audience = Some("own.example.com"))
    signIn(
      dir = Dir(issuerRows = List(own)),
      sts = request => {
        sent = request.headers().firstValue(AwsWorkloadVerifier.AudienceHeader).orElseThrow()
        Right(200 -> identity())
      }
    ).signIn(proof(), Some("acme"), Some("sales"), superuser = false).isRight shouldBe true
    sent shouldBe "own.example.com"
  }

  it should "refuse every credential failure as one category, the STS call only once the issuer allows it" in {
    calls.set(0)
    category(signIn(sts = counting), tenant = "globex") shouldBe WorkloadCategory.UnknownIssuer
    category(signIn(sts = counting), tenant = "nope") shouldBe WorkloadCategory.UnknownIssuer
    category(
      signIn(sts = counting),
      p = proof(Query.replace("%2Fus-east-1%2F", "%2Fus-west-2%2F"))
    ) shouldBe
      WorkloadCategory.RegionNotAllowed
    category(signIn(sts = counting, config = WorkloadIdentityConfig.default)) shouldBe
      WorkloadCategory.NoAudience
    category(signIn(sts = counting), p = "qod_wi_v1_jwt_x") shouldBe WorkloadCategory.MalformedProof
    calls.get() shouldBe 0
    category(signIn(sts = _ => Right(403 -> "no"))) shouldBe WorkloadCategory.RejectedBySts
    category(signIn(dir = Dir(mappingRows = Nil))) shouldBe WorkloadCategory.NoMapping
    category(signIn(dir = Dir(userRows = List(Alice.copy(tenant = Some("globex")))))) shouldBe
      WorkloadCategory.NoMapping
  }

  it should "answer an STS outage as unavailable" in {
    signIn(sts = _ => Left("connect timed out"))
      .signIn(proof(), Some("acme"), Some("sales"), superuser = false) shouldBe
      Left(WorkloadRefusal.Unavailable(WorkloadSignIn.UnavailableMessage))
  }

  it should "hold the proof's region to the issuer's own regions before any STS call" in {
    calls.set(0)
    // botocore's aws pattern places us-zz-9, so readProof lets it through: only the issuer's
    // list keeps it from becoming an STS host name to look up.
    category(
      signIn(sts = counting),
      p = proof(Query.replace("%2Fus-east-1%2F", "%2Fus-zz-9%2F"))
    ) shouldBe
      WorkloadCategory.RegionNotAllowed
    // A stored config that cannot be read lists no region, whatever the deployment suggests.
    val unreadable = Issuer.copy(config = Json.obj("regions" -> Json.fromString(Region)))
    unreadable.awsRegions shouldBe Nil
    category(
      signIn(
        dir = Dir(issuerRows = List(unreadable)),
        config = WorkloadIdentityConfig.default.copy(audience = Audience, awsRegions = Region),
        sts = counting
      )
    ) shouldBe WorkloadCategory.RegionNotAllowed
    calls.get() shouldBe 0
  }

  it should "count a blank audience as none" in {
    calls.set(0)
    val blank = Issuer.copy(audience = Some("  "))
    category(
      signIn(
        dir = Dir(issuerRows = List(blank)),
        config = WorkloadIdentityConfig.default.copy(audience = " "),
        sts = counting
      )
    ) shouldBe WorkloadCategory.NoAudience
    calls.get() shouldBe 0
    var sent = ""
    signIn(
      dir = Dir(issuerRows = List(blank)),
      sts = request => {
        sent = request.headers().firstValue(AwsWorkloadVerifier.AudienceHeader).orElseThrow()
        Right(200 -> identity())
      }
    ).signIn(proof(), Some("acme"), Some("sales"), superuser = false).isRight shouldBe true
    sent shouldBe Audience
  }

  it should "sign in only a user of the issuer's own tenant" in {
    List(
      Alice.copy(tenant = Some("globex")),
      Alice.copy(tenant = None, kind = "admin"),
      Alice.copy(tenant = None, kind = "staff")
    ).foreach { u =>
      withClue(u) {
        category(signIn(dir = Dir(userRows = List(u)))) shouldBe WorkloadCategory.NoMapping
        signIn(dir = Dir(userRows = List(u))).check("acme", proof()).category shouldBe
          Some(WorkloadCategory.NoMapping)
      }
    }
    category(signIn(dir = Dir(userRows = Nil))) shouldBe WorkloadCategory.NoMapping
  }

  it should "use only an issuer of the tenant it read, whatever the directory answers" in {
    val inner = Dir()
    val stray = new WorkloadDirectory:
      def tenantId(name: String)                         = inner.tenantId(name)
      def issuers(tenantId: String)                      = List(Issuer.copy(tenantId = "globex"))
      def mapping(issuerId: String, subject: String)     = inner.mapping(issuerId, subject)
      def mappingLive(mappingId: String, userId: String) = inner.mappingLive(mappingId, userId)
      def user(userId: String)                           = inner.user(userId)
    calls.set(0)
    category(signIn(dir = stray, sts = counting)) shouldBe WorkloadCategory.UnknownIssuer
    calls.get() shouldBe 0
  }

  it should "look the tenant up by its header once, then read by the tenant's id" in {
    val asked = new ConcurrentLinkedQueue[String]()
    val inner = Dir()
    val dir   = new WorkloadDirectory:
      def tenantId(name: String) =
        asked.add(s"tenant:$name")
        Option.when(name == "Acme Corp")("acme")
      def issuers(tenantId: String) =
        asked.add(s"issuers:$tenantId")
        inner.issuers(tenantId)
      def mapping(issuerId: String, subject: String)     = inner.mapping(issuerId, subject)
      def mappingLive(mappingId: String, userId: String) = inner.mappingLive(mappingId, userId)
      def user(userId: String)                           = inner.user(userId)
    signIn(dir = dir).signIn(
      proof(),
      Some(" Acme Corp "),
      Some("sales"),
      superuser = false
    ) shouldBe
      Right((WorkloadIdentity(Issuer, Subject, CallerArn, Mapping, Alice), "sales"))
    asked.toArray.toList shouldBe List("tenant:Acme Corp", "issuers:acme")
  }

  it should "hand a disabled user on to the pool gate, which refuses it" in {
    // Spec section 6, step 3: authorizeHandshakeDetailed checks that the user is enabled.
    val off = Alice.copy(enabled = false)
    signIn(dir = Dir(userRows = List(off)))
      .signIn(proof(), Some("acme"), Some("sales"), superuser = false) shouldBe
      Right((WorkloadIdentity(Issuer, Subject, CallerArn, Mapping, off), "sales"))
  }

  it should "log an STS outage at WARN, and a full exchange pool at DEBUG only" in {
    def run(sts: HttpRequest => Either[String, (Int, String)]) =
      LogCapture.logged(LoggerName)(
        signIn(sts = sts).signIn(proof(), Some("acme"), Some("sales"), superuser = false)
      )
    val unavailable     = Left(WorkloadRefusal.Unavailable(WorkloadSignIn.UnavailableMessage))
    val (busy, busyLog) = run(_ => Left(BoundedHttp.Busy))
    busy shouldBe unavailable
    busyLog.map(_.getLevel) shouldBe List(Level.DEBUG)
    val (down, downLog) = run(_ => Left("connect timed out"))
    down shouldBe unavailable
    downLog.map(e => (e.getLevel, e.getFormattedMessage)) shouldBe
      List((Level.WARN, "workload identity: the cloud did not answer: connect timed out"))
    val (throttled, throttledLog) = run(_ => Right(429 -> ""))
    throttled shouldBe unavailable
    throttledLog.map(_.getLevel) shouldBe List(Level.WARN)
    val (checked, checkLog) = LogCapture.logged(LoggerName)(
      signIn(sts = _ => Left(BoundedHttp.Busy)).check("acme", proof())
    )
    checked.category shouldBe Some(WorkloadCategory.StsUnavailable)
    checkLog.map(_.getLevel) shouldBe List(Level.DEBUG)
  }

  it should "log a refusal's tenant header with no line break" in {
    val (result, log) = LogCapture.logged(LoggerName)(
      signIn().signIn(proof(), Some("acme\ninjected"), Some("sales"), superuser = false)
    )
    result shouldBe Left(WorkloadRefusal.Credential(WorkloadCategory.UnknownIssuer))
    log.map(_.getLevel) shouldBe List(Level.DEBUG)
    log.map(_.getFormattedMessage).foreach(_ should not include "\n")
  }

  it should "never log or answer its proof, token or signature" in {
    val secrets = List(
      proof(),
      proof().stripPrefix(AwsWorkloadVerifier.Prefix),
      Query,
      "example%2B%2F%3D",
      "example+/=",
      "a" * 64,
      "EXAMPLEACCESSKEY0001"
    )
    val (answers, log) = LogCapture.logged(LoggerName) {
      List(
        signIn(),
        signIn(dir = Dir(mappingRows = Nil)),
        signIn(sts = _ => Right(403 -> "no")),
        signIn(sts = _ => Left("down")),
        signIn(sts = _ => Left(BoundedHttp.Busy)),
        signIn(config = WorkloadIdentityConfig.default)
      ).flatMap(s =>
        List(
          s.signIn(proof(), Some("acme"), Some("sales"), superuser = false).toString,
          s.check("acme", "Bearer " + proof()).toString
        )
      )
    }
    log should not be empty
    for
      text   <- answers ++ log.map(_.getFormattedMessage)
      secret <- secrets
    do withClue(s"${secret.take(20)} in $text")(text should not include secret)
  }

  "check" should "explain each outcome to a tenant admin" in {
    val s = signIn()
    s.check("acme", "Bearer " + proof()) shouldBe
      WorkloadCheck(
        None,
        Some("corp-aws"),
        Some(Subject),
        Some(CallerArn),
        Some("alice"),
        Some(Mapping.id)
      )
    s.check("acme", proof()).ok shouldBe true
    signIn(dir = Dir(userRows = List(Alice.copy(enabled = false))))
      .check("acme", proof())
      .category shouldBe
      Some(WorkloadCategory.UserDisabled)
    signIn(dir = Dir(mappingRows = Nil)).check("acme", proof()) shouldBe
      WorkloadCheck(
        Some(WorkloadCategory.NoMapping),
        Some("corp-aws"),
        Some(Subject),
        Some(CallerArn),
        None,
        None
      )
    signIn(config = WorkloadIdentityConfig.default.copy(enabled = false))
      .check("acme", proof())
      .category shouldBe
      Some(WorkloadCategory.Disabled)
    signIn(sts = _ => Left("down")).check("acme", proof()).category shouldBe
      Some(WorkloadCategory.StsUnavailable)
  }

  it should "name the issuer it resolved when the cloud does not answer" in {
    // STS down: the aws issuer was found before STS was asked.
    signIn(sts = _ => Left("down")).check("acme", proof()) shouldBe
      WorkloadCheck(
        Some(WorkloadCategory.StsUnavailable),
        Some("corp-aws"),
        None,
        None,
        None,
        None
      )
    // Keys not fetched: the azure and oidc issuers were found before their keys were read.
    val down = new Jwt.Keys()
    down.up = false
    val azure = signIn(dir = azureDir(), keys = down).check("acme", Jwt.proof())
    (azure.category, azure.issuer) shouldBe
      ((Some(WorkloadCategory.KeysUnavailable), Some(AzureIssuer.name)))
    val oidc = signIn(dir = oidcDir(), keys = down).check("acme", oidcProof())
    (oidc.category, oidc.issuer, oidc.subject, oidc.user) shouldBe
      ((Some(WorkloadCategory.KeysUnavailable), Some(OidcIssuer.name), None, None))
  }

  "stillMaps" should "follow the directory" in {
    val s = signIn()
    s.stillMaps(Mapping.id, Alice.id) shouldBe true
    s.stillMaps(Mapping.id, "someone-else") shouldBe false
  }

  "opened" should "write one auth.login row a minute per identity, pool and address" in {
    val events = new ConcurrentLinkedQueue[AuditEvent]()
    val s      = signIn(events = events)
    val id     = WorkloadIdentity(Issuer, Subject, CallerArn, Mapping, Alice)
    s.opened("flightsql", id, "sales", Some("10.0.0.7"))
    s.opened("flightsql", id, "sales", Some("10.0.0.7"))
    events.size shouldBe 1
    val e = events.peek()
    (e.family, e.actor, e.actorRealm, e.tenant, e.action, e.target, e.outcome, e.origin) shouldBe
      (("auth", "alice", "tenant", Some("acme"), "auth.login", Some("sales"), "ok", "flightsql"))
    e.detail shouldBe Map(
      "method"  -> "workload",
      "kind"    -> "aws",
      "issuer"  -> "corp-aws",
      "subject" -> Subject,
      "caller"  -> CallerArn,
      "source"  -> "10.0.0.7"
    )
    s.opened("flightsql", id, "sales", Some("10.0.0.8"))
    s.opened("flightsql", id, "other", Some("10.0.0.7"))
    s.opened("quack", id, "sales", Some("10.0.0.7"))
    events.size shouldBe 4
  }

  "an Azure token" should "sign in its mapped user through the issuer's own audience" in {
    val keys = new Jwt.Keys()
    signIn(dir = azureDir(), keys = keys)
      .signIn(Jwt.proof(), Some("acme"), Some("sales"), superuser = false) match
      case Right((id, pool)) =>
        (id.issuer.name, id.subject, id.caller, id.user.username, pool) shouldBe
          (("corp-azure", Jwt.Oid, Jwt.ClientId, "alice", "sales"))
      case other => fail(other.toString)
    keys.fetches.get() shouldBe 1
  }

  it should "be refused with its category, asking for no key before an issuer is found" in {
    val keys = new Jwt.Keys()
    val s    = signIn(dir = azureDir(), keys = keys)
    category(s, JwtWorkloadVerifier.Prefix + "a.b") shouldBe WorkloadCategory.MalformedProof
    category(s, Jwt.proof(), tenant = "globex") shouldBe WorkloadCategory.UnknownIssuer
    keys.fetches.get() shouldBe 0
    category(s, Jwt.proof(Jwt.claims(aud = List("api://another")))) shouldBe
      WorkloadCategory.WrongAudience
    category(signIn(dir = azureDir(mappings = List(Mapping))), Jwt.proof()) shouldBe
      WorkloadCategory.NoMapping
  }

  it should "fetch no key for a tenant whose issuers do not take it, or that has no audience" in {
    // A tenant whose only issuer is AWS.
    val awsOnly = new Jwt.Keys()
    category(signIn(dir = Dir(), keys = awsOnly), Jwt.proof()) shouldBe
      WorkloadCategory.UnknownIssuer
    awsOnly.fetches.get() shouldBe 0
    // An azure issuer of another Entra tenant: its key is not the one the token's iss names.
    val otherTid  = "00000000-0000-4000-8000-000000000000"
    val elsewhere = AzureIssuer.copy(
      config = Json.obj("entraTenantId" -> Json.fromString(otherTid)),
      issuerKey = s"azure:$otherTid"
    )
    val otherTenant = new Jwt.Keys()
    category(
      signIn(dir = Dir(issuerRows = List(elsewhere)), keys = otherTenant),
      Jwt.proof()
    ) shouldBe WorkloadCategory.UnknownIssuer
    otherTenant.fetches.get() shouldBe 0
    // An azure issuer with no audience of its own, on a deployment that sets none.
    val noAudience = new Jwt.Keys()
    category(
      signIn(
        dir = Dir(issuerRows = List(Jwt.azureIssuer(audience = None))),
        config = WorkloadIdentityConfig.default,
        keys = noAudience
      ),
      Jwt.proof()
    ) shouldBe WorkloadCategory.NoAudience
    noAudience.fetches.get() shouldBe 0
  }

  it should "be explained by check, naming what it resolves to" in {
    val s  = signIn(dir = azureDir())
    val ok = s.check("acme", s"Bearer ${Jwt.proof()}")
    (ok.category, ok.issuer, ok.subject, ok.caller, ok.user) shouldBe
      ((None, Some("corp-azure"), Some(Jwt.Oid), Some(Jwt.ClientId), Some("alice")))
    val elsewhere = Map("tid" -> "00000000-0000-4000-8000-000000000000", "oid" -> Jwt.Oid)
    val wrong     = s.check("acme", Jwt.proof(Jwt.claims(extra = elsewhere)))
    (wrong.category, wrong.issuer) shouldBe
      ((Some(WorkloadCategory.TenantMismatch), Some("corp-azure")))
    WorkloadCategory.explain(WorkloadCategory.WrongAudience) should include("App ID URI")
    WorkloadCategory.explain(WorkloadCategory.WrongAudience) should include(
      "QOD_WORKLOAD_AUDIENCE when the issuer names none) and the audience the workload requests"
    )
  }

  it should "answer UNAVAILABLE when its issuer's keys cannot be fetched, logging at DEBUG only" in {
    val keys = new Jwt.Keys()
    keys.up = false
    val (r, log) = LogCapture.logged(LoggerName)(
      signIn(dir = azureDir(), keys = keys)
        .signIn(Jwt.proof(), Some("acme"), Some("sales"), superuser = false)
    )
    r shouldBe Left(WorkloadRefusal.Unavailable(WorkloadSignIn.UnavailableMessage))
    log.map(_.getLevel) shouldBe List(Level.DEBUG)
    signIn(dir = azureDir(), keys = keys).check("acme", Jwt.proof()).category shouldBe
      Some(WorkloadCategory.KeysUnavailable)
  }

  it should "never log or answer its token or signature" in {
    val token  = Jwt.signed()
    val secret = List(JwtWorkloadVerifier.Prefix + token, token, token.split('.')(2))
    val down   = new Jwt.Keys()
    down.up = false
    val (answers, log) = LogCapture.logged(LoggerName) {
      List(
        signIn(dir = azureDir()),
        signIn(dir = azureDir(mappings = List(Mapping))),
        signIn(dir = azureDir(), keys = down),
        signIn(dir = Dir(), config = WorkloadIdentityConfig.default)
      ).flatMap(s =>
        List(
          s.signIn(secret.head, Some("acme"), Some("sales"), superuser = false).toString,
          s.check("acme", "Bearer " + secret.head).toString
        )
      )
    }
    log should not be empty
    for
      text <- answers ++ log.map(_.getFormattedMessage)
      s    <- secret
    do withClue(s"${s.take(20)} in $text")(text should not include s)
  }

  "a Google ID token" should "sign in its mapped user through the deployment's audience" in {
    val keys = new Jwt.Keys()
    signIn(dir = gcpDir(), keys = keys)
      .signIn(gcpProof(), Some("acme"), Some("sales"), superuser = false) match
      case Right((id, pool)) =>
        (id.issuer.name, id.subject, id.caller, id.user.username, pool) shouldBe
          (("corp-gcp", Jwt.GcpUniqueId, Jwt.GcpEmail, "alice", "sales"))
      case other => fail(other.toString)
    keys.fetches.get() shouldBe 1
  }

  it should "be refused with its category, fetching no key for a tenant without a gcp issuer" in {
    val keys = new Jwt.Keys()
    category(signIn(dir = azureDir(), keys = keys), gcpProof()) shouldBe
      WorkloadCategory.UnknownIssuer
    keys.fetches.get() shouldBe 0
    val s = signIn(dir = gcpDir())
    category(s, gcpProof(Jwt.gcpClaims(aud = List("another.example.com")))) shouldBe
      WorkloadCategory.WrongAudience
    category(s, gcpProof(Jwt.gcpClaims(aud = List(Audience), sub = Some(Jwt.GcpEmail)))) shouldBe
      WorkloadCategory.MissingClaim
    category(signIn(dir = gcpDir(mappings = List(Mapping))), gcpProof()) shouldBe
      WorkloadCategory.NoMapping
  }

  it should "be explained by check, naming the unique id and the email" in {
    val ok = signIn(dir = gcpDir()).check("acme", s"Bearer ${gcpProof()}")
    (ok.category, ok.issuer, ok.subject, ok.caller, ok.user) shouldBe
      ((None, Some("corp-gcp"), Some(Jwt.GcpUniqueId), Some(Jwt.GcpEmail), Some("alice")))
    val unmapped = signIn(dir = gcpDir(mappings = List(Mapping))).check("acme", gcpProof())
    (unmapped.category, unmapped.subject) shouldBe
      ((Some(WorkloadCategory.NoMapping), Some(Jwt.GcpUniqueId)))
    WorkloadCategory.explain(WorkloadCategory.MissingClaim) should include("unique id")
    WorkloadCategory.explain(WorkloadCategory.KeysUnavailable) should include("www.googleapis.com")
  }

  it should "never log or answer its token or signature" in {
    val token  = Jwt.signed(Jwt.gcpClaims(aud = List(Audience)))
    val secret = List(JwtWorkloadVerifier.Prefix + token, token, token.split('.')(2))
    val down   = new Jwt.Keys()
    down.up = false
    val (answers, log) = LogCapture.logged(LoggerName) {
      List(
        signIn(dir = gcpDir()),
        signIn(dir = gcpDir(mappings = List(Mapping))),
        signIn(dir = gcpDir(), keys = down)
      ).flatMap(s =>
        List(
          s.signIn(secret.head, Some("acme"), Some("sales"), superuser = false).toString,
          s.check("acme", "Bearer " + secret.head).toString
        )
      )
    }
    log should not be empty
    for
      text <- answers ++ log.map(_.getFormattedMessage)
      s    <- secret
    do withClue(s"${s.take(20)} in $text")(text should not include s)
  }

  "a Kubernetes service account token" should "sign in its mapped user, its sub the caller" in {
    val keys = oidcKeys()
    signIn(dir = oidcDir(), keys = keys)
      .signIn(oidcProof(), Some("acme"), Some("sales"), superuser = false) match
      case Right((id, pool)) =>
        (id.issuer.name, id.subject, id.caller, id.user.username, pool) shouldBe
          (("corp-k8s", Jwt.K8sSubject, Jwt.K8sSubject, "alice", "sales"))
      case other => fail(other.toString)
    keys.urls.asScala.toList shouldBe List(Jwt.K8sDiscovery, Jwt.K8sKeysUrl)
  }

  it should "be refused with its category, fetching nothing for an issuer it does not match" in {
    val keys = oidcKeys()
    val s    = signIn(dir = oidcDir(), keys = keys)
    category(
      s,
      oidcProof(Jwt.k8sClaims(iss = "https://other.example.com", aud = List(Audience)))
    ) shouldBe
      WorkloadCategory.UnknownIssuer
    category(s, oidcProof(Jwt.k8sClaims(iss = Jwt.K8sIssuer + "/", aud = List(Audience)))) shouldBe
      WorkloadCategory.IssuerMismatch
    keys.fetches.get() shouldBe 0
    val fetched = signIn(dir = oidcDir(), keys = oidcKeys())
    category(
      fetched,
      oidcProof(Jwt.k8sClaims(aud = List("https://kubernetes.default.svc")))
    ) shouldBe
      WorkloadCategory.WrongAudience
    category(fetched, oidcProof(Jwt.k8sClaims(aud = List(Audience), sub = None))) shouldBe
      WorkloadCategory.MissingClaim
    category(
      signIn(dir = oidcDir(mappings = List(Mapping)), keys = oidcKeys()),
      oidcProof()
    ) shouldBe
      WorkloadCategory.NoMapping
  }

  it should "be answered unavailable when the cluster's discovery cannot be read, and explained" in {
    val down = new Jwt.Keys()
    down.up = false
    signIn(dir = oidcDir(), keys = down)
      .signIn(oidcProof(), Some("acme"), Some("sales"), superuser = false) shouldBe
      Left(WorkloadRefusal.Unavailable(WorkloadSignIn.UnavailableMessage))
    signIn(dir = oidcDir(), keys = down).check("acme", oidcProof()).category shouldBe
      Some(WorkloadCategory.KeysUnavailable)
    val ok = signIn(dir = oidcDir(), keys = oidcKeys()).check("acme", s"Bearer ${oidcProof()}")
    (ok.category, ok.issuer, ok.subject, ok.caller, ok.user) shouldBe
      ((None, Some("corp-k8s"), Some(Jwt.K8sSubject), Some(Jwt.K8sSubject), Some("alice")))
    WorkloadCategory.explain(WorkloadCategory.IssuerMismatch) should include("trailing '/'")
    WorkloadCategory.explain(WorkloadCategory.KeysUnavailable) should include("--jwks-file")
    WorkloadCategory.explain(WorkloadCategory.WrongAudience) should include("serviceAccountToken")
  }

  it should "never log or answer its token or signature" in {
    val token  = Jwt.signed(Jwt.k8sClaims(aud = List(Audience)))
    val secret = List(JwtWorkloadVerifier.Prefix + token, token, token.split('.')(2))
    val down   = new Jwt.Keys()
    down.up = false
    val (answers, log) = LogCapture.logged(LoggerName) {
      List(
        signIn(dir = oidcDir(), keys = oidcKeys()),
        signIn(dir = oidcDir(mappings = List(Mapping)), keys = oidcKeys()),
        signIn(dir = oidcDir(), keys = down)
      ).flatMap(s =>
        List(
          s.signIn(secret.head, Some("acme"), Some("sales"), superuser = false).toString,
          s.check("acme", "Bearer " + secret.head).toString
        )
      )
    }
    log should not be empty
    for
      text <- answers ++ log.map(_.getFormattedMessage)
      s    <- secret
    do withClue(s"${s.take(20)} in $text")(text should not include s)
  }
