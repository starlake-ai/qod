package ai.starlake.quack.security

import ai.starlake.quack.edge.adapter.TestArrow
import ai.starlake.quack.edge.admin.AdminStatementExecutor
import ai.starlake.quack.edge.config.WorkloadIdentityConfig
import ai.starlake.quack.edge.meta.MetadataFilterRewriter
import ai.starlake.quack.edge.policy.ProtectedWriteGuard
import ai.starlake.quack.edge.workload.{
  AwsWorkloadVerifier,
  AwsWorkloadVerifierSpec,
  JwtWorkloadVerifierSpec,
  WorkloadDirectory,
  WorkloadSignIn
}
import ai.starlake.quack.edge.EdgeHandshake
import ai.starlake.quack.model.{WorkloadIssuer, WorkloadKind, WorkloadMapping}
import ai.starlake.quack.ondemand.SupervisorError
import ai.starlake.quack.ondemand.telemetry.{AuditEvent, AuditRateLimiter, WorkloadAudit}
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import com.google.protobuf.Any as ProtoAny
import io.circe.Json
import org.apache.arrow.flight.*
import org.apache.arrow.flight.auth2.{ClientBearerHeaderHandler, ClientIncomingAuthHeaderMiddleware}
import org.apache.arrow.flight.sql.FlightSqlClient
import org.apache.arrow.flight.sql.impl.FlightSql
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.net.http.HttpRequest
import java.time.{Clock, Instant, ZoneId, ZoneOffset}
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import scala.jdk.CollectionConverters.*

/** A workload's AWS, Azure or Google Cloud identity on the FlightSQL wire, through the real edge:
  * the proof verified once at the handshake, the mapped user's pool gate, its session following the
  * mapping and grants.
  */
class FlightWorkloadSpec extends AnyFlatSpec with Matchers:
  import AwsWorkloadVerifierSpec.*
  import SecurityFixtures.*

  private final class MutableClock(@volatile var at: Instant) extends Clock:
    def getZone: ZoneId                        = ZoneOffset.UTC
    override def withZone(zone: ZoneId): Clock = this
    override def instant(): Instant            = at

  private final case class World(
      client: FlightClient,
      middleware: ClientIncomingAuthHeaderMiddleware.Factory,
      exchanges: AtomicInteger,
      clock: MutableClock,
      events: ConcurrentLinkedQueue[AuditEvent],
      harness: FlightEdgeHarness.Harness,
      keys: JwtWorkloadVerifierSpec.Keys
  ):
    def session: CallOption = middleware.getCredentialCallOption

  private val sqlInfo =
    FlightDescriptor.command(
      ProtoAny.pack(FlightSql.CommandGetSqlInfo.getDefaultInstance).toByteArray
    )

  private val IssuerId = "1" * 32

  private val Jwt = JwtWorkloadVerifierSpec

  /** One issuer of the edge and the subject its mapping names. */
  private final case class Trust(issuer: WorkloadIssuer, subject: String)

  private val AwsTrust = Trust(
    WorkloadIssuer(
      IssuerId,
      TenantId,
      "corp-aws",
      WorkloadKind.Aws,
      Json.obj("regions" -> Json.arr(Json.fromString(Region))),
      "aws:aws",
      None,
      0L,
      0L
    ),
    Subject
  )
  private val AzureTrust =
    Trust(Jwt.azureIssuer(IssuerId, TenantId, audience = Some(Jwt.Audience)), Jwt.Oid)

  private def azureBearer(c: com.nimbusds.jwt.JWTClaimsSet = Jwt.claims()) =
    s"Bearer ${Jwt.proof(c)}"

  // No audience of its own: the deployment's (Audience) applies to a gcp issuer.
  private val GcpTrust = Trust(Jwt.gcpIssuer(IssuerId, TenantId), Jwt.GcpUniqueId)

  private def gcpBearer(c: com.nimbusds.jwt.JWTClaimsSet = Jwt.gcpClaims(aud = List(Audience))) =
    s"Bearer ${Jwt.proof(c)}"

  // No audience of its own: a projected token names the deployment's (Audience).
  private val OidcTrust = Trust(Jwt.oidcIssuer(IssuerId, TenantId), Jwt.K8sSubject)
  private val OidcDocs  = Map(Jwt.K8sDiscovery -> Jwt.discovery())

  private def oidcBearer(c: com.nimbusds.jwt.JWTClaimsSet = Jwt.k8sClaims(aud = List(Audience))) =
    s"Bearer ${Jwt.proof(c)}"

  private def withEdge(
      mapTo: Option[String] = Some(AliceUsername),
      mapRoot: Boolean = false,
      userEnabled: Boolean = true,
      config: WorkloadIdentityConfig = WorkloadIdentityConfig.default.copy(audience = Audience),
      configured: Boolean = true,
      wire: FlightEdgeHarness.RouterWiring => FlightEdgeHarness.RouterWiring = w => w,
      stsAnswer: () => Either[String, (Int, String)] = () => Right(200 -> identity()),
      trust: Trust = AwsTrust,
      keysUp: Boolean = true,
      documents: Map[String, String] = Map.empty
  )(check: World => Unit): Unit =
    val fix = freshStore()
    addGlobexTenant(fix.store)
    if !userEnabled then
      val user = fix.store.findUser(Some(TenantId), AliceUsername).get
      val hash = fix.store.getPasswordHash(user.tenant, user.username).get
      fix.store.upsertUserWithHash(user.tenant, user.username, hash, user.kind, enabled = false)
    fix.store.insertWorkloadIssuer(trust.issuer)
    val userId =
      if mapRoot then Some(fix.rootUserId)
      else mapTo.map(u => fix.store.findUser(Some(TenantId), u).get.id)
    userId.foreach(id =>
      fix.store.insertWorkloadMapping(WorkloadMapping("2" * 32, IssuerId, id, trust.subject, 0L))
    )
    val keys = new Jwt.Keys(documents = documents)
    keys.up = keysUp
    val exchanges = new AtomicInteger()
    val clock     = new MutableClock(Instant.parse("2026-01-02T03:04:30Z"))
    val events    = new ConcurrentLinkedQueue[AuditEvent]()
    val sts: HttpRequest => Either[String, (Int, String)] = _ => {
      exchanges.incrementAndGet()
      stsAnswer()
    }
    val harness = FlightEdgeHarness.boot(
      fix.store,
      tls = true,
      wiring = wire(
        FlightEdgeHarness.RouterWiring(
          spawnNodes = true,
          metadataFilterRewriter =
            new MetadataFilterRewriter(enabled = true, opaTenant = _ => false),
          protectedWriteGuard = ProtectedWriteGuard.disabled
        )
      ),
      workload = sup =>
        Option.when(configured)(
          new WorkloadSignIn(
            config,
            WorkloadDirectory(sup),
            new AwsWorkloadVerifier(clock, sts),
            Jwt.verifier(keys, clock),
            tlsEnabled = true,
            new WorkloadAudit(events.add(_), new AuditRateLimiter())
          )
        )
    )
    val middleware = new ClientIncomingAuthHeaderMiddleware.Factory(new ClientBearerHeaderHandler())
    val client     = FlightClient
      .builder(harness.allocator, Location.forGrpcTls(harness.host, harness.port))
      .useTls()
      .verifyServer(false)
      .intercept(middleware)
      .build()
    try check(World(client, middleware, exchanges, clock, events, harness, keys))
    finally
      client.close()
      harness.shutdown()

  private def headers(
      tenant: String = TenantId,
      superuser: Boolean = false,
      authorization: String = s"Bearer ${proof()}"
  ): HeaderCallOption =
    val h = new FlightCallHeaders()
    h.insert("tenant", tenant)
    h.insert("pool", PoolName)
    h.insert("authorization", authorization)
    if superuser then h.insert("superuser", "true")
    new HeaderCallOption(h)

  private def selectOne(w: World): Unit =
    val sql    = new FlightSqlClient(w.client)
    val info   = sql.execute("SELECT 1", w.session)
    val stream = sql.getStream(info.getEndpoints.get(0).getTicket, w.session)
    try stream.next() shouldBe true
    finally stream.close()

  private def refusal(call: => Any): FlightRuntimeException =
    intercept[FlightRuntimeException](call)

  "a workload client" should "verify its proof once and keep its session past the proof's window" in
    withEdge() { w =>
      w.client.getInfo(sqlInfo, headers()) should not be null
      selectOne(w)
      w.clock.at = w.clock.at.plusSeconds(600)
      selectOne(w)
      w.exchanges.get() shouldBe 1
      // The AWS proof fetches no Entra signing key.
      w.keys.fetches.get() shouldBe 0
    }

  it should "write one auth.login row naming the issuer, the role and the caller" in
    withEdge() { w =>
      w.client.getInfo(sqlInfo, headers())
      w.events.size shouldBe 1
      val e = w.events.peek()
      (e.action, e.actor, e.outcome, e.origin, e.target) shouldBe
        (("auth.login", AliceUsername, "ok", "flightsql", Some(PoolName)))
      (e.detail("issuer"), e.detail("subject"), e.detail("caller")) shouldBe
        (("corp-aws", Subject, CallerArn))
    }

  it should "refuse an expired proof without calling STS" in
    withEdge() { w =>
      w.clock.at = w.clock.at.plusSeconds(120)
      val e = refusal(w.client.getInfo(sqlInfo, headers()))
      (e.status().code(), e.getMessage) shouldBe
        ((FlightStatusCode.UNAUTHENTICATED, WorkloadSignIn.Refused))
      w.exchanges.get() shouldBe 0
    }

  it should "answer UNAVAILABLE, retryable, when STS cannot answer, and write no login row" in
    withEdge(stsAnswer = () => Right(503 -> "")) { w =>
      val e = refusal(w.client.getInfo(sqlInfo, headers()))
      (e.status().code(), e.getMessage) shouldBe
        ((FlightStatusCode.UNAVAILABLE, WorkloadSignIn.UnavailableMessage))
      w.exchanges.get() shouldBe 1
      w.events.size shouldBe 0
    }

  it should "refuse a tenant with no issuer for it, and a superuser, without calling STS" in
    withEdge() { w =>
      val other = refusal(w.client.getInfo(sqlInfo, headers(tenant = GlobexTenantId)))
      (other.status().code(), other.getMessage) shouldBe
        ((FlightStatusCode.UNAUTHENTICATED, WorkloadSignIn.Refused))
      val su = refusal(w.client.getInfo(sqlInfo, headers(superuser = true)))
      (su.status().code(), su.getMessage) shouldBe
        ((FlightStatusCode.UNAUTHENTICATED, WorkloadSignIn.NotForSuperusers))
      w.exchanges.get() shouldBe 0
    }

  it should "refuse an identity no mapping names, and a mapping to a tenant-less user" in {
    withEdge(mapTo = None) { w =>
      val e = refusal(w.client.getInfo(sqlInfo, headers()))
      (e.status().code(), e.getMessage) shouldBe
        ((FlightStatusCode.UNAUTHENTICATED, WorkloadSignIn.Refused))
    }
    withEdge(mapRoot = true) { w =>
      val e = refusal(w.client.getInfo(sqlInfo, headers()))
      (e.status().code(), e.getMessage) shouldBe
        ((FlightStatusCode.UNAUTHENTICATED, WorkloadSignIn.Refused))
    }
  }

  it should "follow the user's pool grants and account status, writing no login row" in {
    withEdge(mapTo = Some(BobUsername)) { w =>
      refusal(w.client.getInfo(sqlInfo, headers())).status().code() shouldBe
        FlightStatusCode.UNAUTHORIZED
      w.events.size shouldBe 0
    }
    withEdge(userEnabled = false) { w =>
      refusal(w.client.getInfo(sqlInfo, headers())).status().code() shouldBe
        FlightStatusCode.UNAUTHORIZED
      w.events.size shouldBe 0
    }
  }

  it should "lose its session's next statement once its mapping is removed" in
    withEdge() { w =>
      w.client.getInfo(sqlInfo, headers())
      selectOne(w)
      w.harness.supervisor
        .deleteWorkloadMapping(TenantId, "corp-aws", Subject)
        .unsafeRunSync()
        .isRight shouldBe true
      val e = refusal(selectOne(w))
      e.status().code() shouldBe FlightStatusCode.UNAUTHORIZED
      e.getMessage should include("no longer mapped")
    }

  it should "follow the user's pool grant revoked mid-session" in
    withEdge() { w =>
      w.client.getInfo(sqlInfo, headers())
      selectOne(w)
      w.harness.supervisor.revokePoolPermission(PoolPermId).unsafeRunSync().isRight shouldBe true
      refusal(selectOne(w)).status().code() shouldBe FlightStatusCode.UNAUTHORIZED
    }

  // alice is a tenant admin (kind `admin`): the admin dialect would let her session create users.
  // A workload's session sends the statement to the node like any other one, as a token's does;
  // her password session on the same edge still reaches the dialect.
  it should "never use the admin SQL dialect, where a password session does" in {
    val created = new ConcurrentLinkedQueue[String]()
    val atNode  = new ConcurrentLinkedQueue[String]()
    val wire    = (r: FlightEdgeHarness.RouterWiring) =>
      r.copy(
        nodeQuery = sql => { atNode.add(sql); TestArrow.okResponse() },
        adminExecutor = Some(sup =>
          new AdminStatementExecutor(
            sup,
            createUserFn = (_, name, _, _, _) =>
              IO(created.add(name)) *> IO.pure(Left(SupervisorError.Internal("recorded")))
          )
        )
      )
    // The statement runs at DoGet: GetFlightInfo only probes a query's schema.
    def run(w: World, name: String): Unit =
      scala.util.Try {
        val sql    = new FlightSqlClient(w.client)
        val info   = sql.execute(s"CREATE USER $name PASSWORD 'x' ADMIN", w.session)
        val stream = sql.getStream(info.getEndpoints.get(0).getTicket, w.session)
        try while stream.next() do ()
        finally stream.close()
      }: Unit
    val password = java.util.Base64.getEncoder.encodeToString(
      s"$AliceUsername:$AlicePassword".getBytes(java.nio.charset.StandardCharsets.UTF_8)
    )
    withEdge(wire = wire, trust = AzureTrust) { w =>
      w.client.getInfo(sqlInfo, headers(authorization = azureBearer()))
      run(w, "wi_azure")
      created.toArray.toList shouldBe Nil
      atNode.toArray.toList.map(_.toString).exists(_.contains("CREATE USER wi_azure")) shouldBe
        true
      atNode.clear()
    }
    withEdge(wire = wire) { w =>
      w.client.getInfo(sqlInfo, headers())
      run(w, "wi_minted")
      created.toArray.toList shouldBe Nil
      atNode.toArray.toList.map(_.toString).exists(_.contains("CREATE USER wi_minted")) shouldBe
        true
      atNode.clear()
      w.client.getInfo(sqlInfo, headers(authorization = s"Basic $password"))
      run(w, "pw_minted")
      created.toArray.toList shouldBe List("pw_minted")
      atNode.toArray.toList.map(_.toString).exists(_.contains("CREATE USER")) shouldBe false
    }
  }

  it should "keep passwords working when workload identity is off, or not offered here" in {
    val password = java.util.Base64.getEncoder.encodeToString(
      s"$AliceUsername:$AlicePassword".getBytes(java.nio.charset.StandardCharsets.UTF_8)
    )
    withEdge(config = WorkloadIdentityConfig.default.copy(enabled = false)) { w =>
      val e = refusal(w.client.getInfo(sqlInfo, headers()))
      (e.status().code(), e.getMessage) shouldBe
        ((FlightStatusCode.UNAUTHENTICATED, WorkloadSignIn.DisabledMessage))
      w.client.getInfo(sqlInfo, headers(authorization = s"Basic $password")) should not be null
      w.exchanges.get() shouldBe 0
    }
    withEdge(configured = false) { w =>
      refusal(w.client.getInfo(sqlInfo, headers())).getMessage shouldBe
        EdgeHandshake.WorkloadUnavailableHere
      w.exchanges.get() shouldBe 0
    }
  }

  "an Azure workload" should "verify its token once and keep its session past the token's expiry" in
    withEdge(trust = AzureTrust) { w =>
      w.client.getInfo(sqlInfo, headers(authorization = azureBearer())) should not be null
      selectOne(w)
      w.clock.at = w.clock.at.plusSeconds(2 * 3600)
      selectOne(w)
      w.keys.fetches.get() shouldBe 1
      w.exchanges.get() shouldBe 0
    }

  it should "write one auth.login row naming the issuer, the object id and the client app" in
    withEdge(trust = AzureTrust) { w =>
      w.client.getInfo(sqlInfo, headers(authorization = azureBearer()))
      w.events.size shouldBe 1
      val e = w.events.peek()
      (e.action, e.actor, e.outcome, e.origin, e.target) shouldBe
        (("auth.login", AliceUsername, "ok", "flightsql", Some(PoolName)))
      (e.detail("issuer"), e.detail("subject"), e.detail("caller")) shouldBe
        (("corp-azure", Jwt.Oid, Jwt.ClientId))
    }

  it should "refuse a token for another audience generically, and a superuser before any key" in
    withEdge(trust = AzureTrust) { w =>
      val su = refusal(
        w.client.getInfo(sqlInfo, headers(superuser = true, authorization = azureBearer()))
      )
      (su.status().code(), su.getMessage) shouldBe
        ((FlightStatusCode.UNAUTHENTICATED, WorkloadSignIn.NotForSuperusers))
      w.keys.fetches.get() shouldBe 0
      val aud = refusal(
        w.client.getInfo(
          sqlInfo,
          headers(authorization = azureBearer(Jwt.claims(aud = List("api://another"))))
        )
      )
      (aud.status().code(), aud.getMessage) shouldBe
        ((FlightStatusCode.UNAUTHENTICATED, WorkloadSignIn.Refused))
      w.events.size shouldBe 0
    }

  it should "answer UNAVAILABLE, retryable, while its issuer's keys cannot be fetched" in
    withEdge(trust = AzureTrust, keysUp = false) { w =>
      val e = refusal(w.client.getInfo(sqlInfo, headers(authorization = azureBearer())))
      (e.status().code(), e.getMessage) shouldBe
        ((FlightStatusCode.UNAVAILABLE, WorkloadSignIn.UnavailableMessage))
      w.keys.fetches.get() should be > 0
      w.exchanges.get() shouldBe 0
      w.events.size shouldBe 0
    }

  it should "lose its session's next statement once its mapping is removed" in
    withEdge(trust = AzureTrust) { w =>
      w.client.getInfo(sqlInfo, headers(authorization = azureBearer()))
      selectOne(w)
      w.harness.supervisor
        .deleteWorkloadMapping(TenantId, "corp-azure", Jwt.Oid)
        .unsafeRunSync()
        .isRight shouldBe true
      val e = refusal(selectOne(w))
      e.status().code() shouldBe FlightStatusCode.UNAUTHORIZED
      e.getMessage should include("no longer mapped")
    }

  "a Google Cloud workload" should "verify its token once and keep its session past its expiry" in
    withEdge(trust = GcpTrust) { w =>
      w.client.getInfo(sqlInfo, headers(authorization = gcpBearer())) should not be null
      selectOne(w)
      w.clock.at = w.clock.at.plusSeconds(2 * 3600)
      selectOne(w)
      w.keys.fetches.get() shouldBe 1
      w.keys.urls.asScala.toList shouldBe List(Jwt.GcpKeysUrl)
      w.exchanges.get() shouldBe 0
    }

  it should "write one auth.login row naming the issuer, the unique id and the email" in
    withEdge(trust = GcpTrust) { w =>
      w.client.getInfo(sqlInfo, headers(authorization = gcpBearer()))
      w.events.size shouldBe 1
      val e = w.events.peek()
      (e.action, e.actor, e.outcome, e.origin, e.target) shouldBe
        (("auth.login", AliceUsername, "ok", "flightsql", Some(PoolName)))
      (e.detail("issuer"), e.detail("subject"), e.detail("caller")) shouldBe
        (("corp-gcp", Jwt.GcpUniqueId, Jwt.GcpEmail))
    }

  it should "refuse a token for another audience generically" in
    withEdge(trust = GcpTrust) { w =>
      val e = refusal(
        w.client.getInfo(
          sqlInfo,
          headers(authorization = gcpBearer(Jwt.gcpClaims(aud = List("another.example.com"))))
        )
      )
      (e.status().code(), e.getMessage) shouldBe
        ((FlightStatusCode.UNAUTHENTICATED, WorkloadSignIn.Refused))
      w.events.size shouldBe 0
    }

  it should "lose its session's next statement once its mapping is removed" in
    withEdge(trust = GcpTrust) { w =>
      w.client.getInfo(sqlInfo, headers(authorization = gcpBearer()))
      selectOne(w)
      w.harness.supervisor
        .deleteWorkloadMapping(TenantId, "corp-gcp", Jwt.GcpUniqueId)
        .unsafeRunSync()
        .isRight shouldBe true
      val e = refusal(selectOne(w))
      e.status().code() shouldBe FlightStatusCode.UNAUTHORIZED
      e.getMessage should include("no longer mapped")
    }

  "a Kubernetes workload" should "sign in with its projected token and keep its session past its expiry" in
    withEdge(trust = OidcTrust, documents = OidcDocs) { w =>
      w.client.getInfo(sqlInfo, headers(authorization = oidcBearer())) should not be null
      selectOne(w)
      w.clock.at = w.clock.at.plusSeconds(2 * 3600)
      selectOne(w)
      w.keys.urls.asScala.toList shouldBe List(Jwt.K8sDiscovery, Jwt.K8sKeysUrl)
      w.exchanges.get() shouldBe 0
    }

  it should "write one auth.login row naming the issuer and the service account" in
    withEdge(trust = OidcTrust, documents = OidcDocs) { w =>
      w.client.getInfo(sqlInfo, headers(authorization = oidcBearer()))
      w.events.size shouldBe 1
      val e = w.events.peek()
      (e.action, e.actor, e.outcome, e.origin, e.target) shouldBe
        (("auth.login", AliceUsername, "ok", "flightsql", Some(PoolName)))
      (e.detail("issuer"), e.detail("subject"), e.detail("caller")) shouldBe
        (("corp-k8s", Jwt.K8sSubject, Jwt.K8sSubject))
    }

  it should "sign in with the keys its issuer holds, fetching none" in
    withEdge(
      trust = Trust(
        Jwt.oidcIssuer(IssuerId, TenantId, jwks = Some(Jwt.jwksJson(Jwt.Key))),
        Jwt.K8sSubject
      )
    ) { w =>
      w.client.getInfo(sqlInfo, headers(authorization = oidcBearer())) should not be null
      selectOne(w)
      w.keys.fetches.get() shouldBe 0
    }

  it should "refuse the cluster's default token, whose audience is the API server, generically" in
    withEdge(trust = OidcTrust, documents = OidcDocs) { w =>
      val e = refusal(
        w.client.getInfo(
          sqlInfo,
          headers(authorization =
            oidcBearer(Jwt.k8sClaims(aud = List("https://kubernetes.default.svc.cluster.local")))
          )
        )
      )
      (e.status().code(), e.getMessage) shouldBe
        ((FlightStatusCode.UNAUTHENTICATED, WorkloadSignIn.Refused))
      w.events.size shouldBe 0
    }

  it should "lose its session's next statement once its mapping is removed" in
    withEdge(trust = OidcTrust, documents = OidcDocs) { w =>
      w.client.getInfo(sqlInfo, headers(authorization = oidcBearer()))
      selectOne(w)
      w.harness.supervisor
        .deleteWorkloadMapping(TenantId, "corp-k8s", Jwt.K8sSubject)
        .unsafeRunSync()
        .isRight shouldBe true
      val e = refusal(selectOne(w))
      e.status().code() shouldBe FlightStatusCode.UNAUTHORIZED
      e.getMessage should include("no longer mapped")
    }

  it should "sign in with the same token once its identity is mapped again" in
    withEdge(trust = OidcTrust, documents = OidcDocs) { w =>
      // A pod sends the token its file holds on every connection, until kubelet rotates it.
      val token = headers(authorization = oidcBearer())
      val sup   = w.harness.supervisor
      w.client.getInfo(sqlInfo, token)
      selectOne(w)
      val first = w.session
      sup
        .deleteWorkloadMapping(TenantId, "corp-k8s", Jwt.K8sSubject)
        .unsafeRunSync()
        .isRight shouldBe true
      refusal(w.client.getInfo(sqlInfo, token)).status().code() shouldBe
        FlightStatusCode.UNAUTHENTICATED
      sup
        .createWorkloadMapping(TenantId, "corp-k8s", Jwt.K8sSubject, AliceUsername)
        .unsafeRunSync()
        .isRight shouldBe true
      w.client.getInfo(sqlInfo, token)
      selectOne(w)
      // The session of the mapping that was removed stays refused.
      val sql = new FlightSqlClient(w.client)
      refusal(sql.execute("SELECT 1", first)).getMessage should include("no longer mapped")
    }
