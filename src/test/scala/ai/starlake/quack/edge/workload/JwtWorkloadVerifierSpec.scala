package ai.starlake.quack.edge.workload

import ai.starlake.quack.edge.auth.{OidcBearerAuthenticator, TenantIssuerGuard}
import ai.starlake.quack.model.{WorkloadIssuer, WorkloadKind, WorkloadRules}
import ai.starlake.quack.ondemand.runtime.testkit.LogCapture
import ch.qos.logback.classic.Level
import com.nimbusds.jose.crypto.{ECDSASigner, MACSigner, RSASSASigner}
import com.nimbusds.jose.jwk.gen.{ECKeyGenerator, RSAKeyGenerator}
import com.nimbusds.jose.jwk.{Curve, ECKey, JWK, JWKSet, RSAKey}
import com.nimbusds.jose.util.{Resource, ResourceRetriever}
import com.nimbusds.jose.{JOSEObjectType, JWSAlgorithm, JWSHeader, JWSObject, Payload}
import com.nimbusds.jwt.{JWTClaimsSet, PlainJWT, SignedJWT}
import io.circe.Json
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.io.IOException
import java.time.{Clock, Instant, ZoneOffset}
import java.util.Date
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import scala.jdk.CollectionConverters.*

class JwtWorkloadVerifierSpec extends AnyFlatSpec with Matchers:
  import JwtWorkloadVerifierSpec.*
  import WorkloadCategory.*

  private val Issuer = azureIssuer()

  private def through(
      v: JwtWorkloadVerifier,
      p: String,
      issuer: WorkloadIssuer = Issuer,
      audience: String = Audience
  ) =
    v.readProof(p).left.map(JwtFailure.Refused(_)).flatMap(v.verify(_, issuer, audience))

  private def refused(category: String) = Left(JwtFailure.Refused(category))

  "readProof" should "name the Azure issuer of a v2 or a v1 token, fetching no key" in {
    val keys = new Keys()
    val v    = verifier(keys)
    List(V2Issuer, V1Issuer).foreach { iss =>
      val p = v.readProof(proof(claims(iss = iss))).toOption.get
      (p.iss, p.issuerKey, p.kind) shouldBe ((iss, s"azure:$Tid", AzureIssuers))
      p.toString should not include p.token
    }
    keys.fetches.get() shouldBe 0
  }

  it should "refuse what is not a signed compact JWT of at most 16384 characters as malformed" in {
    val v = verifier()
    val p = JwtWorkloadVerifier.Prefix
    List(
      signed(),
      p + "a.b",
      p + new PlainJWT(claims()).serialize(),
      p + new PlainJWT(claims()).serialize() + "c2ln",
      p + "e30.e30.c2ln",
      p + "x" * 20 + "." + "y" * 20 + "." + "z" * 20,
      proof() + "A" * JwtWorkloadVerifier.MaxProofChars
    ).foreach(t => withClue(t.take(40))(v.readProof(t) shouldBe Left(MalformedProof)))
  }

  it should "read a proof of exactly 16384 characters, prefix included, and refuse one more as " +
    "malformed" in {
      val v    = verifier()
      val base = proof()
      // A meaningless tail on the signature keeps the proof's shape: only its length can refuse it.
      val exact = base + "A" * (16384 - base.length)
      exact.length shouldBe 16384
      v.readProof(exact).map(_.issuerKey) shouldBe Right(s"azure:$Tid")
      through(v, exact) shouldBe refused(BadSignature)
      v.readProof(exact + "A") shouldBe Left(MalformedProof)
    }

  it should "refuse as azure an issuer that names no Entra tenant exactly as Microsoft writes it" in {
    val keys = new Keys()
    val v    = verifier(keys)
    List(
      s"https://login.microsoftonline.com/${Tid.toUpperCase}/v2.0",
      s"https://sts.windows.net/$Tid",
      s"https://login.microsoftonline.com/$Tid/",
      "https://login.microsoftonline.com/common/v2.0"
    ).foreach(iss =>
      withClue(iss)(v.readProof(proof(claims(iss = iss))) shouldBe Left(UnknownIssuer))
    )
    // On another host an https iss names the oidc issuer at that very URL, never the azure kind's.
    List(
      s"https://evil.example/$Tid/v2.0",
      s"https://login.microsoftonline.com.evil.example/$Tid/v2.0"
    ).foreach { iss =>
      withClue(iss) {
        val read = v.readProof(proof(claims(iss = iss)))
        read.map(p => (p.kind, p.issuerKey)) shouldBe Right((OidcIssuers, s"oidc:$iss"))
        v.verify(read.toOption.get, Issuer, Audience) shouldBe refused(UnknownIssuer)
      }
    }
    v.readProof(proof(new JWTClaimsSet.Builder().claim("oid", Oid).build())) shouldBe
      Left(UnknownIssuer)
    keys.fetches.get() shouldBe 0
  }

  "verify" should "accept RS256 and ES256 tokens of both versions, reading the keys once from " +
    "Microsoft's host for the tenant" in {
      val keys = new Keys()
      val v    = verifier(keys)
      through(v, proof()) shouldBe Right(JwtCaller(Oid, ClientId))
      through(
        v,
        JwtWorkloadVerifier.Prefix + signed(key = EcKey, alg = JWSAlgorithm.ES256)
      ) shouldBe
        Right(JwtCaller(Oid, ClientId))
      val v1 = claims(
        iss = V1Issuer,
        extra = Map("tid" -> Tid, "oid" -> Oid.toUpperCase, "appid" -> ClientId)
      )
      through(v, proof(v1)) shouldBe Right(JwtCaller(Oid, ClientId))
      through(v, proof(claims(extra = Map("tid" -> Tid, "oid" -> Oid)))) shouldBe
        Right(JwtCaller(Oid, Oid))
      keys.fetches.get() shouldBe 1
      keys.urls.asScala.toList shouldBe List(KeysUrl)
    }

  it should "keep one key set per issuer" in {
    val keys = new Keys()
    val v    = verifier(keys)
    through(v, proof()).isRight shouldBe true
    through(v, proof(), azureIssuer(id = "4" * 32, tenant = "globex")).isRight shouldBe true
    through(v, proof()).isRight shouldBe true
    keys.fetches.get() shouldBe 2
  }

  it should "refuse a signature the issuer's keys do not verify, an algorithm off the list, and " +
    "a key id the set lacks" in {
      val keys = new Keys()
      val v    = verifier(keys)
      through(v, proof()).isRight shouldBe true
      through(v, JwtWorkloadVerifier.Prefix + signed(key = Other)) shouldBe refused(BadSignature)
      through(v, JwtWorkloadVerifier.Prefix + hmacWithPublicKey()) shouldBe refused(BadSignature)
      val stranger = new RSAKeyGenerator(2048).keyID("rsa-9").generate()
      through(v, JwtWorkloadVerifier.Prefix + signed(key = stranger)) shouldBe
        refused(BadSignature)
      // Within Nimbus' refetch limit an unknown key id is still a refusal, never an outage.
      val another = new RSAKeyGenerator(2048).keyID("rsa-8").generate()
      through(v, JwtWorkloadVerifier.Prefix + signed(key = another)) shouldBe
        refused(BadSignature)
      keys.fetches.get() shouldBe 2
    }

  it should "refuse an algorithm off the list even signed with the issuer's own key, fetching " +
    "nothing, and accept every RSA and EC size on it" in {
      val ec384 = new ECKeyGenerator(Curve.P_384).keyID("ec-384").generate()
      val ec521 = new ECKeyGenerator(Curve.P_521).keyID("ec-521").generate()
      val keys  = new Keys(() => jwks(Key, EcKey, ec384, ec521))
      val v     = verifier(keys)
      def as(key: JWK, alg: JWSAlgorithm) =
        through(v, JwtWorkloadVerifier.Prefix + signed(key = key, alg = alg))
      // PS256 verifies with an RSA key the set publishes: only the list keeps it out.
      as(Key, JWSAlgorithm.PS256) shouldBe refused(BadSignature)
      keys.fetches.get() shouldBe 0
      List(
        Key   -> JWSAlgorithm.RS256,
        Key   -> JWSAlgorithm.RS384,
        Key   -> JWSAlgorithm.RS512,
        EcKey -> JWSAlgorithm.ES256,
        ec384 -> JWSAlgorithm.ES384,
        ec521 -> JWSAlgorithm.ES512
      ).foreach((key, alg) => withClue(alg)(as(key, alg) shouldBe Right(JwtCaller(Oid, ClientId))))
      keys.fetches.get() shouldBe 1
    }

  it should "refuse a proof read for another issuer as an unknown issuer, fetching no key" in {
    val keys        = new Keys()
    val v           = verifier(keys)
    val read        = v.readProof(proof()).toOption.get
    val elsewhere   = "00000000-0000-4000-8000-000000000000"
    val otherTenant = azureIssuer(id = "5" * 32, tenant = "globex").copy(
      config = Json.obj("entraTenantId" -> Json.fromString(elsewhere)),
      issuerKey = s"azure:$elsewhere"
    )
    v.verify(read, otherTenant, Audience) shouldBe refused(UnknownIssuer)
    v.verify(read, Issuer.copy(kind = WorkloadKind.Aws), Audience) shouldBe refused(UnknownIssuer)
    keys.fetches.get() shouldBe 0
  }

  it should "check time, audience and the Azure claims after the signature" in {
    val v                   = verifier()
    def at(c: JWTClaimsSet) = through(v, proof(c))
    val elsewhere           = "00000000-0000-4000-8000-000000000000"
    at(claims(exp = Some(Start.minusSeconds(61)))) shouldBe refused(ExpiredProof)
    at(claims(exp = Some(Start.minusSeconds(30)))).isRight shouldBe true
    at(claims(nbf = Some(Start.plusSeconds(61)))) shouldBe refused(ExpiredProof)
    at(claims(nbf = Some(Start.plusSeconds(30)))).isRight shouldBe true
    at(claims(exp = None)) shouldBe refused(MissingClaim)
    at(claims(aud = List("api://another"))) shouldBe refused(WrongAudience)
    at(claims(aud = List("api://another", Audience))).isRight shouldBe true
    at(claims(aud = Nil)) shouldBe refused(WrongAudience)
    at(claims(extra = Map("tid" -> Tid))) shouldBe refused(MissingClaim)
    at(claims(extra = Map("oid" -> Oid))) shouldBe refused(MissingClaim)
    at(claims(extra = Map("tid" -> Tid, "oid" -> "not-a-guid"))) shouldBe refused(MissingClaim)
    at(claims(extra = Map("tid" -> elsewhere, "oid" -> Oid))) shouldBe refused(TenantMismatch)
  }

  it should "answer an outage, never a refusal, while the keys cannot be fetched, without a " +
    "fetch per call" in {
      val keys = new Keys()
      keys.up = false
      val v = verifier(keys)
      (1 to 10).foreach(_ =>
        through(v, proof()) shouldBe
          Left(JwtFailure.Unavailable(OidcBearerAuthenticator.JwksUnavailable))
      )
      keys.fetches.get() should be <= 2
    }

  it should "answer an outage while the key host answers with something other than a key set, " +
    "the rate-limited calls included, and verify once it serves the keys again" in {
      val outage = Left(JwtFailure.Unavailable(OidcBearerAuthenticator.JwksUnavailable))
      def host() =
        val serving = new AtomicBoolean(false)
        val keys    = new Keys(() =>
          if serving.get then jwks(Key, EcKey) else "<html>down for maintenance</html>"
        )
        (serving, keys)
      val (_, down) = host()
      val v         = verifier(down)
      (1 to 10).foreach(_ => through(v, proof()) shouldBe outage)
      down.fetches.get() shouldBe 2
      // Nimbus' rate limit reads the system clock, not the verifier's, so the recovery runs on a
      // key set with a fetch left in its window rather than waiting 30 s for this one's to reopen.
      val (serving, back) = host()
      val recovering      = verifier(back)
      through(recovering, proof()) shouldBe outage
      serving.set(true)
      through(recovering, proof()) shouldBe Right(JwtCaller(Oid, ClientId))
      // The good fetch cleared the failure: rate limited now, a key id the set lacks is a refusal.
      val stranger = new RSAKeyGenerator(2048).keyID("rsa-9").generate()
      through(recovering, JwtWorkloadVerifier.Prefix + signed(key = stranger)) shouldBe
        refused(BadSignature)
      back.fetches.get() shouldBe 2
    }

  it should "verify a token nested as deeply as its size bound allows, never throwing" in {
    val deep = "[" * 5000 + "]" * 5000
    val json =
      s"""{"iss":"$V2Issuer","aud":"$Audience","exp":${Start.getEpochSecond + 3600},""" +
        s""""tid":"$Tid","oid":"$Oid","d":$deep}"""
    val jws = new JWSObject(
      new JWSHeader.Builder(JWSAlgorithm.RS256).keyID(Key.getKeyID).build(),
      new Payload(json)
    )
    jws.sign(new RSASSASigner(Key))
    val token = JwtWorkloadVerifier.Prefix + jws.serialize()
    token.length should be < JwtWorkloadVerifier.MaxProofChars
    through(verifier(), token) shouldBe Right(JwtCaller(Oid, Oid))
  }

  private val Gcp = gcpIssuer()

  private def gcp(v: JwtWorkloadVerifier, c: JWTClaimsSet = gcpClaims()) =
    through(v, proof(c), Gcp, GcpAudience)

  "a Google ID token" should "name the gcp issuer under either issuer form, fetching no key" in {
    val keys = new Keys()
    val v    = verifier(keys)
    List(GoogleIssuer, "accounts.google.com").foreach { iss =>
      val p = v.readProof(proof(gcpClaims(iss = iss))).toOption.get
      (p.iss, p.issuerKey, p.kind) shouldBe ((iss, "gcp", GcpIssuers))
    }
    List(
      "https://accounts.google.com/",
      "http://accounts.google.com",
      "https://ACCOUNTS.google.com"
    ).foreach(iss =>
      withClue(iss)(v.readProof(proof(gcpClaims(iss = iss))) shouldBe Left(UnknownIssuer))
    )
    // On another host an https iss names the oidc issuer at that very URL, never the gcp kind's.
    List(
      "https://accounts.google.com.evil.example",
      "https://evil.example/accounts.google.com",
      "https://securetoken.google.com/acme-prod"
    ).foreach { iss =>
      withClue(iss) {
        val read = v.readProof(proof(gcpClaims(iss = iss)))
        read.map(p => (p.kind, p.issuerKey)) shouldBe Right((OidcIssuers, s"oidc:$iss"))
        v.verify(read.toOption.get, gcpIssuer(), GcpAudience) shouldBe refused(UnknownIssuer)
      }
    }
    keys.fetches.get() shouldBe 0
  }

  it should "verify against Google's key set only, naming the unique id and the email" in {
    val keys = new Keys()
    val v    = verifier(keys)
    gcp(v) shouldBe Right(JwtCaller(GcpUniqueId, GcpEmail))
    gcp(v, gcpClaims(email = None)) shouldBe Right(JwtCaller(GcpUniqueId, GcpUniqueId))
    gcp(v, gcpClaims(iss = "accounts.google.com")) shouldBe Right(JwtCaller(GcpUniqueId, GcpEmail))
    keys.fetches.get() shouldBe 1
    keys.urls.asScala.toList shouldBe List(GcpKeysUrl)
  }

  it should "refuse a token whose subject is no unique id, and check time and audience" in {
    val v = verifier()
    gcp(v, gcpClaims(sub = None)) shouldBe refused(MissingClaim)
    gcp(v, gcpClaims(sub = Some(GcpEmail))) shouldBe refused(MissingClaim)
    gcp(v, gcpClaims(sub = Some(""))) shouldBe refused(MissingClaim)
    // A signed subject is read as signed: no trim maps " 123\n" or "\u0000123" to 123.
    for sub <- List(s" $GcpUniqueId", s"$GcpUniqueId\n", s"\u0000$GcpUniqueId") do
      withClue(sub.flatMap(c => if c.isDigit then c.toString else f"\\u${c.toInt}%04x"))(
        gcp(v, gcpClaims(sub = Some(sub))) shouldBe refused(MissingClaim)
      )
    // A subject signed as a JSON number is no unique id, whatever its digits: Google signs text.
    for sub <- List(java.lang.Long.valueOf(123L), new java.math.BigInteger(GcpUniqueId)) do
      withClue(sub)(gcp(v, gcpClaims(sub = Some(sub))) shouldBe refused(MissingClaim))
    gcp(v, gcpClaims(aud = List("another.example.com"))) shouldBe refused(WrongAudience)
    gcp(v, gcpClaims(exp = Some(Start.minusSeconds(61)))) shouldBe refused(ExpiredProof)
    gcp(v, gcpClaims(nbf = Some(Start.plusSeconds(61)))) shouldBe refused(ExpiredProof)
    gcp(v, gcpClaims(nbf = Some(Start.plusSeconds(30)))).isRight shouldBe true
    gcp(v, gcpClaims(exp = None)) shouldBe refused(MissingClaim)
  }

  it should "never cross into an azure issuer, nor an Azure token into a gcp one" in {
    val keys = new Keys()
    val v    = verifier(keys)
    val read = v.readProof(proof(gcpClaims())).toOption.get
    v.verify(read, Issuer, GcpAudience) shouldBe refused(UnknownIssuer)
    v.verify(v.readProof(proof()).toOption.get, Gcp, Audience) shouldBe refused(UnknownIssuer)
    keys.fetches.get() shouldBe 0
  }

  it should "keep a key set per gcp issuer, all of them reading the same URL" in {
    val keys = new Keys()
    val v    = verifier(keys)
    gcp(v).isRight shouldBe true
    through(
      v,
      proof(gcpClaims()),
      gcpIssuer(id = "6" * 32, tenant = "globex"),
      GcpAudience
    ).isRight shouldBe true
    keys.fetches.get() shouldBe 2
    keys.urls.asScala.toSet shouldBe Set(GcpKeysUrl)
  }

  private val K8s = oidcIssuer()

  private def k8sProof(c: JWTClaimsSet = k8sClaims()) = JwtWorkloadVerifier.Prefix + signed(c)

  "an oidc issuer" should "verify a Kubernetes token with the keys its discovery document names" in {
    val keys = new Keys(documents = Map(K8sDiscovery -> discovery()))
    val v    = verifier(keys)
    through(v, k8sProof(), K8s, K8sAudience) shouldBe Right(JwtCaller(K8sSubject, K8sSubject))
    through(v, k8sProof(), K8s, K8sAudience).isRight shouldBe true
    keys.urls.asScala.toList shouldBe List(K8sDiscovery, K8sKeysUrl)
  }

  it should "fetch what a tenant admin chose through the tenant retriever, and only that" in {
    val fixed  = new Keys()
    val chosen = new Keys(documents = Map(K8sDiscovery -> discovery()))
    val v      =
      new JwtWorkloadVerifier(Now, fixed.retriever, chosen.retriever, JwtWorkloadVerifier.Kinds)
    through(v, k8sProof(), K8s, K8sAudience).isRight shouldBe true
    fixed.fetches.get() shouldBe 0
    chosen.urls.asScala.toList shouldBe List(K8sDiscovery, K8sKeysUrl)
    through(v, proof(), Issuer).isRight shouldBe true
    gcp(v).isRight shouldBe true
    fixed.fetches.get() shouldBe 2
    chosen.fetches.get() shouldBe 2
  }

  it should "not be asked in production when its host resolves to a private address" in {
    val looked = new ConcurrentLinkedQueue[String]()
    val guard  = new TenantIssuerGuard(
      "",
      host => { looked.add(host); Some(List(java.net.InetAddress.getByName("10.0.0.1"))) }
    )
    val (answer, events) = LogCapture.logged(classOf[TenantIssuerGuard].getName)(
      through(JwtWorkloadVerifier(guard), k8sProof(), K8s, K8sAudience)
    )
    answer shouldBe Left(JwtFailure.Unavailable(OidcBearerAuthenticator.JwksUnavailable))
    looked.asScala.toList shouldBe List("oidc.eks.eu-west-3.amazonaws.com")
    events.map(_.getFormattedMessage).mkString should include("QOD_AUTH_PRIVATE_ISSUER_HOSTS")
  }

  it should "refuse a token that names another audience besides the issuer's" in {
    val v                    = verifier(new Keys(documents = Map(K8sDiscovery -> discovery())))
    def naming(aud: String*) = through(v, k8sProof(k8sClaims(aud = aud.toList)), K8s, K8sAudience)
    naming(K8sAudience, "other.example.com") shouldBe refused(WrongAudience)
    naming("other.example.com", K8sAudience) shouldBe refused(WrongAudience)
    naming("other.example.com") shouldBe refused(WrongAudience)
    naming() shouldBe refused(WrongAudience)
    naming(K8sAudience, K8sAudience).isRight shouldBe true
  }

  it should "verify with the keys the issuer holds, fetching nothing" in {
    val keys   = new Keys()
    val v      = verifier(keys)
    val holder = oidcIssuer(jwks = Some(jwksJson(Key, EcKey)))
    through(v, k8sProof(), holder, K8sAudience) shouldBe Right(JwtCaller(K8sSubject, K8sSubject))
    through(
      v,
      JwtWorkloadVerifier.Prefix + signed(k8sClaims(), EcKey, JWSAlgorithm.ES256),
      holder,
      K8sAudience
    ).isRight shouldBe true
    // Another cluster's key under the same key id, then replaced keys, which apply at once.
    through(
      v,
      JwtWorkloadVerifier.Prefix + signed(k8sClaims(), Other),
      holder,
      K8sAudience
    ) shouldBe
      refused(BadSignature)
    through(
      v,
      JwtWorkloadVerifier.Prefix + signed(k8sClaims(), Other),
      holder.copy(config = oidcIssuer(jwks = Some(jwksJson(Other))).config),
      K8sAudience
    ).isRight shouldBe true
    keys.fetches.get() shouldBe 0
  }

  it should "refuse HS256 keyed with the RSA public key, from discovered and held keys alike, " +
    "reading no key set" in {
      val keys   = new Keys(documents = Map(K8sDiscovery -> discovery()))
      val v      = verifier(keys)
      val holder = oidcIssuer(id = "8" * 32, jwks = Some(jwksJson(Key, EcKey)))
      val forged = JwtWorkloadVerifier.Prefix + hmacWithPublicKey(k8sClaims())
      List(K8s, holder).map(through(v, forged, _, K8sAudience)) shouldBe
        List(refused(BadSignature), refused(BadSignature))
      // The algorithm is refused before any key is asked for: only the discovery document is read.
      keys.urls.asScala.toList shouldBe List(K8sDiscovery)
      // The same keys verify the token signed as the cluster signs it.
      through(v, k8sProof(), K8s, K8sAudience) shouldBe Right(JwtCaller(K8sSubject, K8sSubject))
      through(v, k8sProof(), holder, K8sAudience) shouldBe Right(JwtCaller(K8sSubject, K8sSubject))
    }

  it should "refuse an unsigned token (alg none), from discovered and held keys alike, when read " +
    "and when verified" in {
      val keys     = new Keys(documents = Map(K8sDiscovery -> discovery()))
      val v        = verifier(keys)
      val holder   = oidcIssuer(id = "8" * 32, jwks = Some(jwksJson(Key, EcKey)))
      val unsigned = new PlainJWT(k8sClaims()).serialize()
      List("no signature" -> unsigned, "a signature" -> (unsigned + "c2ln")).foreach {
        (what, token) =>
          withClue(what) {
            val read =
              List(K8s, holder).map(through(v, JwtWorkloadVerifier.Prefix + token, _, K8sAudience))
            // Past readProof too, with each key source in hand.
            val verified = List(K8s, holder).map(issuer =>
              v.verify(
                JwtProof(token, K8sIssuer, OidcIssuers, issuer.issuerKey),
                issuer,
                K8sAudience
              )
            )
            read ++ verified shouldBe List.fill(4)(refused(MalformedProof))
          }
      }
      keys.urls.asScala.toList.filterNot(_ == K8sDiscovery) shouldBe Nil
      through(v, k8sProof(), K8s, K8sAudience) shouldBe Right(JwtCaller(K8sSubject, K8sSubject))
      through(v, k8sProof(), holder, K8sAudience) shouldBe Right(JwtCaller(K8sSubject, K8sSubject))
    }

  it should "refuse a token whose iss is not the issuer URL exactly, before any key is fetched" in {
    val keys = new Keys(documents = Map(K8sDiscovery -> discovery()))
    val v    = verifier(keys)
    through(v, k8sProof(k8sClaims(iss = K8sIssuer + "/")), K8s, K8sAudience) shouldBe
      refused(IssuerMismatch)
    through(
      v,
      k8sProof(k8sClaims(iss = K8sIssuer.replace("oidc.eks", "OIDC.eks"))),
      K8s,
      K8sAudience
    ) shouldBe refused(IssuerMismatch)
    keys.fetches.get() shouldBe 0
  }

  it should "name the issuer key of an https iss with no network call, and no key of another" in {
    val keys = new Keys()
    val v    = verifier(keys)
    v.readProof(k8sProof()).map(p => (p.kind.kind, p.issuerKey)) shouldBe
      Right((WorkloadKind.Oidc, s"oidc:$K8sIssuer"))
    v.readProof(k8sProof(k8sClaims(iss = "https://kubernetes.default.svc.cluster.local")))
      .map(_.issuerKey) shouldBe Right("oidc:https://kubernetes.default.svc.cluster.local")
    v.readProof(k8sProof(k8sClaims(iss = "http://k8s.example.com"))) shouldBe Left(UnknownIssuer)
    // A Microsoft host the azure kind does not read (no tenant GUID) is no oidc issuer either.
    v.readProof(k8sProof(k8sClaims(iss = "https://login.microsoftonline.com/common/v2.0"))) shouldBe
      Left(UnknownIssuer)
    v.readProof(proof()).map(_.kind.kind) shouldBe Right(WorkloadKind.Azure)
    keys.fetches.get() shouldBe 0
  }

  it should "refuse a token with no sub, or a sub that is not one" in {
    val v = verifier(new Keys(documents = Map(K8sDiscovery -> discovery())))
    through(v, k8sProof(k8sClaims(sub = None)), K8s, K8sAudience) shouldBe refused(MissingClaim)
    through(v, k8sProof(k8sClaims(sub = Some("a\nb"))), K8s, K8sAudience) shouldBe
      refused(MissingClaim)
    through(v, k8sProof(k8sClaims(sub = Some(Integer.valueOf(7)))), K8s, K8sAudience) shouldBe
      refused(MissingClaim)
  }

  it should "answer unavailable when its discovery document cannot be read" in {
    val keys = new Keys()
    keys.up = false
    through(verifier(keys), k8sProof(), K8s, K8sAudience) shouldBe
      Left(JwtFailure.Unavailable(OidcBearerAuthenticator.JwksUnavailable))
  }

  it should "answer unavailable, fetching nothing, when its stored keys do not parse, naming the " +
    "issuer and not the keys" in {
      // Written past every writer's validation: an RSA key with no exponent, which Nimbus refuses.
      val marker = "c2VjcmV0LWxvb2tpbmcta2V5LXRleHQ"
      val broken = K8s.copy(config =
        Json.obj(
          "issuerUrl" -> Json.fromString(K8sIssuer),
          "jwks"      -> Json.obj(
            "keys" -> Json.arr(
              Json.obj("kty" -> Json.fromString("RSA"), "n" -> Json.fromString(marker))
            )
          )
        )
      )
      val keys             = new Keys(documents = Map(K8sDiscovery -> discovery()))
      val v                = verifier(keys)
      val (answer, events) = LogCapture.logged(classOf[JwtWorkloadVerifier].getName)(
        through(v, k8sProof(), broken, K8sAudience)
      )
      answer shouldBe Left(JwtFailure.Unavailable(OidcBearerAuthenticator.JwksUnavailable))
      keys.fetches.get() shouldBe 0
      events.map(_.getLevel) shouldBe List(Level.WARN)
      val text = events.map(_.getFormattedMessage).mkString
      text should include("corp-k8s")
      text should include("acme")
      text should not include marker
    }

object JwtWorkloadVerifierSpec:
  val Tid      = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
  val Oid      = "5e6f7a8b-9c0d-4e1f-a2b3-c4d5e6f7a8b9"
  val ClientId = "8f9e0d1c-2b3a-4c5d-9e8f-7a6b5c4d3e2f"
  val Audience = "api://warehouse.example.com"
  val Start    = Instant.parse("2026-01-02T03:04:30Z")
  val Now      = Clock.fixed(Start, ZoneOffset.UTC)
  val V2Issuer = s"https://login.microsoftonline.com/$Tid/v2.0"
  val V1Issuer = s"https://sts.windows.net/$Tid/"
  val KeysUrl  = s"https://login.microsoftonline.com/$Tid/discovery/v2.0/keys"

  val GoogleIssuer = "https://accounts.google.com"
  val GcpKeysUrl   = "https://www.googleapis.com/oauth2/v3/certs"
  val GcpUniqueId  = "112233445566778899001"
  val GcpEmail     = "loader@acme-prod.iam.gserviceaccount.com"
  val GcpAudience  = "warehouse.example.com"

  lazy val Key: RSAKey  = new RSAKeyGenerator(2048).keyID("rsa-1").generate()
  lazy val EcKey: ECKey = new ECKeyGenerator(Curve.P_256).keyID("ec-1").generate()
  // The same key id as Key, another key: its signatures fail against the published set.
  lazy val Other: RSAKey = new RSAKeyGenerator(2048).keyID("rsa-1").generate()

  def jwks(keys: JWK*): String = new JWKSet(keys.map(_.toPublicJWK).toList.asJava).toString

  /** The key set as JSON, as an oidc issuer's config stores it. */
  def jwksJson(keys: JWK*): Json = io.circe.parser.parse(jwks(keys*)).toOption.get

  def claims(
      iss: String = V2Issuer,
      aud: List[String] = List(Audience),
      exp: Option[Instant] = Some(Start.plusSeconds(3600)),
      nbf: Option[Instant] = None,
      extra: Map[String, AnyRef] = Map("tid" -> Tid, "oid" -> Oid, "azp" -> ClientId)
  ): JWTClaimsSet =
    val b = new JWTClaimsSet.Builder().issuer(iss).audience(aud.asJava)
    exp.foreach(e => b.expirationTime(Date.from(e)))
    nbf.foreach(n => b.notBeforeTime(Date.from(n)))
    extra.foreach((k, v) => b.claim(k, v))
    b.build()

  def signed(
      c: JWTClaimsSet = claims(),
      key: JWK = Key,
      alg: JWSAlgorithm = JWSAlgorithm.RS256
  ): String =
    val jwt = new SignedJWT(
      new JWSHeader.Builder(alg).keyID(key.getKeyID).`type`(JOSEObjectType.JWT).build(),
      c
    )
    jwt.sign(key match
      case r: RSAKey => new RSASSASigner(r)
      case e: ECKey  => new ECDSASigner(e)
      case other     => throw new IllegalArgumentException(other.getKeyType.toString))
    jwt.serialize()

  /** HS256 keyed with the RSA public key's bytes: the classic confusion attack. */
  def hmacWithPublicKey(c: JWTClaimsSet = claims()): String =
    val jwt =
      new SignedJWT(new JWSHeader.Builder(JWSAlgorithm.HS256).keyID(Key.getKeyID).build(), c)
    jwt.sign(new MACSigner(Key.toRSAPublicKey.getEncoded))
    jwt.serialize()

  def proof(c: JWTClaimsSet = claims()): String = JwtWorkloadVerifier.Prefix + signed(c)

  /** A key host serving `documents` by URL and `body()` for any other URL, counting fetches and
    * recording their URLs; down, it fails as the production retriever does.
    */
  final class Keys(
      body: () => String = () => jwks(Key, EcKey),
      documents: Map[String, String] = Map.empty
  ):
    val fetches                      = new AtomicInteger()
    val urls                         = new ConcurrentLinkedQueue[String]()
    @volatile var up                 = true
    val retriever: ResourceRetriever = url =>
      fetches.incrementAndGet()
      urls.add(url.toString)
      if up then new Resource(documents.getOrElse(url.toString, body()), "application/json")
      else throw new IOException(OidcBearerAuthenticator.JwksUnavailable)

  def verifier(keys: Keys = new Keys(), clock: Clock = Now): JwtWorkloadVerifier =
    new JwtWorkloadVerifier(clock, keys.retriever, keys.retriever, JwtWorkloadVerifier.Kinds)

  /** For specs that verify no JWT: any key fetch fails. */
  def noKeys(clock: Clock = Clock.systemUTC()): JwtWorkloadVerifier =
    val keys = new Keys()
    keys.up = false
    new JwtWorkloadVerifier(clock, keys.retriever, keys.retriever, JwtWorkloadVerifier.Kinds)

  def azureIssuer(
      id: String = "3" * 32,
      tenant: String = "acme",
      audience: Option[String] = None
  ): WorkloadIssuer =
    WorkloadIssuer(
      id,
      tenant,
      "corp-azure",
      WorkloadKind.Azure,
      Json.obj("entraTenantId" -> Json.fromString(Tid)),
      s"azure:$Tid",
      audience,
      0L,
      0L
    )

  /** A service account's ID token as the metadata server writes it with `format=full`. */
  def gcpClaims(
      iss: String = GoogleIssuer,
      aud: List[String] = List(GcpAudience),
      exp: Option[Instant] = Some(Start.plusSeconds(3600)),
      nbf: Option[Instant] = None,
      sub: Option[AnyRef] = Some(GcpUniqueId),
      email: Option[String] = Some(GcpEmail)
  ): JWTClaimsSet =
    claims(
      iss = iss,
      aud = aud,
      exp = exp,
      nbf = nbf,
      extra =
        Map[String, AnyRef]("azp" -> GcpUniqueId, "email_verified" -> java.lang.Boolean.TRUE) ++
          sub.map("sub" -> _) ++ email.map("email" -> _)
    )

  def gcpIssuer(
      id: String = "7" * 32,
      tenant: String = "acme",
      audience: Option[String] = None
  ): WorkloadIssuer =
    WorkloadIssuer(id, tenant, "corp-gcp", WorkloadKind.Gcp, Json.obj(), "gcp", audience, 0L, 0L)

  val K8sIssuer    = "https://oidc.eks.eu-west-3.amazonaws.com/id/ABC123"
  val K8sDiscovery = K8sIssuer + "/.well-known/openid-configuration"
  val K8sKeysUrl   = K8sIssuer + "/keys"
  val K8sSubject   = "system:serviceaccount:etl:loader"
  val K8sAudience  = "warehouse.example.com"

  /** A Kubernetes API server's discovery document: an issuer and its key URL, nothing else. */
  def discovery(issuer: String = K8sIssuer, jwksUri: String = K8sKeysUrl): String =
    Json.obj("issuer" -> Json.fromString(issuer), "jwks_uri" -> Json.fromString(jwksUri)).noSpaces

  /** A projected service account token as kubelet writes it. */
  def k8sClaims(
      iss: String = K8sIssuer,
      aud: List[String] = List(K8sAudience),
      exp: Option[Instant] = Some(Start.plusSeconds(3600)),
      sub: Option[AnyRef] = Some(K8sSubject)
  ): JWTClaimsSet =
    claims(
      iss = iss,
      aud = aud,
      exp = exp,
      extra = Map[String, AnyRef](
        "kubernetes.io" -> java.util.Map.of("namespace", "etl")
      ) ++ sub.map("sub" -> _)
    )

  def oidcIssuer(
      id: String = "9" * 32,
      tenant: String = "acme",
      url: String = K8sIssuer,
      jwks: Option[Json] = None,
      audience: Option[String] = None
  ): WorkloadIssuer =
    WorkloadIssuer(
      id,
      tenant,
      "corp-k8s",
      WorkloadKind.Oidc,
      Json.fromFields(("issuerUrl" -> Json.fromString(url)) :: jwks.map("jwks" -> _).toList),
      WorkloadRules.oidcIssuerKey(url).toOption.get,
      audience,
      0L,
      0L
    )
