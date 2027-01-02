package ai.starlake.quack.edge.workload

import ai.starlake.quack.edge.auth.{OidcBearerAuthenticator, TenantIssuerGuard}
import ai.starlake.quack.model.{FederatedSecret, WorkloadIssuer, WorkloadKind}
import ai.starlake.sql.TooDeep
import com.github.benmanes.caffeine.cache.{Cache, Caffeine}
import com.nimbusds.jose.jwk.JWKSet
import com.nimbusds.jose.jwk.source.{
  ImmutableJWKSet,
  JWKSource,
  JWKSourceBuilder,
  RateLimitReachedException
}
import com.nimbusds.jose.proc.{BadJOSEException, JWSVerificationKeySelector, SecurityContext}
import com.nimbusds.jose.util.ResourceRetriever
import com.nimbusds.jose.{JOSEException, JWSAlgorithm, KeySourceException}
import com.nimbusds.jwt.proc.DefaultJWTProcessor
import com.nimbusds.jwt.{JWTClaimsSet, SignedJWT}
import com.typesafe.scalalogging.LazyLogging
import io.circe.Json

import java.io.IOException
import java.net.URI
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.text.ParseException
import java.time.{Clock, Duration}
import java.util.HexFormat
import java.util.concurrent.atomic.AtomicBoolean
import scala.jdk.CollectionConverters.*
import scala.util.Try

/** A JWT proof as read, before any key is fetched: the token, its issuer (`iss`, unverified), the
  * kind that recognised it and the issuer key it names. Prints no token: it signs in as its
  * workload until it expires.
  */
final case class JwtProof(token: String, iss: String, kind: JwtKind, issuerKey: String):
  override def toString: String =
    s"JwtProof(token=${FederatedSecret.RedactedMarker},iss=$iss,issuerKey=$issuerKey)"

/** Who a verified token names: the subject mappings are stored under, and the caller the audit row
  * names.
  */
final case class JwtCaller(subject: String, caller: String)

sealed trait JwtFailure
object JwtFailure:
  /** The token does not sign in; `category` is a [[WorkloadCategory]]. */
  final case class Refused(category: String) extends JwtFailure

  /** The issuer's keys could not be fetched; the caller may retry. */
  final case class Unavailable(cause: String) extends JwtFailure

/** Where an issuer's signing keys are. */
enum KeysAt:
  /** A key set at a URL its kind fixes (Microsoft's, Google's). */
  case Fixed(url: String)

  /** The key set the issuer URL's discovery document names (`jwks_uri`). */
  case Discovered(issuerUrl: String)

  /** A key set the issuer's config holds, as `WorkloadRules.oidcJwks` stored it. */
  case Inline(jwks: Json)

/** What one JWT issuer kind decides: which issuer key a token's `iss` names (no network), whether
  * that `iss` is the issuer's, where that issuer's signing keys are, and who its verified claims
  * name.
  */
trait JwtKind:
  def kind: WorkloadKind
  def issuerKeyOf(iss: String): Option[String]

  /** Whether a token whose `iss` is `iss`, which [[issuerKeyOf]] read as `issuer`'s key, is
    * `issuer`'s: true where the key pins the issuer, the URL exactly where the key normalizes it.
    */
  def issuerMatches(issuer: WorkloadIssuer, iss: String): Boolean

  /** Whether a token for `audience` whose `aud` also names another service is refused: that service
    * holds the token too, so whoever runs it could sign in with it.
    */
  def soleAudience: Boolean

  /** Where `issuer`'s signing keys are. */
  def keysAt(issuer: WorkloadIssuer): KeysAt

  /** Who a verified token names, from its claims exactly as signed ([[JwtKind.Signed]]). */
  def caller(issuer: WorkloadIssuer, claims: JwtKind.Signed): Either[String, JwtCaller]

object JwtKind:
  /** A verified token's claims as its JSON holds them. Nimbus' `JWTClaimsSet` rewrites the
    * registered ones: a numeric `sub` reads as text there, so a subject read from it would not be
    * the claim as signed.
    */
  type Signed = java.util.Map[String, AnyRef]

  /** A claim as non-empty text, or None (absent, empty or not a JSON string). */
  def text(claims: Signed, name: String): Option[String] =
    claims.get(name) match
      case s: String if s.nonEmpty => Some(s)
      case _                       => None

/** Verifies `qod_wi_v1_jwt_<compact JWS>` (spec section 6). [[readProof]] reads the token's shape
  * and its unverified `iss` with no network call, so a tenant with no issuer for it costs nothing;
  * [[verify]] checks that the token's `iss` is the issuer's (exactly, for oidc), then the signature
  * with the issuer's keys (a fixed URL's or a discovered one's, a cached, rate-limited key set per
  * issuer and URL; or the keys the issuer holds), then `exp`, `nbf` and `aud` against `clock`, then
  * the kind's claims. `retriever` fetches the URLs a kind fixes; `tenantRetriever` those a tenant
  * admin chose (an oidc issuer's discovery document and the `jwks_uri` it names), which in
  * production go only to public addresses or hosts the operator listed ([[TenantIssuerGuard]]).
  */
final class JwtWorkloadVerifier private[quack] (
    clock: Clock,
    retriever: ResourceRetriever,
    tenantRetriever: ResourceRetriever,
    kinds: List[JwtKind]
) extends LazyLogging:
  import JwtWorkloadVerifier.*

  private val keySets: Cache[String, KeySet] =
    Caffeine
      .newBuilder()
      .maximumSize(MaxKeySets.toLong)
      .expireAfterAccess(KeySetIdle)
      .build[String, KeySet]()

  private val discovery = new OidcKeysDiscovery(tenantRetriever)

  /** The proof's token, issuer and issuer key, or a [[WorkloadCategory]]. */
  def readProof(proof: String): Either[String, JwtProof] =
    // A signed token's claims are its signer's to build; one nested deep enough could overflow a
    // parser's stack, and a StackOverflowError is fatal under IOApp.
    TooDeep.orElse[Either[String, JwtProof]](Left(WorkloadCategory.MalformedProof))(read(proof))

  /** Who `proof` names, once its signature, time and audience are checked for `issuer`. A proof
    * [[readProof]] read for another issuer (key or kind) is refused before any key is fetched.
    */
  def verify(
      proof: JwtProof,
      issuer: WorkloadIssuer,
      audience: String
  ): Either[JwtFailure, JwtCaller] =
    if proof.issuerKey != issuer.issuerKey || proof.kind.kind != issuer.kind then
      Left(JwtFailure.Refused(WorkloadCategory.UnknownIssuer))
    else if !proof.kind.issuerMatches(issuer, proof.iss) then
      Left(JwtFailure.Refused(WorkloadCategory.IssuerMismatch))
    else
      TooDeep.orElse[Either[JwtFailure, JwtCaller]](
        Left(JwtFailure.Refused(WorkloadCategory.MalformedProof))
      )(checked(proof, issuer, audience))

  private def read(proof: String): Either[String, JwtProof] =
    val token = proof.stripPrefix(Prefix)
    if !proof.startsWith(Prefix) || proof.length > MaxProofChars || !CompactJws.matches(token) then
      Left(WorkloadCategory.MalformedProof)
    else
      Try(SignedJWT.parse(token).getJWTClaimsSet).toOption match
        case None         => Left(WorkloadCategory.MalformedProof)
        case Some(claims) =>
          Option(claims.getIssuer)
            .flatMap(iss =>
              kinds.iterator
                .flatMap(k => k.issuerKeyOf(iss).map(key => JwtProof(token, iss, k, key)))
                .nextOption()
            )
            .toRight(WorkloadCategory.UnknownIssuer)

  private def checked(
      proof: JwtProof,
      issuer: WorkloadIssuer,
      audience: String
  ): Either[JwtFailure, JwtCaller] =
    keySet(proof.kind, issuer).left
      .map(JwtFailure.Unavailable(_))
      .flatMap(signedWith(_, proof))
      .flatMap((claims, asSigned) =>
        claimsChecked(proof, issuer, audience, claims, asSigned).left.map(JwtFailure.Refused(_))
      )

  /** The token's claims once its signature verifies with `keys`, as Nimbus and as signed. */
  private def signedWith(
      keys: KeySet,
      proof: JwtProof
  ): Either[JwtFailure, (JWTClaimsSet, JwtKind.Signed)] =
    try
      val jwt    = SignedJWT.parse(proof.token)
      val claims = keys.processor.process(jwt, null)
      Right((claims, Option(jwt.getPayload.toJSONObject).getOrElse(java.util.Map.of())))
    catch
      case _: RateLimitReachedException =>
        // Nimbus lets two fetches through per 30 s window and refuses the next. After a failed
        // fetch that is the outage going on; after a good one, a key id the issuer does not
        // publish.
        Left(
          if keys.lastFetchFailed.get then
            JwtFailure.Unavailable(OidcBearerAuthenticator.JwksUnavailable)
          else JwtFailure.Refused(WorkloadCategory.BadSignature)
        )
      case _: KeySourceException =>
        // The retriever records a fetch whose bytes arrived as good; a body that is no key set
        // failed all the same, and the rate limit that follows must read as the outage.
        keys.lastFetchFailed.set(true)
        Left(JwtFailure.Unavailable(OidcBearerAuthenticator.JwksUnavailable))
      case _: ParseException => Left(JwtFailure.Refused(WorkloadCategory.MalformedProof))
      case _: BadJOSEException | _: JOSEException =>
        Left(JwtFailure.Refused(WorkloadCategory.BadSignature))

  /** `exp` (required), `nbf`, `aud`, then the kind's claims (read as signed), against this
    * verifier's clock.
    */
  private def claimsChecked(
      proof: JwtProof,
      issuer: WorkloadIssuer,
      audience: String,
      claims: JWTClaimsSet,
      asSigned: JwtKind.Signed
  ): Either[String, JwtCaller] =
    val now       = clock.instant()
    val notBefore = Option(claims.getNotBeforeTime).map(_.toInstant)
    val audiences = Option(claims.getAudience).map(_.asScala.toList).getOrElse(Nil)
    Option(claims.getExpirationTime).map(_.toInstant) match
      case None                                            => Left(WorkloadCategory.MissingClaim)
      case Some(exp) if !now.isBefore(exp.plus(ClockSkew)) => Left(WorkloadCategory.ExpiredProof)
      case _ if notBefore.exists(n => now.isBefore(n.minus(ClockSkew))) =>
        Left(WorkloadCategory.ExpiredProof)
      case _ if !audiences.contains(audience) => Left(WorkloadCategory.WrongAudience)
      case _ if proof.kind.soleAudience && audiences.exists(_ != audience) =>
        Left(WorkloadCategory.WrongAudience)
      case _ => proof.kind.caller(issuer, asSigned)

  /** The issuer's key set, or why its keys cannot be had (a discovery that failed, a stored key set
    * that does not parse).
    */
  private def keySet(kind: JwtKind, issuer: WorkloadIssuer): Either[String, KeySet] =
    kind.keysAt(issuer) match
      case KeysAt.Fixed(url)            => Right(remote(issuer, url, retriever))
      case KeysAt.Discovered(issuerUrl) =>
        discovery.jwksUri(issuerUrl).map(remote(issuer, _, tenantRetriever))
      case KeysAt.Inline(jwks) => stored(issuer, jwks)

  private def remote(issuer: WorkloadIssuer, url: String, through: ResourceRetriever): KeySet =
    keySets.get(s"${issuer.id} $url", _ => KeySet.remote(url, through))

  /** The keys the issuer's config holds, cached by their digest so that replaced keys apply at the
    * next sign-in. Every writer validated them; keys that do not parse answer as an outage.
    */
  private def stored(issuer: WorkloadIssuer, jwks: Json): Either[String, KeySet] =
    val text = jwks.noSpaces
    Option(keySets.get(s"${issuer.id} inline ${sha256(text)}", _ => KeySet.inline(text).orNull))
      .toRight {
        logger.warn(
          s"workload issuer ${issuer.name} of tenant ${issuer.tenantId}: its stored key set " +
            "does not parse; replace it"
        )
        OidcBearerAuthenticator.JwksUnavailable
      }

  private def sha256(text: String): String =
    HexFormat
      .of()
      .formatHex(
        MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8))
      )

object JwtWorkloadVerifier:
  /** Every JWT proof starts so; the compact JWS follows. */
  val Prefix = "qod_wi_v1_jwt_"

  /** The longest proof read, prefix included (spec: "at most 16 KiB"). */
  val MaxProofChars = 16384

  /** How far the client's clock may be from this one, for `exp` and `nbf`. */
  val ClockSkew: Duration = Duration.ofSeconds(60)

  /** Key sets kept at once, and how long one unused is kept. */
  val MaxKeySets           = 1024
  val KeySetIdle: Duration = Duration.ofHours(1)

  val Algorithms: Set[JWSAlgorithm] = Set(
    JWSAlgorithm.RS256,
    JWSAlgorithm.RS384,
    JWSAlgorithm.RS512,
    JWSAlgorithm.ES256,
    JWSAlgorithm.ES384,
    JWSAlgorithm.ES512
  )

  private val CompactJws = "[A-Za-z0-9_-]+\\.[A-Za-z0-9_-]+\\.[A-Za-z0-9_-]+".r

  /** The JWT kinds, in the order a token's `iss` is offered to them: the fixed issuers first, then
    * oidc, which takes any https URL their hosts are not.
    */
  val Kinds: List[JwtKind] = List(AzureIssuers, GcpIssuers, OidcIssuers)

  /** The production verifier: the system clock, the bounded JWKS retrievers (`guard` judging every
    * URL a tenant admin chose, redirects included), [[Kinds]].
    */
  def apply(guard: TenantIssuerGuard): JwtWorkloadVerifier =
    new JwtWorkloadVerifier(
      Clock.systemUTC(),
      OidcBearerAuthenticator.jwksRetriever,
      OidcBearerAuthenticator.tenantJwksRetriever(guard),
      Kinds
    )

/** One issuer's keys: the processor verifying with them, and whether their last fetch failed
  * (never, for keys the issuer holds).
  */
private final class KeySet(source: JWKSource[SecurityContext], val lastFetchFailed: AtomicBoolean):
  val processor: DefaultJWTProcessor[SecurityContext] =
    val p = new DefaultJWTProcessor[SecurityContext]()
    p.setJWSKeySelector(
      new JWSVerificationKeySelector[SecurityContext](
        JwtWorkloadVerifier.Algorithms.asJava,
        source
      )
    )
    // Every claim is judged in claimsChecked against the verifier's clock: Nimbus' default
    // verifier reads the system clock and lets a token with no exp through.
    p.setJWTClaimsSetVerifier(null)
    p

private object KeySet:
  /** A cached, rate-limited source over `url` (no refresh-ahead, so it owns no executor and needs
    * no close when the cache drops it), recording whether its last fetch failed.
    */
  def remote(url: String, retriever: ResourceRetriever): KeySet =
    val failed                       = new AtomicBoolean(false)
    val recording: ResourceRetriever = u =>
      try
        val resource = retriever.retrieveResource(u)
        failed.set(false)
        resource
      catch
        case e: IOException =>
          failed.set(true)
          throw e
    val source = JWKSourceBuilder
      .create[SecurityContext](URI.create(url).toURL, recording)
      .refreshAheadCache(false)
      .build()
    new KeySet(source, failed)

  /** The keys an issuer's config holds, or None when they do not parse. */
  def inline(jwks: String): Option[KeySet] =
    Try(JWKSet.parse(jwks)).toOption.map(set =>
      new KeySet(new ImmutableJWKSet[SecurityContext](set), new AtomicBoolean(false))
    )
