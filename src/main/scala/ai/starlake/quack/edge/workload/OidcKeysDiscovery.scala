package ai.starlake.quack.edge.workload

import ai.starlake.quack.edge.auth.OidcBearerAuthenticator
import ai.starlake.sql.TooDeep
import com.github.benmanes.caffeine.cache.{Cache, Caffeine, Expiry}
import com.nimbusds.jose.util.ResourceRetriever
import com.typesafe.scalalogging.LazyLogging
import io.circe.parser

import java.io.IOException
import java.net.URI
import java.time.Duration
import scala.util.{Failure, Success, Try}

/** The `jwks_uri` of an oidc issuer, read from its discovery document (`<issuer URL, one trailing
  * '/' dropped>/.well-known/openid-configuration`) through `retriever`, the bounded JWKS retriever
  * of tenant-chosen URLs in production (`OidcBearerAuthenticator.tenantJwksRetriever`: public
  * addresses or hosts the operator listed only, 50 KiB, 5 s, https never downgraded). A Kubernetes
  * API server's document names only `issuer` and `jwks_uri`, so
  * [[ai.starlake.quack.edge.auth.OidcDiscovery]], which needs a login provider's endpoints too,
  * cannot read it. The document's `issuer` must be the URL exactly (OIDC Discovery 1.0 section 4.3)
  * and its `jwks_uri` an https URL of at most [[OidcKeysDiscovery.MaxUriChars]] characters. An
  * answer is kept a day, a failure 10 s, per replica; one read at a time per URL. A read refused
  * for lack of a free exchange with identity providers ([[OidcBearerAuthenticator.JwksBusy]]) says
  * nothing of the issuer and is not kept, as in `OidcDiscovery`: kept, one tenant's flood against
  * its own issuer would fail another tenant's healthy one for 10 s. A tenant admin names the URL
  * and anyone can make the manager read it, so nothing of a document is quoted, and a read that
  * fails is logged at DEBUG only.
  */
final class OidcKeysDiscovery(retriever: ResourceRetriever) extends LazyLogging:
  import OidcKeysDiscovery.*

  private val answers: Cache[String, Either[String, String]] =
    Caffeine
      .newBuilder()
      .maximumSize(MaxEntries.toLong)
      .expireAfter(new Expiry[String, Either[String, String]] {
        override def expireAfterCreate(
            url: String,
            answer: Either[String, String],
            now: Long
        ): Long = ttl(answer)
        override def expireAfterUpdate(
            url: String,
            answer: Either[String, String],
            now: Long,
            left: Long
        ): Long = ttl(answer)
        override def expireAfterRead(
            url: String,
            answer: Either[String, String],
            now: Long,
            left: Long
        ): Long = left
      })
      .build[String, Either[String, String]]()

  /** The key URL `issuerUrl`'s discovery document names, or [[Unavailable]]. */
  def jwksUri(issuerUrl: String): Either[String, String] =
    // None (a full exchange pool) maps to null, which Caffeine keeps nothing for.
    Option(answers.get(issuerUrl, url => fetch(url).orNull)).getOrElse(Left(Unavailable))

  private def ttl(answer: Either[String, String]): Long =
    (if answer.isRight then DocumentTtl else FailureTtl).toNanos

  /** The answer to keep, or None for a read refused for lack of a free exchange (not kept). */
  private def fetch(issuerUrl: String): Option[Either[String, String]] =
    Try(retriever.retrieveResource(URI.create(issuerUrl.stripSuffix("/") + WellKnown).toURL)) match
      // The retriever logged it at DEBUG.
      case Failure(_: OidcBearerAuthenticator.JwksBusy) => None
      // The retriever logged why; DEBUG here, as anyone can make the manager read the document.
      case Failure(_: IOException) =>
        logger.debug(s"oidc issuer $issuerUrl: discovery document unavailable")
        Some(Left(Unavailable))
      case Failure(other) =>
        logger.warn(s"oidc issuer $issuerUrl: discovery read failed: ${other.getClass.getName}")
        Some(Left(Unavailable))
      case Success(resource) =>
        read(issuerUrl, resource.getContent) match
          case Right(uri) => Some(Right(uri))
          case Left(why)  =>
            logger.warn(s"oidc issuer $issuerUrl: $why")
            Some(Left(Unavailable))

  private def read(issuerUrl: String, body: String): Either[String, String] =
    TooDeep.orElse[Either[String, String]](Left(NotJson)) {
      parser.parse(body).toOption.flatMap(_.asObject) match
        case None      => Left(NotJson)
        case Some(doc) =>
          val issuer = doc("issuer").flatMap(_.asString)
          val uri    = doc("jwks_uri").flatMap(_.asString)
          if !issuer.contains(issuerUrl) then
            Left("its discovery document names no issuer, or another one than the issuer URL")
          else
            uri
              .filter(isHttpsUrl)
              .toRight(
                s"its discovery document names no https jwks_uri of at most $MaxUriChars characters"
              )
    }

  private def isHttpsUrl(s: String): Boolean =
    s.length <= MaxUriChars && !s.exists(c => c.isWhitespace || c.isControl) &&
      Try(new URI(s)).toOption.exists(u =>
        u.getScheme == "https" && u.getHost != null && u.getRawUserInfo == null &&
          u.getRawFragment == null
      )

object OidcKeysDiscovery:
  val WellKnown             = "/.well-known/openid-configuration"
  val DocumentTtl: Duration = Duration.ofDays(1)
  val FailureTtl: Duration  = Duration.ofSeconds(10)
  val MaxEntries            = 1024
  val MaxUriChars           = 2048

  /** The one answer a failure gives: the sign-in reads it as keys it could not fetch. */
  val Unavailable: String = OidcBearerAuthenticator.JwksUnavailable

  private val NotJson = "its discovery document is no JSON object"
