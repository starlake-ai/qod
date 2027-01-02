package ai.starlake.quack.edge.workload

import ai.starlake.quack.edge.auth.OidcBearerAuthenticator
import ai.starlake.quack.ondemand.runtime.testkit.LogCapture
import ch.qos.logback.classic.Level
import com.nimbusds.jose.util.{Resource, ResourceRetriever}
import io.circe.Json
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.util.concurrent.atomic.AtomicInteger
import scala.jdk.CollectionConverters.*

class OidcKeysDiscoverySpec extends AnyFlatSpec with Matchers:
  import JwtWorkloadVerifierSpec.{discovery, K8sDiscovery, K8sIssuer, K8sKeysUrl, Keys}

  private def over(documents: Map[String, String]): (OidcKeysDiscovery, Keys) =
    val keys = new Keys(documents = documents)
    (new OidcKeysDiscovery(keys.retriever), keys)

  private val LoggerName = classOf[OidcKeysDiscovery].getName

  "jwksUri" should "read the jwks_uri of the issuer's discovery document, once" in {
    val (d, keys) = over(Map(K8sDiscovery -> discovery()))
    d.jwksUri(K8sIssuer) shouldBe Right(K8sKeysUrl)
    d.jwksUri(K8sIssuer) shouldBe Right(K8sKeysUrl)
    keys.urls.asScala.toList shouldBe List(K8sDiscovery)
  }

  it should "read the document beside an issuer URL ending in '/', and hold it to that URL" in {
    val aks       = "https://westeurope.oic.prod-aks.azure.com/t/u/"
    val doc       = aks + ".well-known/openid-configuration"
    val (d, keys) = over(Map(doc -> discovery(aks, aks + "openid/v1/jwks")))
    d.jwksUri(aks) shouldBe Right(aks + "openid/v1/jwks")
    keys.urls.asScala.toList shouldBe List(doc)
  }

  it should "refuse a document naming another issuer, no https jwks_uri, or no JSON, quoting none" in
    List(
      discovery(issuer = K8sIssuer + "/"),
      discovery(jwksUri = "http://internal.example/keys"),
      discovery(jwksUri = "https://u@internal.example/keys"),
      discovery(jwksUri = "https://" + "a" * 2048),
      Json.obj("issuer" -> Json.fromString(K8sIssuer)).noSpaces,
      Json.obj("jwks_uri" -> Json.fromString(K8sKeysUrl)).noSpaces,
      "secret-looking <html>",
      "[" * 10000
    ).foreach { doc =>
      val (d, _)           = over(Map(K8sDiscovery -> doc))
      val (answer, events) = LogCapture.logged(LoggerName)(d.jwksUri(K8sIssuer))
      withClue(doc.take(60)) {
        answer shouldBe Left(OidcBearerAuthenticator.JwksUnavailable)
        events.map(_.getLevel) shouldBe List(Level.WARN)
        events.map(_.getFormattedMessage).mkString should not include "secret-looking"
        events.map(_.getFormattedMessage).mkString should include(K8sIssuer)
      }
    }

  it should "remember a failure rather than fetch again at once, logging it at DEBUG only" in {
    val (d, keys) = over(Map.empty)
    keys.up = false
    val (first, events) = LogCapture.logged(LoggerName)(d.jwksUri(K8sIssuer))
    first shouldBe Left(OidcBearerAuthenticator.JwksUnavailable)
    events.map(e => (e.getLevel, e.getFormattedMessage)) shouldBe
      List((Level.DEBUG, s"oidc issuer $K8sIssuer: discovery document unavailable"))
    d.jwksUri(K8sIssuer).isLeft shouldBe true
    keys.fetches.get() shouldBe 1
  }

  it should "not remember a full exchange pool, which says nothing of the issuer, nor log it" in {
    val fetches                      = new AtomicInteger()
    val retriever: ResourceRetriever = _ =>
      if fetches.incrementAndGet() == 1 then throw new OidcBearerAuthenticator.JwksBusy()
      else new Resource(discovery(), "application/json")
    val d               = new OidcKeysDiscovery(retriever)
    val (first, events) = LogCapture.logged(LoggerName)(d.jwksUri(K8sIssuer))
    first shouldBe Left(OidcBearerAuthenticator.JwksUnavailable)
    events shouldBe empty
    d.jwksUri(K8sIssuer) shouldBe Right(K8sKeysUrl)
    fetches.get() shouldBe 2
  }
