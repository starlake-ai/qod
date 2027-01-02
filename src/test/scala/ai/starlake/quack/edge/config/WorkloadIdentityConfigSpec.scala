package ai.starlake.quack.edge.config

import com.typesafe.config.{ConfigFactory, ConfigResolveOptions}
import io.circe.Json
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import pureconfig.ConfigSource

class WorkloadIdentityConfigSpec extends AnyFlatSpec with Matchers:

  private def load(overlay: String): Either[String, WorkloadIdentityConfig] =
    val conf = ConfigFactory
      .parseString(overlay)
      .withFallback(ConfigFactory.parseResources("application.conf"))
      .resolve(ConfigResolveOptions.noSystem())
    ConfigSource
      .fromConfig(conf)
      .at("quack-flightsql.workloadIdentity")
      .load[WorkloadIdentityConfig]
      .left
      .map(_.prettyPrint())
      .flatMap(WorkloadIdentityConfig.validate)

  "the shipped block" should "be on, with no audience, no regions and no presets" in {
    val c = load("").toOption.get
    c shouldBe WorkloadIdentityConfig.default
    (c.enabled, c.deploymentAudience, c.awsRegionList, c.presets) shouldBe ((true, None, Nil, Nil))
  }

  it should "read the audience and the region list" in {
    val c = load(
      """quack-flightsql.workloadIdentity { audience = " warehouse.example.com ", awsRegions = "us-east-1, eu-west-3,," }"""
    ).toOption.get
    c.deploymentAudience shouldBe Some("warehouse.example.com")
    c.awsRegionList shouldBe List("us-east-1", "eu-west-3")
  }

  it should "read presets and render their config as JSON" in {
    val c = load(
      """quack-flightsql.workloadIdentity.presets = [
        |  { name = "corp-aws", kind = "aws", config { regions = ["us-east-1"] } }
        |]""".stripMargin
    ).toOption.get
    c.presets.map(p => (p.name, p.kind, p.configJson, p.audience)) shouldBe
      List(("corp-aws", "aws", Json.obj("regions" -> Json.arr(Json.fromString("us-east-1"))), None))
  }

  it should "read an azure preset's Entra tenant id as written, and refuse one that is no GUID" in {
    val tid   = "0A1B2C3D-4E5F-4A6B-8C7D-9E0F1A2B3C4D"
    val lower = tid.toLowerCase(java.util.Locale.ROOT)
    val c     = load(
      s"""quack-flightsql.workloadIdentity.presets = [
         |  { name = "corp-azure", kind = "azure", config { entraTenantId = "$tid" },
         |    audience = "api://warehouse.example.com" }
         |]""".stripMargin
    ).toOption.get
    // The preset path keeps the value as written; an issuer created from it stores it lowercase
    // (the console lowercases it, and the issuer write's rule does).
    c.presets.map(p => (p.name, p.kind, p.configJson, p.audience)) shouldBe List(
      (
        "corp-azure",
        "azure",
        Json.obj("entraTenantId" -> Json.fromString(tid)),
        Some("api://warehouse.example.com")
      )
    )
    ai.starlake.quack.model.WorkloadRules.azureConfig(c.presets.head.configJson) shouldBe Right(
      (Json.obj("entraTenantId" -> Json.fromString(lower)), s"azure:$lower")
    )
    val refusal = load(
      """quack-flightsql.workloadIdentity.presets = [{ name = "corp-azure", kind = "azure", config { entraTenantId = "not-a-guid" } }]"""
    ).left.toOption.get
    refusal should include("presets[0]")
    refusal should include("invalid_config")
  }

  it should "read a gcp preset with an empty config, and refuse one that holds anything" in {
    val c = load(
      """quack-flightsql.workloadIdentity.presets = [{ name = "corp-gcp", kind = "gcp", config {} }]"""
    ).toOption.get
    c.presets.map(p => (p.name, p.kind, p.configJson, p.audience)) shouldBe
      List(("corp-gcp", "gcp", Json.obj(), None))
    val refusal = load(
      """quack-flightsql.workloadIdentity.presets = [{ name = "corp-gcp", kind = "gcp", config { projectId = "p" } }]"""
    ).left.toOption.get
    refusal should include("presets[0]")
    refusal should include("invalid_config")
  }

  it should "read an oidc preset's issuer URL, and refuse one that is not https" in {
    val eks = "https://oidc.eks.eu-west-3.amazonaws.com/id/ABC123"
    val c   = load(
      s"""quack-flightsql.workloadIdentity.presets = [{ name = "corp-eks", kind = "oidc", config { issuerUrl = "$eks" } }]"""
    ).toOption.get
    c.presets.map(p => (p.name, p.kind, p.configJson)) shouldBe
      List(("corp-eks", "oidc", Json.obj("issuerUrl" -> Json.fromString(eks))))
    val refusal = load(
      """quack-flightsql.workloadIdentity.presets = [{ name = "corp-k8s", kind = "oidc", config { issuerUrl = "http://k8s.example.com" } }]"""
    ).left.toOption.get
    refusal should include("presets[0]")
    refusal should include("invalid_config")
  }

  it should "refuse a bad audience, an unknown region and a bad preset, naming the setting" in {
    load("""quack-flightsql.workloadIdentity.audience = "a b"""").left.toOption.get should include(
      "QOD_WORKLOAD_AUDIENCE"
    )
    load(
      """quack-flightsql.workloadIdentity.awsRegions = "us-iso-east-1""""
    ).left.toOption.get should include(
      "QOD_WORKLOAD_AWS_REGIONS"
    )
    load(
      """quack-flightsql.workloadIdentity.presets = [{ name = "1x", kind = "aws", config { regions = ["us-east-1"] } }]"""
    ).left.toOption.get should include("presets[0]")
    load(
      """quack-flightsql.workloadIdentity.presets = [{ name = "x", kind = "aws", config { regions = ["nowhere-1"] } }]"""
    ).left.toOption.get should include("presets[0]")
  }

  it should "hold the region list to the rule every aws issuer write applies, quoting no value" in {
    def regions(list: String) = load(s"""quack-flightsql.workloadIdentity.awsRegions = "$list"""")
    val many                  = (1 to 33).map(i => s"us-east-$i")
    List(
      "us-East-1"            -> "us-East-1",
      "us-east-1,cn-north-1" -> "cn-north-1",
      many.mkString(",")     -> "us-east-33",
      "us-iso-east-1"        -> "us-iso-east-1"
    ).foreach { case (list, value) =>
      val refusal = regions(list).left.toOption.get
      refusal should include("QOD_WORKLOAD_AWS_REGIONS")
      refusal should not include value
    }
    regions("us-East-1") shouldBe Left(
      "QOD_WORKLOAD_AWS_REGIONS (quack-flightsql.workloadIdentity.awsRegions) lists regions no " +
        "AWS issuer accepts: lowercase region names of one supported partition, at most 32"
    )
    regions(many.take(32).mkString(",")).map(_.awsRegionList.size) shouldBe Right(32)
  }

  "the registry" should "document the three settings, under the block's root" in {
    val entries = ai.starlake.quack.ondemand.api.ConfigRegistry.collect(
      ai.starlake.quack.ondemand.api.ConfigRegistry
        .rootsFor(classOf[Any], classOf[Any], classOf[Any], classOf[Any], classOf[Any])
        .filter(_._1 == "quack-flightsql.workloadIdentity")
    )
    entries.map(e => (e.path, e.envVar)).toSet shouldBe Set(
      ("quack-flightsql.workloadIdentity.enabled", "QOD_WORKLOAD_IDENTITY_ENABLED"),
      ("quack-flightsql.workloadIdentity.audience", "QOD_WORKLOAD_AUDIENCE"),
      ("quack-flightsql.workloadIdentity.awsRegions", "QOD_WORKLOAD_AWS_REGIONS")
    )
  }
