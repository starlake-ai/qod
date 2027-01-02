package ai.starlake.quack.model

import com.nimbusds.jose.jwk.gen.{ECKeyGenerator, OctetSequenceKeyGenerator, RSAKeyGenerator}
import com.nimbusds.jose.jwk.{Curve, JWK, JWKSet, KeyUse}
import io.circe.Json
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.jdk.CollectionConverters.*

class WorkloadRulesSpec extends AnyFlatSpec with Matchers:

  private def regions(rs: String*): Json =
    Json.obj("regions" -> Json.fromValues(rs.map(Json.fromString)))
  private def code[A](e: Either[String, A]): String =
    e.fold(_.takeWhile(_ != ':'), a => fail(s"expected a refusal, got Right($a)"))

  "name" should "take 1 to 63 letters, digits, '_' or '-', starting with a letter" in {
    WorkloadRules.name(" corp-aws ") shouldBe Right("corp-aws")
    WorkloadRules.name("a" * 63) shouldBe Right("a" * 63)
    List("", "1aws", "a" * 64, "corp aws", "corp.aws", "é").foreach(n =>
      withClue(n)(code(WorkloadRules.name(n)) shouldBe "invalid_name")
    )
  }

  "kind" should "take aws, azure, gcp and oidc, and refuse anything else" in {
    WorkloadRules.kind("AWS") shouldBe Right(WorkloadKind.Aws)
    WorkloadRules.kind(" Azure ") shouldBe Right(WorkloadKind.Azure)
    WorkloadRules.kind("GCP") shouldBe Right(WorkloadKind.Gcp)
    WorkloadRules.kind(" OIDC ") shouldBe Right(WorkloadKind.Oidc)
    code(WorkloadRules.kind("iam")) shouldBe "invalid_kind"
    WorkloadRules.kind("iam").left.toOption.get should include("aws, azure, gcp, oidc")
  }

  "audience" should "read blank as the deployment's" in {
    WorkloadRules.audience(None) shouldBe Right(None)
    WorkloadRules.audience(Some("  ")) shouldBe Right(None)
    WorkloadRules.audience(Some(" warehouse.example.com ")) shouldBe Right(
      Some("warehouse.example.com")
    )
    WorkloadRules.audience(Some("https://qod.example.com/flight")) shouldBe
      Right(Some("https://qod.example.com/flight"))
    List("a b", "a\nb", "x" * 256, "a;b").foreach(a =>
      withClue(a)(code(WorkloadRules.audience(Some(a))) shouldBe "invalid_audience")
    )
  }

  "awsConfig" should "store the regions sorted and distinct, keyed by their partition" in {
    WorkloadRules.awsConfig(regions("eu-west-3", "eu-west-1", "eu-west-3")) shouldBe
      Right((regions("eu-west-1", "eu-west-3"), "aws:aws"))
    WorkloadRules.awsConfig(regions("cn-north-1")) shouldBe Right(
      (regions("cn-north-1"), "aws:aws-cn")
    )
    WorkloadRules.awsConfig(regions("eusc-de-east-1")).map(_._2) shouldBe Right("aws:aws-eusc")
  }

  it should "refuse anything else" in
    List(
      Json.obj(),
      Json.fromString("eu-west-3"),
      regions(),
      regions((1 to 33).map(i => s"eu-west-$i")*),
      regions("eu-west-3", "cn-north-1"),
      regions("us-iso-east-1"),
      regions("EU-WEST-3"),
      // botocore's `\w+` places these in `aws`: only the lowercase region pattern refuses them
      regions("us-EAST-1"),
      regions("us-east_x-1"),
      Json.obj("regions" -> Json.arr(Json.fromInt(1))),
      Json.obj("regions" -> Json.arr(Json.fromString("eu-west-3")), "extra" -> Json.True)
    ).foreach(c => withClue(c.noSpaces)(code(WorkloadRules.awsConfig(c)) shouldBe "invalid_config"))

  private val Tid            = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
  private def entra(v: Json) = Json.obj("entraTenantId" -> v)

  "azureConfig" should "take one Entra tenant id, stored lowercase and keyed azure:<id>" in {
    WorkloadRules.config(
      WorkloadKind.Azure,
      entra(Json.fromString(s" ${Tid.toUpperCase} "))
    ) shouldBe
      Right((entra(Json.fromString(Tid)), s"azure:$Tid"))
    List(
      Json.obj(),
      entra(Json.fromString("")),
      entra(Json.fromString("contoso.onmicrosoft.com")),
      entra(Json.fromString(s"{$Tid}")),
      entra(Json.fromString(Tid.replace("-", ""))),
      entra(Json.fromInt(1)),
      Json.obj("tenantId"      -> Json.fromString(Tid)),
      Json.obj("entraTenantId" -> Json.fromString(Tid), "extra" -> Json.True),
      Json.fromString(Tid)
    ).foreach(c =>
      withClue(c.noSpaces)(code(WorkloadRules.azureConfig(c)) shouldBe "invalid_config")
    )
  }

  "subject" should "read an Azure object id as its GUID, lowercased" in {
    val oid = "5e6f7a8b-9c0d-4e1f-a2b3-c4d5e6f7a8b9"
    WorkloadRules.subject(WorkloadKind.Azure, s"azure:$Tid", s" ${oid.toUpperCase} ") shouldBe
      Right(oid)
    List("not-a-guid", "", "arn:aws:iam::123456789012:role/r", s"$oid-x").foreach(s =>
      withClue(s)(
        code(WorkloadRules.subject(WorkloadKind.Azure, s"azure:$Tid", s)) shouldBe "invalid_subject"
      )
    )
  }

  "gcpConfig" should "take only an empty object, keyed gcp" in {
    WorkloadRules.config(WorkloadKind.Gcp, Json.obj()) shouldBe Right((Json.obj(), "gcp"))
    List(
      Json.obj("projectId" -> Json.fromString("acme-prod")),
      Json.obj("regions"   -> Json.arr()),
      Json.arr(),
      Json.Null,
      Json.fromString("{}")
    ).foreach(c => withClue(c.noSpaces)(code(WorkloadRules.gcpConfig(c)) shouldBe "invalid_config"))
  }

  "subject" should "read a gcp subject as a service account's unique id, its digits only" in {
    val id = "112233445566778899001"
    WorkloadRules.subject(WorkloadKind.Gcp, "gcp", s" $id ") shouldBe Right(id)
    WorkloadRules.subject(WorkloadKind.Gcp, "gcp", "1") shouldBe Right("1")
    WorkloadRules.subject(WorkloadKind.Gcp, "gcp", "1" * 32) shouldBe Right("1" * 32)
    List(
      "",
      "loader@acme-prod.iam.gserviceaccount.com",
      "serviceAccount:loader@acme-prod.iam.gserviceaccount.com",
      s"$id-x",
      "1" * 33,
      "-112233",
      "１２３" // full-width digits: not ASCII
    ).foreach(s =>
      withClue(s)(
        code(WorkloadRules.subject(WorkloadKind.Gcp, "gcp", s)) shouldBe "invalid_subject"
      )
    )
    WorkloadRules
      .subject(WorkloadKind.Gcp, "gcp", "loader@acme-prod.iam.gserviceaccount.com")
      .left
      .toOption
      .get should include("uniqueId")
  }

  "subject" should "read a role ARN as the role without its path, its name lowercased" in {
    WorkloadRules.subject(
      WorkloadKind.Aws,
      "aws:aws",
      "arn:aws:iam::123456789012:role/etl/Loader"
    ) shouldBe
      Right("arn:aws:iam::123456789012:role/loader")
    WorkloadRules.subject(
      WorkloadKind.Aws,
      "aws:aws",
      "arn:aws:sts::123456789012:assumed-role/Loader/i-0abc"
    ) shouldBe Right("arn:aws:iam::123456789012:role/loader")
    WorkloadRules.subject(
      WorkloadKind.Aws,
      "aws:aws-cn",
      "arn:aws-cn:iam::123456789012:role/x"
    ) shouldBe
      Right("arn:aws-cn:iam::123456789012:role/x")
  }

  it should "refuse another partition, a user, the root and garbage" in
    List(
      "arn:aws-cn:iam::123456789012:role/loader",
      "arn:aws:iam::123456789012:user/alice",
      "arn:aws:iam::123456789012:root",
      "arn:aws:iam::12345:role/loader",
      "loader",
      ""
    ).foreach(s =>
      withClue(s)(
        code(WorkloadRules.subject(WorkloadKind.Aws, "aws:aws", s)) shouldBe "invalid_subject"
      )
    )

  "newId" should "be 32 lowercase hex digits" in {
    WorkloadRules.newId() should fullyMatch regex "[0-9a-f]{32}"
  }

  private def oidc(url: String, jwks: Option[Json] = None): Json =
    Json.fromFields(("issuerUrl" -> Json.fromString(url)) :: jwks.map("jwks" -> _).toList)

  private lazy val Rsa = new RSAKeyGenerator(2048).keyID("k1").generate()
  private lazy val Ec  = new ECKeyGenerator(Curve.P_256).keyID("k2").generate()

  /** The key set as `kubectl get --raw /openid/v1/jwks` prints it, private members included when a
    * key holds them.
    */
  private def keySet(keys: JWK*): Json =
    io.circe.parser.parse(new JWKSet(keys.toList.asJava).toString(false)).toOption.get

  "oidcConfig" should "store the URL trimmed and key it by its authority lowercased, one '/' dropped" in {
    val eks = "https://oidc.eks.eu-west-3.amazonaws.com/id/ABC123"
    WorkloadRules.config(WorkloadKind.Oidc, oidc(s" $eks ")) shouldBe
      Right((oidc(eks), s"oidc:$eks"))
    WorkloadRules.oidcIssuerKey("https://West.OIC.prod-aks.azure.com/T/u/") shouldBe
      Right("oidc:https://west.oic.prod-aks.azure.com/T/u")
    WorkloadRules.oidcIssuerKey("https://k8s.example.com:6443") shouldBe
      Right("oidc:https://k8s.example.com:6443")
    WorkloadRules.oidcIssuerKey("https://k8s.example.com/") shouldBe
      WorkloadRules.oidcIssuerKey("https://k8s.example.com")
  }

  it should "refuse a URL that is not plain https, and a host another kind verifies" in {
    List(
      "",
      "k8s.example.com",
      "http://k8s.example.com",
      "HTTPS://k8s.example.com",
      "https://",
      "https://u:p@k8s.example.com",
      "https://k8s.example.com/?x=1",
      "https://k8s.example.com/#f",
      "https://k8s.example.com/a b",
      "https://" + "a" * 2048,
      "https://login.microsoftonline.com/0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d/v2.0",
      "https://sts.windows.net/0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d/",
      "https://accounts.google.com",
      "https://accounts.google.com./x",
      "https://Login.MicrosoftOnline.com./0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d/v2.0"
    ).foreach(u =>
      withClue(u)(code(WorkloadRules.config(WorkloadKind.Oidc, oidc(u))) shouldBe "invalid_config")
    )
    WorkloadRules.oidcIssuerKey("https://accounts.google.com").left.toOption.get should
      include("verified by the gcp kind")
    // A host's one trailing '.' names the same host: refused by the same lookup, not the shape.
    WorkloadRules.oidcIssuerKey("https://accounts.google.com./x").left.toOption.get should
      include("verified by the gcp kind")
    WorkloadRules.oidcIssuerKey("https://sts.windows.net./t/").left.toOption.get should
      include("verified by the azure kind")
    // A token's iss is read exactly: one with a space around it names no issuer.
    code(WorkloadRules.oidcIssuerKey(" https://k8s.example.com")) shouldBe "invalid_config"
    List(
      Json.obj(),
      Json.obj("issuerUrl" -> Json.fromInt(1)),
      oidc("https://k8s.example.com").deepMerge(Json.obj("audience" -> Json.fromString("x")))
    ).foreach(c =>
      withClue(c.noSpaces)(code(WorkloadRules.oidcConfig(c)) shouldBe "invalid_config")
    )
  }

  it should "take a URL of exactly the longest length, and refuse one character more" in {
    val base    = "https://k8s.example.com/"
    val longest = base + "a" * (WorkloadRules.MaxOidcIssuerUrlChars - base.length)
    longest.length shouldBe 2048
    WorkloadRules.config(WorkloadKind.Oidc, oidc(longest)) shouldBe
      Right((oidc(longest), s"oidc:$longest"))
    code(WorkloadRules.config(WorkloadKind.Oidc, oidc(longest + "a"))) shouldBe "invalid_config"
  }

  "oidcJwks" should "keep public RSA and EC signing keys, as Nimbus prints them" in {
    val stored = WorkloadRules.oidcJwks(keySet(Rsa.toPublicJWK, Ec.toPublicJWK)).toOption.get
    val keys   = JWKSet.parse(stored.noSpaces).getKeys.asScala.toList
    keys.map(_.getKeyID) shouldBe List("k1", "k2")
    keys.exists(_.isPrivate) shouldBe false
    WorkloadRules.oidcJwks(stored) shouldBe Right(stored)
    WorkloadRules.config(WorkloadKind.Oidc, oidc("https://k8s.example.com", Some(stored))) shouldBe
      Right((oidc("https://k8s.example.com", Some(stored)), "oidc:https://k8s.example.com"))
  }

  it should "refuse a private key, a weak, symmetric or encryption key, no key and garbage" in {
    List(
      keySet(Rsa),
      keySet(new RSAKeyGenerator(1024, true).keyID("w").generate().toPublicJWK),
      keySet(new OctetSequenceKeyGenerator(256).keyID("s").generate()),
      keySet(new RSAKeyGenerator(2048).keyUse(KeyUse.ENCRYPTION).generate().toPublicJWK),
      Json.obj("keys" -> Json.arr()),
      Json.obj("keys" -> Json.arr(Json.obj("kty" -> Json.fromString("XYZ")))),
      Json.obj("keys" -> Json.fromString("x")),
      Json.obj("keys" -> Json.arr(Json.obj("kty" -> Json.fromString("RSA")))),
      Json.fromString("{\"keys\":[]}"),
      Json.obj(
        "keys" -> Json.arr(
          Json.obj("kty" -> Json.fromString("RSA"), "n" -> Json.fromString("A" * 51200))
        )
      )
    ).foreach(j =>
      withClue(j.noSpaces.take(80))(code(WorkloadRules.oidcJwks(j)) shouldBe "invalid_config")
    )
    WorkloadRules.oidcJwks(keySet(Rsa)).left.toOption.get should include("private")
  }

  it should "say an empty key set holds no key, a set of unknown keys what a key is, no markdown" in {
    val empty = WorkloadRules.oidcJwks(Json.obj("keys" -> Json.arr())).left.toOption.get
    empty should include("holds no key")
    empty should include("leave it out")
    WorkloadRules
      .oidcJwks(Json.obj("keys" -> Json.arr(Json.obj("kty" -> Json.fromString("XYZ")))))
      .left
      .toOption
      .get should include("an RSA key of 2048 bits or more")
    // The console prints a refusal as typed: no markdown in any of them.
    List(
      Json.obj("keys" -> Json.arr()),
      Json.obj("keys" -> Json.arr(Json.obj("kty" -> Json.fromString("XYZ")))),
      Json.obj("keys" -> Json.fromString("x")),
      Json.fromString("{\"keys\":[]}"),
      Json.obj("keys" -> Json.arr(Json.obj("kty" -> Json.fromString("RSA")))),
      keySet(Rsa),
      keySet(new RSAKeyGenerator(1024, true).keyID("w").generate().toPublicJWK),
      keySet(new RSAKeyGenerator(2048).keyUse(KeyUse.ENCRYPTION).generate().toPublicJWK),
      Json.obj("keys" -> (1 to 100000).foldLeft(Json.arr())((j, _) => Json.arr(j))),
      Json.obj(
        "keys" -> Json.arr(
          Json.obj("kty" -> Json.fromString("RSA"), "n" -> Json.fromString("A" * 51200))
        )
      )
    ).foreach { j =>
      val why = WorkloadRules.oidcJwks(j).left.toOption.get
      withClue(why)(why should not include "`")
    }
  }

  it should "store the keys alone, dropping the set's other members" in {
    val extra  = Json.obj("x" -> Json.obj("note" -> Json.fromString("kept by Nimbus otherwise")))
    val stored = WorkloadRules.oidcJwks(keySet(Rsa.toPublicJWK).deepMerge(extra)).toOption.get
    stored.asObject.get.keys.toList shouldBe List("keys")
    stored shouldBe WorkloadRules.oidcJwks(keySet(Rsa.toPublicJWK)).toOption.get
  }

  it should "accept a set holding a key of an unknown type beside a valid one, dropping it" in {
    val unknown = Json.obj("kty" -> Json.fromString("XYZ"), "kid" -> Json.fromString("u"))
    val raw     = Json.obj(
      "keys" -> Json.fromValues(
        keySet(Rsa.toPublicJWK).hcursor.downField("keys").as[List[Json]].toOption.get :+ unknown
      )
    )
    val stored = WorkloadRules.oidcJwks(raw).toOption.get
    JWKSet.parse(stored.noSpaces).getKeys.asScala.toList.map(_.getKeyID) shouldBe List("k1")
  }

  it should "refuse a set nested too deeply to print, never overflowing its caller's stack" in {
    // Built iteratively; printing it recurses once per level.
    val deep = (1 to 100000).foldLeft(Json.arr())((j, _) => Json.arr(j))
    code(WorkloadRules.oidcJwks(Json.obj("keys" -> deep))) shouldBe "invalid_config"
  }

  "subject" should "read an oidc subject as the token's sub, trimmed" in {
    val key = "oidc:https://k8s.example.com"
    WorkloadRules.subject(WorkloadKind.Oidc, key, " system:serviceaccount:etl:loader ") shouldBe
      Right("system:serviceaccount:etl:loader")
    List("", "  ", "a\tb", "x" * 1025).foreach(s =>
      withClue(s)(code(WorkloadRules.subject(WorkloadKind.Oidc, key, s)) shouldBe "invalid_subject")
    )
    WorkloadRules.subject(WorkloadKind.Oidc, key, "x" * 1024) shouldBe Right("x" * 1024)
    WorkloadRules.isOidcSubject("system:serviceaccount:etl:loader") shouldBe true
    WorkloadRules.isOidcSubject(" x") shouldBe false
    WorkloadRules.isOidcSubject("x\n") shouldBe false
  }
