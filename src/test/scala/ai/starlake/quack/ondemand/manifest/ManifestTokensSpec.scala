package ai.starlake.quack.ondemand.manifest

import ai.starlake.quack.ondemand.auth.TokenRestriction
import ai.starlake.quack.ondemand.state.{InMemoryControlPlaneStore, PatRecord}
import ai.starlake.quack.security.{ManagerServerHarness, SecurityFixtures, SecurityHttpHelpers}
import io.circe.yaml.v12.parser
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant

/** `users[].tokens`: what the manifest may say, and when an export says it. */
class ManifestTokensSpec extends AnyFlatSpec with Matchers with SecurityHttpHelpers:

  private val Hash = "ab" * 32

  private def manifest(tokens: String): Either[io.circe.Error, ConfigManifest] =
    parser
      .parse(s"""apiVersion: ${ConfigManifest.ApiVersion}
                |kind: ConfigManifest
                |exportedAt: 2026-12-28T00:00:00Z
                |exportedFrom: {managerVersion: test, hostname: test}
                |users:
                |  - username: root
                |    password: pw-pw-pw-pw
                |    kind: admin
                |    tokens: [$tokens]
                |""".stripMargin)
      .flatMap(_.as[ConfigManifest])

  private def refusal(tokens: String): String =
    ManifestImporter.apply(
      manifest(tokens).fold(e => fail(e), identity),
      new InMemoryControlPlaneStore(),
      requireEncryption = false
    ) match
      case Left(errs) => errs.mkString("; ")
      case Right(_)   => fail("imported")

  "a manifest token" should "need an expiry, a name and a hash" in {
    manifest(s"{name: a, tokenHash: $Hash}").isLeft shouldBe true
    manifest(s"{tokenHash: $Hash, expiresAt: 2027-01-01T00:00:00Z}").isLeft shouldBe true
    manifest("{name: a, expiresAt: 2027-01-01T00:00:00Z}").isLeft shouldBe true
  }

  it should "be refused with a misspelt scope field, not read as unrestricted" in {
    val read = manifest(s"{name: a, tokenHash: $Hash, expiresAt: 2027-01-01T00:00:00Z, role: [x]}")
    read.left.map(_.getMessage).left.getOrElse("") should include("unknown field(s) role")
  }

  it should "be refused when a token stands in place of its hash, without quoting it" in {
    val raw = "qod_pat_" + "S" * 43
    val msg = refusal(s"{name: a, tokenHash: $raw, expiresAt: 2027-01-01T00:00:00Z}")
    msg should include("tokenHash is not a SHA-256 hash")
    msg should not include raw
  }

  it should "be refused with a scope create would refuse, and with a hash listed twice" in {
    val exp = "expiresAt: 2027-01-01T00:00:00Z"
    refusal(s"{name: a, tokenHash: $Hash, $exp, verbCeiling: READ}") should include("verbCeiling")
    refusal(s"{name: a, tokenHash: $Hash, $exp, stmtTimeoutMs: 0}") should include("stmtTimeoutMs")
    refusal(s"{name: a, tokenHash: $Hash, $exp}, {name: b, tokenHash: $Hash, $exp}") should
      include("have the same tokenHash")
  }

  it should "be reported when it names a tool this release does not know" in {
    val m = manifest(
      s"{name: a, tokenHash: $Hash, expiresAt: 2027-01-01T00:00:00Z, tools: [rest, no_such_tool]}"
    ).fold(e => fail(e), identity)
    ManifestImporter.unknownTokenTools(m) should have size 1
    ManifestImporter.unknownTokenTools(m).head should include("no_such_tool")
  }

  "GET /api/manifest/export" should "hold token hashes only with tokens=true" in {
    val fix = SecurityFixtures.freshStore()
    val now = Instant.now()
    fix.store.livePats = List(
      PatRecord(
        id = "pat-1",
        userId = fix.bobUserId,
        name = "loader",
        createdAt = now,
        expiresAt = Some(now.plusSeconds(3600)),
        lastUsedAt = None,
        revokedAt = None,
        restriction = TokenRestriction.Unrestricted
      ) -> Hash
    )
    val h = ManagerServerHarness.boot(fix.store)
    try
      val root = h.mintToken(SecurityFixtures.RootUsername, SecurityFixtures.RootPassword)
      def exported(query: String) =
        val r = get(h.httpClient, s"${h.baseUrl}/api/manifest/export$query", Some(root))
        withClue(r.body())(r.statusCode() shouldBe 200)
        r.body()
      List("", "?tokens=false").foreach { q =>
        exported(q) should not include Hash
        exported(q) should not include "tokens:"
      }
      exported("?tokens=true") should include(s"tokenHash: $Hash")
      val rbac = s"?tokens=true&mode=rbac&tenant=${SecurityFixtures.TenantId}"
      exported(rbac) should not include Hash
    finally h.shutdown()
  }
