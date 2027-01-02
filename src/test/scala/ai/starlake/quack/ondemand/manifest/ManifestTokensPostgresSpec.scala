package ai.starlake.quack.ondemand.manifest

import ai.starlake.quack.model.Tenant
import ai.starlake.quack.ondemand.auth.TokenRestriction
import ai.starlake.quack.ondemand.state.testkit.TestPostgres
import ai.starlake.quack.ondemand.state.{LiquibaseRunner, PatStore, PostgresControlPlaneStore}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant
import java.time.temporal.ChronoUnit
import scala.util.Try

/** What importing `users[].tokens` does to the token table, and what an export reads from it. */
class ManifestTokensPostgresSpec extends AnyFlatSpec with Matchers:

  TestPostgres.dropStrayTestDatabases("qodmanifesttok")

  private val Raw     = "qod_pat_" + "A" * 43
  private val InAYear = Instant.now().plus(365, ChronoUnit.DAYS).truncatedTo(ChronoUnit.SECONDS)
  private val Loader  = ManifestToken("loader", PatStore.sha256Hex(Raw), InAYear)

  private final class Plane(
      val db: String,
      val store: PostgresControlPlaneStore,
      val pats: PatStore
  ):
    def importing(m: ConfigManifest): Either[List[String], ManifestImporter.Applied] =
      ManifestImporter.importManifest(m, store, requireEncryption = false)
    def userId(name: String): String             = store.findUser(Some("acme"), name).get.id
    def works(raw: String = Raw): Boolean        = pats.verify(raw).isDefined
    def tokenId(name: String = "loader"): String =
      pats.list(userId("alice")).find(_.name == name).get.id
    def exported(withTokens: Boolean): ConfigManifest =
      ManifestExporter
        .build(store, Instant.now(), "test", "test", withTokens = withTokens)
        .fold(e => fail(e.message), identity)

  private def withPlane(ceilingSec: Long)(test: Plane => Unit): Unit =
    TestPostgres.ensureReachable()
    val dbName = s"qodmanifesttok_test_${java.util.UUID.randomUUID().toString.take(8)}"
    TestPostgres.psql("postgres", s"""CREATE DATABASE "$dbName"""")
    try
      val url = TestPostgres.dbUrl(dbName)
      new LiquibaseRunner(url, TestPostgres.pgUser, TestPostgres.pgPass).run()
      val store = new PostgresControlPlaneStore(
        url,
        TestPostgres.pgUser,
        TestPostgres.pgPass,
        patCeilingSec = ceilingSec
      )
      val pats = new PatStore(url, TestPostgres.pgUser, TestPostgres.pgPass, ceilingSec)
      try test(new Plane(dbName, store, pats))
      finally
        pats.close()
        store.close()
    finally Try(TestPostgres.dropDatabase(dbName))

  private def withPlane(test: Plane => Unit): Unit = withPlane(PatStore.NoCeiling)(test)

  /** acme with alice, who holds `tokens`, and bob. */
  private def manifest(tokens: ManifestToken*): ConfigManifest =
    ConfigManifest(
      apiVersion = ConfigManifest.ApiVersion,
      kind = ConfigManifest.Kind,
      exportedAt = Instant.now(),
      exportedFrom = ExportedFrom("test", "test"),
      tenants = List(ManifestTenant(name = "acme", displayName = "acme")),
      users = List(
        ManifestUser(
          Some("acme"),
          "alice",
          passwordHash = Some("x"),
          tokens = Option.when(tokens.nonEmpty)(tokens.toList)
        ),
        ManifestUser(Some("acme"), "bob", passwordHash = Some("x"))
      )
    )

  "importing a manifest token" should "make it work, with its scope, on every control plane" in {
    val scoped = Loader.copy(
      databases = Some(List("acme_db")),
      tools = Some(Nil),
      verbCeiling = Some("ro"),
      maxRows = Some(10)
    )
    (1 to 2).foreach { _ =>
      withPlane { p =>
        p.importing(manifest(scoped)).map(_.tokensAdded) shouldBe Right(1)
        val r = p.pats.verify(Raw).get
        r.userId shouldBe p.userId("alice")
        r.name shouldBe "loader"
        r.parentId shouldBe None
        r.restriction shouldBe TokenRestriction.Unrestricted.copy(
          databases = Some(Set("acme_db")),
          tools = Some(Set.empty),
          verbCeiling = Some("RO"),
          maxRows = Some(10),
          expiresAt = Some(InAYear)
        )
      }
    }
  }

  it should "leave a token already there as it is" in withPlane { p =>
    p.importing(manifest(Loader))
    val before = p.pats.list(p.userId("alice"))
    p.importing(manifest(Loader)).map(_.tokensAdded) shouldBe Right(0)
    val wider = Loader.copy(name = "other", expiresAt = InAYear.plusSeconds(3600))
    p.importing(manifest(wider)).map(_.tokensAdded) shouldBe Right(0)
    p.pats.list(p.userId("alice")) shouldBe before
  }

  it should "say so when a token already there has other settings" in withPlane { p =>
    p.importing(manifest(Loader))
    def notes(t: ManifestToken): List[String] =
      val pass = new ManifestImporter.TokenPass(0L)
      pass.apply(p.store, p.userId("alice"), manifest(t).users.head) shouldBe Nil
      pass.notes.toList
    notes(Loader) shouldBe Nil
    notes(Loader.copy(verbCeiling = Some("RO"))).mkString should include("other settings")
  }

  it should "never bring back a revoked token" in withPlane { p =>
    p.importing(manifest(Loader))
    p.pats.revoke(p.userId("alice"), p.tokenId()) should have size 1
    p.importing(manifest(Loader)).map(_.tokensAdded) shouldBe Right(0)
    p.works() shouldBe false
  }

  it should "not bring it back once its row, or its user, is deleted" in withPlane { p =>
    p.importing(manifest(Loader))
    val alice = p.userId("alice")
    val id    = p.tokenId()
    p.pats.revoke(alice, id)
    p.pats.delete(alice, id) shouldBe PatStore.DeleteOutcome.Deleted
    p.importing(manifest(Loader)).map(_.tokensAdded) shouldBe Right(0)
    p.pats.list(alice) shouldBe Nil

    val second = Loader.copy(name = "second", tokenHash = PatStore.sha256Hex("qod_pat_second"))
    p.importing(manifest(second)).map(_.tokensAdded) shouldBe Right(1)
    p.pats.revoke(alice, p.tokenId("second"))
    p.store.deleteUser(alice)
    p.importing(manifest(second)).map(_.tokensAdded) shouldBe Right(0)
    p.works("qod_pat_second") shouldBe false
  }

  it should "not bring it back when an earlier release deleted its row" in withPlane { p =>
    p.importing(manifest(Loader))
    p.pats.revoke(p.userId("alice"), p.tokenId())
    TestPostgres.psql(p.db, "DELETE FROM qodstate_pat")
    p.importing(manifest(Loader)).map(_.tokensAdded) shouldBe Right(0)
    p.works() shouldBe false
  }

  it should "not start again a token its maximum ended, once deleted" in withPlane(3600L) { p =>
    p.importing(manifest(Loader))
    val alice = p.userId("alice")
    val id    = p.tokenId()
    // Two hours old, so past the one hour ceiling, with its own expiry a year away.
    TestPostgres.psql(
      p.db,
      "UPDATE qodstate_pat SET created_at = created_at - INTERVAL '2 hours', " +
        "chain_created_at = chain_created_at - INTERVAL '2 hours'"
    )
    p.works() shouldBe false
    p.pats.delete(alice, id) shouldBe PatStore.DeleteOutcome.Deleted
    p.importing(manifest(Loader)).map(_.tokensAdded) shouldBe Right(0)
    p.works() shouldBe false
  }

  it should "not start it again either once its user, or its tenant, is deleted" in
    withPlane(3600L) { p =>
      List(
        "user"   -> (() => p.store.deleteUser(p.userId("alice"))),
        "tenant" -> (() => p.store.deleteTenant("acme"))
      ).foreach { (what, delete) =>
        withClue(s"$what: ") {
          val raw   = s"qod_pat_$what"
          val token = Loader.copy(name = what, tokenHash = PatStore.sha256Hex(raw))
          p.importing(manifest(token)).map(_.tokensAdded) shouldBe Right(1)
          TestPostgres.psql(
            p.db,
            "UPDATE qodstate_pat SET created_at = created_at - INTERVAL '2 hours', " +
              "chain_created_at = chain_created_at - INTERVAL '2 hours'"
          )
          delete()
          p.importing(manifest(token)).map(_.tokensAdded) shouldBe Right(0)
          p.works(raw) shouldBe false
        }
      }
    }

  it should "leave a token the manifest no longer lists working until it is revoked" in withPlane {
    p =>
      p.importing(manifest(Loader))
      p.importing(manifest()).isRight shouldBe true
      p.works() shouldBe true
      p.importing(
        manifest().copy(users = manifest().users.map(_.copy(tokens = Some(Nil))))
      ).isRight shouldBe true
      p.works() shouldBe true
      p.pats.revoke(p.userId("alice"), p.tokenId())
      p.works() shouldBe false
  }

  it should "count the owner's maximum from the import" in withPlane(3600L) { p =>
    p.importing(manifest(Loader))
    val r = p.pats.list(p.userId("alice")).head
    r.expiresAt shouldBe Some(r.createdAt.plusSeconds(3600))
    r.createdAt.isAfter(Instant.now().minusSeconds(60)) shouldBe true
  }

  it should "accept a past expiry, so a manifest kept in a file still starts a manager" in
    withPlane { p =>
      p.importing(manifest(Loader.copy(expiresAt = Instant.now().minusSeconds(60))))
        .map(_.tokensAdded) shouldBe Right(1)
      p.works() shouldBe false
    }

  it should "refuse the whole import when the hash is another user's token" in withPlane { p =>
    p.importing(manifest(Loader))
    val m     = manifest()
    val moved = m.copy(users =
      m.users.map(u => if u.username == "bob" then u.copy(tokens = Some(List(Loader))) else u) :+
        ManifestUser(Some("acme"), "carol", passwordHash = Some("x"))
    )
    val refused = p.importing(moved)
    refused.left.getOrElse(Nil).mkString should include("another user's token")
    p.store.findUser(Some("acme"), "carol") shouldBe None
    p.pats.verify(Raw).map(_.userId) shouldBe Some(p.userId("alice"))
  }

  "an export" should "leave tokens out unless asked for them" in withPlane { p =>
    p.importing(manifest(Loader))
    p.exported(withTokens = false).users.flatMap(_.tokens) shouldBe Nil
    p.exported(withTokens = true).users.map(u => u.username -> u.tokens).toMap shouldBe Map(
      "alice" -> Some(List(Loader)),
      "bob"   -> None
    )
  }

  it should "restore the tokens it holds, and hold only the live ones a manifest can declare" in
    withPlane { p =>
      p.importing(manifest(Loader))
      val alice = p.userId("alice")
      def mint(name: String, exp: Option[Instant], parent: Option[String] = None) =
        p.pats.mint(
          alice,
          name,
          TokenRestriction.Unrestricted.copy(expiresAt = exp),
          parent,
          if parent.isDefined then 1 else 0
        )
      mint("endless", None)
      mint("child", Some(InAYear), Some(p.tokenId()))
      mint("expired", Some(Instant.now().minusSeconds(60)))
      val (gone, _) = mint("revoked", Some(InAYear))
      p.pats.revoke(alice, gone.id)
      val m = p.exported(withTokens = true)
      m.users.flatMap(_.tokens).flatten.map(_.name) shouldBe List("loader")
      withPlane { q =>
        q.importing(m).map(_.tokensAdded) shouldBe Right(1)
        q.works() shouldBe true
      }
    }
