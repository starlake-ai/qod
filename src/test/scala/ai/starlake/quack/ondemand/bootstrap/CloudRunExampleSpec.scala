package ai.starlake.quack.ondemand.bootstrap

import ai.starlake.quack.model.TenantDbKind
import ai.starlake.quack.ondemand.manifest.ConfigManifest
import ai.starlake.quack.ondemand.state.{DeclaredPat, InMemoryControlPlaneStore, PatDeclared}
import cats.effect.unsafe.implicits.global
import io.circe.yaml.v12.parser
import org.scalatest.LoneElement
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Path, Paths}
import scala.util.Success

/** The bootstrap file of `examples/cloud-run`, imported the way a copy imports it there. Every copy
  * of that service builds its control plane from the file, so one the importer refuses is a deploy
  * that never starts.
  */
class CloudRunExampleSpec extends AnyFlatSpec with Matchers with LoneElement:

  private val dir: Path = Paths.get("examples/cloud-run")

  private def text(name: String): String = Files.readString(dir.resolve(name))

  /** What README.md has the reader fill in, and what start.sh does. */
  private val filled: String = text("bootstrap.yaml")
    .replace("TOKEN_HASH", "0" * 64)
    .replace("TOKEN_EXPIRES_AT", "'2027-06-30T00:00:00Z'")
    .replace("__RANDOM_PASSWORD__", "0123456789abcdef" * 4)

  /** The in-memory store holds no tokens: this one keeps what the import declares. */
  private final class Store extends InMemoryControlPlaneStore:
    var tokens: List[DeclaredPat] = Nil

    override def declarePat(userId: String, pat: DeclaredPat, ceilingSec: Long): PatDeclared =
      tokens = tokens :+ pat
      PatDeclared.Added

  private def imported(body: String): Store =
    val store = new Store
    DemoBootstrapHook
      .run(
        Map("QOD_BOOTSTRAP_YAML" -> "/tmp/bootstrap.yaml").get,
        _ => Success(body),
        store,
        requireEncryption = false,
        tenantFilesRoot = None,
        patCeilingSec = 0L
      )
      .unsafeRunSync()
    store

  "examples/cloud-run/bootstrap.yaml" should "import once it is filled in" in {
    val store = imported(filled)
    store.listTenants().map(_.id) shouldBe List("demo")
    val db = store.listTenantDbs("demo").loneElement
    db.kind shouldBe TenantDbKind.DuckDbFile
    db.readOnly shouldBe true
    store.tokens.map(_.name) shouldBe List("app")
  }

  it should "be refused while the token is not filled in" in {
    a[DemoBootstrapHook.BootstrapFailed] should be thrownBy imported(text("bootstrap.yaml"))
  }

  it should "let its one user read only, and hold no superuser" in {
    val manifest = parser.parse(filled).flatMap(_.as[ConfigManifest]).fold(throw _, identity)
    manifest.users.map(u => (u.tenant, u.kind)) shouldBe List((Some("demo"), "user"))
    manifest.roles.flatMap(_.permissions).map(_.verb).distinct shouldBe List("RO")
  }

  it should "name the file start.sh copies, and nothing start.sh does not fill in" in {
    val start = text("start.sh")
    val path  = imported(filled).listTenantDbs("demo").loneElement.dataPath
    start should include(s"cp \"/bucket/$$DATA_OBJECT\" $path\n")
    "__[A-Z_]+__".r.findAllIn(text("bootstrap.yaml")).toSet.foreach { placeholder =>
      start should include(s"s/$placeholder/")
    }
  }
