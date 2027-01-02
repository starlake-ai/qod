package ai.starlake.quack.boot

import ai.starlake.quack.{Main, ManagerConfig}
import ai.starlake.quack.Main.given
import ai.starlake.quack.edge.config.AuthenticationConfig
import cats.effect.{ExitCode, IO}
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import pureconfig.ConfigSource

/** The bundled Windows PostgreSQL needs the Visual C++ runtime, which a fresh Windows lacks. */
class WindowsRuntimeSpec extends AnyFlatSpec with Matchers:

  private val env = Map("SystemRoot" -> "C:\\Windows", "PATH" -> "C:\\tools;\"C:\\jdk 25\\bin\";")

  private def refusal(files: Set[String], os: String = "Windows 11"): Option[String] =
    WindowsRuntime.refusal(os, env.get, (dir, dll) => files(s"$dir\\$dll"))

  private def all(dir: String): Set[String] = WindowsRuntime.Dlls.map(d => s"$dir\\$d").toSet

  "WindowsRuntime.refusal" should "name every missing DLL and the package to install" in {
    val msg = refusal(Set.empty).getOrElse(fail("expected a refusal"))
    WindowsRuntime.Dlls.foreach(dll => msg should include(dll))
    msg should include(WindowsRuntime.InstallerUrl)
  }

  it should "name only the DLL that is missing" in {
    val msg = refusal(all("C:\\Windows\\System32") - "C:\\Windows\\System32\\vcruntime140_1.dll")
      .getOrElse(fail("expected a refusal"))
    msg should include("vcruntime140_1.dll")
    msg should not include "msvcp140.dll"
  }

  it should "accept the DLLs in System32" in {
    refusal(all("C:\\Windows\\System32")) shouldBe None
  }

  it should "accept the DLLs in a quoted PATH folder, where Windows finds them too" in {
    refusal(all("C:\\jdk 25\\bin")) shouldBe None
  }

  it should "check nothing on another system" in {
    refusal(Set.empty, "Mac OS X") shouldBe None
    refusal(Set.empty, "Linux") shouldBe None
  }

  private val mgrCfg  = ConfigSource.default.at("quack-on-demand").loadOrThrow[ManagerConfig]
  private val authCfg =
    ConfigSource.default.at("quack-flightsql.auth").loadOrThrow[AuthenticationConfig]

  private def boot(embedded: Boolean): (ExitCode, Boolean) =
    var booted = false
    val cfg    = mgrCfg.copy(embeddedPostgres = mgrCfg.embeddedPostgres.copy(enabled = embedded))
    val exit   = Main
      .withEmbeddedControlPlane(cfg, authCfg, runtimeRefusal = Some("no runtime")) { (_, _) =>
        IO { booted = true; ExitCode.Success }
      }
      .unsafeRunSync()
    (exit, booted)

  "Main.withEmbeddedControlPlane" should "start nothing when the runtime is missing" in {
    boot(embedded = true) shouldBe ((ExitCode.Error, false))
  }

  it should "not ask for the runtime with an external Postgres" in {
    boot(embedded = false) shouldBe ((ExitCode.Success, true))
  }
