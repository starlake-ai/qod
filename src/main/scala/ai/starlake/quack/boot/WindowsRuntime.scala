package ai.starlake.quack.boot

import java.io.File
import java.util.Locale

/** The Microsoft Visual C++ runtime, which the bundled Windows PostgreSQL links to and does not
  * carry. A fresh Windows has none, and `initdb.exe` then dies before it prints anything, which
  * zonky reports only as `Process [...initdb.exe...] failed`. Asked before every start of the
  * bundled server: the demo's, the embedded control plane's, and the data-folder migration's.
  */
object WindowsRuntime:

  /** What `initdb.exe`, `postgres.exe` and the ICU libraries they load import. */
  val Dlls: List[String] = List("vcruntime140.dll", "vcruntime140_1.dll", "msvcp140.dll")

  val InstallerUrl = "https://aka.ms/vs/17/release/vc_redist.x64.exe"

  /** Why the bundled PostgreSQL cannot start here, None when it can. Looks where Windows does: the
    * system folders, then PATH, so that a host which finds the DLLs beside a JDK is not refused.
    */
  def refusal(
      osName: String = sys.props.getOrElse("os.name", "unknown"),
      env: String => Option[String] = name => Option(System.getenv(name)),
      exists: (String, String) => Boolean = (dir, dll) => new File(dir, dll).isFile
  ): Option[String] =
    if !osName.toLowerCase(Locale.ROOT).startsWith("windows") then None
    else
      val windows = env("SystemRoot").filter(_.nonEmpty).getOrElse("C:\\Windows")
      val path    = env("PATH").toList
        .flatMap(_.split(';'))
        .map(_.trim.stripPrefix("\"").stripSuffix("\""))
        .filter(_.nonEmpty)
      val dirs    = s"$windows\\System32" :: windows :: path
      val missing = Dlls.filterNot(dll => dirs.exists(exists(_, dll)))
      Option.when(missing.nonEmpty)(
        "the embedded PostgreSQL needs the Microsoft Visual C++ runtime (x64), and this machine " +
          s"lacks ${missing.mkString(", ")}. Install it from $InstallerUrl, open a new terminal, " +
          "then run the same command again"
      )
