// src/main/scala/ai/starlake/quack/ondemand/bootstrap/DemoBootstrapHook.scala
package ai.starlake.quack.ondemand.bootstrap

import ai.starlake.quack.ondemand.manifest.{ConfigManifest, ManifestImporter}
import ai.starlake.quack.ondemand.state.{ControlPlaneStore, FederatedSourceStore}
import cats.effect.IO
import com.typesafe.scalalogging.LazyLogging
import io.circe.{DecodingFailure, Error, ParsingFailure}
import io.circe.yaml.v12.parser
import org.snakeyaml.engine.v2.exceptions.{
  MarkedYamlEngineException,
  ParserException,
  ScannerException
}

import scala.concurrent.duration.{DurationInt, FiniteDuration}
import scala.util.Try
import scala.util.control.NoStackTrace

/** Reads the manifest `QOD_BOOTSTRAP_YAML` points at (the bundled demo's, or an operator's) and
  * imports it via [[ai.starlake.quack.ondemand.manifest.ManifestImporter ManifestImporter]], once,
  * into a control plane that holds no tenant. A manifest that cannot be loaded there is a failure:
  * the manager would otherwise come up empty and answer `/ready` (#607). A control plane that holds
  * a tenant, or that a manifest already set up (#610), needs none, so it starts whatever became of
  * the file.
  *
  * Dependencies are injected so the hook is unit-testable without touching the filesystem or the
  * real process environment.
  */
object DemoBootstrapHook extends LazyLogging:

  private val EnvKey = "QOD_BOOTSTRAP_YAML"

  /** How long the import waits for the tenant table: past it the bootstrap fails, and the leader
    * duty retries it on the next HA refresh tick.
    */
  val LockTimeout: FiniteDuration = 5.seconds

  /** The manifest could not be loaded. Its message reaches the log at ERROR and the file holds
    * passwords, so it carries none of the parsers' own messages, which quote the file, and no
    * cause. A refusal by the importer is carried as written, the names it quotes included.
    */
  final case class BootstrapFailed(path: String, reason: String)
      extends RuntimeException(
        s"$EnvKey names '$path', which could not be loaded: $reason. Fix the file, or unset " +
          s"$EnvKey to start without it"
      )
      with NoStackTrace

  /** Runs the hook. A manifest that cannot be read, parsed or imported, or that holds nothing, is
    * raised as [[BootstrapFailed]]; so is a store failure, a wait for the tenant table past
    * `lockTimeout` included, as itself. The leader duty then fails: a single manager does not
    * start, and an HA one runs it again on the next tick.
    *
    * @param env
    *   env-var reader (e.g. `sys.env.get`)
    * @param readFile
    *   file reader returning the manifest YAML body
    * @param store
    *   control-plane store to apply the manifest to
    * @param fedStore
    *   optional federated-source store; when provided, any federatedSources in the manifest are
    *   persisted too. Pass None to silently drop federation entries (the unit-test path uses this).
    * @param requireEncryption
    *   mirrors `quack-on-demand.requireEncryption`. A bootstrap manifest creates tenant-db rows
    *   like any other import, so it is gated by the same policy: with the knob on, the demo
    *   manifest, full of plaintext databases, is refused.
    * @param tenantFilesRoot
    *   `QOD_TENANT_FILES_ROOT`, which a tenant's `locations` lie under; None refuses them
    * @param patCeilingSec
    *   `QOD_PAT_MAX_TTL_SEC`, 0 for none
    * @param lockTimeout
    *   how long an import into a store that looks empty waits for other tenant writes
    */
  def run(
      env: String => Option[String],
      readFile: String => Try[String],
      store: ControlPlaneStore,
      fedStore: Option[FederatedSourceStore] = None,
      requireEncryption: Boolean,
      tenantFilesRoot: Option[String],
      patCeilingSec: Long,
      lockTimeout: FiniteDuration = LockTimeout
  ): IO[Unit] = IO.blocking {
    env(EnvKey).filter(_.trim.nonEmpty) match
      case None =>
        logger.info(s"bootstrap: no manifest configured ($EnvKey unset)")
      // Before the file is opened: this control plane is already set up.
      case Some(path) if !store.awaitsBootstrap() => skipped(path)
      case Some(path)                             =>
        val manifest = load(path, readFile)
        // Checked again under the lock. The check and the import are one transaction that keeps
        // other tenants from being created meanwhile, so a leader that runs this on promotion
        // while another replica serves REST never imports over its writes: the importer's
        // delete-then-upsert semantics would wipe rows a tenant got since.
        store.bootstrapOnce(lockTimeout) {
          // Thrown out of the import's transaction, to roll back every row it wrote.
          ManifestImporter
            .apply(manifest, store, fedStore, requireEncryption, tenantFilesRoot, patCeilingSec)
            .left
            .foreach(errs => throw BootstrapFailed(path, errs.mkString("; ")))
        } match
          case None     => skipped(path)
          case Some(()) =>
            val fedCount = manifest.tenants.flatMap(_.tenantDbs).map(_.federatedSources.size).sum
            logger.info(
              s"bootstrap: imported manifest from '$path' " +
                s"(tenants=${manifest.tenants.size}, roles=${manifest.roles.size}, " +
                s"groups=${manifest.groups.size}, users=${manifest.users.size}, " +
                s"federatedSources=$fedCount)"
            )
  }

  private def skipped(path: String): Unit =
    logger.info(
      s"bootstrap: this control plane is already set up, skipping bootstrap import of '$path'"
    )

  private def load(path: String, readFile: String => Try[String]): ConfigManifest =
    val manifest = for
      body <- readFile(path).toEither.left.map(e =>
        s"it cannot be read (${Option(e.getMessage).getOrElse(e.getClass.getName)})"
      )
      read <- parser.parse(body).flatMap(_.as[ConfigManifest]).left.map(unreadable)
      // A misspelt top-level key is no error to the decoder, which skips keys it does not know.
      _ <- Either.cond(
        List(read.tenants, read.roles, read.groups, read.users, read.platformRoles)
          .exists(_.nonEmpty),
        (),
        "it holds no tenants, roles, groups, users or platformRoles (check the spelling of its " +
          "top-level keys)"
      )
    yield read
    manifest.fold(reason => throw BootstrapFailed(path, reason), identity)

  /** Where and why the parse failed, with no value of the file. The parser's own message shows the
    * line it stopped at, and the decoder's the value it refused.
    */
  private def unreadable(e: Error): String = e match
    case ParsingFailure(_, y: MarkedYamlEngineException) =>
      // Of these messages, only the scanner's and the parser's name no text of the file beyond one
      // character: the composer's name an undefined alias, which `password: *secret` is.
      val problem = y match
        case _: ScannerException | _: ParserException => s": ${y.getProblem}"
        case _                                        => ""
      val at = y.getProblemMark
        .map(m => s" at line ${m.getLine + 1}, column ${m.getColumn + 1}")
        .orElse("")
      s"it is not valid YAML$at$problem"
    case _: ParsingFailure  => "it is not valid YAML"
    case d: DecodingFailure =>
      val at = d.pathToRootString.filter(_.nonEmpty).fold("")(p => s" at $p")
      d.reason match
        case DecodingFailure.Reason.WrongTypeExpectation(expected, _) =>
          s"it is not a manifest$at: expected $expected"
        case DecodingFailure.Reason.MissingField    => s"it is not a manifest$at: missing field"
        case DecodingFailure.Reason.CustomReason(m) => s"it is not a manifest$at: $m"
