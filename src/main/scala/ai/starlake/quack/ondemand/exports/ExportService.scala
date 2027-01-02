package ai.starlake.quack.ondemand.exports

import ai.starlake.quack.ExportConfig
import ai.starlake.quack.edge.authz.location.DataFolders
import ai.starlake.quack.model.{FederatedSecret, PoolKey}
import ai.starlake.quack.ondemand.api.ExecCaller
import ai.starlake.quack.ondemand.auth.TokenRestriction
import ai.starlake.quack.ondemand.state.RbacUser
import ai.starlake.quack.ondemand.telemetry.AuditActions
import ai.starlake.sql.TooDeep
import cats.effect.{Deferred, IO}
import cats.syntax.all.*
import org.slf4j.LoggerFactory

import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.concurrent.{ConcurrentHashMap, Semaphore}
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.Try
import scala.util.control.NonFatal

/** Why a call of [[ExportService]] did nothing: `kind` picks the HTTP status, `code` is stable, and
  * `message` names no key, no secret and nothing a store said but its HTTP status. `lookFirst`: the
  * call may have done its work all the same, so a client must look before it asks again.
  */
final case class ExportError(
    kind: ExportError.Kind,
    code: String,
    message: String,
    lookFirst: Boolean = false
):
  /** Whether a client may ask the same again as it stands. */
  def retryable: Boolean =
    !lookFirst && (kind == ExportError.Kind.Busy || kind == ExportError.Kind.Unavailable)

object ExportError:
  enum Kind:
    case BadRequest, Forbidden, NotFound, Conflict, Busy, Unavailable

  def bad(code: String, message: String): ExportError = ExportError(Kind.BadRequest, code, message)
  def forbidden(code: String, message: String): ExportError =
    ExportError(Kind.Forbidden, code, message)
  def notFound(code: String, message: String): ExportError =
    ExportError(Kind.NotFound, code, message)
  def conflict(code: String, message: String): ExportError =
    ExportError(Kind.Conflict, code, message)
  def unavailable(code: String, message: String): ExportError =
    ExportError(Kind.Unavailable, code, message)

/** Who asks for an export: their live row, the credential to check again before the file is
  * published, the token's restriction (a session has none), and the token id that history and audit
  * record (a PAT's or an OAuth grant's).
  */
final case class ExportRequester(
    user: RbacUser,
    credential: ExportCredential,
    restriction: TokenRestriction,
    tokenId: Option[String]
)

/** Who reads jobs (decision 26): their own, the record of every job of a tenant they manage, or,
  * for a superuser, of all. `onlyToken`, from [[ExportViewer.onlyTokenOf]] for a token and None for
  * a session, narrows "their own" to the jobs that token made: a file holds what its credential
  * could read, so a token limited to one database must not reach what its owner's session exported
  * of another. `manages` and `superuser` show a job's record whatever `onlyToken` says, never a
  * link.
  */
final case class ExportViewer(
    userId: Option[String],
    superuser: Boolean,
    manages: String => Boolean,
    onlyToken: Option[String]
):
  /** Whether `j` is the viewer's own. */
  def owns(j: ExportJob): Boolean =
    userId.contains(j.userId) && onlyToken.forall(j.patId.contains)

  def sees(j: ExportJob): Boolean = superuser || owns(j) || manages(j.tenantId)

object ExportViewer:
  /** `tokenId` when `restriction` narrows what the token reads, so that it reaches only the exports
    * it made; None for a token that reads what its owner reads. Written as what narrows nothing (a
    * verb ceiling that covers reads, `dropAdmin`, the statement timeout, the expiry), like
    * [[TokenRestriction.dropsAdmin]], so an axis added later narrows until it is listed here, and
    * so does a ceiling that covers no read: `DDL`, or a verb this release does not know.
    */
  def onlyTokenOf(restriction: TokenRestriction, tokenId: String): Option[String] =
    val narrows = restriction.copy(
      verbCeiling =
        restriction.verbCeiling.filterNot(v => TokenRestriction.covers(v).contains("Read")),
      dropAdmin = false,
      stmtTimeoutMs = None,
      expiresAt = None
    ) != TokenRestriction.Unrestricted
    Option.when(narrows)(tokenId)

/** Who writes a destination, for its audit row: the name and the realm `AuditRecorder.actorOf`
  * answers, and the token they acted with.
  */
final case class ExportActor(username: String, realm: String, patId: Option[String])

final case class ExportRequest(
    database: String,
    pool: Option[String],
    sql: String,
    destination: String,
    format: String,
    spreadsheet: Boolean
)

/** A destination's change: every field left None stays as stored, but for `linkSeconds`, stored as
  * 0 once `signedInLinks` is on. An empty endpoint, region or URL style clears it, and so does a
  * `maxBytes` of 0.
  */
final case class ExportDestinationPatch(
    location: Option[String] = None,
    accessKeyId: Option[String] = None,
    secretAccessKey: Option[String] = None,
    region: Option[String] = None,
    endpoint: Option[String] = None,
    urlStyle: Option[String] = None,
    maxBytes: Option[Long] = None,
    linkSeconds: Option[Int] = None,
    signedInLinks: Option[Boolean] = None
):
  override def toString: String =
    s"ExportDestinationPatch(location=$location,accessKeyId=$accessKeyId," +
      s"secretAccessKey=${secretAccessKey.map(_ => FederatedSecret.RedactedMarker)}," +
      s"region=$region,endpoint=$endpoint,urlStyle=$urlStyle,maxBytes=$maxBytes," +
      s"linkSeconds=$linkSeconds,signedInLinks=$signedInLinks)"

/** Query exports (issue 495): what REST, the CLI, the console and MCP call. A job runs on the
  * replica that took it, as a fiber of its own that no request's end reaches; this replica's slots
  * bound how many run here.
  *
  * Callers resolve and check a tenant before they name it: every `tenant` here is a stored tenant
  * id, read as is. A control plane that fails a read or a write is `503 store_unavailable` on every
  * method, logged by its class only.
  */
final class ExportService(
    cfg: ExportConfig,
    store: ExportStore,
    runner: ExportRunner,
    deps: ExportService.Deps
):
  import ExportError.*
  import ExportService.*

  private val log   = LoggerFactory.getLogger(classOf[ExportService])
  private val slots = new Semaphore(cfg.maxConcurrent)

  /** The stop signal of each job that runs here. */
  private val stops = new ConcurrentHashMap[String, Deferred[IO, ExportOutcome]]()

  /** Set by [[stopAll]], before anything else it does. */
  @volatile private var stopping = false

  def enabled: Boolean = cfg.enabled

  /** Starts an export and answers its job, running. Refusals are checked in the order of
    * [[prepare]], then a slot, then the user's one running export.
    */
  def submit(r: ExportRequester, req: ExportRequest): IO[Either[ExportError, ExportJob]] =
    guarded("submit", MaybeStarted) {
      IO.blocking(prepare(r, req)).flatMap {
        case Left(e)     => IO.pure(Left(e))
        case Right(task) =>
          launch(task).flatMap {
            case Left(e)   => IO.pure(Left(e))
            case Right(()) => rowOr(task.job).map(Right(_))
          }
      }
    }

  private def prepare(r: ExportRequester, req: ExportRequest): Either[ExportError, ExportTask] =
    val id = ExportJob.newId()
    for
      _ <- Either.cond(
        cfg.enabled,
        (),
        bad("export_disabled", "query exports are off (QOD_EXPORT_ENABLED)")
      )
      _      <- Either.cond(!stopping, (), ManagerStopping)
      tenant <- r.user.tenant.toRight(
        forbidden(
          "tenant_user_required",
          "an export runs as a tenant user and goes to a destination of that tenant"
        )
      )
      format <- ExportFormat
        .parse(req.format)
        .toRight(
          bad(
            "invalid_format",
            s"format is one of ${ExportFormat.values.map(_.wire).mkString(", ")}"
          )
        )
      _ <- Either.cond(
        req.sql.length <= MaxSqlChars,
        (),
        bad("sql_too_long", s"an export's statement holds at most $MaxSqlChars characters")
      )
      _ <- Either.cond(
        // No SELECT holds a NUL, and Postgres would refuse the job's row for one. A stack overflow
        // that escaped would end the manager.
        req.sql.indexOf(0) < 0 && TooDeep.orElse(false)(deps.isLoneRead(req.sql)),
        (),
        bad("select_required", "an export runs one SELECT: no write, no batch and no COPY")
      )
      _ <- Either.cond(
        r.restriction.allowsDatabase(req.database) &&
          req.pool.forall(r.restriction.allowsPool) && r.restriction.allowsTool(ToolName),
        (),
        NotPermitted
      )
      d    <- named(tenant, req.destination)
      _    <- allowedNow(d)
      pool <- deps.pickPool(tenant, req.database, req.pool)
      _    <- Either.cond(r.restriction.allowsPool(pool.pool), (), NotPermitted)
      // No `arrivedAt`: each try of the export has a statement limit of its own.
      caller = ExecCaller(
        // One per user: the router keeps a session per id until the manager stops, and nothing
        // else tells statements apart by it.
        connectionId = s"export-${r.user.id}",
        identity = r.user.username,
        restriction = r.restriction,
        superuserAdmissible = false,
        patId = r.tokenId,
        source = "export",
        edge = "export"
      )
      _ <- admitted(caller, pool)
      // Last, so that only a caller who may use the pool reads its name.
      _ <- Either.cond(
        req.pool.forall(_ == pool.pool),
        (),
        bad(
          "exports_pool_only",
          s"exports of database '${req.database}' run on pool '${pool.pool}': " +
            "leave the pool out, or name that one"
        )
      )
    yield
      val now = deps.now()
      val job = ExportJob(
        id = id,
        tenantId = tenant,
        userId = r.user.id,
        username = r.user.username,
        patId = r.tokenId,
        destinationId = Some(d.id),
        destinationName = d.name,
        tenantDb = pool.tenantDb,
        pool = pool.pool,
        sql = req.sql,
        format = format,
        spreadsheet = req.spreadsheet,
        status = ExportStatus.Running,
        tries = 1,
        location = ExportNaming.location(d, r.user.username, now, id, format),
        uploadId = None,
        rowCount = None,
        byteCount = None,
        errorCode = None,
        error = None,
        cancelRequested = false,
        createdAt = now.toEpochMilli,
        heartbeatAt = now.toEpochMilli,
        finishedAt = None
      )
      // The one limit of the file: the writer's own, and what the runner gives the upload.
      val maxBytes = ExportDestinationRules.maxBytesNow(d, deps.limits)
      ExportTask(
        job,
        d,
        caller,
        pool,
        r.credential,
        ExportWriter.Plan(format, req.spreadsheet, maxBytes, r.restriction.maxRows.map(_.toLong)),
        deps.limitFor(caller, pool)
      )

  /** Whether `pool` admits `caller`. A decision that is unavailable throws, and is not a refusal.
    */
  private def admitted(caller: ExecCaller, pool: PoolKey): Either[ExportError, Unit] =
    val decided =
      try Right(deps.poolAdmits(caller, pool))
      catch
        case NonFatal(t) =>
          log.error(s"export submit: the pool's decision failed: ${t.getClass.getName}")
          Left(AuthzUnavailable)
    decided.flatMap(admits =>
      Either.cond(
        admits,
        (),
        // One text for a missing grant and a disabled pool: the caller learns no pool's name.
        forbidden(
          "no_pool_access",
          "you may not use the pool this export runs on, or that pool is disabled: ask a tenant admin"
        )
      )
    )

  /** Runs `task` on a fiber of its own. From the slot to the started fiber nothing cancels it: a
    * request that went away in between would leave the slot taken and a row running that no fiber
    * runs.
    *
    * The flag of [[stopAll]] is read once the slot is taken, so a job that passes it is one
    * `stopAll` waits for, and again once the stop signal is registered, so one it did not find ends
    * all the same.
    */
  private def launch(task: ExportTask): IO[Either[ExportError, Unit]] =
    val id = task.job.id
    IO.uncancelable { _ =>
      IO.blocking(taken(task)).flatMap {
        case Left(e)   => IO.pure(Left(e))
        case Right(()) =>
          for
            stop <- Deferred[IO, ExportOutcome]
            _    <- IO(stops.put(id, stop))
            _    <- IO.defer(IO.whenA(stopping)(stop.complete(ExportOutcome.ManagerStopped).void))
            _    <- runner
              .run(task, stop.get)
              .guarantee(IO {
                stops.remove(id)
                slots.release()
              })
              .start
          yield Right(())
      }
    }

  /** Takes a slot and writes the job's row, or gives the slot back. */
  private def taken(task: ExportTask): Either[ExportError, Unit] =
    if !slots.tryAcquire() then Left(TooMany)
    else
      val inserted =
        try
          if stopping then Left(ManagerStopping)
          else Either.cond(store.insertJob(task.job), (), AlreadyRunning)
        catch
          case t: Throwable =>
            slots.release()
            throw t
      if inserted.isLeft then slots.release()
      inserted

  /** `j` as its row reads now, or `j` when it cannot be read: what it says has happened. */
  private def rowOr(j: ExportJob): IO[ExportJob] =
    IO.blocking(store.job(j.id)).attempt.flatMap {
      case Right(row) => IO.pure(row.getOrElse(j))
      case Left(t)    =>
        IO(log.warn(s"export ${j.id}: its row was not read back: ${t.getClass.getName}")).as(j)
    }

  def get(v: ExportViewer, id: String): IO[Either[ExportError, ExportJob]] =
    guarded("get")(IO.blocking(visible(v, id)))

  private def visible(v: ExportViewer, id: String): Either[ExportError, ExportJob] =
    if !ExportJob.isId(id) then Left(JobNotFound)
    else store.job(id).filter(v.sees).toRight(JobNotFound)

  /** The viewer's own jobs, or, naming a tenant, every job of it for one who manages it: newest
    * first, at most [[MaxList]], each as [[ExportJob.listed]] cuts it.
    */
  def list(
      v: ExportViewer,
      tenant: Option[String],
      limit: Int
  ): IO[Either[ExportError, List[ExportJob]]] = guarded("list")(IO.blocking {
    val n = limit.max(1).min(MaxList)
    tenant match
      case None => Right(v.userId.fold(Nil)(u => store.listJobs(None, Some(u), v.onlyToken, n)))
      case Some(t) if v.superuser || v.manages(t) =>
        Right(store.listJobs(Some(t), None, None, n))
      case Some(_) =>
        Left(
          forbidden("tenant_forbidden", "only the tenant's admins list every export of a tenant")
        )
  })

  /** Asks for the end of a running job. The row's flag reaches the replica that runs it within a
    * heartbeat; the signal ends it at once when that is this one.
    */
  def cancel(v: ExportViewer, id: String): IO[Either[ExportError, ExportJob]] = guarded("cancel") {
    IO.blocking(visible(v, id).flatMap(ownedBy(v))).flatMap {
      case Left(e)                                      => IO.pure(Left(e))
      case Right(j) if j.status != ExportStatus.Running => IO.pure(Left(Finished))
      case Right(j)                                     =>
        IO.blocking(store.requestCancel(id)).flatMap {
          case false => IO.pure(Left(Finished))
          case true  =>
            Option(stops.get(id)).traverse_(_.complete(ExportOutcome.Cancelled)) >>
              rowOr(j.copy(cancelRequested = true)).map(Right(_))
        }
    }
  }

  private def ownedBy(v: ExportViewer)(j: ExportJob): Either[ExportError, ExportJob] =
    Either.cond(
      v.owns(j),
      j,
      forbidden("owner_only", "only the user who ran an export may do this")
    )

  /** A link to the file of a published export, for its owner alone: the store's own, which anyone
    * holding it may use until it expires, or, when the destination's links need a sign-in, the
    * console's page of the export. That one signs nothing and works for as long as the export is
    * listed.
    */
  def link(v: ExportViewer, id: String): IO[Either[ExportError, Link]] =
    guarded("link")(IO.blocking {
      for
        (j, d) <- published(v, id)
        link   <-
          if d.signedInLinks then toConsole(j, d)
          else signed(j, d, ExportDestinationRules.linkSecondsNow(d, deps.limits))
      yield link
    })

  /** The store's own link to the file of a published export, for its owner to download it now: a
    * minute at most, and recorded, `patId` being the token that asked. Never cut by its request's
    * end, so a link that was made is always recorded.
    */
  def open(
      v: ExportViewer,
      id: String,
      patId: Option[String]
  ): IO[Either[ExportError, Link]] =
    IO.uncancelable { _ =>
      guarded("open") {
        IO.blocking {
          for
            (j, d) <- published(v, id)
            _      <- Either.cond(
              !d.signedInLinks || deps.limits.maxLinkSec > 0,
              (),
              conflict(SignedInUnavailable, ExportDestinationRules.NoSignedUrl)
            )
            link <- signed(j, d, ExportDestinationRules.openSecondsNow(d, deps.limits))
          yield (j, link)
        }.flatMap {
          case Right((j, link)) => audit(deps.audit.opened(j, patId)).as(Right(link))
          case Left(e)          => IO.pure(Left(e))
        }
      }
    }

  /** The viewer's own published export and its destination as it is now: a rotated key keeps links
    * working, and a destination that was removed, or that no longer holds the file's folder, gives
    * none.
    */
  private def published(
      v: ExportViewer,
      id: String
  ): Either[ExportError, (ExportJob, ExportDestination)] =
    for
      j <- visible(v, id).flatMap(ownedBy(v))
      _ <- Either.cond(
        j.status == ExportStatus.Succeeded,
        (),
        conflict("export_not_published", "only an export that succeeded has a file")
      )
      d <- j.destinationId
        .flatMap(store.destinationById)
        .filter(d => j.location.startsWith(d.location))
        .toRight(
          conflict(
            "destination_changed",
            "the export's destination was removed or moved, so its file cannot be linked"
          )
        )
      _ <- allowedNow(d)
    yield (j, d)

  /** The store's own link, for `seconds`. The destination's keys look at the file first: a link to
    * a file that is gone, or that they cannot read, would open the store's error page wherever it
    * is followed.
    */
  private def signed(
      j: ExportJob,
      d: ExportDestination,
      seconds: Int
  ): Either[ExportError, Link] =
    for
      _ <- Either.cond(
        seconds > 0,
        (),
        conflict("links_off", "the destination gives no download links")
      )
      link <- withStoreOf(d)(os =>
        readable(os, j.key).map { _ =>
          // Read before the signature, whose own clock starts the link's life: never told too late.
          val expiresAt = deps.now().plusSeconds(seconds.toLong)
          Link(os.link(j.key, seconds), expiresAt, signIn = false)
        }
      ).flatten
    yield link

  /** The console's page of `j`, until the sweep stops listing the export. */
  private def toConsole(j: ExportJob, d: ExportDestination): Either[ExportError, Link] =
    for
      address <- ExportDestinationRules
        .signedInAddress(deps.limits)
        .left
        .map(conflict(SignedInUnavailable, _))
      _ <- withStoreOf(d)(readable(_, j.key)).flatten
    yield Link(
      ExportDestinationRules.consoleLink(address, j.id, j.tenantId),
      Instant
        .ofEpochMilli(j.finishedAt.getOrElse(j.createdAt))
        .plus(ExportSweep.KeepDays.toLong, ChronoUnit.DAYS),
      signIn = true
    )

  /** Whether the destination's keys can read the object now; if not, why no link to it is made. */
  private def readable(os: ExportObjectStore, key: String): Either[ExportError, Unit] =
    os.exists(key, LinkLook) match
      case Right(true)                                => Right(())
      case Right(false)                               => Left(FileGone)
      case Left(f) if f.transient || f.status.isEmpty =>
        Left(
          unavailable(
            "store_failed",
            s"the store did not say whether the file is there (${f.text}); try again"
          )
        )
      // On AWS an object that is absent reads 403 to keys that may not list the bucket.
      case Left(f) =>
        Left(
          conflict(
            "file_unreadable",
            s"the destination's keys could not read the file, or it is gone: ${f.text}"
          )
        )

  /** The tenant's destinations as stored. */
  def destinations(tenant: String): IO[Either[ExportError, List[ExportDestination]]] =
    guarded("destinations")(IO.blocking(Right(store.listDestinations(tenant))))

  /** The tenant's destinations for who exports to them: each with its limits as they apply now, the
    * manager's where they are lower.
    */
  def destinationsNow(tenant: String): IO[Either[ExportError, List[ExportDestination]]] =
    destinations(tenant).map(
      _.map(
        _.map(d =>
          d.copy(
            maxBytes = Some(ExportDestinationRules.maxBytesNow(d, deps.limits)),
            linkSeconds = ExportDestinationRules.linkSecondsNow(d, deps.limits)
          )
        )
      )
    )

  def addDestination(
      actor: ExportActor,
      tenant: String,
      in: ExportDestinationRules.Input
  ): IO[Either[ExportError, ExportDestination]] =
    written(actor, AuditActions.TenantExportDestinationAdd, tenant, in.name) {
      for
        a <- accepted(in, signedInBefore = false)
        now = deps.now().toEpochMilli
        d   = ExportDestination(
          id = ExportDestination.newId(),
          tenantId = tenant,
          name = a.name,
          location = a.location,
          endpoint = a.endpoint,
          region = a.region,
          urlStyle = a.urlStyle,
          accessKeyId = a.accessKeyId,
          secretAccessKey = a.secretAccessKey,
          maxBytes = a.maxBytes,
          linkSeconds = a.linkSeconds,
          signedInLinks = a.signedInLinks,
          createdAt = now,
          updatedAt = now,
          createdBy = Some(actor.username)
        )
        _ <- Either.cond(store.destination(tenant, a.name).isEmpty, (), nameTaken(a.name))
        _ <- probe(d)
        _ <- store.insertDestination(d) match
          case ExportStore.Insert.Inserted  => Right(())
          case ExportStore.Insert.NameTaken => Left(nameTaken(a.name))
          case ExportStore.Insert.NoTenant  =>
            Left(notFound("tenant_not_found", s"tenant '$tenant' is not registered"))
          case ExportStore.Insert.TooMany =>
            Left(
              conflict(
                "too_many_destinations",
                s"a tenant holds at most ${ExportDestination.MaxPerTenant} export destinations"
              )
            )
      yield d
    }

  /** Changes a destination. A change of its limits alone takes nothing else into account, so links
    * can be turned off and a limit lowered whatever became of its place since. Any other is held to
    * what a new destination is. One that another write changed meanwhile is left as it is.
    */
  def updateDestination(
      actor: ExportActor,
      tenant: String,
      name: String,
      p: ExportDestinationPatch
  ): IO[Either[ExportError, ExportDestination]] =
    written(actor, AuditActions.TenantExportDestinationUpdate, tenant, name) {
      for
        old <- named(tenant, name)
        signedIn = p.signedInLinks.getOrElse(old.signedInLinks)
        // A stored limit past the manager's own, lowered since, is no fault of this change. Links
        // that need a sign-in leave no life behind, whatever an older manager wrote beside them.
        held = if old.signedInLinks then 0 else old.linkSeconds.min(deps.limits.maxLinkSec)
        in   = ExportDestinationRules.Input(
          name = old.name,
          location = p.location.getOrElse(old.location),
          accessKeyId = p.accessKeyId.getOrElse(old.accessKeyId),
          secretAccessKey = p.secretAccessKey.getOrElse(old.secretAccessKey),
          region = p.region.orElse(old.region),
          endpoint = p.endpoint.orElse(old.endpoint),
          urlStyle = p.urlStyle.orElse(old.urlStyle),
          maxBytes = p.maxBytes.fold(old.maxBytes.map(_.min(deps.limits.maxBytes)))(b =>
            Option.when(b != 0)(b)
          ),
          linkSeconds = p.linkSeconds.orElse(Option.when(!signedIn)(held)),
          signedInLinks = signedIn
        )
        d <-
          if p.secretAccessKey.isEmpty && ExportDestinationRules.keepsPlace(in, old) then
            limited(old, in)
          else moved(old, in, secretSent = p.secretAccessKey.isDefined)
        // Always later than the one read: a running export publishes only to the destination it
        // took, and the store writes over no other change.
        next = d.copy(updatedAt = math.max(deps.now().toEpochMilli, old.updatedAt + 1))
        saved <- store.updateDestination(next, old.updatedAt) match
          case ExportStore.Update.Updated(row) => Right(row)
          case ExportStore.Update.Changed      => Left(changedMeanwhile(old.name))
          case ExportStore.Update.Missing      => Left(DestinationNotFound)
      yield saved
    }

  /** `old` with `in`'s limits, its place and its keys as stored. */
  private def limited(
      old: ExportDestination,
      in: ExportDestinationRules.Input
  ): Either[ExportError, ExportDestination] =
    ExportDestinationRules
      .ownLimits(in, deps.limits, signedInBefore = old.signedInLinks)
      .left
      .map((code, message) => bad(code, message))
      .map(own =>
        old.copy(
          maxBytes = own.maxBytes,
          linkSeconds = own.linkSeconds,
          signedInLinks = own.signedInLinks
        )
      )

  /** `old` with all that `in` holds, its keys tried there. The stored secret goes only where it was
    * saved for: another location, endpoint, region, URL style or key id takes it sent again.
    */
  private def moved(
      old: ExportDestination,
      in: ExportDestinationRules.Input,
      secretSent: Boolean
  ): Either[ExportError, ExportDestination] =
    for
      a <- accepted(in, signedInBefore = old.signedInLinks)
      _ <- Either.cond(
        secretSent,
        (),
        bad(
          "secret_required",
          "a change of the location, endpoint, region, URL style or key id sends the secret again"
        )
      )
      d = old.copy(
        location = a.location,
        endpoint = a.endpoint,
        region = a.region,
        urlStyle = a.urlStyle,
        accessKeyId = a.accessKeyId,
        secretAccessKey = a.secretAccessKey,
        maxBytes = a.maxBytes,
        linkSeconds = a.linkSeconds,
        signedInLinks = a.signedInLinks
      )
      _ <- probe(d)
    yield d

  def removeDestination(
      actor: ExportActor,
      tenant: String,
      name: String
  ): IO[Either[ExportError, ExportDestination]] =
    written(actor, AuditActions.TenantExportDestinationRemove, tenant, name) {
      ExportDestinationRules
        .nameOf(name)
        .flatMap(store.deleteDestination(tenant, _))
        .toRight(DestinationNotFound)
    }

  /** Refuses every new export, ends those running here as `manager_stopped`, and waits for them, at
    * most `within`: a run whose node or store does not answer can take minutes.
    */
  def stopAll(within: FiniteDuration): IO[Unit] =
    val free              = IO(slots.availablePermits() >= cfg.maxConcurrent)
    def idle: IO[Boolean] = free.flatMap {
      case true  => IO.pure(true)
      case false => IO.sleep(100.millis) >> idle
    }
    IO { stopping = true } >>
      IO(stops.values.asScala.toList)
        .flatMap(_.traverse_(_.complete(ExportOutcome.ManagerStopped))) >>
      // Looked at once outside the race, which a bound of 0 wins now and then with nothing running.
      free.ifM(IO.pure(true), idle.timeoutTo(within, IO.pure(false))).flatMap { done =>
        IO.unlessA(done)(
          IO(log.error(s"exports still ran $within after they were stopped; the sweep ends them"))
        )
      }

  /** The tenant's destination of that name. A name no destination can hold is not looked up. */
  private def named(tenant: String, name: String): Either[ExportError, ExportDestination] =
    ExportDestinationRules
      .nameOf(name)
      .flatMap(store.destination(tenant, _))
      .toRight(DestinationNotFound)

  /** No request goes to the store of a destination held back: not a start's, not a link's. The
    * operator, whose setting holds it back, reads which one in the log, by its name.
    */
  private def allowedNow(d: ExportDestination): Either[ExportError, Unit] =
    ExportDestinationRules
      .notAllowed(d, deps.limits)
      .map { why =>
        log.warn(s"export destination ${d.name} of tenant ${d.tenantId} is not used: $why")
        conflict("destination_not_allowed", why)
      }
      .toLeft(())

  /** `in` as stored, or why it may not be a destination. */
  private def accepted(
      in: ExportDestinationRules.Input,
      signedInBefore: Boolean
  ): Either[ExportError, ExportDestinationRules.Accepted] =
    ExportDestinationRules
      .validate(in, deps.limits, signedInBefore)
      .left
      .map((code, message) => bad(code, message))
      .flatMap(a => outsideDataFolders(a.location).as(a))

  private def outsideDataFolders(location: String): Either[ExportError, Unit] =
    deps.dataFolders() match
      case Left(_) =>
        Left(unavailable("deny_set_unavailable", "the data folders could not be read; try again"))
      case Right(folders) if folders.exists(DataFolders.overlap(_, location)) =>
        Left(
          conflict(
            "data_path_taken",
            "a destination never lies at, under or above a database's data folder"
          )
        )
      case Right(_) => Right(())

  /** Whether the destination's keys may write under its folder. Never cancelled: each call on the
    * store is bounded by its client.
    */
  private def probe(d: ExportDestination): Either[ExportError, Unit] =
    withStoreOf(d)(ExportObjectStore.probe(_, d.prefix)).flatMap(
      _.left.map(f =>
        bad("destination_unreachable", s"the keys could not write under the folder: ${f.text}")
      )
    )

  /** `f` on the client of the destination's store, closed after it. A client that cannot be built,
    * or that throws, is no failure of the control plane. What it says can name the endpoint or a
    * key, so the log has its class only.
    */
  private def withStoreOf[A](d: ExportDestination)(
      f: ExportObjectStore => A
  ): Either[ExportError, A] =
    try
      val os = deps.objectStore(d)
      try Right(f(os))
      finally
        Try(os.close())
        ()
    catch
      case NonFatal(t) =>
        log.error(s"the client of an export's object store failed: ${t.getClass.getName}")
        Left(StoreClientFailed)

  /** A write of a destination and its audit row, as one step no request's end cuts: a write that
    * landed is always recorded. A refused one is recorded `denied`, and one that could not be
    * decided or written `error`, with the refusal's code.
    */
  private def written(actor: ExportActor, action: String, tenant: String, name: String)(
      write: => Either[ExportError, ExportDestination]
  ): IO[Either[ExportError, ExportDestination]] =
    IO.uncancelable { _ =>
      guarded(action, MaybeWritten)(IO.blocking(write)).flatTap { r =>
        val (outcome, detail) = r match
          case Right(_)                              => ("ok", Map.empty[String, String])
          case Left(e) if e.kind == Kind.Unavailable => ("error", Map("reason" -> e.code))
          case Left(e)                               => ("denied", Map("reason" -> e.code))
        val target = ExportDestinationRules.normalizeName(name)
        audit(deps.audit.destination(actor, action, outcome, tenant, target, detail))
      }
    }

  private def audit(record: => Unit): IO[Unit] =
    IO.blocking(record)
      .handleErrorWith(t => IO(log.error(s"an export was not audited: ${t.getClass.getName}")))

  /** `io`, a failure of the control plane answered as `down`. Its text can name the server or quote
    * a row, so the log has its class only.
    */
  private def guarded[A](what: String, down: ExportError = StoreDown)(
      io: IO[Either[ExportError, A]]
  ): IO[Either[ExportError, A]] =
    io.handleErrorWith(t =>
      IO(log.error(s"export $what failed: ${t.getClass.getName}")).as(Left(down))
    )

object ExportService:
  /** The MCP tool a token restricted on its `tools` axis must list to export, on REST too. */
  val ToolName: String = "export_query"

  /** The most jobs one listing answers. */
  val MaxList: Int = 200

  /** The longest statement an export takes, in characters: its job's row keeps the text, and a
    * request body may hold 16 MiB of it.
    */
  val MaxSqlChars: Int = 100000

  /** The longest the look at a file may hold a link back. */
  private val LinkLook: FiniteDuration = 10.seconds

  final case class Deps(
      /** Whether a statement is one SELECT, by the router's own rule. */
      isLoneRead: String => Boolean,
      /** The pool an export of a tenant's database runs on: the database's pool for exports, else
        * the one named, else the read-preferring pick. A miss is the error to answer.
        */
      pickPool: (String, String, Option[String]) => Either[ExportError, PoolKey],
      /** Whether the pool admits the caller, by its handshake decision. It must THROW when the
        * decision is unavailable, never answer false, as [[ExportRunner]]'s must.
        */
      poolAdmits: (ExecCaller, PoolKey) => Boolean,
      /** The statement limit each try of the export runs under; None: none. */
      limitFor: (ExecCaller, PoolKey) => Option[FiniteDuration],
      /** Every folder that holds, or may still hold, a database's data; Left when unreadable. */
      dataFolders: () => Either[String, List[String]],
      objectStore: ExportDestination => ExportObjectStore,
      /** The manager's limits, the only ones an export and a link are held to: `maxBytes` and
        * `maxLinkSec` are read here and nowhere else.
        */
      limits: ExportDestinationRules.Limits,
      audit: ExportAudit,
      now: () => Instant = () => Instant.now()
  )

  /** A link to a file. A store's own is a bearer until `expiresAt`, so its `toString` never prints
    * it; one with `signIn` leads to the console and opens for the export's owner alone.
    */
  final case class Link(url: String, expiresAt: Instant, signIn: Boolean):
    override def toString: String = s"Link(<url>, expiresAt=$expiresAt, signIn=$signIn)"

  private val SignedInUnavailable = "signed_in_links_unavailable"

  private val ManagerStopping = ExportError.unavailable(
    "manager_stopping",
    "the manager is stopping; try again shortly"
  )
  private val NotPermitted = ExportError.forbidden(
    "not_permitted",
    "the token that asked does not reach this database or pool, or may not export"
  )
  private val AuthzUnavailable = ExportError.unavailable(
    "authz_unavailable",
    "whether the account may use this pool could not be decided; try again"
  )
  private val TooMany = ExportError(
    ExportError.Kind.Busy,
    "too_many_exports",
    "this manager runs as many exports as it may (QOD_EXPORT_MAX_CONCURRENT); try again shortly"
  )
  private val AlreadyRunning = ExportError.conflict(
    "export_running",
    "you already run an export: wait for its end or cancel it"
  )
  private val Finished = ExportError.conflict("export_finished", "the export has already ended")
  private val FileGone = ExportError.conflict(
    "file_gone",
    "the file is not at the export's location: it was deleted, or the destination was pointed at " +
      "another store"
  )
  private val JobNotFound         = ExportError.notFound("export_not_found", "no such export")
  private val DestinationNotFound = ExportError.notFound(
    "destination_not_found",
    "the tenant has no export destination of that name"
  )
  private val StoreDown = ExportError.unavailable(
    "store_unavailable",
    "the control plane could not be read or written; try again"
  )

  /** [[StoreDown]] of a write: its commit may have landed though its answer was lost. */
  private val MaybeStarted = StoreDown.copy(
    message = "the control plane could not be read or written, and the export may have started " +
      "all the same: look at your exports before you try again",
    lookFirst = true
  )
  private val MaybeWritten = StoreDown.copy(
    message = "the control plane could not be read or written, and the change may be done all " +
      "the same: look at the destinations before you try again",
    lookFirst = true
  )

  private val StoreClientFailed = ExportError.unavailable(
    "store_failed",
    "the client of the export's object store failed; check the destination's settings, or try again"
  )

  private def changedMeanwhile(name: String): ExportError =
    ExportError.conflict(
      "destination_changed",
      s"$name changed meanwhile; read it again and retry"
    )

  private def nameTaken(name: String): ExportError =
    ExportError.conflict("destination_exists", s"the tenant already has a destination named $name")
