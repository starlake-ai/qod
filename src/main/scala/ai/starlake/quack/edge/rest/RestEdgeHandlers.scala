package ai.starlake.quack.edge.rest

import ai.starlake.quack.RestEdgeConfig
import ai.starlake.quack.edge.{FlightSqlRouter, QueryResult, RouterFailure, StatementStopped}
import ai.starlake.quack.edge.policy.ProtectedWriteGuard
import ai.starlake.quack.model.{Names, PoolKey, TenantDb, TenantDbKind}
import ai.starlake.quack.ondemand.PoolSupervisor
import ai.starlake.quack.ondemand.api.{
  BoundedWait,
  CatalogPreviewHandlers,
  ErrorResponse,
  ExecCaller,
  PoolPicks,
  SnapshotSelector
}
import ai.starlake.quack.ondemand.auth.PatPrincipal
import ai.starlake.quack.ondemand.catalog.{CatalogComments, DuckLakeCatalogReader}
import ai.starlake.quack.ondemand.rbac.HandshakeDenial
import cats.data.EitherT
import cats.effect.{IO, Outcome}
import com.typesafe.scalalogging.LazyLogging
import io.circe.Json
import org.apache.arrow.vector.ipc.ArrowReader
import sttp.model.{Header, StatusCode}

import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import scala.concurrent.duration.*
object RestEdgeHandlers:

  type Failure = RestResponses.Failure
  type Out     = IO[Either[Failure, RestOk]]

  private val SystemSchemas = Set("information_schema", "pg_catalog")

  /** The longest schema or object name a path segment may carry. */
  private val MaxObjectName = 1024

  /** A policy holder's `asOf*` read of a table whose name history is not stable (#236). */
  val UnstableHistoryMessage: String =
    "this table was renamed, recreated or lost a column in its history, and your column or row " +
      "policies do not allow reading it with time travel; read it without asOf, asOfTag or asOfTs"

  /** How long a table detail waits for room in the page budget before it answers without the column
    * comments.
    */
  private val CommentsWait: FiniteDuration = 1.second

  /** The comments of a table's columns, by column name, and the bytes they take in the answer;
    * `cut` when some were left out.
    */
  private final case class ColumnComments(byColumn: Map[String, String], bytes: Long, cut: Boolean)

  private object ColumnComments:
    val None: ColumnComments = ColumnComments(Map.empty, 0L, cut = false)

    /** `(column, comment)` rows, read until the comments pass `maxBytes` in all, counted as the
      * JSON they are written as: an escaped character takes up to six bytes.
      */
    def read(reader: ArrowReader, maxBytes: Long): ColumnComments =
      val out   = Map.newBuilder[String, String]
      var bytes = 0L
      var cut   = false
      while !cut && reader.loadNextBatch() do
        val root     = reader.getVectorSchemaRoot
        val names    = root.getVector(0)
        val comments = root.getVector(1)
        var i        = 0
        while i < root.getRowCount && !cut do
          val text = comments.getObject(i).toString
          val size = Json.fromString(text).noSpaces.getBytes(UTF_8).length
          if bytes + size > maxBytes then cut = true
          else
            bytes += size
            out += names.getObject(i).toString -> text
          i += 1
      ColumnComments(out.result(), bytes, cut)

  /** The four routes: their template (for access logs, never the concrete path) and the parameters
    * each admits. `None` admits the whole `/rows` vocabulary; the listings and the detail refuse
    * anything else rather than ignore it.
    */
  enum Route(val template: String, val params: Option[Set[String]]):
    case Schemas
        extends Route(
          "/data/v1/tenant/{tenant}/database/{tenantDb}/schemas",
          Some(Set("pool", "format"))
        )
    case Tables
        extends Route(
          "/data/v1/tenant/{tenant}/database/{tenantDb}/schemas/{schema}/tables",
          Some(Set("pool", "format"))
        )
    case Table
        extends Route(
          "/data/v1/tenant/{tenant}/database/{tenantDb}/schemas/{schema}/tables/{table}",
          Some(Set("pool", "format", "asOf", "asOfTag", "asOfTs"))
        )
    case Rows
        extends Route(
          "/data/v1/tenant/{tenant}/database/{tenantDb}/schemas/{schema}/tables/{table}/rows",
          None
        )

/** The REST edge's request lifecycle after the HTTP shell: authenticate the PAT, resolve the target
  * with MCP `run_sql`'s rules, pick the snapshot with the preview endpoint's rules, probe the
  * schema, parse and render ONE SELECT, execute it and encode the result.
  *
  * The edge is a thin translator. It holds no policy: grants, column and row policies, the pools
  * axis inside the executor, `branchOnly` and the token's timeout all run in the injected
  * `executor`, which is `Main.routedExecutor` in production and the seam a spec stubs. Every
  * statement is text from [[RestSql]] and goes through that executor exactly as MCP `run_sql` does,
  * so the validator and the rewriters see an ordinary SELECT.
  *
  * Two executors, both the routed executor: `executor` records its statements (history, metering,
  * audit) and runs every statement but two; `probeExecutor` does not record and runs the `SELECT 1`
  * that wakes a cold pool for the tables listing, and the schema probe, which is plumbing rather
  * than the caller's statement, as FlightSQL's prepare-time probe is. A probe the router refuses is
  * recorded once all the same (`recordRefusedProbe`, as FlightSQL does since #211): history and a
  * `data-denial` audit event, while the client sees the same 404 as for a missing table.
  *
  * Nothing about an object is answered before the caller has seen it: a table or detail request
  * first probes the object at the current state, and only then looks at the view history, the kind
  * of database and the snapshot selector, whose own answers (400, 410, 422) would otherwise tell an
  * invisible object from an absent one. Until then every refusal is the 404, the target's own (no
  * such database or pool, a pool the token excludes) included.
  *
  * Snapshots: a read is pinned to a snapshot only when the client asks for one (`asOf*`); a read at
  * the current state carries no `AT` clause, so the time-travel guard of a policy holder never
  * judges it. Its `X-QoD-Snapshot` is the catalog's latest snapshot when that did not move while
  * the statement ran (read before and after), so it names the state the page was read at; under
  * concurrent writes it is left out. A principal holding a column or row policy cannot read at a
  * snapshot a table whose name history is not stable (the router's time-travel guard): sending the
  * header back as `asOf` then answers 400 `invalid_selector` (the caller has just read the table,
  * so this tells it nothing new), never the 404 of an object it cannot see.
  *
  * Views: DuckLake's behaviour on `AT (VERSION => n)` over a view is not established, so a name
  * that is or was a view carries no `X-QoD-Snapshot` and no caching, and `asOf*` on it is a 400
  * `invalid_selector`, answered after the probe.
  *
  * Messages never carry a parameter value, node text never reaches a body or a WARN line (only the
  * DEBUG level holds it) and every denial of an object is the same 404 as its absence.
  */
final class RestEdgeHandlers(
    cfg: RestEdgeConfig,
    sup: PoolSupervisor,
    resolvePat: String => Option[PatPrincipal],
    executor: CatalogPreviewHandlers.PreviewExecutor,
    probeExecutor: CatalogPreviewHandlers.PreviewExecutor,
    catalogReader: (String, String) => DuckLakeCatalogReader,
    tagSnapshot: (String, String, String) => Option[Long],
    /** Overrides `cfg.stmtTimeoutSec` (a test seam); a token's `stmtTimeoutMs` still lowers it. */
    stmtTimeout: Option[FiniteDuration] = None,
    /** Records a probe the router refused (`FlightSqlRouter.recordRefusedProbe`); the probe runs on
      * the unrecording executor, so nothing else would.
      */
    recordRefusedProbe: (ExecCaller, PoolKey, String, RouterFailure) => Unit = (_, _, _, _) => (),
    /** The heap the edge's pages may hold at once; [[RestEdgeRoutes]] gives a page's share back
      * once its response is written.
      */
    pageBudget: RestPageBudget = RestPageBudget.Unbounded
) extends LazyLogging:

  import RestEdgeHandlers.*
  import RestResponses.*

  private type Step[A] = EitherT[IO, RestError, A]

  private def lift[A](e: Either[RestError, A]): Step[A] = EitherT.fromEither[IO](e)
  private def fail[A](e: RestError): Step[A]            = EitherT.leftT[IO, A](e)
  private def io[A](a: IO[A]): Step[A]                  = EitherT.liftF(a)

  /** The resolved target of one request. `cold`: the pool was suspended, or had no routable node,
    * when the request arrived, so its statements wait behind a resume.
    */
  private final case class Target(
      caller: ExecCaller,
      td: TenantDb,
      poolKey: PoolKey,
      catalog: String,
      cold: Boolean
  )

  /** An object the caller has seen ([[locate]]): what the data statement reads (`at`, pinned only
    * on the client's `asOf*`), the probe's columns there, the node that answered, and whether the
    * name is or was a view.
    */
  private final case class Located(
      at: RestSql.Target,
      columns: Vector[ProbedColumn],
      node: String,
      view: Boolean
  )

  // ---- the four routes -----------------------------------------------------------------------

  def schemas(tenant: String, tenantDb: String, req: RestRequest): Out =
    respond(Route.Schemas, req, tenant) { p =>
      for
        _   <- lift(segment(tenantDb))
        q   <- lift(parseQuery(Route.Schemas, req.rawQuery))
        fmt <- lift(RestFormat.negotiate(q.format, req.accept))
        t   <- resolveTarget(p, tenant, tenantDb, q.pool)
        cap = listingCap(t)
        found <- execute(t, RestSql.listSchemas(t.catalog, cap), hiddenFailure(req.requestId), req)(
          reading(r => readStrings(r.rows, cap))
        )
      yield listing(fmt, List("name"), found._1.map(r => List(Json.fromString(r(0)))), found._2)
    }

  def tables(tenant: String, tenantDb: String, schema: String, req: RestRequest): Out =
    respond(Route.Tables, req, tenant) { p =>
      for
        _   <- lift(segment(tenantDb))
        sch <- lift(schemaSegment(schema))
        q   <- lift(parseQuery(Route.Tables, req.rawQuery))
        fmt <- lift(RestFormat.negotiate(q.format, req.accept))
        t   <- resolveTarget(p, tenant, tenantDb, q.pool)
        cap = listingCap(t)
        sql = RestSql.listTables(t.catalog, sch, cap)
        // A cold pool is woken before the page is reserved, as the probe of `/rows` does: the wait
        // would otherwise hold a page's worst case, and other tenants' pages wait for it.
        _ <-
          if t.cold then unrecorded(t, "SELECT 1", hiddenFailure, req)(_ => ())
          else lift(Right(()))
        // Comments make a listing as large as a page of rows: encoded and budgeted as one.
        room <- io(pageBudget.reserve(req.requestId, timeoutFor(t.caller)))
        _    <- if room then lift(Right(())) else fail(RestError.Busy)
        enc  <- holdingPage(req.requestId) {
          for
            deadline <- io(IO(Deadline.now + timeoutFor(t.caller)))
            page     <- execute(t, sql, hiddenFailure(req.requestId), req)(
              encoding(req.requestId, fmt, cap, deadline)
            )
            // Nothing visible in the schema is indistinguishable from no schema.
            _ <- if page.rows == 0 && !page.cut then fail(RestError.NotFound) else lift(Right(()))
            _ <- io(pageBudget.settle(req.requestId, page.bytes.capacity.toLong))
          yield page
        }
      yield RestOk(
        baseHeaders(fmt, pinned = false) ++
          Option.when(enc.more || enc.cut)(Header("X-QoD-Truncated", "true")),
        enc.bytes
      )
    }

  def table(tenant: String, tenantDb: String, schema: String, name: String, req: RestRequest): Out =
    respond(Route.Table, req, tenant) { p =>
      for
        _      <- lift(segment(tenantDb))
        sch    <- lift(schemaSegment(schema))
        tbl    <- lift(objectSegment(name))
        q      <- lift(parseQuery(Route.Table, req.rawQuery))
        fmt    <- lift(RestFormat.negotiate(q.format, req.accept))
        t      <- resolveTarget(p, tenant, tenantDb, q.pool)
        before <- io(latestSnapshot(tenant, t.td, req.requestId))
        loc    <- locate(tenant, t, sch, tbl, q, req)
        after  <- io(latestSnapshot(tenant, t.td, req.requestId))
        _      <- if loc.columns.isEmpty then fail(RestError.NotFound) else lift(Right(()))
        // Read at the current state, so a read at another snapshot carries no comment.
        entry <- io(entryOf(t, sch, tbl, req))
        // The column comments hold a page of the budget, until the answer is written.
        page <- holdingPage(req.requestId) {
          for
            comments <-
              if q.timeTravel then lift(Right(ColumnComments.None))
              else io(columnCommentsOf(t, sch, tbl, req))
            body = detail(fmt, tbl, loc.columns, entry, comments, withOwn = !q.timeTravel)
            _ <- io(pageBudget.settle(req.requestId, body.capacity.toLong))
          yield (body, comments.cut)
        }
      yield RestOk(
        // An unknown type (not read, or not listed for this caller) is not kept by the client's cache.
        baseHeaders(fmt, pinned(t, q, loc) && entry.isDefined) ++
          shownSnapshot(loc, before, after).map(id => Header("X-QoD-Snapshot", id.toString)) ++
          Option.when(page._2)(Header("X-QoD-Truncated", "true")),
        page._1
      )
    }

  /** The table detail's body, written column by column into one buffer sized for the comments, so
    * they are held twice at most, as the page budget counts. `withOwn`: whether it shows the
    * table's own comment.
    */
  private def detail(
      fmt: RestFormat,
      name: String,
      columns: Vector[ProbedColumn],
      entry: Option[(String, String)],
      comments: ColumnComments,
      withOwn: Boolean
  ): BodyBytes =
    val out = new RestResultEncoder.Utf8Buffer((comments.bytes + 256L * (columns.size + 32)).toInt)
    val fields = List("name", "type") ++ CommentFields
    val cols   = columns.iterator.map(c =>
      List(Json.fromString(c.name), Json.fromString(c.kind.sqlType)) ++
        commentCells(comments.byColumn.getOrElse(c.name, ""))
    )
    fmt match
      case RestFormat.Json =>
        val own  = commentCells(entry.filter(_ => withOwn).fold("")(_._2))
        val tpe  = entry.fold(Json.Null)(e => Json.fromString(e._1))
        val head = Json.fromFields(fields.zip(Json.fromString(name) :: tpe :: own)).noSpaces
        out.append(head.stripSuffix("}") + ",\"columns\":[")
        cols.zipWithIndex.foreach { (c, i) =>
          out.append((if i > 0 then "," else "") + Json.fromFields(fields.zip(c)).noSpaces)
        }
        out.append("]}")
      case RestFormat.Csv =>
        out.append(csv(fields, Vector.empty))
        cols.foreach(c => out.append(c.map(RestResultEncoder.csvCell).mkString("", ",", "\r\n")))
    out.toBodyBytes

  def rows(tenant: String, tenantDb: String, schema: String, name: String, req: RestRequest): Out =
    respond(Route.Rows, req, tenant) { p =>
      for
        _   <- lift(segment(tenantDb))
        sch <- lift(schemaSegment(schema))
        tbl <- lift(objectSegment(name))
        q   <- lift(parseQuery(Route.Rows, req.rawQuery))
        f   <- lift(RestFormat.negotiate(q.format, req.accept))
        t   <- resolveTarget(p, tenant, tenantDb, q.pool)
        loc <- locate(tenant, t, sch, tbl, q, req)
        rq  <- lift(RestResolver.resolve(q, loc.columns))
        // min(limit ?: defaultLimit, maxRows, token maxRows); the statement fetches one more.
        limit = t.caller.effectiveMaxRows(cfg.maxRows, q.limit.getOrElse(cfg.defaultLimit))
        // Same node as the probe: a soft pin, a vanished node falls back as usual.
        pinnedCaller = t.caller.copy(preferredNode = Some(loc.node))
        sql          = RestSql.render(loc.at, rq, limit)
        room <- io(pageBudget.reserve(req.requestId, timeoutFor(t.caller)))
        _    <- if room then lift(Right(())) else fail(RestError.Busy)
        page <- holdingPage(req.requestId) {
          for
            before <- io(latestSnapshot(tenant, t.td, req.requestId))
            // One bound for the statement, its rows' delivery included: the wait for the result
            // and the encoding of the page share it.
            deadline <- io(IO(Deadline.now + timeoutFor(t.caller)))
            enc      <- execute(
              t.copy(caller = pinnedCaller),
              sql,
              dataFailure(req.requestId, unchecked = rq.filters.exists(valueCheckedByNode)),
              req
            )(encoding(req.requestId, f, limit, deadline))
            _     <- io(pageBudget.settle(req.requestId, enc.bytes.capacity.toLong))
            after <- io(latestSnapshot(tenant, t.td, req.requestId))
          yield (enc, shownSnapshot(loc, before, after))
        }
        (enc, sn) = page
      yield
        val range =
          if enc.rows == 0 then "*/*" else s"${q.offset}-${q.offset.toLong + enc.rows - 1}/*"
        // Truncated when the byte cap, or a server or token row cap (not the client's own limit),
        // cut the page.
        val truncated = enc.cut || (enc.more && q.limit.forall(_ > limit))
        RestOk(
          baseHeaders(f, pinned(t, q, loc)) ++
            sn.map(id => Header("X-QoD-Snapshot", id.toString)) ++
            List(Header("Content-Range", range)) ++
            Option.when(truncated)(Header("X-QoD-Truncated", "true")),
          enc.bytes
        )
    }

  // ---- step 2: authentication ----------------------------------------------------------------

  /** The token behind the request, or 401, NOT YET ADMITTED: whether it may reach the path's tenant
    * and the REST edge ([[RestAuth.admit]]) is checked only in [[respond]], so that refusal carries
    * the token's headers. Every route must therefore go through [[respond]], never use this
    * principal directly.
    */
  private def unadmittedPrincipal(req: RestRequest): Step[PatPrincipal] =
    EitherT(IO.blocking(RestAuth.authenticate(req.authorization, resolvePat)))

  // ---- path segments and parameters ----------------------------------------------------------

  /** QoD's identifier rule, for the tenant-db: a segment that breaks it names no database, so it is
    * a 404.
    */
  private def segment(s: String): Either[RestError, String] =
    if Names.isValid(s) then Right(s) else Left(RestError.NotFound)

  /** A schema or object name: anything DuckDB can name (`"order-items"`, `"2024_sales"`), so every
    * object the tables listing names is reachable. Only an empty or over-long segment, or one
    * holding a control character, names nothing (404). The name reaches SQL only quoted
    * ([[RestSql]]) or as a bound parameter.
    */
  private def objectSegment(s: String): Either[RestError, String] =
    if s.nonEmpty && s.length <= MaxObjectName && !s.exists(Character.isISOControl) then Right(s)
    else Left(RestError.NotFound)

  private def schemaSegment(s: String): Either[RestError, String] =
    objectSegment(s).filterOrElse(
      x => !SystemSchemas.contains(RestResolver.asciiLower(x)),
      RestError.NotFound
    )

  private def parseQuery(route: Route, raw: String): Either[RestError, RestQuery] =
    for
      pairs <- RestQuery.decodeQueryString(raw)
      _     <- route.params.fold(Right(())) { allowed =>
        pairs
          .collectFirst {
            case (n, _) if !allowed.contains(n) =>
              RestError.invalidParameter(n, "not supported on this endpoint")
          }
          .toLeft(())
      }
      q <- RestQuery.parse(pairs)
    yield q

  // ---- step 3: target ------------------------------------------------------------------------

  /** MCP `run_sql`'s rules (`McpDataTools.poolKeyFor`): the database must exist, be on the token's
    * `databases` axis and not be a branch; a named pool must serve that database; no pool means
    * `PoolPicks.readPoolKey`. The `pools` axis is checked on the RESOLVED key, as
    * `McpDataTools.allowedPool` does ahead of the executor that enforces it again. Nothing here has
    * seen a grant yet, so every miss (no such database, no pool, a pool the token excludes, a pool
    * with no state) is the same 404 as an object the caller may not read.
    */
  private def resolveTarget(
      p: PatPrincipal,
      tenant: String,
      tenantDb: String,
      pool: Option[String]
  ): Step[Target] =
    lift(for
      td <- sup
        .findTenantDb(tenant, tenantDb)
        .filter(td => td.branchOf.isEmpty && p.restriction.allowsDatabase(td.name))
        .toRight(RestError.NotFound)
      caller = RestAuth.callerFor(p)
      key   <- poolKeyFor(p, caller, tenant, td.name, pool)
      _     <- Either.cond(p.restriction.allowsPool(key.pool), (), RestError.NotFound)
      state <- sup.get(key).toRight(RestError.NotFound)
      // The router's own session path (the USE prelude's catalog, which the policy steps qualify
      // unqualified names with): the edge never derives the catalog itself.
      catalog <- FlightSqlRouter
        .sessionPath(state)
        .map(_.catalog)
        .toRight(RestError.NotFound)
    yield Target(caller, td, key, catalog, state.suspended || !routable(key)))

  /** Whether the pool has a node the router may pick right now (the router's own resume test). */
  private def routable(key: PoolKey): Boolean =
    sup.snapshot(key).exists(snap => snap.nodes.exists(n => snap.loadOf(n.nodeId).routable))

  /** A named pool resolves as MCP `run_sql` resolves it ([[PoolPicks.forDatabase]]); a database
    * with no pool, and a pool not serving it, are as absent as one that does not exist.
    *
    * With no pool named, the pick is the caller's: among the database's pools in
    * [[PoolPicks.readPoolKeys]]'s order, those the token's `pools` axis allows, and, when more than
    * one is left, the first the FlightSQL handshake admits for this caller (the decision the routed
    * executor takes on the statement, and `/api/profile/pools` on each pool). A pool the caller may
    * not use is never picked over one they may, which would answer 404 everywhere. An unavailable
    * decision (the tenant's OPA unreachable) answers as the statement would; none admitted is the
    * 404 of an ungranted object.
    */
  private def poolKeyFor(
      p: PatPrincipal,
      caller: ExecCaller,
      tenant: String,
      db: String,
      pool: Option[String]
  ): Either[RestError, PoolKey] =
    pool match
      case Some(_) => PoolPicks.forDatabase(sup, tenant, db, pool).left.map(_ => RestError.NotFound)
      case None    =>
        PoolPicks.readPoolKeys(sup, tenant, db).filter(k => p.restriction.allowsPool(k.pool)) match
          case Nil         => Left(RestError.NotFound)
          case only :: Nil => Right(only)
          case several     =>
            several
              .to(LazyList)
              .map(k => k -> sup.authorizeHandshakeDetailed(caller.authzRequest(k)))
              .collectFirst {
                case (k, Right(_))                             => Right(k)
                case (_, Left(HandshakeDenial.Unavailable(_))) => Left(RestError.PoolUnavailable)
              }
              .getOrElse(Left(RestError.NotFound))

  private def listingCap(t: Target): Int = t.caller.effectiveMaxRows(cfg.maxRows, cfg.maxRows)

  // ---- step 4: snapshot ----------------------------------------------------------------------

  /** The object, in the order that keeps every answer about it behind its grant: the probe at the
    * current state first (a missing, ungranted or deny-column object is the 404, and nothing else
    * is looked up), then the database's kind, the view history and the snapshot selector, and, for
    * `asOf*`, a second probe at that snapshot, whose columns are the ones the data statement reads.
    */
  private def locate(
      tenant: String,
      t: Target,
      sch: String,
      tbl: String,
      q: RestQuery,
      req: RestRequest
  ): Step[Located] =
    val current = RestSql.Target(t.catalog, sch, tbl, None)
    for
      now <- probe(t, current, req)
      _   <-
        if q.timeTravel && t.td.kind != TenantDbKind.DuckLake then fail(RestError.InvalidKind)
        else lift(Right(()))
      view <- viewNamed(tenant, t.td, sch, tbl, req.requestId)
      _    <- refuseViewTimeTravel(view, q)
      snap <- if q.timeTravel then snapshotOf(tenant, t.td, q, req.requestId) else lift(Right(None))
      at = current.copy(snapshot = snap)
      seen <- if snap.isEmpty then lift(Right(now)) else probe(t, at, req, pinnedRefusal)
    yield Located(at, seen._1, seen._2, view)

  /** The second probe's refusal, at a snapshot `asOf*` names, of an object the first probe has just
    * shown the caller: a policy holder's time-travel read of a table whose name history is not
    * stable is a 400, so that a client sending `X-QoD-Snapshot` back as `asOf` reads why its next
    * page failed (#236); any other refusal stays the 404, as the object may not exist there.
    */
  private def pinnedRefusal(rid: String)(f: RouterFailure): RestError = f match
    case RouterFailure.AccessDenied(reason, _)
        if ProtectedWriteGuard.isUnstableHistoryRefusal(reason) =>
      logger.info(s"rest [$rid] time-travel read refused: the table's name history is not stable")
      RestError.InvalidSelector(UnstableHistoryMessage)
    case other => hiddenFailure(rid)(other)

  /** The snapshot a client's `asOf*` names, by the preview endpoint's rules
    * (`SnapshotSelector.resolve`), on DuckLake only (the caller checked the kind).
    */
  private def snapshotOf(
      tenant: String,
      td: TenantDb,
      q: RestQuery,
      rid: String
  ): Step[Option[Long]] =
    if td.kind != TenantDbKind.DuckLake then fail(RestError.InvalidKind)
    else
      EitherT(
        IO.blocking {
          val reader = catalogReader(tenant, td.name)
          SnapshotSelector
            .resolve(
              q.asOf,
              q.asOfTag,
              q.asOfTs,
              maxId = () => reader.maxSnapshotId(),
              atOrBefore = (ts: Instant) => reader.snapshotAtOrBefore(ts),
              tagSnapshot = (t: String) => tagSnapshot(tenant, td.name, t),
              exists = (id: Long) => reader.snapshotExists(id)
            )
            .map {
              case SnapshotSelector.Resolution.Current   => None
              case SnapshotSelector.Resolution.At(id, _) => Some(id)
            }
            .left
            .map(RestError.snapshot)
        }.handleError { t =>
          logger.warn(s"rest [$rid] snapshot lookup failed: ${t.getClass.getName}")
          Left(RestError.UpstreamError)
        }
      )

  /** The DuckLake catalog's latest snapshot, read around a statement at the current state (see
    * [[shownSnapshot]]); None on another kind, or when the lookup fails (the header is then left
    * out, the read itself having answered).
    */
  private def latestSnapshot(tenant: String, td: TenantDb, rid: String): IO[Option[Long]] =
    if td.kind != TenantDbKind.DuckLake then IO.pure(None)
    else
      IO.blocking(catalogReader(tenant, td.name).maxSnapshotId()).handleError { t =>
        logger.debug(s"rest [$rid] latest snapshot lookup failed: ${t.getClass.getName}")
        None
      }

  /** The snapshot a page was read at: the one `asOf*` pinned, else, for a table, the latest one
    * when it did not move while the statement ran (`before`, `after`), so a client can send it back
    * as `asOf` for the next page. None for a view, or when a commit landed meanwhile.
    */
  private def shownSnapshot(
      loc: Located,
      before: Option[Long],
      after: Option[Long]
  ): Option[Long] =
    loc.at.snapshot.orElse(if loc.view then None else before.filter(b => after.contains(b)))

  /** Whether `schema.name` is, or was, a view of a DuckLake database (see the class Scaladoc on
    * views). Other kinds have no time travel, so the question does not arise there.
    */
  private def viewNamed(
      tenant: String,
      td: TenantDb,
      schema: String,
      name: String,
      rid: String
  ): Step[Boolean] =
    if td.kind != TenantDbKind.DuckLake then lift(Right(false))
    else
      EitherT(
        IO.blocking(Right(catalogReader(tenant, td.name).viewEverNamed(schema, name)))
          .handleError { t =>
            logger.warn(s"rest [$rid] view lookup failed: ${t.getClass.getName}")
            Left(RestError.UpstreamError)
          }
      )

  private def refuseViewTimeTravel(view: Boolean, q: RestQuery): Step[Unit] =
    if view && q.timeTravel then
      fail(RestError.InvalidSelector("time travel is not available on views"))
    else lift(Right(()))

  /** Immutable content: a DuckLake read pinned by `asOf` or `asOfTag` to a snapshot it was served
    * at.
    */
  private def pinned(t: Target, q: RestQuery, loc: Located): Boolean =
    t.td.kind == TenantDbKind.DuckLake && q.pinned && loc.at.snapshot.isDefined

  // ---- steps 5 and 7: probe and execution ----------------------------------------------------

  /** The probe's columns (the column contract after policy) and the node that answered. Runs on the
    * unrecording executor (class Scaladoc); a refusal is recorded once, then answered as the 404.
    */
  private def probe(
      t: Target,
      at: RestSql.Target,
      req: RestRequest,
      answer: String => RouterFailure => RestError = hiddenFailure
  ): Step[(Vector[ProbedColumn], String)] =
    unrecorded(t, RestSql.probe(at), answer, req)(r =>
      (ProbedColumn.fromArrow(r.rows.getVectorSchemaRoot.getSchema), r.nodeId)
    )

  /** One statement on the unrecording executor, read with `f`; a refusal is recorded once. */
  private def unrecorded[A](
      t: Target,
      sql: String,
      answer: String => RouterFailure => RestError,
      req: RestRequest
  )(f: QueryResult => A): Step[A] =
    def refused(f: RouterFailure): RestError =
      try recordRefusedProbe(t.caller, t.poolKey, sql, f)
      catch
        case e: Exception =>
          logger.warn(s"rest [${req.requestId}] recording a refused probe failed: ${e.getClass}")
      answer(req.requestId)(f)
    execute(t, sql, refused, req, probeExecutor)(reading(f))

  /** The table-or-view answer of the detail endpoint, from `information_schema.tables`. The probe
    * cannot tell the two apart; when that lookup is denied (filtered metadata off, no grant on
    * `information_schema`), the type is unknown rather than guessed.
    */
  private def entryOf(t: Target, schema: String, name: String, req: RestRequest) =
    orWithout(req, "type and comment", Option.empty[(String, String)])(
      execute(t, RestSql.tableEntry(t.catalog, schema, name), hiddenFailure(req.requestId), req)(
        reading(r => readStrings(r.rows, 1)._1.headOption.map(r => (objectType(r(0)), r(1))))
      )
    )

  /** The comment of each column that has one the caller may read, at most `maxResponseBytes` of
    * them (`cut` past it); none when the lookup failed, or when the page budget has no room for
    * them: the detail answers without, so it waits for room only [[CommentsWait]].
    */
  private def columnCommentsOf(
      t: Target,
      schema: String,
      name: String,
      req: RestRequest
  ): IO[ColumnComments] =
    val sql = RestSql.columnComments(t.catalog, schema, name)
    pageBudget.reserve(req.requestId, timeoutFor(t.caller) min CommentsWait).flatMap {
      case false =>
        logger.warn(s"rest [${req.requestId}] column comments not read: no room for them")
        IO.pure(ColumnComments.None)
      case true =>
        orWithout(req, "column comments", ColumnComments.None)(
          execute(t, sql, hiddenFailure(req.requestId), req)(
            reading(r => ColumnComments.read(r.rows, cfg.maxResponseBytes))
          )
        )
    }

  /** A lookup the detail can do without: `none`, and a line in the log, when it is refused, times
    * out or breaks while its rows are read.
    */
  private def orWithout[A](req: RestRequest, what: String, none: A)(lookup: Step[A]): IO[A] =
    def without(why: String): A =
      logger.warn(s"rest [${req.requestId}] $what not read: $why")
      none
    lookup.value
      .map(_.fold(e => without(e.code), identity))
      .handleError(e => without(e.getClass.getName))

  private val CommentFields = List("comment", "commentTruncated")

  /** The two [[CommentFields]] of `raw`, cut as the catalog routes cut a comment. */
  private def commentCells(raw: String): List[Json] =
    val (text, truncated) = CatalogComments.cut(Option(raw).filter(_.nonEmpty))
    List(text.fold(Json.Null)(Json.fromString), Json.fromBoolean(truncated))

  private def objectType(tableType: String): String =
    if tableType == "VIEW" then "view" else "table"

  /** One executor call under the edge's own bounded wait, `min(stmtTimeoutSec, PAT stmtTimeoutMs)`:
    * a result that arrives after the wait is closed, never dropped. Past the wait the answer is a
    * 504, unless the pool was cold when the request arrived: the wait then went to the resume, so
    * it is the retryable 503 `pool_resuming` the router's own hold would have given. A raised error
    * is an upstream failure whose text is logged at DEBUG only, never returned.
    *
    * A result delivered in time is handed to `use`, which owns it from then on and must close it.
    * The hand-off has no cancellation point: a request cancelled after the result arrived but
    * before `use` ran (at the boundary of the wait), or while `use` runs, or a `use` that raises,
    * has the result closed here. Its close is idempotent, so a `use` that already closed it is not
    * harmed.
    */
  private def execute[A](
      t: Target,
      sql: String,
      onFailure: RouterFailure => RestError,
      req: RestRequest,
      via: CatalogPreviewHandlers.PreviewExecutor = executor
  )(use: QueryResult => IO[Either[RestError, A]]): Step[A] =
    val onTimeout = if t.cold then RestError.PoolResuming else RestError.StatementTimeout
    // The edge's bound goes to the router too, from the instant the wait below starts
    // (`arrivedAt`): the router sends nothing past it and has the node interrupt what runs
    // (GHSA-5px6-7m8w-p99q), and the bounded wait answers the client then.
    def run(arrivedAt: Instant): IO[Either[RestError, QueryResult]] =
      val bounded =
        t.caller.copy(stmtTimeout = Some(timeoutFor(t.caller)), arrivedAt = Some(arrivedAt))
      IO.defer(via(bounded, t.poolKey, sql))
        .map {
          case Right(qr) => Right(closingOnce(qr))
          // The router's own deadline, which the wait shares: as the wait's answer.
          case Left(RouterFailure.TimedOut(_)) => Left(onTimeout)
          case Left(f)                         => Left(onFailure(f))
        }
        .handleError { e =>
          logger.warn(s"rest [${req.requestId}] executor raised ${e.getClass.getName}")
          logger.debug(s"rest [${req.requestId}] executor raised: ${e.getMessage}")
          Left(RestError.UpstreamError)
        }
    // The result as soon as it is delivered, before any cancellation point can lose it.
    val delivered = new AtomicReference[Option[QueryResult]](None)
    val waited    = IO.realTimeInstant.flatMap { arrivedAt =>
      BoundedWait.closingLate(
        run(arrivedAt),
        timeoutFor(t.caller),
        onTimeout,
        _.close(),
        qr => IO(delivered.set(Some(qr)))
      )
    }
    EitherT(IO.uncancelable { poll =>
      poll(waited)
        .onCancel(IO.defer(delivered.get.fold(IO.unit)(qr => IO.blocking(qr.close()))))
        .flatMap {
          case Left(e)   => IO.pure(Left(e))
          case Right(qr) =>
            poll(use(qr)).guaranteeCase {
              case Outcome.Succeeded(_) => IO.unit
              case _                    => IO.blocking(qr.close())
            }
        }
    })

  /** A `use` for [[execute]] that reads the result with `f` and closes it ([[consume]]). */
  private def reading[A](f: QueryResult => A): QueryResult => IO[Either[RestError, A]] =
    qr => consume(qr)(f)

  /** The data statement's `use`: encodes the page by `deadline`, the statement's own bound. A page
    * the deadline stopped is a 504 like a statement that answered late, and is never served.
    */
  private def encoding(
      rid: String,
      f: RestFormat,
      limit: Int,
      deadline: Deadline
  ): QueryResult => IO[Either[RestError, RestResultEncoder.Encoded]] =
    qr =>
      consume(qr)(r =>
        RestResultEncoder.encode(f, r.rows, limit, cfg.maxResponseBytes, Some(deadline))
      ).map(_.flatMap { enc =>
        if enc.overdue then
          logger.info(s"rest [$rid] page not encoded within the statement bound")
          Left(RestError.StatementTimeout)
        else Right(enc)
      })

  /** Runs `step` while request `rid` holds its page reservation: any outcome but a page (an error
    * answer, a raised error, a cancel) gives it back at once. Only a page's body outlives the
    * handler holding its share, under [[RestPageBudget.settle]]'s backstop; an error body the
    * server never pulled would otherwise hold a page's worst case with nothing to give it back.
    */
  private def holdingPage[A](rid: String)(step: Step[A]): Step[A] =
    EitherT(step.value.guaranteeCase {
      case Outcome.Succeeded(out) =>
        out.flatMap(o => if o.isRight then IO.unit else pageBudget.release(rid))
      case _ => pageBudget.release(rid)
    })

  /** `qr`, whose close runs at most once. */
  private def closingOnce(qr: QueryResult): QueryResult =
    val closed = new AtomicBoolean(false)
    qr.copy(close = () => if closed.compareAndSet(false, true) then qr.close())

  private def timeoutFor(caller: ExecCaller): FiniteDuration =
    val base = stmtTimeout.getOrElse(cfg.stmtTimeoutSec.seconds)
    caller.restriction.stmtTimeoutMs.filter(_ > 0).map(_.toLong.millis).fold(base)(_ min base)

  /** Reads a result under ONE finalizer that closes it (which also deregisters the statement from
    * the kill registry), on success, error and cancellation alike; the close is idempotent
    * ([[closingOnce]]).
    */
  private def consume[A](qr: QueryResult)(f: QueryResult => A): IO[Either[RestError, A]] =
    IO.blocking(f(qr))
      .map(Right(_))
      .handleErrorWith { t =>
        // A kill or the statement's limit stopped it while it was read (GHSA-5px6-7m8w-p99q):
        // a timeout is a 504 like one before its answer, a kill the upstream error; never a page.
        StatementStopped.in(t) match
          case Some(stop) =>
            IO.pure(Left(stop.failure match
              case RouterFailure.TimedOut(_) => RestError.StatementTimeout
              case _                         => RestError.UpstreamError))
          case None => IO.raiseError(t)
      }
      .guarantee(IO.blocking(qr.close()))

  // ---- failure mapping -----------------------------------------------------------------------

  /** Probe and listings: a denial, a missing object and a bad request are all the same 404, so an
    * ungranted object cannot be told from an absent one.
    */
  private def hiddenFailure(rid: String)(f: RouterFailure): RestError = f match
    case RouterFailure.AccessDenied(_, _) | RouterFailure.NotFound(_) |
        RouterFailure.BadRequest(_) =>
      RestError.NotFound
    case other => common(rid, other)

  /** The data statement, after a probe that saw the object: a denial is an `acl_denied` whose
    * reason (it may name columns or tables) is logged, not returned. A conversion error while the
    * statement carries a filter value the edge could not check (`unchecked`,
    * [[valueCheckedByNode]]) is a value the column's real type rejects: a 400, not an upstream
    * failure. With no such value it comes from the data, such as a view that casts a column. The
    * router answers `BadRequest` for any other node error too, such as out of memory: that one is
    * not the filter's fault.
    */
  private def dataFailure(rid: String, unchecked: Boolean)(f: RouterFailure): RestError = f match
    case RouterFailure.AccessDenied(reason, _) =>
      logger.info(s"rest [$rid] data statement denied")
      logger.debug(s"rest [$rid] data statement denied: $reason")
      RestError.AclDenied("access denied")
    case RouterFailure.NotFound(_) => RestError.NotFound
    case RouterFailure.BadRequest(r) if unchecked && r.contains("Conversion Error: ") =>
      logger.info(s"rest [$rid] data statement refused by the node as invalid")
      logger.debug(s"rest [$rid] data statement refused by the node: $r")
      RestError.InvalidFilter("a filter value does not convert to its column's type")
    case other => common(rid, other)

  /** Whether a bad value of `f` shows only on the node, past [[RestResolver.checkValue]]: a text
    * column may be a UUID or JSON (the probe's Arrow type is VARCHAR for each), which `eq`, `neq`
    * and `in` compare bare, and TIMESTAMP_NS holds the years 1677 to 2262 only. DuckDB converts
    * every value the edge lets through for the other types.
    */
  private def valueCheckedByNode(f: ResolvedFilter): Boolean =
    val nanos = f.column.kind == ColumnKind.Timestamp("TIMESTAMP_NS")
    f.predicate match
      case Predicate.Compare(Comparison.Eq | Comparison.Neq, _) | Predicate.Items(_) =>
        nanos || f.column.kind == ColumnKind.Text
      case Predicate.Compare(_, _) => nanos
      case _                       => false

  private def common(rid: String, f: RouterFailure): RestError = f match
    // The router's hibernation hold expired, the same test MCP applies.
    case RouterFailure.Unavailable(r) if r.contains("resuming") => RestError.PoolResuming
    // Stopped on its node past its pool's or the edge's limit.
    case RouterFailure.TimedOut(_)    => RestError.StatementTimeout
    case RouterFailure.Unavailable(r) =>
      logger.warn(s"rest [$rid] pool unavailable")
      logger.debug(s"rest [$rid] pool unavailable: $r")
      RestError.PoolUnavailable
    case other =>
      logger.warn(s"rest [$rid] upstream failure: ${other.getClass.getSimpleName}")
      logger.debug(s"rest [$rid] upstream failure: ${other.reason}")
      RestError.UpstreamError

  /** Authenticates, then runs `step` as that token, after its tenant binding and tools axis
    * ([[RestAuth.admit]]); every answer after authentication, that binding's 403 included, carries
    * the token's headers ([[ai.starlake.quack.ondemand.auth.PatTokenHeaders]]). An answer to a
    * request no token authenticated (the 401) carries none.
    */
  private def respond(route: Route, req: RestRequest, tenant: String)(
      step: PatPrincipal => Step[RestOk]
  ): Out =
    unadmittedPrincipal(req).value.attempt.flatMap {
      case Right(Right(p)) =>
        val extra = ai.starlake.quack.ondemand.auth.PatTokenHeaders
          .of(p.life, Instant.now())
          .map((k, v) => Header(k, v))
        outcome(route, req)(lift(RestAuth.admit(p, tenant)).flatMap(_ => step(p))).map {
          case Right(ok)          => Right(ok.copy(headers = ok.headers ++ extra))
          case Left((s, hs, err)) => Left((s, hs ++ extra, err))
        }
      case Right(Left(e)) => outcome(route, req)(fail(e))
      case Left(t)        => outcome(route, req)(EitherT.liftF(IO.raiseError[RestOk](t)))
    }

  /** Runs one route, turns its outcome into the boundary shape and writes the access log line: the
    * route TEMPLATE and the sanitised parameter NAMES, never a value, since filter values are often
    * personal data.
    */
  private def outcome(route: Route, req: RestRequest)(step: Step[RestOk]): Out =
    step.value.attempt.map { attempted =>
      val result = attempted match
        case Right(Right(ok)) => Right(ok)
        case Right(Left(e))   => Left(failure(e, req.requestId))
        case Left(t)          =>
          logger.warn(s"rest [${req.requestId}] ${route.template} failed: ${t.getClass.getName}")
          Left(failure(RestError.UpstreamError, req.requestId))
      val status = result.fold(_._1.code, _ => 200)
      logger.info(
        s"rest [${req.requestId}] GET ${route.template} params=[${paramNames(req.rawQuery)}] " +
          s"-> $status"
      )
      result
    }
