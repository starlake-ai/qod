package ai.starlake.quack.mcp

import ai.starlake.quack.ondemand.api.*
import ai.starlake.quack.ondemand.api.Dtos.given
import ai.starlake.quack.ondemand.auth.SessionScope
import ai.starlake.quack.ondemand.exports.{ExportJob, ExportStatus}
import cats.effect.IO
import io.circe.syntax.*
import io.circe.{Json, JsonObject}
import sttp.model.StatusCode

/** Query exports over MCP (issue 495, decision 24): start one, read it, list them, cancel one, and
  * list the tenant's destinations by name. No tool writes a destination: its keys would pass
  * through the chat. Every tool runs as the token's owner through the REST handlers, so MCP and
  * REST decide alike, but for a token restricted on `tools`: `scopeOf` is MCP's view of a token
  * (`CredentialScopes.mcpScopeOf`), in which that one keeps its owner's admin reads.
  */
final class McpExportTools(exports: ExportHandlers, scopeOf: SessionScope.Resolver):

  import McpExportTools.*
  import McpToolArgs.*

  def tools: List[McpToolDef] =
    List(exportQueryTool, getExportTool, listExportsTool, cancelExportTool, listDestinationsTool)

  private val exportQueryTool = McpToolDef(
    name = "export_query",
    description =
      "Run one SELECT as yourself and write its whole result, as one CSV or Parquet file, to one " +
        "of your tenant's export destinations (list_export_destinations), instead of returning " +
        "rows. Grants, masks and row policies apply as for run_sql, and so does the statement " +
        "time limit: an export past it fails. Answers at once with the running export and its " +
        "id: call get_export until its status is no longer running, and wait a few seconds " +
        "between two calls. A failed or cancelled export normally publishes nothing, but " +
        s"$MayHaveFile A user has at most one running export. Errors to act on: export_running " +
        "(you already have one: wait for its end or cancel_export it; if list_exports shows none " +
        "running, it was started elsewhere: try again later), too_many_exports (the server runs " +
        "as many as it may: try again later), destination_not_found (take a name from " +
        "list_export_destinations), destination_not_allowed (the server's operator no longer " +
        "allows that destination's store: take another), select_required (send one SELECT: no " +
        "write, no batch, no COPY), store_unavailable (the export may have started all the " +
        "same: look at list_exports before you start another).",
    inputSchema = objectSchema(
      required = List("database", "sql", "destination"),
      props = "database" -> strProp("Database (tenant-db) to query."),
      "sql"         -> strProp("One SELECT, at most 100,000 characters."),
      "destination" -> strProp("Name of the destination."),
      "format"      -> strProp("csv (the default) or parquet."),
      "spreadsheet" -> boolProp(
        "CSV only, for a file a person opens in a spreadsheet: it starts with a UTF-8 byte " +
          "order mark, and a text cell that would start a formula gets a leading ' (default false)."
      ),
      "pool" -> strProp(
        "Pool to run on; best left out: the database's pool for exports is taken when it has one " +
          "(any other is refused, exports_pool_only), else one of its pools."
      )
    ),
    adminOnly = false,
    run = (principal, args) =>
      startOf(args) match
        case Left(err)  => IO.pure(Left(err))
        case Right(req) =>
          exports.start(req, principal.rawToken).map(res => bridge(res).map(r => shown(r.job)))
  )

  private def startOf(args: JsonObject): Either[String, ExportStartRequest] =
    for
      database    <- required(args, "database")
      sql         <- required(args, "sql")
      destination <- required(args, "destination")
      format      <- optStr(args, "format")
      spreadsheet <- optBool(args, "spreadsheet")
      pool        <- optStr(args, "pool")
    yield ExportStartRequest(
      database = database,
      pool = pool,
      sql = sql,
      destination = destination,
      format = format.getOrElse("csv"),
      spreadsheet = spreadsheet.getOrElse(false)
    )

  private val getExportTool = McpToolDef(
    name = "get_export",
    description =
      "An export's state: running, succeeded, failed, cancelled or killed. While it is running, " +
        "wait a few seconds between two calls. A succeeded one has its file at location, with " +
        "its rows and bytes; errorCode and error say why another ended. A failed or cancelled " +
        s"export normally publishes nothing, but $MayHaveFile Your own succeeded export carries " +
        "a download link (link, good until linkExpiresAt) when its destination gives them: " +
        "anyone holding the link can download the file, so hand it only to the user. With " +
        "linkNeedsSignIn the link leads to the console instead, where the user alone can " +
        "download the file, signed in: give it to the user, and never open it yourself. " +
        "linkError " +
        "is the code of a link that could not be made. file_gone: the file is not at location: " +
        "it was deleted, or the destination was pointed at another store. file_unreadable: the " +
        "destination's keys could not read the file, or it is " +
        "gone; give the user the location, as a tenant admin must check the keys. " +
        "destination_not_allowed: the server's operator no longer allows the destination's " +
        "store; give the user the location. signed_in_links_unavailable: the server's settings " +
        "allow no link that needs a sign-in, and trying again will not help; give the user the " +
        "location, and say that the server's operator must change the settings. For any other, " +
        "try once or twice more, then give the user the location. With neither link nor " +
        "linkError there is no link for you: the destination gives none or has changed, or this " +
        "token did not start the export; the file is at location. A tenant admin reads the " +
        "tenant's exports, without links. A token limited to some data reads only the exports it " +
        "started. sql is the start of a long statement when sqlTruncated is true, and the whole " +
        "of it beside an error.",
    inputSchema = objectSchema(required = List("id"), props = "id" -> strProp("Export id.")),
    adminOnly = false,
    run = (principal, args) =>
      byId(args) { id =>
        exports.get(id, principal.rawToken)(scopeOf).flatMap {
          case Right(r) if r.job.status == ExportStatus.Succeeded.wire =>
            exports
              .link(id, principal.rawToken)(scopeOf)
              .map(link => Right(shown(r.job).deepMerge(linkFields(link))))
          case res => IO.pure(bridge(res).map(r => shown(r.job)))
        }
      }
  )

  private val listExportsTool = McpToolDef(
    name = "list_exports",
    description =
      "Your own exports, newest first. A tenant admin may name tenant to list every export of " +
        "that tenant. A token limited to some data lists only the exports it started. It carries " +
        "no download link: get_export does. A long statement is cut to its start (sqlTruncated), " +
        "and errorCode alone then says why the export ended: get_export has the error's text. " +
        "enabled says whether this server runs exports.",
    inputSchema = objectSchema(
      required = Nil,
      props = "tenant" -> strProp("Id of a tenant you administer; left out, your own exports."),
      "limit" -> intProp("At most this many, up to 200 (default 50).")
    ),
    adminOnly = false,
    run = (principal, args) =>
      (for
        tenant <- optStr(args, "tenant")
        limit  <- optInt(args, "limit")
      yield ExportListRequest(tenant, limit.getOrElse(50))) match
        case Left(err)  => IO.pure(Left(err))
        case Right(req) =>
          exports.list(req, principal.rawToken)(scopeOf).map { res =>
            bridge(res).map(r =>
              Json.obj("enabled" -> r.enabled.asJson, "exports" -> r.exports.map(shown).asJson)
            )
          }
  )

  private val cancelExportTool = McpToolDef(
    name = "cancel_export",
    description =
      "Cancel your own running export. One cancelled in time publishes nothing; one that was " +
        "already completing ends succeeded, with its file. Answers the export as it stands, " +
        "which may read running for a few seconds more: get_export says how it ended.",
    inputSchema = objectSchema(required = List("id"), props = "id" -> strProp("Export id.")),
    adminOnly = false,
    run = (principal, args) =>
      byId(args) { id =>
        exports
          .cancel(id, principal.rawToken)(scopeOf)
          .map(res => bridge(res).map(r => shown(r.job)))
      }
  )

  private val listDestinationsTool = McpToolDef(
    name = "list_export_destinations",
    description =
      "The export destinations of your tenant: each one's name (what export_query takes), its " +
        "folder, the largest file it takes in bytes (maxBytes), and how many seconds its " +
        "download links last (linkSeconds, 0: no links, unless signedInLinks is true). With " +
        "signedInLinks true a link opens only for the user who ran the export, signed in to " +
        "the console. A tenant admin sets them up in the console or " +
        "with the qod CLI, never here.",
    inputSchema = objectSchema(required = Nil),
    adminOnly = false,
    run = (principal, _) =>
      exports
        .destinations(ExportDestinationsRequest(), principal.rawToken)
        .map(res => bridge(res).map(_.asJson))
  )

  private def byId(args: JsonObject)(
      run: ExportIdRequest => IO[Either[String, Json]]
  ): IO[Either[String, Json]] =
    required(args, "id").fold(err => IO.pure(Left(err)), id => run(ExportIdRequest(id)))

object McpExportTools:

  /** When an export that did not succeed may have a file all the same (`ExportFailures`'
    * `PublishUnknown`, `ExportStore.ReplicaLost`), as the end of a sentence.
    */
  private val MayHaveFile =
    "with errorCode publish_unknown or replica_lost the file may be at location: tell the user " +
      "to check there before exporting again."

  /** A job as every tool answers it: with the start of its statement alone, whatever the handler
    * answered, as an agent polls `get_export`, a statement holds up to 100,000 characters and each
    * answer goes whole into the chat. One that carries an error keeps the whole of it
    * ([[ExportJob.cutSql]]); nothing polls that one.
    */
  private def shown(job: ExportJobDto): Json =
    ExportJob
      .cutSql(job.sql, job.error)
      .fold(job)(s => job.copy(sql = s, sqlTruncated = true))
      .asJson

  /** The refusals of a link that say this export has none for this caller: its destination gives no
    * links, it was removed or moved, or the caller is an admin who reads another user's export.
    */
  private val NoLink = Set("links_off", "destination_changed", "owner_only")

  /** What a succeeded export's answer says of its link: the link, and whether it needs the user's
    * sign-in; nothing when it has none; or the code of any other refusal, which must not read as
    * "no link".
    */
  private def linkFields(link: Either[(StatusCode, ErrorResponse), ExportLinkResponse]): Json =
    link match
      case Right(l) =>
        val link = Json.obj("link" -> l.url.asJson, "linkExpiresAt" -> l.expiresAt.asJson)
        if l.signIn then link.deepMerge(Json.obj("linkNeedsSignIn" -> true.asJson)) else link
      case Left((_, e)) if NoLink(e.error) => Json.obj()
      case Left((_, e))                    => Json.obj("linkError" -> e.error.asJson)
