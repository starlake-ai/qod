package ai.starlake.quack.ondemand.api

import Dtos.given
import Endpoints.authToken
import sttp.tapir._
import sttp.tapir.generic.auto._
import sttp.tapir.json.circe._

/** Query exports (issue 495), registered in [[EndpointModules.all]].
  *
  *   - `/api/export/{start,get,list,cancel,link,open,destinations}`: a tenant user's own exports,
  *     on the profile allowlist (`ManagerServer.ProfileApiPaths`) and open to a token with an `RO`
  *     ceiling (`ReadOnlyCeilingRoutes`). Identity comes from the credential only.
  *   - `/api/tenant/export-destination/{list,add,update,remove}`: the tenant's admins and
  *     superusers (TenantScopeCheck). The secret is write-only. No MCP tool serves them
  *     (`McpCoverageSpec`).
  *
  * The descriptions reach the published API reference: they say what a caller needs, no more.
  */
object ExportEndpoints:

  private type Failure = (sttp.model.StatusCode, ErrorResponse)

  private val base = endpoint
    .in("api")
    .errorOut(statusCode.and(jsonBody[ErrorResponse]))

  val start: PublicEndpoint[
    (ExportStartRequest, Option[String]),
    Failure,
    ExportJobResponse,
    Any
  ] =
    base.post
      .in("export" / "start")
      .description(
        "Run one SELECT as yourself, with your grants, column masks and row policies, and write " +
          "its result as one CSV or Parquet file to one of your tenant's export destinations. " +
          "Answers at once with the running export; read how it ended with /api/export/get. The " +
          "statement holds at most 100,000 characters, and you run one export at a time. `pool` may " +
          "be left out. `spreadsheet` applies to CSV: the file then opens in a spreadsheet as " +
          "text that runs no formula. 400 select_required: the statement is not one SELECT. 400 " +
          "sql_too_long. 400 invalid_format. 400 exports_pool_only: every export of that " +
          "database runs on one pool, and `pool` names another. 400 export_disabled: exports are " +
          "off. 403 " +
          "tenant_user_required: only a user of a tenant exports. 403 not_permitted: your token " +
          "does not reach the database or the pool, or its tools do not list export_query. 403 " +
          "no_pool_access: you may not use the pool the export runs on, or it is disabled. 404 " +
          "pool_not_found. 404 " +
          "destination_not_found. 409 destination_not_allowed: the operator no longer allows " +
          "that destination's store. 409 export_running: you already run one, wait for its end " +
          "or cancel it. 429 too_many_exports, 503 authz_unavailable and 503 manager_stopping: " +
          "nothing was started, try again. 503 store_unavailable: the export may have started " +
          "all the same, look at your exports before you try again."
      )
      .in(jsonBody[ExportStartRequest])
      .in(authToken)
      .out(jsonBody[ExportJobResponse])

  val get: PublicEndpoint[(ExportIdRequest, Option[String]), Failure, ExportJobResponse, Any] =
    base.post
      .in("export" / "get")
      .description(
        "One export, with its whole statement (`sqlTruncated` is always false here): your own, " +
          "or one of a tenant you administer. `status` is running, succeeded, failed, cancelled " +
          "or killed, and `errorCode` and `error` say why one did not succeed. A failed or " +
          "cancelled export normally publishes nothing, but with `errorCode` publish_unknown or " +
          "replica_lost the file may be at `location`: check there before you export again. " +
          "`errorCode` too_large: the file would pass its size limit, or one row of a CSV " +
          "export holds more than 16 MiB or 500,000 nested values, the most it takes: export " +
          "it as Parquet. A token limited to some data reads only the exports it started itself. " +
          "404 export_not_found: there is none, or it is not yours to read. 503 " +
          "store_unavailable: try again."
      )
      .in(jsonBody[ExportIdRequest])
      .in(authToken)
      .out(jsonBody[ExportJobResponse])

  val list: PublicEndpoint[(ExportListRequest, Option[String]), Failure, ExportListResponse, Any] =
    base.post
      .in("export" / "list")
      .description(
        "Your own exports, newest first; with `tenant` (its id), every export of a tenant you " +
          "administer. `limit` is 50 by default, and one outside 1 to 200 is read as the nearest " +
          "bound. A long statement is cut to its start and marked with `sqlTruncated`; `error` " +
          "is then left empty and `errorCode` alone is given: /api/export/get answers both " +
          "whole. A token limited to some data lists only the exports it started itself. " +
          "`enabled` says whether exports are on. 403 tenant_forbidden: you do not administer " +
          "that tenant. 404 tenant_not_found. 503 store_unavailable: try again."
      )
      .in(jsonBody[ExportListRequest])
      .in(authToken)
      .out(jsonBody[ExportListResponse])

  val cancel: PublicEndpoint[(ExportIdRequest, Option[String]), Failure, ExportJobResponse, Any] =
    base.post
      .in("export" / "cancel")
      .description(
        "Ask for the end of your own running export. It answers the export as it stands, which " +
          "may still be running for a few seconds. One cancelled in time publishes no file; one " +
          "that was already completing ends succeeded, with its file. `sqlTruncated` is always " +
          "false here. 403 owner_only: another user started it. 404 export_not_found: there is " +
          "none, or it is not yours to read. 409 export_finished: it has already ended. 503 " +
          "store_unavailable: try again."
      )
      .in(jsonBody[ExportIdRequest])
      .in(authToken)
      .out(jsonBody[ExportJobResponse])

  val link: PublicEndpoint[(ExportIdRequest, Option[String]), Failure, ExportLinkResponse, Any] =
    base.post
      .in("export" / "link")
      .description(
        "A link to the file of your own export that succeeded. With `signIn` false, anyone " +
          "holding the link downloads the file until `expiresAt`, so treat it as a password. With " +
          "`signIn` true, the destination's links need a sign-in: the link leads to the console, " +
          "where you alone can download the file, for 30 days after the export ended. A script " +
          "takes the file with /api/export/open, with either kind of link. 403 owner_only: only " +
          "the user who started an export gets one. 404 export_not_found. 409 " +
          "export_not_published: the export did not succeed, or not yet. 409 links_off: the " +
          "destination gives no links; read the file at the export's `location`. 409 " +
          "signed_in_links_unavailable: the destination's links need a sign-in, and the " +
          "operator's settings allow none now. 409 " +
          "destination_changed: the destination was removed or moved since. 409 " +
          "destination_not_allowed: the operator no longer allows the destination's store; read " +
          "the file at the export's `location`. 409 file_gone: the file is not at the export's " +
          "location: it was deleted, or the destination was pointed at another store. 409 " +
          "file_unreadable: the destination's " +
          "keys could not read the file, or it is gone. 503 store_failed or store_unavailable: " +
          "try again."
      )
      .in(jsonBody[ExportIdRequest])
      .in(authToken)
      .out(jsonBody[ExportLinkResponse])

  val open: PublicEndpoint[(ExportIdRequest, Option[String]), Failure, ExportOpenResponse, Any] =
    base.post
      .in("export" / "open")
      .description(
        "The file of your own export that succeeded, to download now, whether or not the " +
          "destination's links need a sign-in. `url` is the object store's own: anyone holding it " +
          "downloads the file until `expiresAt`, a minute away at most, so follow it at once and " +
          "send it no QoD credential. Each one is recorded in the audit log under your name. 403 " +
          "owner_only: only the user who started an export opens its file. 404 " +
          "export_not_found. 409 export_not_published: the export did not succeed, or not yet. " +
          "409 links_off: the destination gives no links; read the file at the export's " +
          "`location`. 409 signed_in_links_unavailable: the operator allows no download link at " +
          "all. 409 destination_changed: the destination was removed or moved since. 409 " +
          "destination_not_allowed: the operator no longer allows the destination's store; read " +
          "the file at the export's `location`. 409 file_gone: the file is not at the export's " +
          "location. 409 file_unreadable: the destination's keys could not read the file, or it " +
          "is gone. 503 store_failed or store_unavailable: try again."
      )
      .in(jsonBody[ExportIdRequest])
      .in(authToken)
      .out(jsonBody[ExportOpenResponse])

  val destinations: PublicEndpoint[
    (ExportDestinationsRequest, Option[String]),
    Failure,
    ExportDestinationListResponse,
    Any
  ] =
    base.post
      .in("export" / "destinations")
      .description(
        "The export destinations of your own tenant, by name. `maxBytes` and `linkSeconds` are " +
          "the limits as they apply now: the destination's own, or the manager's where they are " +
          "lower. " +
          "`signedInLinks`: a link leads to the console and opens for the user who ran the export " +
          "alone, and `linkSeconds` is then 0. " +
          "`accessKeyId` and `createdBy` are " +
          "always left empty here: they are for the tenant's administrators, on " +
          "/api/tenant/export-destination/list. 503 store_unavailable: try again."
      )
      .in(jsonBody[ExportDestinationsRequest])
      .in(authToken)
      .out(jsonBody[ExportDestinationListResponse])

  val tenantList: PublicEndpoint[
    (TenantExportDestinationListRequest, Option[String]),
    Failure,
    ExportDestinationListResponse,
    Any
  ] =
    base.post
      .in("tenant" / "export-destination" / "list")
      .description(
        "The export destinations of a tenant you administer, with their key ids. The secret is " +
          "never answered: `secretSet` says that one is stored. `maxBytes` and `linkSeconds` " +
          "are the destination's own, as stored; the manager's limits apply on top. 403 " +
          "tenant_forbidden: you do not " +
          "administer that tenant. 404 tenant_not_found. 503 store_unavailable: try again."
      )
      .in(jsonBody[TenantExportDestinationListRequest])
      .in(authToken)
      .out(jsonBody[ExportDestinationListResponse])

  val tenantAdd: PublicEndpoint[
    (TenantExportDestinationAddRequest, Option[String]),
    Failure,
    ExportDestinationDto,
    Any
  ] =
    base.post
      .in("tenant" / "export-destination" / "add")
      .description(
        "Add an export destination to a tenant you administer: a folder " +
          "s3://<bucket>/<folder>/ and keys that may write there, and read there for download " +
          "links. The keys are tried at once by starting an upload and dropping it. `linkSeconds` " +
          "is how long a download link lives, 0 for no links; `maxBytes` is the largest file. " +
          "`signedInLinks` true gives links that need the exporting user's sign-in instead, and " +
          "goes with a `linkSeconds` of 0 or none: 400 invalid_link_seconds otherwise, and 400 " +
          "signed_in_links_unavailable when the operator's settings allow no such link. The " +
          "secret is write-only. 400 destination_unreachable: the keys could not write under the " +
          "folder. 400 managed_bucket: the folder lies in the server's own storage. 403 " +
          "tenant_forbidden: you do not administer that tenant. 404 tenant_not_found. 409 " +
          "destination_exists. 409 too_many_destinations. 409 data_path_taken: the folder lies " +
          "at, under or above a database's data folder. 503 deny_set_unavailable and " +
          "store_failed: nothing was added, try again. 503 store_unavailable: the destination " +
          "may have been added all the same, look at the list before you try again."
      )
      .in(jsonBody[TenantExportDestinationAddRequest])
      .in(authToken)
      .out(jsonBody[ExportDestinationDto])

  val tenantUpdate: PublicEndpoint[
    (TenantExportDestinationUpdateRequest, Option[String]),
    Failure,
    ExportDestinationDto,
    Any
  ] =
    base.post
      .in("tenant" / "export-destination" / "update")
      .description(
        "Change an export destination of a tenant you administer; a field left out stays as it " +
          "is. An empty `region`, `endpoint` or `urlStyle` clears it, and so does a `maxBytes` " +
          "of 0. " +
          "`signedInLinks` true makes the links need the exporting user's sign-in; set back to " +
          "false it leaves no links, unless `linkSeconds` comes with it. True goes with a " +
          "`linkSeconds` of 0 or none: 400 invalid_link_seconds otherwise. 400 " +
          "signed_in_links_unavailable: the operator's settings allow no such link; only an " +
          "update that turns the setting on is refused so, not one of a destination that has " +
          "it already. " +
          "After any change, one that leaves every field as it was included, an export " +
          "still running there publishes nothing, unless it was already completing. 400 " +
          "secret_required: a change of the location, endpoint, region, URL style or " +
          "key id sends the secret again. 400 destination_unreachable: the keys could not write " +
          "under the folder. 400 managed_bucket: the folder lies in the server's own storage. " +
          "403 tenant_forbidden: you do not administer that tenant. 404 " +
          "tenant_not_found. 404 destination_not_found. 409 destination_changed: someone else " +
          "changed it meanwhile, read it again and retry. 409 data_path_taken: the folder lies " +
          "at, under or above a database's data folder. 503 deny_set_unavailable and " +
          "store_failed: nothing was changed, try again. 503 store_unavailable: the change may " +
          "be done all the same, look at the list before you try again."
      )
      .in(jsonBody[TenantExportDestinationUpdateRequest])
      .in(authToken)
      .out(jsonBody[ExportDestinationDto])

  val tenantRemove: PublicEndpoint[
    (TenantExportDestinationRemoveRequest, Option[String]),
    Failure,
    ExportDestinationDto,
    Any
  ] =
    base.post
      .in("tenant" / "export-destination" / "remove")
      .description(
        "Remove an export destination of a tenant you administer, and answer what it was. Files " +
          "already written stay in the bucket, and get no download link any more; an export still " +
          "running there publishes nothing, unless it was already completing. 403 " +
          "tenant_forbidden: you do not administer that tenant. 404 tenant_not_found. 404 " +
          "destination_not_found. 503 store_unavailable: the destination may be removed all the " +
          "same, look at the list before you try again."
      )
      .in(jsonBody[TenantExportDestinationRemoveRequest])
      .in(authToken)
      .out(jsonBody[ExportDestinationDto])
