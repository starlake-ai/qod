---
paths:
  - "src/main/scala/ai/starlake/quack/ondemand/exports/**"
  - "src/main/scala/ai/starlake/quack/ondemand/api/ExportHandlers.scala"
  - "src/main/scala/ai/starlake/quack/boot/ExportWiring.scala"
  - "ui/src/**/*xport*"
---

# Query exports

## Query exports (issue 495)

A tenant user runs one lone SELECT as themselves, in the background, and the manager writes its
whole result as one CSV or Parquet file to an object-store folder an admin of their tenant set up
(`ondemand/exports/`; design: docs/superpowers/specs/2026-12-26-query-export-design.md). Off by
default: `quack-on-demand.queryExport`, `QOD_EXPORT_*`, checked by `BootPreflight.checkExport`.
`ExportWiring` (`boot/`) is built whatever the switch says: off refuses new exports only, while past
jobs stay readable, destinations manageable, and the sweep runs. Surfaces: REST `/api/export/*`
(`ExportHandlers`; on the profile allowlist, and open to a token with an `RO` ceiling, an export
being one SELECT) and `/api/tenant/export-destination/*` (`TenantScopeCheck`), MCP `export_query`,
`get_export` (which carries `link`'s answer, never `open`'s: where links need a sign-in, an agent must
hold no URL of the file), `list_exports`, `cancel_export`, `list_export_destinations`, the CLI's
`qod export` and `qod tenant export-destination`, the console's Profile > Exports and Tenant > Export
destinations. No MCP tool writes a destination, so its keys never pass through an agent
(`McpCoverageSpec` exclusion).

**One statement, run as its caller.** `ExportService.submit` runs the statement through the routed
executor `run_sql` uses, with `source` and `edge` `export` and `superuserAdmissible = false`, so the
grants, masks and row policies are the node's as for any statement, and a superuser cannot export. A
token's `tools` axis must list `export_query` on every surface, REST and the CLI included. The
caller carries no `arrivedAt`: each try has a statement limit of its own, which also covers the
writing and the upload. One running job per user is a partial unique index of `qodstate_export_job`,
so it holds across replicas; `QOD_EXPORT_MAX_CONCURRENT` is per replica. A CSV streams through
memory, one 8 MiB part at a time, and a row past 16 MiB (`CsvExportEncoder.MaxRowMiB`) or 500,000
nested values (`MaxNestedValues`) is `too_large` before any of its cells is decoded: `Count` reads
the vectors' offsets and types, and the 16 MiB hold what a row repeats too, member names and ENUM
labels. A Parquet file is written by an in-process DuckDB in a folder of its own under
`QOD_EXPORT_TEMP_DIR` (`ExportWorkspace`: a lock file held by the live manager tells its folders
from a dead one's, which boot removes).

**A pool for exports.** `qodstate_pool.exports` (Liquibase `0075`, `POST /api/pool/setExports`), on
at most one pool of a database, makes every export of that database run there. One decision point:
`ExportWiring.pickPool` answers it whatever pool the caller named, and `ExportService.prepare` refuses
another name (`400 exports_pool_only`) last, after the token's `pools` axis and the pool's own
admission, so only a caller who may use the pool reads its name. A disabled, blocked or empty one is
still the one: the export fails there and never falls back. `ControlPlaneStore.setPoolExports` is the
column's only writer, an INSERT included: it moves the switch in one transaction under the database
row's lock. In memory it is `PoolSupervisor.exportsPools`, one entry per database, never the cached
pool rows' `exports`, which the other setters write back. A running export keeps the pool of its own
row, for its last checks too. A branch's pool never has it. (Design:
docs/superpowers/specs/2026-12-27-exports-pool-design.md.)

**What ends an export** (`ExportRunner`). Nothing it runs is ever interrupted, as an interrupted
store call reads as a refusal: a stop makes the writer's next read or part throw, then waits.
- Everyone who may read a job reads its row's error as it is. So a new text there is a fixed one, or
  goes through `ExportFailures.kept`, which withholds one that names QoD's Postgres server.
- The last checks (`ExportRecheck`: the credential, the account, the pool, the destination, none of
  them guessed: a reader throws when it cannot read, and never answers "no" for it) and the upload's
  completion are one uncancelable step, and what it settled stands over a cancel that came
  meanwhile.
- A kill or the deadline is read only after the answer was released and before what the writer came
  to. So a kill that lands after the last row still ends the export `killed`, as history says of its
  statement, and a kill after the release finds no statement and says so. Keep that order.
- A completion the store did not confirm is settled by one abort, then a look at the object: there,
  it is published; absent with the upload gone, nothing was; anything else is `publish_unknown`,
  never retried. Any other end aborts the upload once. Only `publish_unknown` and `replica_lost` may
  leave a file at the job's `location`, and their texts say so. Every other end means that nothing
  was published: a new one must keep that true.
- A node or store failure that may pass reruns the whole export once. The end is written until the
  control plane takes it, for at most 10 minutes. It is recorded once and audited only by whoever
  recorded it, or by the runner when the row went with its user or tenant.

**Heartbeat and sweep.** The runner's heartbeat (10 s) also brings it a cancel asked on another
replica, and touches the pool's activity, as an export that reads for long serves its pool no other
statement and hibernation would stop the node under it. The leader's `ExportSweep` (every 30 s) ends
a job silent for 60 s as `replica_lost`, but only once it has itself led and reached the store
without a gap for as long, since after an outage every live job reads as silent. It cannot know
whether the dead replica completed the upload, so its text says that the file may be there, and it
aborts that upload once, with one WARN when it cannot. A pass also deletes the jobs that ended more
than 30 days ago. QoD never deletes a published file, and an upload nobody could abort stays until
the bucket's lifecycle rule. On shutdown (`ShutdownCoordinator`) exports are stopped beside the
drain, while the nodes still run (`manager_stopped`).

**Who sees what** (`ExportViewer`). A user sees their own jobs; an admin the record of every job of
the tenants they manage, never a link, which with the cancel is the owner's alone. A token that
narrows what its owner reads sees, cancels and links only the jobs it made, as a file holds what its
credential could read. `ExportViewer.onlyTokenOf` is written as what narrows nothing (a verb ceiling
that covers reads, `dropAdmin`, `stmtTimeoutMs`, the expiry), like `TokenRestriction.dropsAdmin`, so
a new restriction axis narrows until it is added there on purpose. Admin standing comes from the
API's view of a token on REST and from MCP's on MCP ("What a scoped token keeps of its owner's
standing" below).

**Destinations** (`qodstate_export_destination`, Liquibase `0074`, at most 16 per tenant). The
secret is write-only: no answer (`secretSet`), log line or audit row holds it, and no manifest holds
a destination or a job (an import leaves the stored ones alone). A change of the location, endpoint,
region, URL style or key id must send it again, so stored keys go only where they were saved for.
`ExportDestinationRules` takes the endpoint and key rules of a user's S3 credentials
(`QOD_USER_S3_ALLOWED_ENDPOINTS`), and wants a folder, never a bucket's root nor the managed bucket;
one at, under or above any of `LiveLocationRules.dataFolders` is `409 data_path_taken`. That check
runs when a destination is written, a change of its limits alone excepted, and only that way round:
no create or move of a database reads the destinations, so the orphan step of one placed over a
destination's folder can delete the exported Parquet files there. The endpoint and the managed
bucket are judged again at each use (`ExportDestinationRules.notAllowed`: a start, a link, the
sweep's abort), as for a user's own S3 credential: `409 destination_not_allowed`. The keys are
proved by a one byte upload that is then aborted. Every update moves `updated_at`, which the last
checks compare, so any update, one that changes nothing included, ends the exports running there. A
link is presigned with the destination's current keys, and only once a look with those keys found
the file: a missing one is `file_gone`, a refused look `file_unreadable`. A refusal quotes the
store's HTTP status and nothing else it said. Audit: `export.start|finish|fail|open` in the family
`data-export`, and `tenant.export-destination.add|update|remove`; no row holds a link.

**Links that need a sign-in** (issue 592; design:
docs/superpowers/specs/2026-12-29-export-signed-in-link-design.md). `signedInLinks` on a destination
(Liquibase `0079`) makes `link` answer the console's page of the export
(`ExportDestinationRules.consoleLink`, `/ui/exports/<id>?tenant=<tenant>`) in place of a presigned URL.
It excludes `linkSeconds`, stored 0 beside it, and a row an older replica wrote with both counts as 0
(`linkSecondsNow`): `link` must never answer a URL anyone may use for such a row.
`POST /api/export/open` is what hands the file out, to its owner alone (`ExportService.open`): it signs
for `openSecondsNow`, 60 s at most with either kind of link (`links_off` with none), and writes the
`export.open` row, uncancelable, under the token that asked, not the job's. The console's Download, the
page (`ExportFile.tsx`, on a click alone, so a browser that restores its tabs downloads nothing) and
`qod export download` all go through it, and no MCP tool does. The address is `QOD_PUBLIC_BASE_URL`,
else `QOD_MGMT_PUBLIC_BASE_URL`; without one the setting is refused, a stored one stays, `link` answers
`409 signed_in_links_unavailable` and `open` goes on. With `QOD_EXPORT_MAX_LINK_SEC` at 0 the setting is
refused too, and both answer that 409.
