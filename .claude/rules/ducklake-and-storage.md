---
paths:
  - "src/main/scala/ai/starlake/quack/ondemand/DuckLakeInitializer.scala"
  - "src/main/scala/ai/starlake/quack/ondemand/storage/**"
  - "src/main/scala/ai/starlake/quack/ondemand/EncryptionKeyGen.scala"
  - "src/main/scala/ai/starlake/quack/boot/ManagedStoreWiring.scala"
  - "src/main/scala/ai/starlake/quack/model/TenantDb.scala"
  - "src/main/scala/ai/starlake/quack/ondemand/api/TenantDbHandlers.scala"
  - "src/main/scala/ai/starlake/quack/ondemand/branch/BranchCloner.scala"
---

# DuckLake init and migration, managed object storage, encryption at rest

## Boot problems and DuckLake migration

**Boot problems are reported, never only logged.** A tenant-db whose DuckLake init is refused
for good (`PreInitMismatchException`: a dataPath or encryption disagreement with the catalog) is
blocked: reconcile never starts its pools. `PoolSupervisor.startupProblems` lists every blocked
tenant-db and every tenant-db whose federation blob failed to resolve; the boot banner then reads
`is up, with N problem(s)` and prints each under PROBLEMS (why, then each fix on its own unwrapped
line), and `/api/pool/list` reports the pools `blocked` with `statusDetail` (`poolBlockReason`).
A dataPath mismatch's fix is built from where the path came from (`dataPathBlockReason`): derived
from `QOD_DUCKLAKE_DATA_PATH` (the row names none, as a manifest import's rows can), the row's
metastore, or its create-time `dataPath`. Replica-local: an HA follower runs no DuckLake init.

**DuckLake migration.** Only the manager's DuckLake initializer attaches with `AUTOMATIC_MIGRATION`, and only when the catalog needs it (`DuckLakeInitializer.migrationPlan`, decided under its advisory lock): a catalog older than the latest DuckLake, or one at the latest dev version last migrated by another engine build (recorded in `qod_meta.ducklake_migration` in the catalog's database; `LatestDuckLakeVersion` is pinned by a spec). A current catalog attaches with no DDL. The initializer's catalog connections, the ATTACH's and the side connection that takes the init lock (`pg_advisory_lock` on `qod-ducklake-init:<db>`), carry `lock_timeout=5000`, so a held init lock (a node mid-spawn, another manager's init) times out too; a timeout is retry-later (`CatalogLockTimeoutException`, `PoolSupervisor.duckLakeInitPending`, retried by the leader's reconcile loop), never a blocking mismatch. Every connection the initializer opens to the catalog's Postgres has a 10 s connect timeout and keepalive (libpq 30/10/3 on the ATTACH's), and the JDBC ones a 20 s login and a 60 s socket timeout (`DuckLakeInitializer.catalogJdbcProperties`), so an unreachable server fails the init; the ATTACH's own statements have no answer bound beyond keepalive and their lock waits, so a catalog server that stays reachable but stops answering one holds the leader's init pass and, during a `database/create` (whose init runs inside a mutation), every restore on that replica, which keeps the leader's reconcile closed. Nodes, loaders and the demo seed attach as-is (DuckDB 2.0 attaches any catalog >= 1.0 without migrating). Migration is one-way: back up catalog databases before upgrading.

## Managed object storage (QoD-provisioned data paths)

A DuckLake database can be created with `managedStorage: true` (REST `database/create`, CLI `qod database create --managed-storage`, admin UI storage mode "Managed (QoD-provisioned)") instead of a caller-supplied `dataPath`/`objectStore`. The manager then resolves `dataPath = s3://<bucket>/<tenant>_<dbname>-<id8>/` (`ManagedPrefix` in `ondemand/storage/`, `id8` = first 8 chars of the tenant-db surrogate id, so recreating a deleted name lands on a fresh empty prefix) and fills the database's `objectStore` map from the `quack-on-demand.managedObjectStore` config block (`QOD_MANAGED_STORE_ENABLED / _ENDPOINT / _REGION / _BUCKET / _ACCESS_KEY_ID / _SECRET_ACCESS_KEY / _URL_STYLE / _RETAIN_DAYS / _PURGE_SWEEP_SEC`, disabled by default), so every downstream mechanism (node `CREATE SECRET`, `SecretKeys` redaction, spawn env, manifest export) applies unchanged. `managedStorage` is exclusive with `dataPath`/`objectStore`, requires `kind=ducklake`, and 400s naming the env when the block is off; `database/update` has no `managedStorage` field, so there is no BYO-to-managed migration.

**A caller who is not a superuser never reads the managed bucket.** `ManagedBucketMask` (`ondemand/storage/`, `PoolSupervisor.managedBucketMask`, a no-op with managed storage off) has two forms. `mask` (strict) rewrites only the managed bucket with its own endpoint: `s3://`, `s3a://`, `s3n://`, `r2://`, `gcs://`, `gs://<bucket>`, path style `<endpoint>/<bucket>` (scheme optional), virtual-hosted `<bucket>.<endpoint host>`, the AWS hosts counting as the endpoint only when the store is on AWS; it never rewrites a bare host or a path-style URL on another host, so a tenant's own store on the same provider reads as written. `maskError` (broad, error text only, which nobody re-saves) adds path style on any host, the endpoint alone (`host[:port]`, and the bare host of a `host:port` endpoint unless loopback; never `*.amazonaws.com` / `*.googleapis.com`), `arn:aws:s3:::<bucket>`, S3 XML `<BucketName>` / `<Resource>`, a quoted bucket, `/<bucket>/<managed prefix>`, URL-encoded URLs and `X-Amz-Credential`. Both check with a plain `contains` before any regex. Neither confirms a guess: both take `said`, what the caller wrote (its statement at `FlightSqlRouter.shownTo`, the PREPARE text at the front door, an MCP call's arguments, a REST request's target and body, `ManagerServer.requestText`), and leave a match whose whole token appears there, so the echo of a correct guess reads like a wrong one; the system's own text around it (a data file URL, the endpoint) is still masked. `maskBody` masks a JSON body's error fields (`ManagedBucketMask.ErrorKeys`: `error`, `message`, `statusDetail`, `reason`, `detail`, ...) broadly and every other value strictly, and leaves `CallerTextKeys` (`sql`, `initSql`: also `said` for the error fields beside them) and `ResultKeys` holding no object (`rows`, `values`: query results) as they are. The bucket matches whole, so `s3://<bucket>-x/` stays. `displayBucket` is `quack-on-demand.managedObjectStore.displayBucket` (`QOD_MANAGED_STORE_DISPLAY_BUCKET`, default `managed-storage`), an S3 bucket name other than `bucket` or the manager refuses to start. The mask hides the location; it does not keep a guessable bucket name secret from a tenant whose statements reach that bucket (the store's own answer differs), so operators who need that use a name and host with a random part. Superusers read the real values; everyone else (tenant admins, tenant users, staff, their PATs and MCP tokens) reads the display bucket: strict in `TenantDbHandlers.toResponse` (`dataPath`, `effectiveDataPath`, metastore values, an `initSql` a superuser or the manager wrote, `initSqlTrusted`; a tenant's reads as written; a managed row's `objectStore` comes back empty, `PoolSupervisor.isManagedRow`), `PoolHandlers.respond` (`metastore`, a trusted `initSql`; `statusDetail` broad) and `CatalogHandlers` (`folder`, `dataFiles[].path`); `ManagerServer.withManagedBucketMasked` on every guarded answer (`maskBody`, a 4xx/5xx broad throughout; HEAD, no or a non-textual Content-Type and `text/event-stream` left byte for byte; the charset kept); every MCP tool result (`maskBody`) and error (`maskError`) in `McpRoutes`; a SQL failure at `FlightSqlRouter.executeWith` and the admin dialect (`shownTo`, broad), and a node ERROR_RESPONSE the native Quack front door relays (`QuackFrontDoor.shownToSession`, broad). Writes: a tenant admin's `database/update` metastore, objectStore and initSql values and `pool/set-init-sql` text that equal how the stored value is shown keep the stored value (`TenantDbHandlers.shownWrittenBack`, `ManagedBucketMask.writtenBack`), and a value that newly names `s3://<displayBucket>` (on update or create) is refused `400 masked_location`. Query results are not masked; the node keeps the location out of them: qod-node (protocol 11) refuses to anyone but a superuser or the system principal a statement that uses a table scan's `filename` virtual column (each row's data file URL), decided after the whole plan is walked (`Walker::LocationReads`), so a reference from a correlated subquery, a LATERAL or an `unnest` counts; an UPDATE, DELETE or MERGE references it once as a DuckLake row id (`Walker::RowIds`: a DELETE's expressions, the projection under an UPDATE past the columns it writes, a MERGE's from `row_id_start`), which is allowed; any other reference is a read. A superuser's description carries it as `"virtual":["filename"]`, which `AuthzDecider.alwaysOnObject` also refuses. For anyone but a superuser every scan's profiling metrics lose the entries that name files (`Filename(s)`, any URL: `node_hooks.cpp` `HideScanLocations`, at post_bind and after the optimizers), so EXPLAIN ANALYZE runs without them. The other routes to a data path were superuser-only already: `__ducklake_metadata_*`, `ducklake_list_files`, `duckdb_secrets()`, `duckdb_databases()` (its tags carry `data_path`), `current_setting()`, `duckdb_settings()`.

Every managed create writes a tombstone row in `qodstate_managed_prefix` (Liquibase `0027`); `database/delete` stamps `deleted_at` + `purge_eligible_at` (`+retainDays`, or now with `purgeManagedData: true` / `--purge-managed-data`). `ManagedStoreWiring` (in `boot/`) sweeps due rows every `purgeSweepSec` (60s floor), HA-leader-gated inside `IO.defer`, listing and batch-deleting objects in bounded batches per prefix per tick and stamping `purged_at` when a listing comes back empty; the retained window doubles as the undrop window. The root bucket is created if missing by a boot probe that only ever WARNs. **The managed bucket must have versioning OFF**: on a versioned bucket deletes write delete markers, listings go empty, and the worker stamps a prefix purged while non-current versions keep billing.

## Encryption at rest (create-time, per tenant-db)

`TenantDb.encrypted` (Liquibase `0039`) turns on at-rest encryption for one database. It is
**create-time only in both directions, and so is the key**: neither engine can encrypt, decrypt or
re-key in place, so `database/update` refuses a changed *or emptied* `encryptionKey`, and
`ManifestImporter` refuses any change of the flag itself (the only path in the system that could
flip it, since the update DTO has no such field).

- `kind=ducklake`: `ENCRYPTED` rides every ATTACH. DuckLake mints a key per Parquet file into
  `ducklake_data_file.encryption_key`; QoD holds no key material. Repeating `ENCRYPTED` on a
  non-creating attach is legal, and an unencrypted catalog records `encrypted='false'` explicitly.
- `kind=duckdb-file`: `ENCRYPTION_KEY` from `metastore.encryptionKey`, minted by `EncryptionKeyGen`
  when the caller supplies none. In `TenantDb.SecretKeys`, so it never round-trips through any
  response.
- `kind=memory`: refused, nothing is at rest.

The catalog-creating ATTACH is [DuckLakeInitializer.scala](src/main/scala/ai/starlake/quack/ondemand/DuckLakeInitializer.scala),
and it is the site that decides a DuckLake catalog's encryption **permanently**. `guardEncryption`
compares `ducklake_metadata.encrypted` against the row and throws a typed
`EncryptionMismatchException` (blocking, like `DataPathMismatchException`) rather than letting
DuckLake's raw error repeat once per spawn forever. Both metadata keys are read in one statement:
the guard runs before the advisory lock, so a two-statement read could observe a concurrent
initializer mid-write and block a pool until manager restart.

**`INSTALL httpfs; LOAD httpfs;` is forced whenever encryption is on**, regardless of dataPath
scheme. Encryption needs OpenSSL, which httpfs provides; under mbedtls DuckDB 1.4.1+ silently
REFUSES WRITES to an encrypted database. `STORAGE_SQL` only loads httpfs for remote paths, so a
local encrypted file would otherwise come up read-only with no error.

Asymmetry worth knowing: DuckLake errors when attaching an unencrypted catalog WITH `ENCRYPTED`,
but attaching an encrypted catalog WITHOUT the flag silently succeeds, so `guardEncryption` is the
only thing catching an `encrypted=false` row on an encrypted catalog.

Surfaces: REST `database/create`, `qod database create --encrypted [--encryption-key]`, the MCP
admin tool, manifest round-trip, admin UI. `QOD_REQUIRE_ENCRYPTION` (`quack-on-demand.requireEncryption`,
default false) refuses an unencrypted create on **both** the REST and manifest-import paths. Branches
inherit `parent.encrypted`; `BranchCloner` copies `ducklake_metadata` wholesale so the clone is
already correct. An exported manifest redacts `encryptionKey`, so it cannot recreate an encrypted
`duckdb-file` database: deliberate, the key must not leave the control plane.

**Read-only DuckDB file.** `TenantDb.readOnly` (`kind=duckdb-file`, create-time only, same surfaces)
travels as `encrypted` does: stamped into the effective metastore (`ReadOnlyKey`), read by both
spawn scripts. They add `READ_ONLY` to the ATTACH and skip `CREATE SCHEMA`, which DuckDB refuses on
a read-only file even when the schema is there. `HealthProbe.schemaSql` checks that the file is
attached and has the schema instead of creating it, and its two fixed texts become the
`file_not_attached` and `schema_missing` causes in `ProbeVerdict.cause`. The check runs again
whenever the node is not healthy, not once per node id as the `CREATE SCHEMA` does: a restart keeps
the id and may open a replaced file. The database's own alias
joins the read-only catalogs in the session handle (`FederatedReadOnlyCatalogs.wire`), so a
superuser cannot detach the file and attach it as writable.

**Trust boundary:** encryption at rest moves the boundary to the control plane. Whoever can read the
control-plane Postgres can decrypt the data, for both kinds, and no design at this layer changes
that. Note an exported manifest still carries `pgPassword` verbatim, which for an encrypted DuckLake
database opens the catalog holding every per-file key. Design: docs/superpowers/specs/2026-09-21-encryption-at-rest-design.md.
