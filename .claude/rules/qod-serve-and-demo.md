---
paths:
  - "cli/src/qod_cli/embedded_pg.py"
  - "cli/src/qod_cli/serve_provision.py"
  - "cli/src/qod_cli/serve_target.py"
  - "cli/src/qod_cli/demo_s3.py"
  - "cli/src/qod_cli/launcher.py"
  - "cli/src/qod_cli/commands/serve*.py"
  - "cli/src/qod_cli/commands/demo*.py"
  - "src/main/scala/ai/starlake/quack/ondemand/bootstrap/**"
  - "src/main/scala/ai/starlake/quack/ondemand/demo/**"
  - "src/main/scala/ai/starlake/quack/boot/Embedded*.scala"
  - "src/main/scala/ai/starlake/quack/boot/WindowsRuntime.scala"
  - "src/main/scala/ai/starlake/quack/cli/EmbeddedMigrateCli.scala"
---

# qod serve: embedded Postgres, boot provisioning, the demo on S3

## The embedded control plane's data folder (`qod serve`)

`EmbeddedControlPlane` keeps the control plane and every DuckLake catalog in `<root>/pgdata` (`QOD_PG_EMBEDDED_DATA_DIR`, else `<user data dir>/pg`), and a PostgreSQL server opens only a folder of its own major version. The jar bundles 18 (`Versions.embeddedPostgresBinaries`, stamped as `/postgres/VERSION`; a jar without it bundles 14). `EmbeddedDataFolder.state` is the one place that reads the folder: `pgdata`, `pgdata-18.partial` (a copy being written, never trusted), `pgdata-18.ready` (finished, only the last rename missing), `pgdata-14` (the backup, then `-14-2`, ...). `qod serve` runs `java -jar qod.jar embedded-postgres migrate` (`EmbeddedMigrateCli`, exit 0 ready, 1 refused, 2 failed and undone) before it reads `first_boot`, and only when `embedded_pg.prepare` sees something other than a folder of the jar's major; `EmbeddedControlPlane.start` refuses such a folder and never moves it. `EmbeddedMigration` runs the 14 server on `pgdata` (read-only transactions, random loopback port) beside an 18 one on `.partial` with `fsync` on, copies the roles, then each database through `pg_dump | psql --single-transaction`, compares rows, sequences and object counts (`DatabaseContents`), and ends with three renames, so whatever fails before them leaves the 14 folder in use. **One transaction per database is load-bearing:** `DuckLakeCatalogReader.ScheduledSnapshotSql` pairs rows by equal `xmin`. zonky's packages hold no `pg_dump`, so the CLI downloads a complete PostgreSQL 14.25 (`launcher.ensure_postgres14`, a sha256 per platform, Linux needs glibc 2.34) only when it finds a 14 folder, and deletes it after the move; `QOD_PG14_BIN` names a folder of the user's own instead and is never deleted. An older release is refused on a moved folder by the CLI alone, as its jar would boot a manager on that command line. `EmbeddedMigrationSpec` needs `QOD_PG14_BIN` with `initdb` (nightly.yml sets it) and is cancelled without. A next major needs a move from every major released before it. Design: docs/superpowers/specs/2026-12-25-embedded-postgres-18-design.md.

## The Visual C++ runtime on Windows (`WindowsRuntime`)

The bundled Windows PostgreSQL links to `vcruntime140.dll`, `vcruntime140_1.dll` and `msvcp140.dll` and
carries none of them; a fresh Windows lacks them, and `initdb.exe` then fails with no output.
`WindowsRuntime.refusal` looks in System32, the Windows folder and PATH (a host that finds them beside a
JDK works, so it is not refused) and is asked before every start of the bundled server: by `Main` for the
demo and in `withEmbeddedControlPlane` (one line on stderr, exit 1), and by `EmbeddedMigration.migrate`
(`Refused`). A manager on an external Postgres is never asked. `WindowsRuntimeSpec` pins it. A bump of
the bundled PostgreSQL re-checks the three names against what its `.exe` and ICU files import.

## `qod serve` boot provisioning (`ServeProvisionHook`)

`qod serve` has the manager provision its tenant, database and pool, so it holds no credential
for it: it writes `serve-provision.json` (owner-only: the database body can carry object-store
credentials) in its data dir, `{"tenant","database","pool"}`, the bodies of
`POST /api/tenant/create`, `/api/database/create` and `/api/pool/create`, deletes any earlier
outcome, and passes the spec's absolute path as `QOD_SERVE_PROVISION` (read like
`QOD_BOOTSTRAP_YAML`: env, else a JVM system property; unset or blank does nothing).
`ServeProvisionHook` (`ondemand/bootstrap/`) runs in the leader duties (`LeaderDuties`, `boot/`)
after `restore()` and before the DuckLake init and `reconcile()`, so a new database is
initialized and its pool spawned in the same boot; a single manager runs it before the REST
server binds, an HA follower only once promoted. It calls the REST create functions
(`createTenantAs` / `createTenantDbAs` / `createPoolAs`, every check and quota included) as
`SessionScope.Superuser`, audited with the actor `system`. Add-only: an object that exists and
matches is left alone; one that differs is refused and never updated (a database whose kind,
`dataPath` or `initSql` differ, or a pool name already serving another database, each reason
naming the way out: `qod serve <target> --name <other>` / `--pool <other>`), and nothing is ever
deleted. It stops at the first refusal and writes `serve-provision.outcome.json` beside the
spec, atomically: `{"status":"ok","created":[...]}` or
`{"status":"failed","step":"spec|tenant|database|pool","reason":"..."}` (`spec`: the file could
not be read or decoded). A failure never stops the boot, and no log line, audit row or outcome carries a
body or a secret. The launcher waits for `/ready`, then for the outcome within
`--ready-timeout`, deletes the spec once it has the outcome, and prints its banner or the failed
step with its hand-run command (`finish by hand:`). Attach mode (a manager already running)
still provisions over REST, with the caller's own credential. `DemoBootstrapHook`
(`QOD_BOOTSTRAP_YAML`) is unrelated: its manifest import replaces rows wholesale and runs only on
an empty store.

## The demo on S3 (`qod serve --demo --s3` / `--s3-path`)

The manager reads S3 keys only from its environment, so the CLI settles everything (`demo_s3.py`) and
hands it to the jar as `QOD_S3_*` plus `QOD_DEMO_S3_PATH` and `QOD_DEMO_S3_LOCAL`, an internal contract
not documented for `docker run`. `DemoS3` is the jar's half. The path's last segment must be
`qod-demo-<8 hex>`, the only folder `DemoS3.deleteRun` can delete, and the default data path is
`<run folder>/data`, since a row with no path derives its folder by replacing the last segment
(`replaceLastSegment`): the run folder itself would put the data beside it. Whenever a path is set and
`QOD_DEMO_S3_LOCAL` is not `1`, every client listener binds `127.0.0.1`, as the demo's superuser logins
are public and the environment holds real keys. `QOD_DUCKLAKE_DATA_PATH` is deliberately ignored by the
demo. The local store is a pinned SeaweedFS (`launcher.WEED_VERSION`, a sha256 per asset in
`_WEED_ASSETS`, hashed again at each bump), on loopback, with random keys. `weed_command` must keep
`-ip`, `-ip.bind`, `-logdir` and the `=0` flags (else a LAN bind, fixed ports 8181 and 9101, and logs in
the system temp folder). It is stopped with a hard kill, as it can take many seconds to honor SIGTERM.
`sweep_orphan` removes a store whose `qod` died, and does nothing while the CLI named `owner` in
`store.json` lives. Temporary AWS credentials are refused, as `QOD_S3_*` has no session token.
`DemoS3Spec` needs a real `weed` (`QOD_DEMO_WEED_BIN` or PATH) and is cancelled without one.
`--s3` is refused before any download on a platform with no SeaweedFS build (Windows on ARM); with
`--demo` and no `--s3-path` the object-store flags are refused, not ignored; a half key pair given as
flags is refused. Two limits on deleting the run folder in the user's bucket: on Windows, Ctrl-C stops
the demo before it can delete the folder (`subprocess.call` terminates the jar about 0.25 s later), so
the user removes it by hand (the `--s3-path` help says so); and a `qod stop` run from another terminal
uses its usual 10 s `FORCE_AFTER`, where the demo's own Ctrl-C waits up to 90 s
(`demo.BUCKET_FORCE_AFTER`, unless `FORCE_AFTER` is set), so it can stop the demo mid-delete: give that
command `FORCE_AFTER=90`. After a Ctrl-C teardown, `_run_supervised` waits `FORCE_AFTER`
(`config.force_after_seconds`) for the manager to exit before killing it, as `perform_stop` returns once
the ports close while the JVM is still deleting the run folder.
