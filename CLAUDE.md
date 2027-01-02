# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

**Design docs and specs live in the sibling checkout `../qod-specs` (private repo `starlake-ai/qod-specs`), never in this repository.** A path cited below or in `.claude/rules/` as `docs/...` (`docs/superpowers/specs/...`, `docs/node-column-security.md`, ...) is `../qod-specs/docs/...`. Write new specs, plans and audit notes there too; `/docs` is gitignored here and nothing under it is tracked.

## Where the detail lives

This file holds what every task needs. Each subsystem's contract (its invariants, owner rulings, residuals and the tests that pin them) is a topic file in `.claude/rules/`, which Claude Code loads by itself when a file its `paths:` globs match is read or edited. When the work reaches a topic without opening its files (a design, a review, a question, a change whose effect crosses into another subsystem), read the topic file by name first:

- **Nodes and statements**
  - `qod-node.md`: the node process, init SQL, spill folders, session handles, node tasks, the node protocol bump.
  - `node-authz.md`: what a node admits or refuses and why, the decide call, the access record, views, the session path, over-refusals, residuals.
  - `node-files.md`: files and S3 on nodes, users' S3 credentials, local folders, credential refresh, extensions, `QOD_NODE_ALLOW_LOCAL_FILES`, the tenant initSql allowlist.
  - `grants-and-policies.md`: grant matching, identifier folding, column masks, row policies, OPA.
  - `authz-metrics.md`, `federation.md` (read-only federated catalogs).
  - `statement-pipeline.md`: routing, retries, transactions per request, kills, time limits, errors after the first rows.
  - `quack-front-door.md` (:9494 and the manager-to-node client), `rest-data-edge.md` (`/data/v1`).
  - `edge-limits.md`: body, header, connection and memory limits before a credential, and the floods accepted.
  - `engine-planner.md`, `engine-run.md`: distributed queries.
- **Control plane**
  - `control-plane-store.md`: `qodstate_*` tables, built-in RBAC, what a database row may reach, `metadataSchema`, what tenants are shown, the rules for a new Liquibase changeset.
  - `ducklake-and-storage.md`: boot problems, DuckLake init and migration, managed object storage, encryption at rest.
  - `catalog-browser.md`: how the catalog names schemas (paths, nested schemas), which reads see them.
  - `branches.md`, `exports.md`, `pool-lifecycle.md` (suspend, hibernation, autoscale).
  - `ha.md`, `kubernetes.md`, `fleet.md`: runtimes, leaders, node ownership across releases.
  - `qod-serve-and-demo.md`, `native-build.md` (natives, the DuckDB pin, JVM flags, platform jars), `ui.md`.
- **Identity**
  - `sign-in.md`, `sessions.md`, `pats.md`, `workload-identity.md`, `mcp-oauth.md`.
  - `rest-api.md` (tenant scope on every RBAC endpoint, SCIM), `staff-and-modules.md` (module SPI, platform staff, console pages).

A change to behavior a topic file describes updates that file in the same change. New material goes in the topic file it belongs to, or in a new one with its own `paths:` list (YAML list of globs from the repo root); this file stays an index.

## Build & test commands

```bash
sbt run                 # run the manager (forks JVM - see "JVM forking" below)
sbt test                # run the full Scala test suite (~2802 tests)
sbt assembly            # build distrib/quack-on-demand-assembly-*.jar (UI is bundled in)
sbt "testOnly ai.starlake.quack.route.RouterSpec"        # one test class
sbt "testOnly *RouterSpec -- -z \"picks the least-loaded\"" # one test by name fragment
sbt scalafmtAll         # format (scalafmt 3.10, scala3 dialect, maxColumn 100)
```

`sbt test` in a git worktree: the forked test JVM finds `libduckdb` (needed by the native `libquackwire`) through the main checkout's `.duckdb` cache, because [build.sbt](build.sbt) points `DUCKDB_CACHE_DIR` there for forked tests unless already set (macOS SIP strips `DYLD_*`, so the loader path cannot help). When the native cannot load, the affected specs fail fast with the preload paths named instead of hanging.

Boot the manager from the uber-jar (with TLS cert auto-gen + Postgres reachability probe):

```bash
./scripts/run-jar.sh           # foreground
QOD_VERSION=BUILD ./scripts/run-jar.sh   # sbt assembly first
QOD_VERSION=LOCAL ./scripts/run-jar.sh   # newest distrib/ jar, no rebuild
./scripts/stop-jar.sh            # SIGTERM → wait → SIGKILL
```

Windows runs the manager natively through the PowerShell twins (`run-jar.ps1`, `stop-jar.ps1`, `spawn-quack-node.ps1`); the native client, the DuckDB 2.0.1 pin and the platform jars are in `native-build.md`.

UI dev loop (proxies `/api/*` to `localhost:20900`):

```bash
cd ui && npm install && npm run dev
```

`sbt compile` / `sbt assembly` build the UI into `src/main/resources/ui` themselves ([project/UiBuild.scala](project/UiBuild.scala)); there is no manual UI build step (`ui.md`).

## JVM forking (don't disable it)

[build.sbt](build.sbt) sets `Compile / run / fork := true` and `Test / fork := true` with `--add-opens=java.base/java.nio=ALL-UNNAMED` and `--add-opens=java.base/sun.nio.ch=ALL-UNNAMED`: Arrow Flight's allocator reflects into `java.nio` internals and crashes at class init without them. The manager needs JDK 25 or later. The other JVM flags every launcher passes, and why, are in `native-build.md`.

## Architecture

One uber-jar exposes five sockets:

1. **Manager REST + React UI** on `:20900` ([ManagerServer.scala](src/main/scala/ai/starlake/quack/ondemand/ManagerServer.scala), Tapir + HTTP4s Ember). Endpoints live under `ondemand/api/*Handlers.scala`. The React SPA at `/ui/*` is served from `src/main/resources/ui`. The read-only REST data edge `/data/v1` shares this port (`rest-data-edge.md`).
2. **Arrow FlightSQL edge** on `:31338` ([FlightEdgeServer.scala](src/main/scala/ai/starlake/quack/edge/FlightEdgeServer.scala) → [FlightProducerImpl.scala](src/main/scala/ai/starlake/quack/edge/FlightProducerImpl.scala) → [FlightSqlRouter.scala](src/main/scala/ai/starlake/quack/edge/FlightSqlRouter.scala)). TLS is on by default, cert auto-generated at `certs/server-{cert,key}.pem` if missing.
3. **Quack nodes** on `:21900-22500`: qod-node processes on the official DuckDB release library, spawned by `scripts/spawn-quack-node.sh` (local), as pods (Kubernetes) or by `qod fleet join` (fleet) (`qod-node.md`).
4. **Native Quack front door** on `:9494`, for DuckDB 2.0 clients that `ATTACH 'quack:host:9494'` (`quack-front-door.md`).
5. **Node verdict listener** on the REST port + 1, where nodes ask the manager for authorization verdicts (`node-authz.md`).

A statement flows client → door → `FlightSqlRouter.execute` → `Router.pick` → `QuackHttpAdapter` → a node, which decides it on what DuckDB bound: the node's verdict is the only table, function, setting and file check, and the gateway has none of its own (`statement-pipeline.md`, `node-authz.md`). The control plane is a Postgres database of `qodstate_*` tables managed by Liquibase; each DuckLake tenant-db is a separate Postgres database holding its `__ducklake_*` catalog (`control-plane-store.md`).

## Configuration

Every scalar in [src/main/resources/application.conf](src/main/resources/application.conf) accepts a `QOD_*` env-var override (or `PROXY_*` for FlightSQL edge keys). Prefer env vars over editing the conf - the conf is bundled into the jar at build time. Defaults: `:20900` REST, `:31338` FlightSQL (TLS on), Postgres `localhost:5432` user `postgres` / `azizam`, admin users `admin@localhost.local` and `admin` with NO built-in password (chosen at the first `qod start` / `qod serve`, or `QOD_ADMIN_PASSWORD` on first boot; `scripts/run-jar.sh` exports `admin` for dev only). `quack-on-demand.defaultMetastore.dataPath` ships with a developer machine's absolute path - override it before running outside that environment.

The auth/ACL/session config types and the DuckLake catalog resolver live under [quack.edge.config](src/main/scala/ai/starlake/quack/edge/config/) and [quack.edge.catalog](src/main/scala/ai/starlake/quack/edge/catalog/). The pureconfig `ProductHint`s in [Main.scala](src/main/scala/ai/starlake/quack/Main.scala) override the `derives ConfigReader` defaults to use camelCase (matching `application.conf`) instead of pureconfig's kebab-case. The session secret and the boot's auth refusals are in `sign-in.md`.

## Operator runbook

[plugins/qod/skills/quack-on-demand/SKILL.md](plugins/qod/skills/quack-on-demand/SKILL.md) is the operator runbook: `qod` CLI recipes for tenant/pool/ACL CRUD, typical failure modes. When the user asks operational questions ("how do I create a pool", "why is auth failing"), prefer the patterns there over reinventing them. It is deliberately checkout-free (it must work for users who only installed the CLI or the Claude Code plugin) - never add repo paths, scripts, or sbt invocations to it. The wheel bundles a copy at `cli/src/qod_cli/skills/quack-on-demand/SKILL.md` (served by `qod skill install`); `cli/tests/test_skill_freshness.py` fails until the copy is refreshed after any skill edit.

## Things to avoid

- **Don't disable JVM forking** in build.sbt - see "JVM forking" above.
- **Follow the procedure of the change you make**: a DuckDB pin bump rebuilds every vendored native and reclassifies every function and setting (`native-build.md`) and re-checks the S3 secret key list (`node-files.md`); a node that admits or refuses something new bumps the node protocol and the handle version (`qod-node.md`); a new Liquibase changeset joins the policy-version trigger and `upgrades.json` (`control-plane-store.md`).
- **Don't invoke `scripts/spawn-quack-node.sh` directly** - it's spawned by `LocalQuackBackend` with the right `<port> <manager-marker>` argv, its secrets (node token and node key included) as files in a private `QOD_SECRETS_DIR`, and the env contract (`QOD_NODE_ID` included: it refuses to run without one). Manual invocation will leak ports and confuse the supervisor.
- **Refresh the bundled copies whenever you touch `scripts/` or the operator skill.** The CLI wheel ships its own copies at `cli/src/qod_cli/scripts/spawn-quack-node.{sh,ps1}` and `cli/src/qod_cli/skills/quack-on-demand/SKILL.md`. Nothing generates them: a plain `cp` is the mechanism, and `cli/tests/test_demo.py` / `test_skill_freshness.py` are the only enforcement. Editing a canonical script without refreshing its copy fails those tests in a way that reads like an unrelated pre-existing failure.
- **Never put two statements on one line of SQL fed to the DuckDB CLI** (the demo seeder, the loaders). When a statement fails, the CLI skips the rest of that line, so a failing `INSTALL` would silently skip the `LOAD` after it. A single statement may span several lines. (qod-node splits a node's init SQL on DuckDB's own tokenizer, so this does not bite there.)
- **Don't edit the bundled `application.conf` for local tweaks** - set the `QOD_*` env var instead, or the change vanishes on the next `sbt assembly`.
- **Always tear the manager down with `scripts/stop-jar.sh`, never an IDE/JVM kill** (or a bare `kill` of the java PID). Each node's qod-node lives exactly as long as its `spawn-quack-node.sh` wrapper (it watches the wrapper's process), so an unclean manager exit leaves the wrappers, reparented to PID 1, and their nodes running and holding node ports `21900+`. The next manager adopts a live leftover it has a row for, or stops it before replacing it (`LocalQuackBackend.stopStray`), and skips any other port something listens on (`PortAllocator`), so its own nodes come up; a leftover with no row (a merge or maintenance node, or any node after a NUKE) keeps its memory and port until swept, and a merge node left this way can hold many GB; one bound to another address (`QOD_NODE_BIND`) goes unseen. Recovery: kill the orphans with `scripts/kill-quack-nodes.sh --port <that manager's REST port>` (`--all` is the explicit blunt reset that sweeps every node on the host, every manager's, and the only mode that matches the orphans of a released manager from before the per-manager marker, whose wrappers carry the node token where the marker now goes; `--unmarked` matches only wrappers whose argv ends at the port, which at HEAD means a `qod fleet join` node on this host). `stop-jar.sh` does SIGTERM -> wait -> SIGKILL and reaps its own manager's children, so it never leaves its own orphans; other managers' nodes it deliberately leaves alone (it counts only port-only `--unmarked` wrappers in its note, so an earlier release's orphans go unreported). Stops are per-manager: the wrapper argv and node directory carry the manager's marker `<rest-port>-<boot id>`, and `stop-jar.sh` / `stop-jar.ps1` / `qod stop` / `kill-quack-nodes.sh` only touch the nodes of the manager on their `QOD_ON_DEMAND_PORT`, so stopping an isolated test stack never takes down the nodes of the manager on :20900. Ctrl-C on a foreground `run-jar.sh` (or `qod start`) is safe: both supervise the JVM in its own process group and turn the interrupt into that same teardown.
