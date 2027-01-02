---
paths:
  - "native/qod-node/**"
  - "scripts/spawn-quack-node.*"
  - "cli/src/qod_cli/scripts/**"
  - "cli/src/qod_cli/fleet_join.py"
  - "src/main/scala/ai/starlake/quack/ondemand/runtime/**"
  - "src/main/scala/ai/starlake/quack/edge/authz/{NodeHandles,NodeKeys,NodePrincipal,MintedHandles,IssuedHandles}*.scala"
  - "src/main/scala/ai/starlake/quack/edge/adapter/QuackHttp*.scala"
---

# qod-node: the node process, session handles, node protocol

**Quack nodes** on `:21900-22500` - child processes spawned by [scripts/spawn-quack-node.sh](scripts/spawn-quack-node.sh) (local mode) or pods ([KubernetesQuackBackend.scala](src/main/scala/ai/starlake/quack/ondemand/runtime/KubernetesQuackBackend.scala)). Each node is a qod-node process (see "qod-node" below) serving DuckDB Quack, with a metastore env-var contract: `TenantDb.NodeEnvKeys` = `pgHost / pgPort / pgUser / dbName / catalogAlias / schemaName / dataPath / encrypted / createDatabase`, and nothing else of a metastore (tenant-admin input: `BASH_ENV`, `PATH` or `QOD_NODE_BIN` there once ran commands as the launcher's user). Every launcher passes only those keys and the metastore's own secrets (local spawn env, Kubernetes pod env, fleet assignment env, and `qod fleet join`'s overlay, `_NODE_ENV_KEYS`), dropping any other key with one ERROR per pool and key that says how to remove it (`NodeMetastore`); `database/create`, `database/update` and a manifest import refuse a key outside `TenantDb.KnownMetastoreKeys` (those minus the manager-stamped `encrypted`, plus `pgPassword` / `encryptionKey`) with `400 invalid_metastore_key` before writing anything, except that `database/update` takes a secret-named one (`TenantDb.SecretKeys`: no response shows it, an update leaving it out keeps it) sent empty, which removes it (`TenantDb.metastoreUpdateKeyError`). A manifest export leaves such keys out, one ERROR each, so it always imports back; it drops an encryption key silently, in any spelling (no export carries one). The secrets (`pgPassword`, `encryptionKey`, federation and object-store SQL, the node token and the node key: `NodeSecretFiles.Keys`) arrive as files under `QOD_SECRETS_DIR`, never as env vars, and the catalog password then rides a temporary DuckDB secret, never an ATTACH string (`CatalogPgSecret`). **`spawn-quack-node.sh` (or `spawn-quack-node.ps1` on Windows) is invoked by [LocalQuackBackend.scala](src/main/scala/ai/starlake/quack/ondemand/runtime/LocalQuackBackend.scala) - don't run it directly.** `LocalQuackBackend.defaultCommand` picks the script by OS: bash on Unix, `powershell.exe -File spawn-quack-node.ps1` on Windows (path from `spawnScriptWindows` / `QOD_SPAWN_SCRIPT_WINDOWS`).

## qod-node (the node process)

Every node is a qod-node process ([native/qod-node](native/qod-node/)): our own executable on the
unmodified official DuckDB release library (the shared libduckdb on Linux and macOS, the release
static libraries on Windows), the host the in-engine authorization work builds on (design:
docs/superpowers/specs/2026-10-23-in-engine-authorization-design.md). The spawn scripts hand it the
init SQL on stdin (`--init -`), never on disk; it runs it statement by statement and carries on past
a failing one, as the DuckDB CLI did, and does the strict steps itself: the node's secret directory
first, then `INSTALL` / `LOAD quack` (right before the first init statement that restricts the node's
file or network access, so after the trusted statements that
set `custom_extension_repository` / `extension_directory`; else after the init SQL), `remote_pushdown`
put back into `disabled_optimizers` if a trusted init statement dropped it, the parse screen and
`quack_serve`, with the token, the node key and the init nonce it reads from `QOD_SECRETS_DIR` (an
ephemeral directory it removes once read; the spawn script removes it too on every exit). The init
stream's first line is `-- qod:init-nonce <nonce>` (`QOD_INIT_NONCE`, fresh per start); qod-node
refuses to run any init SQL when it is missing or differs from the nonce it read. It has no CLI
dot-commands, so init SQL needs no dot-command screen. It exits when its
wrapper does (`--parent-pid`) or on SIGTERM; a stop while it is still starting ends it at once. A
failing init statement is logged with DuckDB's error minus the `LINE n:` statement excerpt (init SQL
carries credentials).

Spill folders: qod-node requires `--spill-dir` (the per-node folder the spawn script chose; qod-node
sets it as `temp_directory` before the init SQL) and `--node-dir`, and accepts `--marker`
(`<rest-port>-<hex boot id>`, checked at parse). Before every init statement, trusted and tenant alike,
and once after, it compares `temp_directory` with `--spill-dir`: a superuser's other value gets a
per-node leaf, `<value>/qod-spill.<marker>.XXXXXX` (`qod-spill.XXXXXX` with no marker), recorded as a
new line of `<node dir>/spill.path` and then set (`spill_dir.cpp`, `main.cpp`). Checking before each
statement matters: once anything spilled into a folder, DuckDB refuses to switch away from it and the
node would never start. Missing parents and the leaf are made with mode 0700; every pre-existing folder
of the path, a followed link and every folder of its real path must be owned by root or the node's own
user (on Windows every link, junction or mounted folder is refused), and a value holding a line break
is refused, else the node stops at start with `cannot create the spill directory under <folder>`. The
spawn scripts own cleanup: on stop and in the stale sweep they remove every line of `spill.path` after
the first, read against `<node dir>/cwd` when relative, only when it names a real directory owned by
this user (Windows: owner SID, Administrators when elevated; `Directory.Delete`) whose name matches
`^qod-spill\.([0-9]+-[0-9a-f]+\.)?[A-Za-z0-9]{6}$`; `SpillLeafPatternSpec` pins that the pattern agrees
in qod-node and both scripts. Anything that starts qod-node in serve mode (a test helper such as
`LiveQodNode` included) must pass both flags.

Every statement the manager sends a node runs for a verified principal. Before each PREPARE on a node
connection (a relayed client statement, a stamp prelude, a COMMIT) the manager sends its own PREPARE
`CALL system.main.qod_session('<handle>')`: a session handle `<base64url JSON>.<hex HMAC-SHA256>` naming
the principal (`NodePrincipal`; `System` for probes, stats, attach checks, Iceberg metadata,
maintenance, merges, front-door admin results and RoutedExecutor's system caller), the node, the pool,
a single-use nonce and a 60 s expiry, signed with the node's key (`NodeKeys`: `HMAC-SHA256(secret,
"qod-node-key/v1/" + nodeId)`). The call is qualified, like the screen, so that no macro a session
creates in its default catalog or temp schema can shadow it. The key reaches qod-node as the secret
file `QOD_NODE_AUTHZ_KEY` and the id as `QOD_NODE_ID` (`--node-id`); the secret is `QOD_NODE_KEY_SECRET`
when set (at least 32 characters, identical on every replica), else one value generated on first boot
and kept in the control plane (`qodstate_node_authz`, Liquibase `0047`), so rotating it means restarting
every node. Unless `QOD_NODE_KEY_SECRET` is set, whoever can read the control-plane database (backups,
dumps, read replicas) can mint a handle for any principal on any node. `QOD_INTERNAL_URL` (the replica
URL carried in every handle, which nodes call for verdicts; `quack-on-demand.nodeAuthz.internalUrl`)
defaults to `http://<QOD_POD_IP>:<internal port>` when the pod IP is set (the Helm chart sets it from
the downward API, so each replica names itself), else `http://127.0.0.1:<internal port>`.
`BootPreflight.checkInternalUrl` refuses, before any socket opens, an unset one in fleet mode (each
replica's own address on the servers' private network, never a load balancer or an address several
replicas share), a loopback or unspecified host on Kubernetes (`kubernetes` or `k8s`, any loopback
form `inet_aton` reads; a hand-written manifest must set `QOD_POD_IP` or `QOD_INTERNAL_URL`), and any
URL qod-node's parser (`ParseHttpUrl`) refuses: not lowercase `http://`, user info, a query or
fragment, a bad port. It also refuses an explicit URL naming the REST port, which no longer answers
nodes. Boot prints
`node decide URL: <url> (listening on <host>:<port>)`. The chart fails on `env.QOD_INTERNAL_URL` at
any replica count (its Service has no verdict port), on `env.QOD_INTERNAL_PORT` and on
`env.QOD_POD_IP`; its NetworkPolicies let node pods reach the manager pods on TCP 20901 (the verdict
listener, where every call authenticates with the node's key), whatever `networkPolicy.ingressFrom`
says, in the release namespace only.

qod-node checks the handle in its parse screen (`qod_screen`, installed as
`quack_authorization_function`, which refuses any PREPARE on a connection with no current principal)
and in `qod_session`'s bind (nonce, one principal per connection), and a `post_bind` hook refuses
every statement on a quack connection without one. A refused handle drops the connection unsent
(retryable). The health probe's canary runs a handle-less `SELECT 1`: a node that answers it is
unhealthy and never routed to. A node process enters routing only once this replica's probe has seen
its canary refused for want of a handle, which the probe records on the tracker entry of that very
process (`NodeLoadTracker.probed`'s `enforcing`, read from the verdict by `ProbeVerdict.enforcing`):
until then the process reads `not_checked`, whatever else says it is healthy, and the first-check
loop asks it again. A canary that ran (`Unenforced`) withdraws it, and only another refusal admits it
again: a statement's success (`served`) clears a probe's failure but never admits a process. An
inconclusive canary (a timeout, a 5xx: `ProbeVerdict.Unverified`, healthy) admits nothing and
withdraws nothing, so a serving node does not flap. A node started before session handles does not
know `qod_session` and is never routed to either. Nor is a node of an earlier node protocol, on any backend: the handle's
`v` is 15 (`NodeHandles.Version` = qod-node's `kHandleVersion`, node protocol 17), and such a node
refuses every handle of another version, the probe's included (and a protocol 17 node refuses theirs);
the probe names such a refusal as a node of another release (`NodeHandles.VersionRefusal`,
`NodeUnhealthy.HandleVersion`).
A change to what a node admits or refuses bumps both, so an older node never serves after an upgrade.
The handle carries a required `task` (`NodeTask`): `""` for an ordinary statement, and `"facts"` for
the facts call of the distributed engine ("Distributed queries" in .claude/rules/engine-planner.md), which qod-node answers with the
statement's plan facts (format 6, `kPlanFactsVersion`: each filter operator's
column-against-constant conjuncts as `terms`, each get's `rowFiltered`, which the hash leaves out,
`merge` on a projection's column that is the first non-NULL of two columns of its own type
(`COALESCE(a, b)` or its two `CASE` forms; "Windows and full joins split by key" in .claude/rules/engine-planner.md), and
`shares`, the candidate shared scans ("Shared scans" in .claude/rules/engine-planner.md), described after the root;
`plan_facts.hpp`: the statement planned again without the node's policy insertion, DuckDB's
optimizer restricted to `FactsOptimizerHandling`'s allowlist) once it was decided like any
statement, one row under the column `plan_facts`; a facts call does not run the statement. A handle
naming `"plan"`, the earlier splitter's planning call, is refused: that call went with its `split_*`
code and the `__qod_split` catalog every node attached at start (node protocol 13).
`split.engine.PlanFacts` reads a facts answer and `split.engine.EnginePlanner` plans it into a
`StageGraph` (format version 3: stages, the gets each reads whole or by range and the key ranges
each read keeps, hash, broadcast, gather and range exchanges, and `shared`, the shares a run takes)
or a reason to stay on one node, reading the `engine` block (`QOD_ENGINE_*`) plus
`QOD_SPLIT_SMALL_TABLE_BYTES` and `QOD_SPLIT_MAX_OVERLAP` ("Distributed queries" in .claude/rules/engine-planner.md).
`"stage"` runs one task of a distributed run under the handle's `stage` directive (`StageDirective`: the
run, the exchanges it sends with their partitions, the partitions it reads with the rows each holds, and
the facts call's `clock`, and the `compression` of the streams it sends), every statement of the
task under that clock (`ClockPin`) and with the bind-time settings that could change its rows held at
DuckDB's defaults (`SettingsPin`, `default_collation` included; a facts call made while another of
them differs is refused `session_setting`, and one that reads a string under a
`default_collation` is refused `collated_column`):
only such a session binds `qod_input` and `qod_exchange_send` (`stage_functions.hpp`, over the node's
in-process `ExchangeStore`), and `qod_plan_write(spec)`, the system principal's, renders every task's
statement from a stage graph (`stage_sql.hpp`). Each pin sets a setting only where it differs from what
the session reads: a task on its node's own clock, on a node reading every pinned setting at its default,
binds the principal's row and column policies, which refuse every session setting but `schema` /
`search_path`, and any other task is refused for a policy holder, as one node refuses a session's own
`SET`. On each node a
run belongs to the principal of its first task there that binds either relation (`ExchangeStore::Claim`).
A send may name its receivers (`to`: each node's id, exchange address and partitions, and a credential
minted under that node's key, `exchange_tokens.hpp`); rows for another node go as Flight streams
(`exchange_flight.hpp`, one DoPut per sender and partition, its row count last, admitted from the
credential in its call headers before any message is read, each message at most 64 MiB) to that node's
exchange port (`--exchange-port`), which takes them only for a run the manager opened there with
`qod_exchange_open('<directive>')` (signed under that node's key) and drops them at
`qod_exchange_close('<run>')` or the directive's expiry, after which the run takes nothing more there for
an hour or its expiry, whichever is later (every attempt runs under a run id of its own); a stream cut
short appends nothing, so its reader gets `exchange_incomplete` (`exchange_node.hpp`). Only Linux and
macOS builds serve the exchange (`QOD_NODE_EXCHANGE`, Arrow C++ with Flight from
`native/qod-node/cmake/build-arrow-flight.sh`; marker `exchange=true`); Windows builds say
`exchange=false`. Windows nodes carry no distributed engine at all (`QOD_NODE_ENGINE`, off and refused on
Windows): no exchange store or expiry, none of its functions, and a handle naming a task is refused.
The exchange port is the node port plus one on every runtime (`ExchangePort`), so a node port is at
most 65534: the chart refuses a larger `quackNode.port` and a Kubernetes manager a larger
`QOD_K8S_QUACK_PORT` at boot (`BootPreflight.checkKubernetesNodePort`; `qod fleet join --node-port`
does not check it yet). The local
`PortAllocator` leases pairs when the binary serves the exchange, aligned on the range's first port so that
a port never changes role (on Linux the exchange cannot listen for up to a minute on a port a node just
served SQL on), Kubernetes pods and Services name the
two ports `quack` and `exchange`, `qod fleet join` refuses a qod-node without it and passes the port on
(fleet servers must reach each other on both ports; the single-host deploy spaces its workers two ports
apart), and the chart opens `networkPolicy.nodeExchangePort` between node pods.
Replace every node after upgrading. What a principal may do is decided on
the node (below).

A handle lives 60 s and the node checks it at each bind, so a write that may run long sends one PREPARE
per statement, each after a handle of its own: a stamped write (`QuackHttpClient.queryStamped`: the
stamp, the statement, the COMMIT, which fires when the result is read) and the merge
(`QuackHttpAdapter.sendAll`). A table restore and an undrop are stamped writes: one statement under
its own commit message (`ExecCaller.commitMessage`), so the replace may run as long as
`restoreTimeoutSec` (`undropTimeoutSec`). A write that names its commit message is stamped whatever
`QOD_STAMP_WRITES` says (the knob governs the `flightsql <verb>` stamp of client writes) and its stamp
is never best-effort: a restore's commit fence matches that message and both settle a lost answer by
it. `QuackHttpClient.queryStampedRequired` sends nothing when the stamp fails (a transient failure is
`notSent`, so the router may try another node; a node's own refusal is not retried), and the router
refuses a named write no stamp applies to (`QuackHttpAdapter.NoStamp`). A client write's stamp stays
best-effort (`queryStamped`). A replace that outlives the bound is cancelled and rolls back when its
statement answers, so no COMMIT can land after a timeout. A restore's COMMIT fires when its result is
read (`WriteResults.drain`, whose failure says by its type whether the node itself refused,
`nodeRefused`). A statement that failed before the COMMIT is a refusal (409 `concurrent_write` or 502
`restore_failed`) and the fence row comes off. Every end of the COMMIT (a clean answer, a lost one (a
broken connection, a 5xx), the node's own error, a timeout) is settled by the catalog first, by the
restore's own commit message, which also names `newSnapshot`: a node's error says what the node saw, not
what the catalog's Postgres did, and a connection to the catalog lost during the metadata COMMIT can
leave that commit durable. Found is landed; a catalog that cannot be read is `restore_outcome_unknown`
(check the table before retrying); absent is a refusal only when nothing can land (the node itself
refused the COMMIT, or a timeout cancelled the call before any COMMIT went out) and
`restore_outcome_unknown` otherwise, never a refusal, since a COMMIT may be in flight (a kill leaves one
on another thread) or in DuckLake's retries and a read can beat it. The fence row stays armed on every
unknown outcome: a late COMMIT is still held to the table state the restore validated and cannot erase a
write committed meanwhile, and a leftover row matches only that restore's own message. An undrop's
`undrop_outcome_unknown` is the same idea without a fence: a timeout or a failure reading its result's end
is settled from the catalog too. Found is success. A catalog that cannot be read is
`undrop_outcome_unknown`, and so is an absent commit with a table now holding the target name, since
another writer may have created it. An absent commit with no such table is `undrop_failed`, though after a
lost answer a COMMIT still in flight can land; it says `retryable` and "nothing was committed" only when the
node itself refused the COMMIT because DuckLake gave up on its retries. A restore answers that refusal `409
concurrent_write`, like the fence's (`MergeDecision.retriesExhausted`).

**No secret ever sits in a node process's environment or command line, on any backend** (a node user with SQL reads `getenv()` and `/proc/<pid>/{environ,cmdline}` of qod-node and of its wrapper script). `NodeSecretFiles` (`ondemand/runtime/`) owns the key list (`pgPassword`, `encryptionKey`, `extraSetupSql`, `objectStoreSql`, `QOD_NODE_TOKEN`, `QOD_NODE_AUTHZ_KEY`, `tenantDbInitSql`, `tenantDbInitSqlTrusted`, `tenantPoolInitSql`, `tenantPoolInitSqlTrusted`, `QOD_INIT_NONCE`, the `QOD_S3_*` / `QOD_AZURE_*` / `QOD_GCS_*` credentials, `NodeSecretFiles.CloudCredKeys`), mirrored by `SECRET_KEYS` in both spawn scripts and `_SECRET_KEYS` in `fleet_join.py` (`NodeSecretFilesSpec` pins all four). The default store's non-secret settings (`QOD_S3_ENDPOINT`, `QOD_S3_REGION`, `QOD_S3_URL_STYLE`, `QOD_S3_USE_SSL`, `QOD_AZURE_ACCOUNT_NAME`, `QOD_AZURE_CREDENTIAL_CHAIN`) are `NodeSecretFiles.CloudSettingKeys`, never files: a Kubernetes pod gets them as env (`KubernetesQuackBackend.cloudCredEnvVars`, built from both lists), a fleet assignment as `storeEnv` (`_CLOUD_SETTING_KEYS` in `fleet_join.py`, pinned by the same spec). A metastore supplies only its own two (`pgPassword`, `encryptionKey`, any spelling); every other file comes from the manager. The spawn script reads them from one file per key in `$QOD_SECRETS_DIR` (all but the token and the node key, which qod-node reads itself, and the nonce, which both read) and ignores (with a WARN) any that still arrives as an env var; the token is no longer argv `$2`. Local (`LocalQuackBackend`, sh and ps1) and fleet (`qod fleet join`) write a fresh owner-only directory (0700 / files 0600, owner-only ACL on Windows) with `QOD_SECRETS_DIR_EPHEMERAL=1`, which the script deletes right after reading; the launcher also deletes it on process exit (local) or once the node is up / failed / stopped (fleet), and sweeps stale ones at boot. `LocalQuackBackend` also drops the manager's own inherited credentials (`NodeSecretFiles.isInheritedSecret`: `*PASSWORD*`, `*SECRET*`, `*TOKEN*`, `*API_KEY*`...; `AWS_*` / `AZURE_*` / `GOOGLE_*` kept for DuckDB's credential chain). The psql CREATE DATABASE fallback in the script (only on the manager's `createDatabase` stamp, a DuckLake row of QoD's own server) uses a private `PGPASSFILE`, never `PGPASSWORD`. Users' own S3 keys never reach a node as a file or an env var either: qod-node fetches them per connection from the handle's replica and holds them only as that connection's secrets (decision 23).

## Bump the node protocol and the handle version when a node admits or refuses something new

- **Bump the node protocol and the handle version when a node admits or refuses something new.** A
  node an earlier release started keeps serving a manager whose handles it still reads, so a node fix
  that ships without a bump is not in force until someone restarts every node. Bump together
  `QOD_NODE_PROTOCOL` (native/qod-node/CMakeLists.txt), `QodNodeBinary.Protocol`,
  `qod_node.NODE_PROTOCOL`, the node image's `ARG QOD_NODE_PROTOCOL`, the marker in
  `process_test.sh`, `kHandleVersion` and `NodeHandles.Version` (with what the new version means in
  both comments), the golden `native/qod-node/tests/golden/handle-v<N>.txt` (renamed and re-signed:
  its `handle` and `prelude`) and the handles the C++ tests mint (`handle_test.cpp`, which also
  refuses the previous version, `handle_tool.cpp`, `test_credentials.hpp`, `test_handles.hpp`), then
  say under the release's Upgrading in CHANGELOG.md, and as a step of its entry in `upgrades.json`,
  that every node must be replaced, and how (new managers and servers beside the old ones, or a
  restart in place).
