---
paths:
  - "src/main/scala/ai/starlake/quack/ondemand/fleet/**"
  - "src/main/scala/ai/starlake/quack/ondemand/runtime/Fleet*.scala"
  - "src/main/scala/ai/starlake/quack/ondemand/api/FleetHandlers.scala"
  - "cli/src/qod_cli/fleet_join.py"
  - "cli/src/qod_cli/fleet_labels.py"
  - "deploy/docker/**"
  - "Dockerfile"
---

# Fleet backend (bare servers)

## Fleet backend (bare servers, no Kubernetes)

`QOD_RUNTIME_TYPE=fleet` plus `QOD_FLEET_JOIN_TOKEN` and `QOD_INTERNAL_URL` (boot refuses without it: each replica's own plain `http://` address on the servers' private network, which every node calls for its verdicts). Linux/macOS servers join by running
`qod fleet join` (`cli/src/qod_cli/fleet_join.py`, a long-running process), which heartbeats `POST /api/fleet/heartbeat` (header
`X-Fleet-Token`, public at the guard only in fleet mode; the handler checks the token) and
runs the one node the reply assigns (its token and node key `authzKey` as secret files, its id as `QOD_NODE_ID`, a fresh `QOD_INIT_NONCE` minted per start, the tenant-db's and pool's initSql as `tenantDbInitSql` / `tenantPoolInitSql` files with their trust flags; the manager's own cpu/memory SETs ride `resourceSql`, which replaced `dbInitSql`) via the bundled spawn script, bound to `QOD_NODE_BIND`. Servers must run the release of the manager that assigns them (two releases can share the fleet during an upgrade, see "Node ownership" in .claude/rules/ha.md): an older join process does not know the split assignment. The heartbeat reports the join's node protocol (`nodeProtocol`, `qodstate_fleet_heartbeat.node_protocol`, Liquibase `0073`), and a server reporting another one or none is never claimed (`FleetServerStore.RequiredNodeProtocol`, `ClaimMiss.NoneUpgraded`, pending reason `none_upgraded`, the most pressing) nor handed the assignment it holds in a heartbeat reply (`409 other_release`, see "Node ownership" in .claude/rules/ha.md).
The manager's default store travels in the assignment too (issue #285), as on Kubernetes: for a node whose database has no store of its own (`objectStoreSql` empty), each heartbeat reply carries the manager's non-empty `CloudCredKeys` values as `storeSecrets` (secret files on the server) and its `CloudSettingKeys` values as `storeEnv` (laid over the node's environment), derived per reply by `NodeSecretFiles.managerStore` from the replica's own environment and never stored in the control plane, so every HA replica must hold the same `QOD_S3_*` and `QOD_AZURE_*` (DuckLake init already needs the S3 keys). `QOD_FLEET_NODE_S3_ENDPOINT` (`quack-on-demand.fleet.nodeS3Endpoint`) replaces `QOD_S3_ENDPOINT` there, the store as servers reach it, like `QOD_FLEET_NODE_PG_HOST`. `qod fleet join` takes only those names from the two maps (any other is dropped with a WARN once per pool and key) and never reads `QOD_S3_*`, `QOD_AZURE_*` or `QOD_GCS_*` from its own environment: one WARN at start names any it still holds. A rotated key reaches a server on its next heartbeat; a running node keeps the secret it started with until it restarts. An older manager sends neither map, so its nodes get no store keys from a current join.
Two tables: `qodstate_fleet_server` (identity, assignment; locked by claims) and
`qodstate_fleet_heartbeat` (server-reported state and capacity; rewritten every interval, never
locked by claims). `FleetQuackBackend` (`ondemand/runtime/`) claims with one
`UPDATE ... FOR UPDATE OF s SKIP LOCKED` plus a memory-fit predicate and waits for the server to
report `running`. Liveness comes from the database clock (`silent_seconds`), never the JVM's, so
HA replicas agree. `NoFreeServer(reason)` is the one failure the supervisor tolerates: the slot
stays pending and reconcile fills it when a server joins (`MissingSlots`). Silent past
`heartbeatTimeoutSec` = unroutable but kept; past `reassignAfterSec` = dead, respawned elsewhere
through `claimReplacing` (release the dead holder and claim the replacement in ONE store
transaction, rolled back when no server qualifies).
With no free server the dead server keeps its assignment and its node row, so if it returns
first its join process still runs the node at the same epoch and reconcile adopts it with no restart; a
drained or removed holder's node goes pending instead. On every runtime a started node is recorded
or stopped (#409): a spawn that fails, is cancelled, or cannot write a node's row (or a scale's new
target) stops every node it started that no row records (`spawnAll` for a create or a scale-up,
`startRecorded` for a restart), so no node runs that no row tracks, which on Kubernetes made every
later start of its id conflict with its pod. A pool's starts run side by side, at most eight at a
time (`PoolSupervisor.MaxInParallel`), the claims one at a time in slot order. For a create or a
scale-up a cancellation reaches only the starts: once they have returned, the target, the rows and
the caller's cache update are one uncancelable step, so a new pool is never left with rows this
replica's cache does not hold. A wake and reconcile's respawns and fill write each node's row and
list it as it comes up (`spawnListed`, `recordOne`), and keep those when another fails. A manager
killed between a start and its row can do none of this, so a repair pass and a delete stop every
node of the pool that runs and no row names (`stopUnrecorded`, #634). Only the pool's lock makes that
safe: a node is started and its row written under it. A repair pass repairs what it reads under the
lock, never the pool state it listed before: a pool this replica no longer lists, or whose row is
gone, was deleted meanwhile, and starting it again would bring it back (#633). The server holding an assignment is the
truth for a live node's address and token: reconcile adopts through `QuackBackend.located` and
rewrites a node row that still names the previous server (a manager that died between the claim
and the node row write).
A claim is identified by `FleetClaim` (server, node id, the assignment's random token): the epoch
alone repeats once a server row is deleted and the server joins again. A start waits for its own
claim (`FleetClaimLost` once the server holds another claim, a newer one of the same node included)
and its failure releases only that claim (`releaseClaim`). The orphan release of discovery is
`releaseOrphanClaim`, which judges again at the write, holding the server row and then its heartbeat
row, whether the claim is the one read, older than the startup timeout and not tracked by a node row,
and whether the server's latest report says the claim's node does not run, read only as a report
about that claim (`FleetServerStore.orphanReportReleases`): a report naming another claim's token
(`node_token_sha256`) keeps it, and a `none` counts only when recorded after the claim. So a
maintenance or merge node (no node row by design) that reports `running` meanwhile is kept, and so is
a node whose start returned meanwhile. Once the server has been silent longer than the fleet calls a
server dead (the larger of `QOD_FLEET_HEARTBEAT_TIMEOUT_SEC` and `QOD_FLEET_REASSIGN_AFTER_SEC`, on
the store's clock; never with `QOD_FLEET_REASSIGN_AFTER_SEC=-1`, where only a drain frees such a
claim), the threshold at which reconcile moves a dead server's pool nodes, any claim with no node row
is released whatever the last report, a `running` maintenance or merge node's included. Discovery
runs only at boot and on promotion; in between, a pool's claim with no node row is released by the
next repair pass of that pool (`stopUnrecorded`), and nothing releases a maintenance or merge node's,
except one an earlier release left (`releaseAbandonedClaims`). A report without a
digest (below) is judged by its state alone, so a late `stopped` of a server's previous claim can
still release a maintenance or merge claim in flight there until its `qod fleet join` is upgraded. A started fleet node's row is
written through `ControlPlaneStore.publishNode`, which locks the server row FOR SHARE and checks
that the claim still holds in the same transaction: the orphan release (FOR UPDATE) and that write
are ordered, so the release either reads the row or comes first and leaves no claim to write (the
start's node then has no row, and reconcile starts the slot again). `publishNode` is abstract on the
store trait, so no store or wrapper inherits an unfenced write. A started node enters the
supervisor's pool cache only once its row is written, so a refused node never enters it: it is left
out of a create's, scale-up's or resume's answer (a resume that fails keeps the nodes it
recorded listed), and reconcile claims the slot afresh (a refused
respawn or row rewrite drops the stale row, and with it any quarantine). A node restart whose replacement loses its claim before its row is written answers
`503 claim_lost` (retryable, `SupervisorError.ClaimLost`, audited as an error): the row, the cache
and any quarantine stay as they were, the stopped node reads unhealthy, and reconcile respawns it as
for a crash, quarantine included, unless that respawn finds no free server or loses its claim too,
when the row and the quarantine go. No other path inserts a node row: `setMaxConcurrent` changes
only a row that exists (`setNodeMaxConcurrent`) and runs under the pool lock, which a pool's create,
scale, reconcile pass, restart, resume, suspend and delete hold, every start through its
publication; so a set waits for whatever holds that lock (a drain or a create of several nodes has
no bound of its own; a node start alone takes up to the backend's startup timeout), applies to the
node the pool then holds (a restart's replacement included), and answers `404 not_found`, nothing
changed, for a node with no row. A publication writes the max concurrency the node was started with,
and a restart's replacement takes its row's. `scale` and `deletePool` act on the pool's node rows
read from the store once they hold the lock, never on this replica's cache alone, which can lag a
peer's write: a delete stops every node a row names (on a fleet, releasing its claim) and every
cached one before it deletes any row, and a scale counts, numbers and removes nodes by those rows
(a scale-down selects the surplus nodes with the highest slot index) and drops a cached node no row
names, so a replica whose cache is behind neither leaves a peer's node running past the target nor
starts a node over a peer's claim. A scale also reads the pool's own row there
(`PoolSupervisor.storedPool`): it compares the target asked for with the stored one, never the
cached one, persists a changed target even when no node moves, writing over the row it just read
(so a peer's disable written since is kept), refreshes the replica's cache with that row's target and
the node rows, and refuses a pool the row holds suspended (`stopPool` stops such a pool as
suspended).
`setPoolDisabled`, `setPoolResources` and `setPoolTemplate` take no pool lock. A drain is one
transaction under the server row's lock (`drainServer`): unschedulable, then the release of what the
server holds, so neither a claim made after an undrain nor a node another manager moved elsewhere is
released. `release(nodeId)` stays for a stop (a pool node's stop holds its pool lock; a maintenance
or merge node's id is unique per run, which is what makes the maintenance reaper's and liveness
watch's stops safe, as they hold no pool lock) and inside `claimReplacing`. A start takes a stored
node state as the answer to its claim only when the report names the claim's token: `qod fleet join`
sends the SHA-256 of its assignment's token (`node.tokenSha256`), kept in
`qodstate_fleet_heartbeat.node_token_sha256` with the time of the heartbeat that wrote it
(`node_token_sha256_at`, Liquibase `0063`). The heartbeat judges its state against an unlocked read
of the server row and is stamped with its transaction's start, so neither the epoch nor the stamps
can tell a report about the previous claim from one about this claim. The fleet row answers the
digest only when `node_token_sha256_at` is the row's `last_heartbeat_at`: a heartbeat recorded by a
manager of an earlier release writes the state and the time but neither digest column, so its report
has no digest. A report without a digest (that one, or one from a join process of an earlier
release) is judged by `last_heartbeat_at > claimed_at`, as before. These guarantees hold once no
manager of an earlier release, and none of its writes in flight, remains: such a manager still
releases by node id.
Join approval (Liquibase `0041`): a new server row starts unapproved and the claim query skips
it (`AND s.approved`), so a pending server never receives an assignment or its credentials. The
heartbeat handler resolves the client address from the TCP peer (`X-Forwarded-For` only when the
peer is in `QOD_FLEET_TRUSTED_PROXIES`, walked from the right; unknown never matches) and
auto-approves when it is in `QOD_FLEET_AUTO_APPROVE` (default `0.0.0.0/0,::/0`, boot WARNs while
open; empty = none). Pending servers are re-judged every heartbeat, approved ones never; an
accepted re-address (drained server) resets approval and is judged again. Approval is bound to the
source it was granted from (`approved_source`, Liquibase `0042`: the auto-approving heartbeat's, or
the latest source on an admin approve): a heartbeat from another source is refused
`409 source_change_refused` with nothing written, unless that source is itself in the list (rebind)
or the server is drained and unassigned (approval reset, judged again). An approved row with no
binding (the 0042 upgrade leaves every earlier server unbound; not backfilled, since the advertised
host is self-reported and differs from the source behind a proxy or NAT) binds only to a known
source inside the list; from anywhere else it is refused `409 approval_unbound` with nothing
written, unless drained and unassigned (approval reset, judged again): drain it, approve it
once it shows as pending, then undrain it.
Admin approve refuses `409 source_unknown` while the server's latest heartbeat has no known source
(`ApproveResult.SourceUnknown`), so an approval never starts unbound. The drain window is closed: no re-address while the row still holds
an assignment (drain flips unschedulable, then releases), and the heartbeat never returns an
assignment to an unapproved row or to a source the row is not bound to. `qod fleet approve` /
`POST /api/fleet/server/approve` approves by hand (recording the approving user in `approved_by`); `remove` forgets approval and also accepts a
live pending server. Existing rows were backfilled `approved_by = 'upgrade'`. Design:
docs/superpowers/specs/2026-09-26-fleet-join-approval-design.md.
A known name reporting a new address is refused unless drained and unassigned (shared-token takeover guard).
Server labels (design: docs/superpowers/specs/2026-11-26-fleet-labels-design.md): `qod fleet join --label k=v` (repeatable) or `QOD_FLEET_LABELS=k=v,k2=v2` (ignored when any `--label` is given), Kubernetes label rules, at most 64; invalid exits 2 at start and the manager refuses `400 invalid_labels`. Labels ride every heartbeat into `qodstate_fleet_server.labels` (existing column); an unchanged set writes nothing and takes no row lock, a refused heartbeat writes nothing, a join sending none leaves them. `FleetQuackBackend.supportsPlacement` is true: a cohort node's claim takes only servers whose labels contain its `nodeSelector` (exact, case-sensitive), then fewest labels the selector did not ask for, then oldest, so pools without cohorts and maintenance/merge nodes take plain servers while any is free (a preference, no reservation). No match is `ClaimMiss.NoneMatch` / `none_match`; per pool `none_upgraded` > `none_match` > `none_fits` > `none_free`. Tolerations are ignored (one WARN per pool). Labels are read when `qod fleet join` starts, so relabeling means restarting it, which restarts its node, and the node may come back on another server: drain the server first. A slot's cohort is its position in the creation layout (index modulo its size) on every backend, which also fixed a refilled Kubernetes cohort slot losing its placement. Labels are self-declared by any holder of the join token: placement, not isolation.
`QOD_FLEET_EPHEMERAL=local` runs maintenance and merge nodes on the manager host instead of a
fleet server. Manager-to-node is plain HTTP: fleet mode needs a private network.
Containers: one image for every role, the root `Dockerfile`, dispatched by
`deploy/docker/qod-entrypoint.sh` on its first argument (none or `manager`: the manager with
`-XX:+ExitOnOutOfMemoryError` ahead of `JAVA_OPTS`; `worker`: `qod fleet join`, requiring
`QOD_FLEET_NAME` and `QOD_FLEET_ADVERTISE_HOST` and publishing the node port under the same number;
anything else: the jar). It needs nothing writable or downloaded at run time: every extension a node
or the manager's own DuckDB loads is pre-installed in `quack`'s `~/.duckdb`, and qod-node is
installed at `/opt/qod-node` (`QOD_NODE_BIN`, `QOD_SPAWN_SCRIPT`, which both the manager and `qod
fleet join` honor). `starlakeai/quack-on-demand-worker` is a deprecated alias,
`deploy/docker/worker-alias.Dockerfile` (`FROM` the image, `CMD ["worker"]`). `qod healthcheck
manager|worker` are its healthchecks (the worker's reads `heartbeat.json` in the join state
directory), and `qod fleet join --spill-dir` sweeps a server's own spill directory at start.
`host_capacity` reports cgroup limits, and `QOD_FLEET_NODE_PG_HOST` / `_PORT` rewrite the managed
Postgres address in assignments only (`NodePgAddress`), as `QOD_FLEET_NODE_S3_ENDPOINT` does the store's. `deploy/docker/docker-compose.fleet.yml` layers fleet mode
with two workers on a separate network onto the bundled stack; its workers hold no `QOD_S3_*`. Design:
docs/superpowers/specs/2026-10-05-fleet-docker-design.md.
Fleet backend design: docs/superpowers/specs/2026-09-25-fleet-backend-design.md.
