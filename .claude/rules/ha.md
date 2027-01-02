---
paths:
  - "src/main/scala/ai/starlake/quack/ondemand/ha/**"
  - "src/main/scala/ai/starlake/quack/boot/**"
  - "src/main/scala/ai/starlake/quack/ondemand/maintenance/**"
  - "src/main/scala/ai/starlake/quack/ondemand/PoolSupervisor.scala"
  - "src/main/scala/ai/starlake/quack/edge/adapter/{HealthProbe,NodeLoadTracker}.scala"
  - "src/main/scala/ai/starlake/quack/ondemand/state/PostgresControlPlaneStore.scala"
---

# HA mode, leader duties, node ownership across releases

## HA mode (opt-in, Kubernetes or fleet)

`QOD_HA_ENABLED=true` (helm: `replicaCount > 1`) runs N active-active managers.
All replicas serve REST + FlightSQL, and `HaCoordinator` elects two leaders with Postgres session
advisory locks on one connection. The manager lock (`qod-manager-leader`, `isLeader`) runs the
singleton duties on the shared store (revoked-jti and telemetry purges, maintenance, mail, sweeps,
autoscale, hibernation, module singletons). The node lock (`qod-node-leader-<node protocol>`,
`leadsNodes`, one holder per release group, see "Node ownership" below) runs the leader duties
(bootstrap, `qod serve` provisioning, DuckLake init, reconcile respawns) and exports the per-node
authz counters. Each acquisition of a lock starts a new leadership term (`leaderTerm` /
`nodeLeaderTerm`, this replica's own count of its wins). The lock
sessions (the coordinator's and each `PgPoolLocker` acquisition's) take every bound from
`LockSession` (`ondemand/ha/`, #407), all multiples of the HA tick `QOD_LEADER_RETRY_SEC` (1 to 60;
HA refuses to boot otherwise, as 0 left them unbounded), applied by `SET`, never the `options`
startup parameter, which some poolers refuse: pgjdbc's `socketTimeout`, `connectTimeout` and
`loginTimeout` of 3 ticks (a tick whose answer is lost demotes and reconnects); the session's own
`tcp_keepalives_idle` / `_interval` / `_count` and `tcp_user_timeout`, so Postgres ends a lost
replica's session, freeing its locks, 8 ticks after it last heard from it (Linux's defaults took
over two hours, or 15 minutes once a NOTIFY was in flight; a server that cannot set
`tcp_user_timeout`, off Linux, reads it as 0 and relies on the keepalives; behind a pooler they
apply to the pooler's own connection); and, on the coordinator's session only, a heartbeat deadline
the server enforces, `idle_session_timeout` of 8 ticks (PostgreSQL 14 or later: on an older server
the coordinator never connects and logs one ERROR, `LockSession.UnsupportedServer`). The
coordinator sends a statement every tick, so the server ends its session, and frees the leader lock
for a standby, 8 ticks after the last one reached it, whatever stopped them: a lost host, a proxy
that stalls while it keeps the connection open and answers the keepalives, a tick its NOTIFY
handlers hold (they run on the tick). The leader's lease ends two ticks before that deadline:
`leaderTerm` is None 6 ticks after the send of the last round trip that found the lock held,
whatever the tick is blocked on, and a round trip on the same session within those two ticks
resumes the same term. So a tick its handlers hold past about 5 ticks stops claiming the lead, and
past about 7 hands it over. A lock the server frees itself (a restart, a failover, a terminated
backend) goes to another replica at its next tick while the old leader learns of it at its own. A
pool lock's session sends nothing while its mutation runs, so its deadline is 0 (set explicitly,
whatever the server's default); its wait is a series of one-tick `lock_timeout` waits, so the socket
timeout never cuts a wait for another replica's long mutation. A holder that is up and reachable
keeps its pool lock, one cut off from Postgres loses it after 8 ticks while its mutation may still
run, and one behind a proxy that stalls keeps it until the stall ends. Every HA
replica serves before it runs the leader duties: it binds REST first (a fleet claim waits for a
heartbeat that only REST receives), and one whose boot tick already won the lock logs `ha: leading
at boot; leader duties run once REST is up`. `LeaderDutiesRunner` (`boot/`) runs the leader duties
once per term on the HA refresh loop: at once when the loop starts, and at once when the replica
wins the lock (`HaCoordinator`'s `onAcquired` signals a `LeaderWake` that ends the loop's wait; a
promotion during a run gets one more run right after it); each later tick
(`QOD_TOPOLOGY_REFRESH_SEC`) retries what the term has not completed. A run checks the term before
each step and stops at a term change with an INFO (`ha: term N ended while its leader duties ran;
the leader duty '<step>' and the ones after it did not start`), the DuckLake init pass likewise
between databases and again right before each init (after waiting for `tenantDbRowLock`), leaving that
database planned, with an INFO of its own; a step already running (a reconcile pass included) and a
periodic reconcile pass in flight finish, and the next term runs every step again. Periodic
reconcile waits for the prerequisites of the current term (bootstrap, a complete restore,
provisioning, `planDuckLakeInit`: `LeaderDuties.prerequisites`); a failing later step does not stop
it. Bootstrap and its restore mark run once per term: a retry tick resumes at the first prerequisite
that has not completed in the term, never one that did; once they completed, a failed later step
makes the next tick run every later step again. The restore prerequisite is met by any restore that
read the store after the term's bootstrap step, whatever ran it (`PoolSupervisor.restoreMark` /
`tryRestoreSince`), as bootstrap writes the store outside the versions lock, so a restore the
snapshot refresh completed after that mark meets it. `planDuckLakeInit` only lists the databases
whose init the term still owes; the inits run after the gate opens, one database at a time
(`runPlannedDuckLakeInit`), and reconcile holds back only the pools of the databases the pass has
not attempted yet (`reconcilePartition`, which reads the plan before the blocks; INFO `reconcile:
holding N pool(s) of tenant-db '<db>' until its DuckLake init has run`), releasing each database's
pools once an init of its row's current configuration was attempted, failed or timed out included.
The inits run one at a time, so a slow catalog holds back its own pools and those of every database
planned after it until its init ends. An init whose row changed while it ran records nothing (no
success, block, pending mark or failure): the database stays planned and held, and the pass attempts
its current row, as many times as the row changes, until an init of the current configuration has
run. The check of the row, the record of the outcome and the id's removal from the plan (or its move
to the end) are one step under `tenantDbRowLock`, the lock every change of a cached row takes, so no
row change lands between them; a record that throws leaves the id planned and the pass fails, to run
again on the next tick. The retry before each reconcile pass (`retryPendingDuckLakeInit`: lock
timeouts, failures whose delay has passed) holds its database's pools while it runs
(`retryingDuckLakeInit`, read by `reconcilePartition` with the plan), and a retry whose row changed
while it ran runs again at once with the current row, so its pools are released only once an init
of the current configuration has run; a row the init no longer serves (deleted, or blocked for a
local path) is not retried and its pending mark and failure go. The retry reads the reconcile loop's
gate before each attempt, again once it holds the database's attempt lock and again right before its
init and, closed, runs nothing and leaves any hold already placed (one this round placed just before
that last check included) and the pending mark or failure to the next tick it opens. Attempts for one database run one at a time (`initAttemptLocks`); a planned init
never waits for one: finding a retry running (one an earlier term started), it leaves the plan and
places a retry hold in one step under `tenantDbRowLock`, so a planned init never ends a retry's hold
while that retry runs, and the hold ends with the next retry init of the current row. Every
write to the plan and the holds goes through state methods that require `tenantDbRowLock`
(`replacePlan`, `dequeuePlanned`, `requeuePlanned`, `holdRetry`, `releaseRetry`; a removed row
drops its hold). The hold orders an init of a database's current configuration before the heal of
its pools; it is no guarantee against a row edited while a reconcile pass has already chosen the
pools it starts, nor against a row edited while no init of it runs. A row whose configuration changes
when no init of it runs (`updateTenantDb` runs none) is not initialized until the next term plans
it, unless it holds a pending mark, a failure whose delay has passed or an outstanding retry hold,
which the next retry before a reconcile pass runs with its current row. A catalog this process already initialized with the same input (`duckLakeInitializedAs`: the
effective metastore, the encryption flag, the server) and whose last init succeeded is not
initialized again in a later term; a new, changed, failed, timed-out or refused row is. That memory
is the process's: a catalog changed outside QoD while its row stays the same is initialized again
only after a restart. Discovery is a later step: reconcile lists each pool's live nodes itself
(`QuackBackend.liveNodeIds`, failing open) and takes node rows and their tokens from the store, so
it neither adopts through discovery nor starts a second node without it. A pass repairs up to eight
pools at once. On Kubernetes and a fleet it first reads one listing of every pool
(`QuackBackend.liveListing`) and every pool's rows (`ControlPlaneStore.reconcileView`), before any
lock, and leaves alone a pool whose nodes all run as its target says. With
`QOD_RECONCILE_INTERVAL_SEC=0` the term's only reconcile is the duty's, after the inits and
discovery, so a failing discovery holds it back until a later tick. The first tick of a term whose
prerequisites fail logs an ERROR with the cause (`ha: reconcile waits in term N: the leader duty
'<step>' ...`), as the default level shows nothing below it, each later one that line as a WARN,
every `LeaderDutiesRunner.StalledAfterTicks` (10, about 5 minutes at the default 30 s refresh)
consecutive failures in one term an ERROR (`ha: reconcile stalled in term N: ...`), and the tick
that completes them after failures an INFO (`ha: reconcile open in term N after K failed ticks
...`); a later duty that fails logs a WARN (`ha: the leader duty '<step>' failed in term N; retried
next tick`). Two per-replica gauges show the gate without the logs: `qod_ha_reconcile_waiting` (1
while this replica leads and its current term's prerequisites have not completed) and
`qod_ha_leader_term` (this replica's own term, 0 while it follows, 1 on a single manager; not
comparable across replicas). A single manager still runs the duties before it serves, and a step
that fails there fails its boot (its log line still reads `retried next tick`).
A bootstrap manifest that cannot be loaded into a control plane it may still set up fails its duty
(`DemoBootstrapHook.BootstrapFailed`, #607): a single manager does not start, an HA one retries each
tick. The file holds passwords and the message is logged, so the message gives a line and column or a
field path in place of the YAML parser's and the decoder's own texts, which quote the file; a refusal
by `ManifestImporter` is logged as written, the names it quotes (a user, a role, a kind) included.
The demo bootstrap (`QOD_BOOTSTRAP_YAML`) is one of the duties, so it also runs on promotion; it
imports only inside `ControlPlaneStore.bootstrapOnce`: a store that holds a tenant, or a record of an
earlier import (`qodstate_bootstrap`, Liquibase `0078`, written with the import, #610), is skipped
without a lock; an empty-looking one is checked again and imported in one transaction that locks out
tenant creation, so it never imports over tenants another replica creates meanwhile. That
lock waits at most `DemoBootstrapHook.LockTimeout` (5 s, `lock_timeout`); past it the duty fails and
the refresh tick logs it like any failed leader duty.
Pool mutations serialize across replicas via per-pool advisory locks (`PoolLocker`; a single non-HA
manager serializes them in-process through `PoolLocker.inProcess()`, so pool mutations are per-pool
serialized on every runtime); caches propagate via LISTEN/NOTIFY on `qod_topology` / `qod_rbac` /
`qod_revocation` with a periodic snapshot-refresh fallback (a federated source write sends
`qod_topology` too, and a tenant's SSO settings rebuild its `TenantOidcRegistry` authenticator on
every replica whose tenant mirror changed). A `restore()` waits up to 5 s for this replica's own
running mutations (the versions lock, `PoolSupervisor.RestoreLockWaitMs`) and is otherwise skipped
with a WARN and run later, never published unlocked. While it waits, new outermost local mutations
on that replica wait for it (writer preference; a nested mutation does not), so overlapping short
writes cannot starve it; a restore that times out suspends the preference until every outermost
mutation admitted before the first timeout has ended (or a restore gets every permit), so one long
mutation does not hold the other writes back. A restore that times out during the suspension keeps
that first cutoff, so a chain of long writes cannot keep the preference off; a long write admitted
during the suspension costs at most one more restore wait of held-back writes once the preference is
back. The 5 s bounds the restore's wait for the lock; once it holds every permit, held-back writes
also wait for its snapshot and hooks to finish. A skipped restore is owed: a mutation's end runs it
only when the lock is then free, else the last mutation holding a permit runs it when it ends.
Node health is per replica and kept with the process it was measured on (`NodeLoadTracker`'s entry holds a `RunningNode.Process`): a node reads as `not_checked`, unroutable, through `snapshot(node)` (what `PoolSupervisor.snapshot`, the pool listing and the metrics read) until this replica's probe has answered for the process it runs as: a node just started or adopted (every node while the manager starts), and one a peer restarted under the same id (another host, port or process). This is `NodeLoadTracker.Unchecked.OutOfRouting`, what `Main` builds; `Unchecked.Routed` routes a node no probe answered for and exists for specs that run no probe. `HealthProbe`'s first-check loop asks such a node every `HealthProbe.FirstCheckEvery` (250 ms) rather than at the next tick, and `FlightSqlRouter.resolveSnapshot` holds a statement while no node can take it and one that could awaits that check (`FlightSqlRouter.awaitsFirstCheck`), polling every `resumePollInterval` up to `resumeHoldTimeout`, then routes as before. The probe's write (`probed`, which carries the local-files hold too) replaces another process's health, a statement's (`served`, `lost`) never touch it, and the probe records an answer only while the pool still lists the process it asked, and only when no other process of that node was measured after that lookup (`probed`'s `listedAt`, a `NodeLoadTracker.mark()` the probe takes before it), so an answer that was out across a move cannot undo the new process's check; `probed` says whether it kept the answer, and a dropped one runs no `onHealthy` (the engine and authorization samples are also published only while the pool lists the process they came from and that process is the one the tracker measured last, `NodeLoadTracker.whileMeasured`, atomic with the probe's write of another process). A check asks whether its node is still listed once it holds its slot and sends nothing otherwise, so a backlog of moved nodes cannot spend the slots, and `pingFn` is built inside the supervised check, so one that throws is recorded and released like any failure. The hold waits whenever no checked node can take the statement under `Router.pick`'s own role and capacity rules (`Router.eligible`), every one at capacity included, and a node awaiting its check could; a statement `Router.pick` sends to a pin (a client transaction's node, which takes it at capacity too, or a usable soft pin) never waits. Load counters, holds, draining and an operator quarantine are kept across a move.
JWT revocations persist in `qodstate_revoked_jti`. Every replica signs sessions with the same secret
without any configuration: an unset `QOD_SESSION_JWT_SECRET` resolves to the one row in
`qodstate_boot_secret` (see "Session model" in .claude/rules/sessions.md), so HA no longer refuses an empty one. HA with the
local backend is refused at config load. See
docs/superpowers/specs/2026-07-02-manager-ha-zero-downtime-design.md.

Managed DuckLake maintenance is split (issue #210): the leader enqueues runs and reaps dead ones
(`MaintenanceReaper`), every replica drains, and the leader claims only runs queued longer than
`QOD_MAINT_LEADER_GRACE_SEC` (0 = three `QOD_MAINT_TICK_SEC` ticks), so followers run maintenance
while they have room (`QOD_MAINT_MAX_CONCURRENT` is per replica) and the leader takes the rest. An
HA deployment running a single replica waits out the grace on every run. The executing replica
writes the run's `node_id` before starting its `__maint` node and bumps `heartbeat_at` every tick
(`MaintenanceLiveness`); a run silent for three ticks (at least 60 s,
`MaintenanceConfig.livenessTimeoutSec`) is failed and its node stopped by the leader, the stop owed
on the row (`node_stop_pending`, Liquibase `0058`) and retried each pass until it succeeds; one past
`QOD_MAINT_RUN_TIMEOUT_MIN` (default 240) from its start is failed and its node stopped by its own
replica. Neither is requeued. The reaper reaps nothing for that liveness timeout after its replica
becomes leader, and after a failed pass it probes the control plane each tick and reaps again only
that liveness timeout after the first probe that succeeds, so owners whose heartbeats went stale in
an outage write again first. Residual: with `QOD_FLEET_EPHEMERAL=local` a follower whose JVM dies on
a host that stays up leaves its node running until swept on that host. Maintenance metrics are
recorded where a run executes (a reaped run's on the leader): sum them across replicas.

With HA off, two managers on one control plane are unsupported: with local nodes, each one's
reconcile reads the other's node as dead, since the pid in the row is of another host or container,
and restarts it (#593). `LocalQuackBackend.stopStray`, which reconcile hands the row before each
replacement, logs an ERROR when the row's token is not the one it holds, as only another manager
wrote such a row. It holds none after a restart, so the row of an earlier manager logs nothing.

**Node ownership.** On a fleet or Kubernetes (`RuntimeType.isMultiManager`) a node belongs to the
node protocol of the manager that started it (`qodstate_node.node_protocol`, Liquibase `0080`;
`PostgresControlPlaneStore.nodeOwner`, else what the claim of the node names, else what its server's
heartbeat reports; a row with none of them and no server is adopted). `listNodes` and `snapshot`
return the manager's own rows only, so two releases of different protocols sharing a control plane
never route to, heal or stop each other's running nodes; methods keyed by a node id stay unfiltered.
Protocols are compared for equality only. The local runtime has no owner and writes NULL. `ControlPlaneStore.nodeOwner` is the one
source: the supervisor and the Kubernetes backend read it from the store. `otherReleaseNodes`,
`otherReleaseServing`, `goneReleaseNodes` and `listQuarantinedNodeIds` (ids only) are the reads that
reach other releases' rows. A fleet heartbeat from a server of another protocol that holds a claim is
answered `409 other_release` (claim kept, heartbeat recorded); a claim made for another protocol than
the server now reports is released. So is one that names no protocol (0.20.0 or earlier made it) once
its server reports this manager's: nodes may have been started in place of its own, and handed back it
would come on top of them (`FleetInPlaceUpgradeSpec`). A withheld claim is always a refusal, never an
answer with no assignment, so a manager that names a node protocol in the reply answers "no assignment" to a server
of another protocol only when the store holds no claim for it: the join process acts on that answer
from any manager that names one, and ignores it from one that names none (0.20.0 or earlier, which
also withholds an assignment it holds), keeping its node and retrying after 0.2 to 2 s. A server left
with no claim therefore stops its node once any manager that names one answers, of its release or not.
`FleetQuackBackend.isAlive` and `liveNodeIds` count only servers that report this manager's protocol,
and on Kubernetes `liveNodeIds` lists no pod with another protocol's label, so a repair pass
(`stopUnrecorded`) never stops another release's node. A pool delete asks `liveNodeIdsOfAllReleases`.
`discoverExisting` and `releaseAbandonedClaims` judge only claims on servers of this protocol: a
maintenance or merge node of another release has no row either, and may be running.

**Presence and gone releases.** Presence is a lease: a release whose managers are all silent for
120 s, with none holding its node lock (`pg_locks`), is treated as gone, and another release then
removes what is gone of its nodes: on a fleet the
nodes of its servers that are silent too or moved, on Kubernetes only the rows of pods that no longer
exist. No release removes a running pod of another by itself, as silence never proves a pod unused and
no database lock fences a pod delete. Ages are read on the database clock, as
server heartbeats are. `qodstate_release_presence` holds one row per protocol, touched every
10 s by `PresenceHeartbeat` until the process ends. `PresenceSteadiness` tracks this manager's own
writes: a failed write, or more than 20 s between two, is a break, as after a database outage every
timestamp of another release is old. `goneReleaseNodes` is empty until the writes have been steady for
120 s, so a manager that just started removes nothing for two minutes. A release whose presence is at
most 120 s old, or one of whose managers holds its node lock, handles its own nodes. The lock counts
because presence writes can fail on their own; its `LockSession` ends 8 ticks after the server last
heard from the manager. Else a row with no server is a candidate, and a fleet row is
gone when its server has no heartbeat record, reports another protocol than the row was written with, or has been
silent longer than `max(heartbeatTimeoutSec, reassignAfterSec)`. Silence never counts with
`reassignAfterSec = -1`, nor for a release with no presence row (0.20.0 or earlier): its managers may
still run and use the server, so only `qod fleet remove` or a report of another protocol frees that
node. A fleet row whose claim another server holds is not gone, unless that server
reports this manager's protocol and the assignment names none (an earlier release wrote it). Such an
assignment with no node row is abandoned: each reconcile releases it once older than the startup
timeout, even while its server reports it running (`releaseAbandonedClaims`), as no start of this
release asks for that node id again. The node leader, at each reconcile, takes each under its pool's lock,
reading again before each one, and stops no pod. A row with no server goes only after
`QuackBackend.removeAbsent` finds nothing of its name (on Kubernetes by namespace and name, whatever the labels, as the releases' `podLabel` may differ), which also clears its Service and
Secrets. A fleet row goes through `ControlPlaneStore.removeGoneServerNode`: one transaction locks the
server row, then its heartbeat row, judges the node again, and releases the claim and deletes the row
together. A node that cannot be removed keeps its row for the next pass.

**Across releases.** The supervisor writes the protocol into each new node id
(`quack--<tenant>--<db>--<pool>--p<protocol>--<index>`; the index stays last and the hashed form stays
within 63; the local runtime keeps the ids without it). A scale or a pool stop also stops the other
releases' nodes over the new target, per role, without draining them, and a pool delete removes all of
them. A scale or a pool stop keeps the row of another release's node whose
stop fails. A stop of a suspended pool also
stops the nodes of its own release that rows still name: another release's suspend drains only its own.
`otherReleaseServing` leaves out quarantined nodes. It counts a fleet node only while its server's
heartbeat is younger than the age that makes it dead (any age with `reassignAfterSec = -1`), reports it
running and still holds its claim, and on every runtime while the owner is present: its presence row,
when it has one, is younger than 120 s, or one of its managers holds its node lock. Autoscale takes
no decision for a pool another release serves (one
WARN per change), and with HA none at all while this manager's presence writes are not steady. Its
scale also never stops another release's node (`trimOtherReleases = false`), as another release may
serve the pool by the time it acts.

**Takeover (`ReleaseTakeover`).** With HA, `/ready/nodes` also answers 503 until, for reads and for
writes (a dual node serves both, as routing counts it), every pool in use and not suspended has at
least `min(what other releases serve, target)` routable nodes of this release. It is judged only while
the ordinary readiness holds, and once met it is latched for the life of the process. One census can
mislead for a moment (a late heartbeat, a node just stopped, a presence row about to be renewed), so
once the census named a pool with another release's nodes, serving or not, every check must say yes for
30 s before it is latched. A no, a failed read or a new node of another release (it may not
count as serving yet) starts that time again. A probe that already fails on the database
ping does not ask, so it neither counts nor starts it again. After a break in its own presence writes a manager cannot latch until they have been steady for 30 s. The target and the pool's
flags come with the census, not from the cache. Without HA there is no wait. The check is cached
(`CachedCheck`, one reader at a time, about once a second), and a failed read is "not ready".
