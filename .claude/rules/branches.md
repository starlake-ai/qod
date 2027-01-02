---
paths:
  - "src/main/scala/ai/starlake/quack/ondemand/branch/**"
  - "src/main/scala/ai/starlake/quack/ondemand/api/BranchHandlers.scala"
---

# Branches: clones, merge, discard, who may branch

## Branches (Epic 1, writable zero-copy clones)

A branch of a DuckLake tenant-db is a separate DuckLake catalog: `BranchCloner`
(`ondemand/branch/`) copies every `ducklake_*` table into a new Postgres database
under one REPEATABLE READ transaction, rewrites data/delete file paths to the
parent's absolute location and points `data_path` at a **sibling** prefix
`<parent>__br_<id8>/` (never nested: the parent's orphan sweep would delete it).
The clone is registered as a `qodstate_tenant_db` row with `branch_of` set and
metastore key `catalogAlias` = the parent's alias, so the branch's own pool
(`__br_<id8>`, one Dual node) attaches it under the parent's DuckDB name and
grants, policies and user SQL apply unchanged (`TenantDb.catalogAlias` is the one
helper every alias-derivation site goes through; the spawn scripts honour
`catalogAlias`). Rows live in `qodstate_branch` / `qodstate_branch_merge`
(Liquibase `0037`). `BranchService` owns the lifecycle: create -> propose ->
merge / discard / TTL expiry (`BranchWiring` sweep, leader-gated); the merge is described after this
paragraph. Change sets come from `BranchChanges` (pure, over `ducklake_snapshot_changes` verbs; flush
artifacts and compaction are not touches). `PinnedSetResolver` pins every live branch's fork
snapshot, and maintenance expires nothing at or after the oldest one (`expiryFloor`), since reading
main's changes needs consecutive snapshots; the maintenance scheduler skips branch rows;
`deleteTenantDb` refuses a parent with live branches. Targeting: FlightSQL header `branch=<name>`
(authorized against the named parent pool), MCP `branch` argument, `qod sql --branch`.
`TokenRestriction.branchOnly` (PAT `--branch-only`, column `branch_only`) refuses
WRITE/DDL on a non-branch pool: the node decides for a tenant user's token (`routedExecutor` answers
the plain cases early), the router for a superuser's (`SuperuserToken`, "What a scoped token keeps of
its owner's standing" below). Merge is REST/CLI only (no
MCP tool, `McpCoverageSpec` exclusion). See
docs/superpowers/specs/2026-09-20-branching-v1-design.md and 2026-11-01-branch-three-way-merge-design.md.

**Merge:** approver != proposer, on an ephemeral `__merge` node with the branch attached as `qod_branch`;
every table the branch modified merges cell by cell, matched by `rowid` (main's side is empty when only
the branch changed it), in three stages: Prepare once, then
Decide and Apply per attempt, `RowMergeRunner` and `RowMergeSql`, working tables in the node's
in-memory database; a statement with an empty rowid set is never sent, because a semi-join on an empty
table reads the whole table; Apply is DELETE, UPDATE, INSERT in that order, because an UPDATE costs the
table its statistics for the rest of the transaction. A conflict refuses the merge unless the proposal
names a winner, `--on-conflict main|branch`; `--key` catches rows both sides inserted; `--hold-writers`
on the merge holds other commits on the merged tables. A merge names the proposal it approves,
`proposalId` / `--proposal`, because proposing again replaces the open row: another one in its place is
`409 proposal_replaced`, and one that has merged is `409 already_merged`, naming the main snapshot and the
tag, which is what a retry after a lost answer reads, ahead of the live-branch lookup that would call the
branch gone or a new branch's. A branch's commit lands once: every look reads the message of every proposal of
the branch; the open one's settles, another's refuses propose and merge, `409 proposal_unsettled`. An
Apply is marked on the row before it goes, `error` with the timeout prefix, so a crash reads like a
timed-out send: the proposal stays open and the fence row stays. A stage that writes is a list of single
statements on one connection, `QuackHttpAdapter.sendAll`, each after a session handle of its own, because
a handle lives 60 s and the node checks it at each bind: a PREPARE holding several statements is refused
past 60 s, COMMIT included. A timed-out list sends nothing more and closes, rolling back: the timeout
marks it abandoned before it answers (`sendAll`'s `abandoned`), since `timeoutAndForget` answers before
its cancel reaches the list; a dead
manager's node runs the statement in flight and stops, so only a COMMIT already in flight can land, and
its connection keeps its transaction open on the parent's catalog until the node goes. Known residual,
not a hole to report: once a retry arms, a COMMIT still in flight is held to the retry's snapshot, so a
main commit between the first run's snapshot and its first catalog read has no check. The commit is located by its unique message,
tagged `merge-<branch>-<id8>`, then the branch is torn down; `MergeFence` holds that commit to the
validated main snapshot through a trigger on `ducklake_snapshot_changes` in the parent catalog DB,
schema `qod_merge_fence`, refusing unless every later snapshot is row data or maintenance on other
tables, because DuckLake's own conflict check misses main writes that land before the merge's first read
or into a table the merge drops.

**Discard and expiry** never run under a run of that branch: a propose or a merge holds the branch's own
lock (`BranchService.runLock`, inside the parent's `__merge`) from start to end, and `retire`, the only
path to `Discarded` or `Expired`, tries it around a fresh read of the row and the status writes, then tears
down with it released. Busy, a discard answers `409 branch_busy` and a sweep skips the branch. An open
proposal whose own commit is on main is never abandoned: a discard answers `409 proposal_unsettled` and a
sweep skips the branch with an ERROR, so it stays, holding back expiry on the parent, until a merge records
it; a look that cannot be read is `502 catalog_unavailable`, or a WARN and the next sweep. A propose past
the branch's TTL is `409 branch_expired`, for every principal, before any node and again under the locks,
leaving an open proposal as it is: since a sweep skips a branch a run holds, a loop of proposals would
otherwise keep it, and the expiry floor, past the TTL. A merge past the TTL stays allowed: it is an admin's,
it cannot loop, and it is how an unsettled proposal gets recorded.

**Who may branch:** any principal who may connect to one of the parent's pools, over REST and MCP, in the
tenant it belongs to (`BranchHandlers.gate`, the one gate of every endpoint; design 8.2). Own tenant only:
`s.profile.tenant` for a session, `p.user.tenant` for a PAT, because the handshake resolves a user name
per tenant; anything else is `403 tenant_forbidden`, a tenant that does not exist included. Then the
routed executor's own decision (`caller.authzRequest`, on the pools the token's `databases` and `pools`
axes allow): `403 no_pool_access` with no reason, also for a database that does not exist; `503
authz_unavailable` when it cannot be decided. A superuser or an admin of THE TENANT IN HAND passes without
a pool grant (`BranchHandlers.adminOf`); an admin of another tenant who is a plain member here is a plain
member here. So a `--drop-admin` PAT reaches these endpoints as the plain user it is. Merge is admin only
(`admin_required`), with no MCP tool. A non-admin proposes and discards only a branch they own (`403
not_owner`) and asks for a TTL from 1 up to the server's default when it has one (`400 invalid_ttl`, naming
it; absent takes the default even when that is no TTL, the operator's own choice): a branch with no TTL
stops snapshot expiry above its fork for the whole database. The owner's rule on who gets in, the numbers
and the names below go together: open one without the others and it leaks.

**What a non-admin is shown.** Decide compares as the system principal, so with a write grant and a mask
or a row policy, `hasConflicts` is an equality oracle on what main wrote since the fork, through a key or
an UPDATE of a cell main also changed. So a non-admin who may not count a table gets no `rowConflicts` for
it (`None`), never the flagged row an admin gets (an admin can lift their own mask), and a merge row shows
a non-admin no row numbers at all. A non-admin who may count sees the numbers: a policy holder's count is
refused on every table (`CatalogReachingCalls`), so such a viewer holds no policy. Names follow filtered
metadata: `BranchActor.sees` covers a table when the handshake's effective set, narrowed by the token,
covers it for reading (`RO`, `RW` or `ALL`, exactly what `SHOW TABLES` lists), the parent's catalog alias
being the session catalog (`BranchHandlers.seenBy`), so a DDL-only holder who alters a table on their own
branch reads it only through `otherTables`, as their `SHOW TABLES` hides it.
`changes`, a merge row's summary, conflicts and keys list what they see, with no raw `unsupported` verb;
`BranchChangesResponse.otherTables` counts the rest; `mergeable` is the whole branch's. Tables they do not
see are not counted as them. `diff` and `schema-diff` of such a table answer exactly as for no such table,
at the point where that is decided (the `hidden` argument of `CatalogPreviewHandlers.dataDiff` /
`schemaDiff`, which has no default: the catalog's own endpoints pass `NoneHidden`), and a key on one as for
a table not in the change set, so its columns cannot be probed. An OPA tenant's users see what their QoD
grants cover for reading, as with their `SHOW TABLES`, since OPA does not narrow the handshake's effective
set: nothing with no such grant, and every name on the default built-ins. Residuals, not holes to report: refusal text and a merge row's
`error` can name a table of the change set; `list` shows every branch's owner and name; a proposer sees
whether an admin's merge of their proposal was refused for row conflicts, one bit per merge an admin runs;
and `threeWay` and a visible table's conflict reason tell a policy holder that main touched a table they
cannot fully read, one bit per table, not testable per guess.
