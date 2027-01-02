---
paths:
  - "native/qod-node/src/**"
  - "src/main/resources/authz/**"
  - "src/main/scala/ai/starlake/quack/edge/authz/**"
  - "src/main/scala/ai/starlake/quack/edge/policy/**"
  - "src/main/scala/ai/starlake/quack/edge/sql/**"
  - "src/main/scala/ai/starlake/quack/edge/meta/**"
  - "src/main/scala/ai/starlake/quack/edge/cls/**"
  - "src/main/scala/ai/starlake/quack/edge/rls/**"
---

# Node-side authorization: decisions, access record, over-refusals, residuals

**Node verdict listener** on the REST port + 1 (`QOD_INTERNAL_PORT`, `quack-on-demand.nodeAuthz.internalPort`; the chart's 20901; [NodeInternalServer.scala](src/main/scala/ai/starlake/quack/edge/authz/NodeInternalServer.scala)): the only place serving `POST /api/internal/authz/decide` and `/credentials`, in plain HTTP, so clients filling the REST port's slots cannot stop authorization. It binds loopback for a loopback decide URL, the URL's own address when that is a literal address of this host, else the REST bind address (`BootPreflight.internalBindHost`; no name is looked up). A call's body, up to 1 MiB, is read before its signature can be checked, as the signature covers it, so a client that reaches this port can hold a slot and about 1.4 MiB of heap per connection: at most 256 slots (`QOD_INTERNAL_MAX_CONNECTIONS`), a 5 s body deadline, a 10 s idle timeout. Keep clients off this port with the network: filling it stops authorization, and on Kubernetes with no NetworkPolicy any pod reaches it. `BootPreflight.checkInternalPort` refuses a port equal to another listener's or in the node port range.

**Node-side authorization (node protocol 17).** A non-superuser statement is decided on what
DuckDB resolved for it, on the node, before it runs, and nowhere else. The parse screen re-parses every PREPARE with
DuckDB's own parser and refuses what binding would already do outside the node (IMPORT, CONNECT,
DESCRIBE / SHOW / SUMMARIZE of a table or query (the listing forms such as SHOW TABLES stay), PRAGMAs
off a read-only list, the fresh-connection functions,
`query()`/`query_table()` with a non-literal argument; a literal one is screened like the statement,
at any depth), any call-shaped name the generated classification does not list or classes superuser,
anywhere in the text, and, in every slot DuckDB evaluates while binding (SET values,
table-function and PRAGMA arguments, LIMIT/OFFSET, COPY options, AT clauses, ...), any function not
classed allowed and `nextval`/`setval`/`currval`; every location a statement names (file readers,
COPY, ATTACH, IMPORT, EXPORT, LOAD) is sent to the manager as a `kind = screen` description before
binding. Replacement scans are off for such a session (`ClientConfig::use_replacement_scans`, no SQL
reaches it): `FROM 'x.csv'` is "table not found". Every node opens with `remote_pushdown` in
`disabled_optimizers` (DuckLake-on-Postgres folded constant calls before `post_bind`), and with
`table_function_identifier_conversion` set to `DISABLE_IMPLICIT_STRING` (`ApplyIdentifierConversionPolicy`,
`node_config.cpp`), for every principal: a bare word as a table function argument is a binder
error, never the string it spells, since `summary(<bare word>)` then ran over no input and returned
rows without end (GHSA-5px6-7m8w-p99q); the manager sends only literals.
`RegisterFirstAnswerPolicy` (`node_config.cpp`) sets `quack_prepare_inline_rows` to 2048 (quack's own:
24576) as quack loads, so the first answer to a statement ends at the first part of the result that
takes it to 2,048 rows, however wide they are; a trusted init statement can set another value after
`LOAD quack`.
A DuckLake read at any snapshot (current, `AT (...)`, the change feed) is described as the table its
stable id names now (DuckLake keeps one oid per table id), under its current names, columns matched
by field id, `renamed: true` when the statement wrote an old name (the decider then refuses it to a
principal with column or row policies); a table dropped since is judged, for a non-superuser, under its
last live name (`dropped: true`; a replace is followed to its successor, `replaced: true`) while no live
table or view holds that name, and refused once one does. Nested schemas (DuckDB 2.0, DuckLake 1.1) are
not supported: every statement on an entry of one, a read of one's table at any snapshot and a `DROP
SCHEMA` of a schema holding one are refused to every principal (`Unsupported("a nested schema")`).
Every principal, superusers and the manager included, is refused SET / RESET of
`disabled_optimizers`, `enable_optimizer`, `debug_disable_optimizer`,
`quack_authentication_function` and `quack_authorization_function` on a quack connection (`QoD:
<name> cannot be changed`, the describer's `IsLockedSetting`); only a trusted init statement can
touch them, and qod-node puts `remote_pushdown` back after the init SQL.
Every principal but the system one is refused a statement naming a catalog whose name starts with
`__qod_` (`DuckDbCatalogs.ReservedPrefix`, qod-node's `kReservedCatalogPrefix`, ASCII case folded):
the parse screen refuses an identifier a `.` follows (`ReservedCatalogNamed`; a table alias so named
too, an accepted over-refusal), and post_bind a plan that reads, writes, creates, drops, attaches or
detaches in one (`ReservedCatalogRefusal`: `QoD: catalog <name> is reserved`), before any verdict.
A trusted init statement naming one is skipped and logged by position (`ReservedInitStatement`), as
is an ATTACH with neither an alias nor a literal path. A stored database whose catalog alias starts
with it is blocked (`PoolSupervisor.reservedAliasBlock`: reconcile starts none of its pools, the boot
banner and `/api/pool/list` report it); a stored federated source so aliased stays, every node
skips its ATTACH, and the boot banner reports it under PROBLEMS (`PoolSupervisor.startupProblems`,
its database not blocked).
`post_bind` describes the bound plan (objects with access and read columns, functions, settings with
the scope DuckDB applies, control operations; canonical JSON, fingerprint = SHA-256) and walks the call
names as written, in the client text and transitively in every view, secure view, macro, table macro
and stored expression the statement reaches (generated columns read, defaults of write targets, CHECK
constraints, triggers), resolved as DuckDB resolves them: a name that resolves to a
non-built-in entry or that the classification does not list is refused. `pre_optimize` describes the
plan again, so an extension's own plan rewrite cannot slip past; `OnFinalizePrepare` refuses anything
that reached it without a verdict and `OnRebindPreparedStatement` rebinds when the principal or policy
version changed. The node asks the replica named in the handle: `POST /api/internal/authz/decide`
(`DecideRoute`, on the verdict listener, never in OpenAPI, CLI parity or
`McpCoverageSpec`), body signed with the node key (`X-QoD-Node`, `X-QoD-Signature`), answered with a
verdict in the handles' wire format (`<base64url JSON>.<hex HMAC>`). `AuthzDecider` judges with the
effective set the handle was minted for (`MintedHandles`, by nonce, kept 5 min past expiry; an unknown
nonce is a retryable refusal): superusers and the system principal never call it; always-on rules
(superuser-only functions and settings, global scope, writes or DDL in `system`, the
`__ducklake_metadata_*` catalogs, extension operators; the temp catalog always allowed); objects by the
tenant's ACL mode through the existing grant matching or OPA (`OpaInput` gains `columns`, `via`,
`locations`); every function and setting by classification (`native/qod-node/functions.json` and
`macros.json` from qod-node, `src/main/resources/authz/function-classes.tsv` and
`setting-classes.tsv`; an unknown one is refused "function <name> is not classified"); files by
`LocationChecker`; PAT `branchOnly` and attenuation. There is no switch: enforcement is always on.
The statement-text functions (owner ruling D30): the decider refuses `current_query()` (the
`pg_catalog.current_query` macro binds to it), `duckdb_prepared_statements()` (the
`pg_catalog.pg_prepared_statements` view inlines to it) and both `pg_catalog` names to a principal
holding any column or row policy, whatever table the policy names, wherever the plan reaches them
(a direct call, a view or secure view body, a generated column, a default, a CHECK, a `query()`
literal, a `SET VARIABLE` value, a `LIMIT` / `OFFSET`), before OPA is asked
(`AuthzDecider.statementTextUnderPolicies`, `StatementTextFunctions`: `function <name> is not
available to principals with column or row policies`, `view <name>` for the view, permanent), a rule
kept from when the gateway rewrote a policy holder's statement with the policies' expressions (the
node now applies the signed policies and leaves the statement's text as the client sent it); the
gateway's `StatementTextScreen` refuses the same names in the client's own text of a column-policy
holder's statement and of every policy holder's write or batch (`ProtectedWriteGuard`). Principals without policies
keep `current_query()` and `duckdb_prepared_statements()` (`pg_catalog.pg_prepared_statements` is
refused to every non-superuser outside a secure view by the node's name walk); superusers keep all
four. For the same reason every node error answered to such a principal (neither a superuser nor the
system principal) loses DuckDB's excerpt of the statement (`LINE <n>:` to the end of the caret line
under it, `policy.StatementExcerpt`, decided by `withheldFor` on the effective set): the router
strips it in `readNodeError` (first try and retry; both doors' prepare-time errors, MCP, REST, the
FlightSQL prepare probe, history and audit read that text), the native front door strips it from an
ERROR_RESPONSE it relays to a later FETCH or SEND_DATA (`QuackStatement.excerptWithheld`,
`QuackWire.mapErrorMessage`, which also drops the `position` and `location` entries of its extra
info, `StatementExcerpt.OffsetKeys`, every other byte kept; an answer it cannot read is replaced by
`StatementExcerpt.Unreadable` and logged at ERROR), a JSON error (`errors_as_json`) loses its
`position` and `location` members, and a `RewriteScope` refusal of the rewrite is answered without
what it quotes of it (`RewriteScope.withoutDetail`; the full reason is logged at ERROR, the default
level, as one line, control characters shown as `?`). Principals without policies keep the excerpt. A bind-time slot in stored SQL is a residual
(below).
`BootPreflight.checkRetiredSettings` (decision 28) judges the removed settings, from the variable or
else its `quack-flightsql.acl.*` / `quack-flightsql.nodeLockdown` path: `QOD_ACL_ENABLED` and
`QOD_NODE_LOCKDOWN` set to off (`false`/`no`/`off`) refuse boot, any other value boots with a stderr
warning that it is enforced regardless; `QOD_ACL_FILTERED_METADATA` and `QOD_ACL_DIALECT` refuse boot
at any value, and so does a non-blank `QOD_SESSION_IDLE_TTL_SEC` (renamed
`QOD_SESSION_MAX_LIFETIME_SEC`); `QOD_API_KEY` and `QOD_ADMIN_ROLE` (renamed `QOD_ADMIN_KIND`) only warn. Warnings go to
stderr, never the logger, whose default level is ERROR. A plan
verdict lives 60 s (an OPA tenant's: its OPA cache TTL,
at least 5 s) and is cached per node (LRU, `QOD_AUTHZ_CACHE_ENTRIES`, default 10000) by principal,
policy version, session context and fingerprint (statements that differ only in constants share
one); screen verdicts are never cached.

**Access record** (`telemetry.accessDecisions`, `edge.authz.AccessLog`, Liquibase `0072`,
`qodstate_stmt_history.access_decision`). Recording is per tenant: `Tenant.accessDecisions`
(`qodstate_tenant.access_decisions`, `POST /api/tenant/setAccessDecisions`), NULL following the
server default. The router gives each recorded statement's `DecideContext` an `AccessLog`,
`AuthzDecider` fills it on an allow or a refusal, and `NodeKeys` mints its handles with a `ctx` of its
own (`NodeHandles.statementDigest`). That `ctx` is what keeps the record complete: a node's cached
verdict makes no decide call, so a recorded statement must never hit one. Anything that lets a node
admit a plan without asking, keyed by less than `ctx`, leaves tables out of the record without any
error. Policy snapshots stay keyed by the shared context digest. `DecideRoute` records nothing for
the router's USE prelude, and the router releases the log when the statement ends, as
`MintedHandles` keeps the context for minutes after. Only `GET /api/history/statements` with
`includeAccessDecision=true` reads the record (it names roles and policies), never
`/api/profile/statements`.

A refusal's record is `{"refusal":{rule, objects, location, policies}}`, with the `tables` and
`files` allowed before it: allowed, not committed. A table lists the column policies on the columns
its scans read, picked as the node's `Chosen` (column_policies.cpp) picks them, so the two change
together; a table read twice has its columns joined. Whatever cuts a text or an entry sets
`truncated`. A new refusal in `AuthzDecider` or the
router names its `AccessLog.Rule`, else it reads as `node`. A refusal the node makes alone gets its
rule from its exact text (`AccessLog.nodeRule`), so a changed text in qod-node changes there too. A
policy rule is never read from the parse screen's form, as the screen knows no policy. The record
travels on `RouterFailure.AccessDenied.access`, so a refused Prepare probe can write it: log
`reason`, never the failure as a whole.

Decide timeout `QOD_AUTHZ_DECIDE_TIMEOUT_MS` (default
2000). The manager reads both (`quack-on-demand.nodeAuthzLimits`, refused at boot outside qod-node's
ranges, 1 to 60000 ms and 0 to 10000000 entries) and forwards them to every node on every runtime:
the local spawn env, the Kubernetes pod env and the fleet assignment's `authzLimits`
(`NodeAuthzLimitsConfig`); a node never inherits them from elsewhere. A timeout, an unreachable
replica or a 503 is `QoD: authorization unavailable, retry`, ended with a marker ` (qod-retry
<nonce>.<mac>)` bound to the statement's handle nonce and the node key; a request too large for the
verdict listener (past 1 MiB, `kMaxDecideBodyBytes` = `DecideRoute.MaxBodyBytes`, refused on the node
before any call) or one it refuses as malformed is a refusal, not an outage. The gateway treats
`authorization unavailable, retry` as a retryable outage only when the marker is one it minted for that very statement on that node
(`NodeKeys.marksUnavailable`, from the statement's own record, never `MintedHandles`, so a
context-expired 503 stays retryable), and strips it; anything else that reads so is a denial. A
verified one is Flight `UNAVAILABLE` for a single statement, and the native front door answers with
the same text; a multi-statement submission so refused is answered `INVALID_ARGUMENT` "not retryable
as a whole: the statements before the refused one may have run" (`FlightSqlRouter.BatchNotRetried`).
Every other node refusal reads `QoD: <reason>`, is permanent and is booked as a denial
(`FlightSqlRouter.isNodeRefusal`: Flight `UNAUTHORIZED`, `access denied: Permission Error: QoD:
...`, history status `denied`, a `data-denial` audit event). What proves one is never its wording
(GHSA-5hr3-8x93-gfhp). A plan's refusal is DuckDB's Permission Error, a type no user's text gives an
error. The parse screen's reaches the manager as quack's Invalid Input Error, `Authorization callback
failed: Permission Error: QoD: ...`, which `error('...')` spells to the letter, in a view someone else
reads too, so qod-node ends each with ` (qod-refused <nonce>.<mac>)` (`RefusedMarker`, added in
`ScreenFunction`, the one place a content refusal leaves the screen, after a `qod-retry` marker if
any) and the router books it only with the marker of that very statement on that node
(`NodeKeys.marksRefused`), stripping it; without one it is the user's error, `permanent`. A refusal
the node raises under any other error type needs that marker too. `FlightSqlRouter.readNodeError` is
the one place a node's permanent error is read, for both tries and both doors, after
`FlightSqlRouter.plainRefusal` undid the JSON `errors_as_json` makes of a refusal (any user may set
it, and a tenant admin's initSql for the whole node). `readsAsRefusal` goes by wording alone and only
picks a distributed run's reason and the SEND_DATA errors the front door has read. qod-node
resolves a `QOD_INTERNAL_URL` host name once per 30 s per name (single-flight, stale addresses served
for 1 s after a failed refresh), outside the decide deadline. The policy version is
`qodstate_tenant.policy_version` (Liquibase `0050`, values from the global
`qodstate_policy_version_seq`), bumped by the plpgsql trigger `qod_bump_policy_version()` on every RBAC
table and on the tenant's ACL and OPA columns (`0051` adds `qodstate_tenant_location`, `0052`
`qodstate_user_s3_credential`, which bumps the user's tenant; `0054` adds
`qod_bump_every_policy_version()`, which bumps every tenant, on a change to the data-path deny set:
`qodstate_tenant_db` and `qodstate_managed_prefix`), carried in every handle
with `ctx`, the SHA-256 of the session's authorization context (JWT roles and groups, a PAT's
restriction, the pool, every claim of a bearer token), so a restricted token never reuses a full
session's verdict, and with `path`, the session's default `<catalog>.<schema>` (the router's USE
prelude), signed. A secure view's body runs with its owner's rights (`via` on its objects and
functions) and only for reads; a boundary is refused while the session holds a temp entry other than a
table, sequence, index or DuckDB's own pivot enum, a `SET VARIABLE` variable, a session setting other
than `schema` / `search_path`, a path other than the handle's, or when its definition holds an
unqualified table, a plain view, a non-built-in type, `query()`, a time-travel read or a call that
resolves outside the system catalog. The gateway's text screens, its table-ACL check
(`PostgresAclValidator`, `OpaValidator`, `StatementValidator`) and its file screens are gone (Phase D,
decision 29). What the manager still refuses before a node sees a statement: for a principal holding
column or row policies only, `ProtectedWriteGuard` (`edge/policy`, decision 27), which never rewrites:
on a column-policy holder's statements and on every policy holder's write or batch, the parse screens
(a quoted identifier holding a dot, a catalog-reaching call such as `query()` / `query_table()` or a
SQL-valued SET, an ambiguous two-part name headed by an attached catalog, a batch that moves the
schema or search path), a write or a batch reading a protected table, and a write to a row-policy
table other than a plain INSERT, which the node refuses; on a row-policy holder's lone read only the
change-feed and time-travel name checks, the node applying the row policies; for a principal the
metadata filter rewrites for, a rewrite reaching anything the original did not (`RewriteScope`); for
every caller, a client data scan off the native front door
(`FlightSqlRouter.clientDataScanRefusal`); and, for a principal the metadata filter changes (a
row-policy holder included, whose `duckdb_tables()` estimates it withholds), a COPY it cannot read
alone (`FlightSqlRouter.copyListingRefusal`). For tenant principals the gateway rewrites `DESCRIBE`,
`SHOW <table>`, `PRAGMA table_info` / `show`, `SUMMARIZE <table>`, `SHOW TABLES` and `SHOW ALL
TABLES` (and a lone `PRAGMA show_tables` / `show_tables_expanded`, which DuckDB binds them to and
the node refuses to non-superusers) into SELECTs over the filtered listings plus a read of the object
(`RefusedForms`), and has the node evaluate a computed file location (`ComputedLocations`, a File
function's first argument or COPY's `TO (<expr>)`, at most 4 KiB) as the principal and substitutes the
literal, so the full screen judges it; any failure leaves the statement as written (inside a native
front door transaction the evaluation runs on the transaction's own link, and a failing evaluation, a
NULL or a non-text value aborts the transaction, as DuckDB would; a gateway refusal of it leaves the
transaction open).

**A statement that does not bind.** DuckDB binds before `post_bind`, and a binder error quotes the
columns and types of the tables it names. So on a binder error, and on a plan the replica or the
node itself refused (a refusal made after binding says that every column named exists), qod-node
asks the plan decision on the tables and views the statement's text names (`DescribeUnbound`,
description `statement` `UNBOUND`, no columns) and throws that refusal (`CheckUnboundGrants`, from
`OnPlanningError`): a real and an unknown column answer alike, and DuckDB's error reaches only a
principal allowed every table named. The refusals that need no verdict (a read-only or reserved
catalog, a write to a table under a policy) come first for both. The check does not replace a
refusal when a name cannot be followed. Plain views are followed into their bodies, a secure view is
checked as itself, a CTE's name is not a table. When a name cannot be followed (a time travel read
above all, whose table at the snapshot may not be today's) a binder error becomes `QoD: the
statement failed, and the tables it reads could not be checked against your grants`, but for
DuckLake's `No snapshot found at`, which quotes nothing of a table. A plan the replica gave no
verdict on is not asked about again. A dry run keeps DuckDB's error: the replica does not ask OPA
about an `UNBOUND` description. Not covered: DuckDB's "Did you mean" for a table that does not exist
can name any table.

**Creating a view.** DuckDB lists a DuckLake view's columns by binding its query again, with no
grant check, and the plan of a `CREATE VIEW` holds nothing of that query. So for a non-superuser
`Walker::ViewQuery` binds the query itself and describes what it reads (tables with their columns,
functions, files): creating a view, a temporary one included, needs what running its query needs.
One exception: a query that calls a listing function (`duckdb_tables()` and the like) or reads a
filtered `information_schema` view can run, filtered by the gateway, but a view over it is refused
(`RefuseUnfilteredListing`, `BuiltInView`), since the gateway never rewrites a stored query.
`ViewQuery` binds whatever DuckDB did, as DuckDB skips it for `WITH (DEFER_BINDING)` and for `IF NOT
EXISTS` over an existing view; a query that does not bind is refused. Before that `QualifyViewTables`
writes each table's schema into the stored query (its catalog too when it is not the view's own),
as DuckDB resolves a bare name again at each bind and would move to another table once this one is
dropped. A bare name in a `query()` / `query_table()` literal or under an `AT` clause is refused
(`QoD: a view names the schema of each table it reads: write <schema>.<table>`). A superuser's view
is stored as written, and views made before 0.20.0 are left as they are (owner ruling 2026-12-25).
A plain view still runs with its reader's rights.

**A view under `AT`.** DuckDB binds the definition the view had at that snapshot and reads all of it
as of then, and a plain view leaves nothing of itself in the plan. The name walk judges a view by its
definition now, so for a non-superuser it refuses `AT` on any name that was a view at that snapshot
(`CallNames::RefuseViewAt`: `a time-travel (AT) read of a view or of a missing table`, one text for
both), and in an `AT` clause a volatile function, which could name one snapshot to DuckDB and another
to the walk, and a `PREPARE`'s parameter, whose value the walk does not have. A door's bound values are
literals by then (`BoundStatement.bind`), so they are not concerned.

**One session path.** A pool's unqualified table names resolve in one place,
`FlightSqlRouter.sessionPath`: `<catalog alias>.<schema>`, the alias being `TenantDb.catalogAlias` of
the resolved metastore (`catalogAlias`, else `dbName`, which `effectiveMetastoreFor` fills with the
database's name, or `memory` for kind=memory) and the schema the tenant-db's `defaultSchema`, else
`schemaName`, else `main` (issue #112). The USE prelude sends it, every handle signs it as `path`, and
the gateway's policy steps (`ProtectedWriteGuard` / `RewriteScope`, the metadata filter,
`RefusedForms`) qualify with it through `FlightSqlRouter.nameDefaults` (`defaultsOf`); nothing
reads a tenant-db's `defaultDatabase` for resolution (`PoolState` has no such field), so the gateway
and the node can never qualify one name differently. A `defaultDatabase` may only name the alias:
`database/create` and `database/update` (REST and MCP alike) refuse any other value with `400
default_database_mismatch` (`TenantDb.defaultDatabaseError`, compared ignoring case; an update leaving a
stored one and the catalog alone passes). A manifest import keeps the row and drops such a value, one
ERROR per row naming tenant and database (`ManifestImporter.defaultDatabasesDropped`), so a backup
always restores. A stored one is ignored, left out of a manifest export with one ERROR, and reported
at boot with one stderr `WARN:` line per row (`DefaultDatabaseReport`). Reach a federated catalog's
tables by their alias.

**Open sessions follow the policy version.** A FlightSQL or native front door session resolves its
effective set again on its first statement after its tenant's policy version (or this replica's
policy generation) moved (`SessionGrants`): a revoke reaches it on its next statement, a re-grant
restores it without a reconnect, and a user disabled, deleted or without the pool is refused there
(a control-plane outage during that check is a retryable `UNAVAILABLE`). On the native door a refused
statement inside a client transaction ends that transaction ("transaction aborted: <reason>; ROLLBACK
to continue"), and only a lone ROLLBACK is admitted, under no grants. A native client transaction
whose pinned node leaves the pool is fenced the same way (`FlightSqlRouter.PinLostAnswer`).
Superuser sessions follow it too (only the system principal's grants stay fixed), and a tenant-less
row whose kind is not `admin` is refused at the handshake (`PoolSupervisor.authorizeHandshakeDetailed`),
so a superuser demoted, disabled or deleted is refused on its next statement.

**Accepted over-refusals** (owner rulings, CONTRACT Addendum 4 items 13-21, 24, 30-32a: changing one
needs the owner; never loosen a rule to fix one). For non-superusers: an unclassified name (a typo
included) reads "is not classified"; a superuser-made macro, or a catalog macro shadowing a built-in
name (inside a built-in macro's body too), is refused until classified or called as `system.main`; a
plain view or stored expression (generated column, default, CHECK, trigger) that calls a user macro, an
unclassified or (outside a secure view) superuser-class function, the `histogram(<table>, <column>)`
table macro, or a `query()` that is not a literal query, or views nested past 16, makes its view or
table unreadable or unwritable; secure views follow the definition and session rules above; a name
that was a view at the snapshot an `AT (...)` clause names is refused (a catalog preview of one, and a
CTE of that name, included), and so is a volatile function or a SQL `PREPARE` parameter in an `AT`
clause (`CallNames::RefuseViewAt`): the node judges a view by its definition now, while DuckDB runs
the one it had then (owner ruling 2027-01-02); DESCRIBE
`key` / table_info `pk` are NULL; for an OPA tenant's user with no read-covering QoD grant, DESCRIBE and
SHOW TABLES are empty and SUMMARIZE is refused (the listings follow QoD grants, which OPA does not narrow);
`*.*.*` never covers a federated catalog (grant it by its alias). It does cover DuckDB's
`memory` catalog on the memory database's own pool (never on another pool, where `memory` is
instance-wide) and a custom `catalogAlias` (CONTRACT item 34's gap closed with the gateway screens;
pinned by `AuthzEndToEndCases` "a memory database" and "a database with a custom catalog alias"), so a
`qod serve` user holding the default `qod_all_tables` reads a `.duckdb` file attached under its stem
(`sales`) and the loose-file views in `memory`.

**Residuals** (known, not holes to report): foldable constant arguments are evaluated during bind
before a refusal (no value reaches the client); `pg_sleep` / `sleep_ms` are allowed, in bind-time
slots too; SQL stored by others (view bodies, defaults) runs its bind-time slots as the reader; a
statement-text function in such a slot of stored SQL (a view body's `unnest(...)`, `range(...)` or
`json_each(...)` argument) holds no call in the plan, so the decider does not refuse it to a policy
holder (the gateway's `StatementTextScreen` catches only the client's own text; the signed
"holds policies" handle flag of the node-side enforcement work will close it); an
optimizer extension loaded after qod-node is not re-described; statements an extension runs on its own
untagged connections (DuckLake metadata, Iceberg commits) are admitted as node-internal; under the
FlightSQL prepare probe a computed location is evaluated twice, and a fresh FlightSQL query
costs two decisions (the GetFlightInfo schema probe is a plan of its own). Read-only federated catalogs
bind superusers only through what the node describes (decision 24): a superuser can still write
through a raw passthrough (`postgres_execute`, `postgres_query`, `mysql_*`, whose SQL argument the
node does not read), a maintenance function taking a catalog name, an ATTACH of the same source under
another alias, or CHECKPOINT / VACUUM; each is superuser-only, so no other principal reaches them. A
superuser's `SET GLOBAL` of a parser setting can make the gateway's policy screens read a policy
holder's statement differently from the node. In an OPA dry run the plan never executes, but what happens while binding still does
(the parse screen's checks, a user's S3 credential fetch). A restore that cannot take every permit
of the versions lock within 5 s (`PoolSupervisor.RestoreLockWaitMs`) is skipped with a WARN and owed
to a later local mutation's end (see "HA mode" in .claude/rules/ha.md), NOTIFY or snapshot refresh, and each such wait
holds new local mutations on that replica back for up to 5 s (and, once the restore holds every
permit, until its snapshot and hooks finish); a slow `createTenantDb` (database creation and
DuckLake init run inside the mutation) still makes restores time out, the first timeout lifting that
hold until the writes admitted before it have ended (a restore timing out meanwhile keeps that
cutoff). A multi-statement submission binds each statement as it reaches it, under the one handle
sent before its PREPARE, so a statement that binds more than 60 s after the send is refused
`qod-node: this connection has no verified principal`, COMMIT included, for superusers too (a single
statement may run longer). The merge is not affected: it sends one PREPARE per statement. A
statement a tenant user writes can still be answered as a retryable outage, and so stay out of the
denial audit, in four ways: a decision slower than `QOD_AUTHZ_DECIDE_TIMEOUT_MS` (no node can tell
it from a slow replica); an OPA tenant's OPA failing or timing out on a large or slow input the
statement makes (`OpaAuthorizer.UnavailableMessage`); more tenant statements per second than
`QOD_AUTHZ_HANDLE_CONTEXTS_MAX / 360`, which evicts handle contexts so refusals read `authorization
context expired; retry` (`cache_evictions_total{cache="qod_minted_handles"}` shows it); and an
unexpected exception in the decider, which `DecideRoute` answers 503. A row predicate runs on every
row DuckDB reads, those it hides included; it evaluates under `TRY`, so one that raises (a cast, a
conversion) admits no row through that policy rather than answering an error that quotes the row.
