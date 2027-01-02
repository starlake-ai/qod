---
paths:
  - "examples/opa/**"
  - "native/qod-node/src/{column_policies,row_policies}*"
  - "src/main/scala/ai/starlake/quack/edge/sql/**"
  - "src/main/scala/ai/starlake/quack/edge/authz/**"
  - "src/main/scala/ai/starlake/quack/edge/opa/**"
  - "src/main/scala/ai/starlake/quack/edge/cls/**"
  - "src/main/scala/ai/starlake/quack/edge/rls/**"
  - "src/main/scala/ai/starlake/quack/edge/policy/**"
  - "src/main/scala/ai/starlake/quack/ondemand/rbac/**"
---

# Grant matching, column masks, row policies, OPA

## Grant matching (the node decider)

Table grants are matched in one place, the node decision pipeline: `AuthzDecider` (`edge/authz/`, behind `DecideRoute`) judges the objects of the plan qod-node bound against the session's cached **EffectiveSet** (closure of roles · groups · `qodstate_role_permission` rows reachable through them) through `GrantMatch` (`edge/sql/`). Superusers (`qodstate_user.tenant IS NULL` and kind `admin`) and the system principal are allowed by the node locally and never reach it; an OPA tenant's objects go to its OPA instead (below). There is no gateway validator and no switch to turn the check off: `PostgresAclValidator`, `OpaValidator`, `TenantRoutingValidator` and `StatementValidator.allowAll` were deleted in Phase D (decision 29).

The `EffectiveSet` is cached in `PoolSupervisor` (`qod_effective_sets`, at most 10000 entries) with a 60s TTL keyed by `(userId, jwtRoles.hashCode, jwtGroups.hashCode)`; every RBAC mutator (`createRole`, `addUserRole`, `grantPoolPermission`, etc.) calls `invalidateEffectiveCache()` so a freshly-granted role takes effect on the next statement without waiting on the TTL: a new handshake resolves it, and an open session resolves it again on its first statement after the policy version moved ("Open sessions follow the policy version" in .claude/rules/node-authz.md).

**DML / DDL grants are enforced per-table.** The node describes every object a plan reads or writes with its access; `GrantMatch.verbCovers` maps the canonical grant verbs (`RO`/`RW`/`DDL`/`ALL`, see `RolePermission.ValidVerbs`) onto the collapsed `Read | Write | Ddl`. A role permission of `verb=ALL` covers anything; `verb=RW` covers `Read` and `Write` but not `Ddl`; `verb=RO` covers only `Read`. A wildcard catalog grant covers only the session's own catalogs (`GrantMatch.catalogMatch`), never a sibling tenant's. Trigger DDL is superuser-only (tenant admins included).

**Filtered listings leave nested schemas out.** DuckDB lists a schema nested in another (DuckLake 1.1)
under its last name alone, where a grant on the flat schema of that name would match it. So every
listing `MetadataFilterRewriter` narrows drops them by oid (`isFlat`). The `information_schema` views
carry no oid: their replacement reads the catalog functions through the views' own definitions, copied
from the pinned DuckDB (`ViewArms`), which `MetadataFilterRewriterSpec` holds equal to DuckDB's row for
row. A scope that does not narrow (`*.*.* ALL`, an explicit information_schema grant) still lists them.

**Names compare as DuckDB binds them** (security review C1): DuckDB folds identifier case for ASCII
letters only, so `"Clés"` and `"clÉs"` are two tables of one schema and a CTE `"clÉs"` does not
shadow the table `"Clés"`. Every comparison of a name against what DuckDB resolves (grants in
`GrantMatch` and `AuthzDecider`, CTE scoping in `TableExtractor`, `TableRef`, the metadata filter's
schema checks, the protected-write guard's policy coverage through `PolicyCoverage`) goes through
`ai.starlake.sql.IdentifierFold`, never `toLowerCase` / `equalsIgnoreCase`, which fold every cased
letter and made a policy step read the table as the CTE and pass its masked columns raw. qod-node
matches the signed column and row policies against the bound scan with DuckDB's own comparison
(`StringUtil::CIEquals`, `column_policies.cpp`, `row_policies.cpp`). A broader policy match is not
safe either: it can displace a table's own deny or OR another table's row filter into its own (owner
ruling D21). When several column policies cover one column, the node lets a deny win, then one naming
the table over a wildcard one, and refuses two different masks left (`QoD: conflicting column
masks`). Boot prints one stderr `WARN:` line per stored
grant, column policy or row policy whose names hold a non-ASCII cased letter
(`NonAsciiPolicyNameReport`), as such a row matches only an object spelled with exactly those
letters. The OPA input carries names folded the same way.

**Masks, row predicates and result names.** Both are applied on the node, in the bound plan, never
by rewriting the caller's SQL (docs/node-column-security.md, docs/node-row-security.md): the manager
validates each policy, signs the effective set's column and row policies (`NodeColumnPolicy`,
`NodeRowPolicy`, identity tokens filled) into an immutable snapshot the handle names
(`NodePolicySnapshots`, served to the node from `POST /api/internal/authz/policies`, `PolicyRoute`),
and qod-node binds each mask (`column_policies.cpp`, `BindMask`) and each row predicate
(`row_policies.cpp`) on its own, against the scanned table only. Over every covered base scan the
plan is: raw scan, then the OR of the matching row predicates (each `TRY(CAST(<predicate> AS
BOOLEAN))`), then the masking projection (each mask under `TRY`, keeping the caller's binding and
column positions), then the caller's expressions, inside node-made secure-view boundaries. So row
predicates read raw values, the caller's expressions see masked ones, and the statement runs as the
client wrote it: DuckDB names its result columns after the caller's own text.
A new or updated mask may use only the forms of `MaskForms` (an allowlist, `TransformSqlValidator`),
each admitted because DuckDB 2.0.0 answers it, over a value of every type the column may have, with
a result, a binder error or an error that quotes no value (`MaskFormsEvidenceSpec` runs each over a
column of every type, `VARIANT` holding an object and `BIGNUM` past a DOUBLE included): constants,
the column, `||` / `concat`, `CAST` / `TRY_CAST` / `::` to `VARCHAR`, `hash`, a subscript or slice
of any allowed form whose indexes are integer or string constants (bounds and step integer
constants), `upper`, `lower`, `trim`, `ltrim`, `rtrim`, `left`, `right`, `substr`, `substring`,
`lpad`, `rpad` and `regexp_replace` with constant arguments over any allowed form (the bare column
included: owner ruling, text or a binder error on every type), `md5`, `sha1`, `sha256` and `length`
over text only,
`coalesce` / `CASE WHEN .. IS [NOT] NULL` with string constants beside text forms or one other form,
`nullif` with a string constant, DOUBLE arithmetic over `TRY_CAST(.. AS DOUBLE)`, `length` or
`hash` (`/` by a nonzero constant, `%` by a positive integer, `round`, `floor`, `ceil`, `+ - *`),
and `TRY_CAST(<x> AS <scalar type>)` (`MaskForms.TypedTargets`: the integers, `FLOAT`,
`DECIMAL(p, s)`, `BOOLEAN`, the dates and times, `INTERVAL`, `UUID`, `BLOB`) whose `<x>` is a form of
known type (a DOUBLE result, text, `length` / `hash`, a constant), never the bare column or a form of
unknown type, as a TRY_CAST of a `BIGNUM` to an integer type raised an internal error that
invalidates the database. qod-node applies a mask only when its result has exactly its column's
type (a bare `NULL` is cast), refusing every read of the column otherwise, so that cast is how a
mask over a column that is neither text nor DOUBLE is written; boot prints one stderr `WARN:` line
per stored mask whose type differs from its column's (`MaskTypeReport`: the column's DuckLake type
read from the catalog, mapped to DuckDB's, the mask bound as `TRY(<mask>)` over a NULL of it in a
private in-memory DuckDB with external access off; only masks the validator admits, policies naming
schema, table and column, scalar types).
Function names must be plain (no quotes, no qualifier, nothing but `name(args)`). Anything else is
refused naming the part (a fixed phrase or the function name), never the mask; the stored text and
the parser's reading of it (`PolicyExpressionAnalysis.parseStoredExpression`) are both checked. `md5`,
`sha1`, `sha256`, `length` or a number function over the bare column is refused: DuckDB casts the
column implicitly, and the cast of a `VARIANT` or `BIGNUM` value quotes it; so is a subscript whose
index is not a constant (DuckDB casts the index). The validator's denylist and subquery walk is
`PolicyAst.nodes`, so it sees every child (subscripts, lambda bodies, IN lists, CASE operands,
a call's ORDER BY or FILTER). A mask and a row predicate are both read whole (`WholeExpression`:
every token read, no comment, which takes in `//`, and no `#`), on create, update and manifest
import alike, and a stored one is validated again when it is signed to the node: a stored row
predicate the validator refuses is signed as a predicate that cannot bind (`NodeRowPolicy`, one
ERROR line naming the policy, never its text), so every read of a table it matches is refused and
nothing else; boot prints one stderr `WARN:` line per stored mask a create would refuse
(`StoredMaskReport`), naming the refused parts, never its text; such a mask is signed to the node as
a deny (`NodeColumnPolicy.ofEffective`), so its column is unreadable until it is rewritten.

## OPA authorization (per tenant)

`qodstate_tenant.acl_mode` (Liquibase `0044`, null = `QOD_ACL_MODE`, default `qod`) hands a tenant's data-access decisions to its own OPA server: pool access at handshake (gate 4 through `OpaPoolAccess`) and table and file access per statement, asked by the node decider (`AuthzDecider`, `OpaAuthorizer.decide`) on the objects DuckDB resolved, after the rules QoD always enforces: each access carries `kind`, `columns` and `via` (the outermost secure view it is read through), and `locations` lists the files already admitted, with the scope that admitted each (`OpaInput.decide`, `client.edge` `node`, never `statement.text`). The gateway sends OPA nothing per statement. QoD grant tables are ignored for that tenant; memberships are still sent as identity. Any mode other than exactly `qod` is OPA.
Fail closed: only a literal `result.allow == true` allows; `row_filter` / `masks` are rejected; an outage, timeout or >1 MiB body is `UNAVAILABLE`, never a permission error, and the client sees only `"OPA unreachable or returned an error (see the manager log)"` (`OpaAuthorizer.UnavailableMessage`, also the dry run's text for a non-superuser): the tenant admin picks the OPA URL, so the transport cause (host, port, status) goes to the manager's WARN log only, and `OpaClient.jdkPost` masks the bearer token in it. Superusers never reach OPA. Decisions cache for `QOD_OPA_CACHE_TTL_SEC` keyed on every input field; Rego changes never kill live sessions.
Config block `quack-flightsql.opa` (`QOD_ACL_MODE`, `QOD_OPA_URL`, `QOD_OPA_TIMEOUT_MS`, `QOD_OPA_CACHE_TTL_SEC`, `QOD_OPA_PRIVATE_HOSTS`); per tenant via `POST /api/tenant/setAcl` / `qod tenant set-acl` (token write-only, redacted in manifests). Dry run `qod tenant opa-test` (`POST /api/tenant/opaTest`, `OpaDryRun`): the handshake form asks the `connect` rule from the manager; the statement form (`--sql`, decision 25) runs one statement through `FlightSqlRouter.dryRun` on a node of the pool, as the named tenant user, under a `DecidePurpose.DryRun` context (`"purpose":"dryRun"` in the signed context, so it never shares a cached verdict), records the decider's outcome and the exact OPA input by nonce (`DryRunResults`, 5 min) and refuses the plan, so it never executes; it reports that input. It never wakes a pool: no routable node is `409 pool_not_running`. Other answers: `400 opa_mode_required` (tenant on QoD grants), `400 single_statement_required`, `400 refused_before_opa` (the gateway's or the node's refusal, or a superuser / system principal: a dry run runs only for a tenant user), `400 nothing_to_authorize`, `503 authz_unavailable`. Known limitation: filtered metadata still follows QoD grants, which OPA does not narrow, so an OPA tenant's user with no read-covering QoD grant gets empty DESCRIBE and SHOW TABLES answers and a refused SUMMARIZE (the gateway's rewrites read those listings), while one on the default built-ins sees every name. The starter policy in examples/opa covers `columns`, `via` and `locations`.
A tenant's own `opaUrl` is asked only at a host on public addresses or listed in `QOD_OPA_PRIVATE_HOSTS` (`TenantOpaGuard`, which shares `TenantHostGuard` with `TenantIssuerGuard`, see "Tenant sign-in" in .claude/rules/sign-in.md; a list of its own, as a host trusted for sign-in is not one tenants may post to). `TenantAcl.effectiveUrl` answers an `OpaUrl` saying who chose it (`byTenant`, also when it equals `QOD_OPA_URL`), and `OpaClient.jdkPost` sends a tenant's through the guard, under the same permits and the timeout; `QOD_OPA_URL` is never checked. A refusal is an OPA error like any other (fail closed), the reason at ERROR in the log once per host every 10 minutes.
Starter policy and operator guide: [examples/opa/](examples/opa/README.md). Design: docs/superpowers/specs/2026-10-01-opa-authorization-design.md.
