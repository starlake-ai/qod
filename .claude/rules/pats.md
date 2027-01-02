---
paths:
  - "src/main/scala/ai/starlake/quack/ondemand/auth/**"
  - "src/main/scala/ai/starlake/quack/ondemand/state/PatStore.scala"
  - "src/main/scala/ai/starlake/quack/ondemand/api/PatHandlers.scala"
  - "src/main/scala/ai/starlake/quack/edge/policy/SuperuserToken.scala"
  - "src/main/scala/ai/starlake/quack/edge/EdgeHandshake.scala"
  - "cli/src/qod_cli/pat_replace.py"
  - "ui/src/auth/**"
---

# Personal access tokens: FlightSQL, lifetimes, expiry warnings, scoped standing

**Personal access tokens on FlightSQL.** `EdgeHandshake` takes a `qod_pat_` credential, as the Bearer (the Arrow JDBC driver's `token=`) or as the Basic password with the user `token` or the owner's name (`EdgeHandshake.patTokenOf`, `decidePat`), before the external bearer chain. It resolves through `PatAuthenticator.resolve` (unknown, revoked, expired, a disabled owner: `invalid, revoked or expired token`). Only a tenant user's token: a tenant-less owner, or the `superuser` header, is refused (`PatNotTenant`), since nothing on the node checks a superuser. The owner's tenant binds (a `tenant` header naming another is `TenantForbidden`), the `pool` header picks the pool, `databases` / `pools` are checked there, and the token's `TokenRestriction` rides `AuthzRequest.restriction`, so `roles`, `verbCeiling` and `branchOnly` attenuate the effective set and reach the node's decide step. `dropAdmin` is not enforced by the node (`DecideContext` only forwards it to OPA); it matters for the SQL admin dialect, which a token session never uses: `FlightProducerImpl` passes `adminDispatch = patId.isEmpty` on every `router.execute`, as REST and MCP pass `false` (`RoutedExecutor.viaRouter`), so a claimed admin statement (`CREATE USER`, `GRANT`, `UNDROP TABLE`, ...) goes to the node like any statement. `tools`, `maxRows` and `stmtTimeoutMs` are only the routed executor's, so a token carrying one is refused (`TokenRestriction.flightSqlRefusal`). The session records the token (`ConnectionContext.Entry.patId`, `patLease`), ends no later than its effective expiry, reads the token again by id at most every `PatLifetime.RecheckSec` (10 s) before a statement (`PatLease` over `PatStore.recheck`: read-only, no `last_used_at` stamp), ends when that read finds it stopped (`ConnectionContext.statementEntry`: the statement gets the expired-session refusal, the next handshake `invalid, revoked or expired token`), and answers a read that fails with a retryable `UNAVAILABLE`, keeping the session, passes `patId` to every `router.execute` (history, audit, `killByPats`), and `ActiveStatementHandlers.killByPats`, which revocation runs here and over `qod_pat_kill`, drops it (`ConnectionContext.dropByPats`). The Quack front door builds its handshake without `patOf` and still refuses tokens. `qod sql` sends `QOD_TOKEN` as the password of `token` when no SQL password is set.

**Maximum token lifetime.** `PatLifetime` (`ondemand/auth/`) holds the rules: a token's maximum M
is the user's `pat_max_ttl_sec` (a tenant-less row takes none, `400 invalid_pat_ttl`), else the
tenant's, capped by `QOD_PAT_MAX_TTL_SEC` (`quack-on-demand.pat.maxTtlSec`, 0 none, boot refuses a
negative value and 1 to 3599, `BootPreflight.checkPatMaxTtl`, and prints the ceiling and its
source, `BootPreflight.patCeilingLine`), and never above `PatLifetime.MaxSec` (100 years: a larger
value is kept and acts as that); a stored value is at least 3600 or absent (`PatLifetime.valueError`,
the one check of REST, MCP and manifest import), and REST and MCP refuse a tenant or user value
above the ceiling, `400 pat_ttl_above_ceiling`. The effective expiry is the earlier of `expires_at` and
`chain_created_at + M`, computed in SQL by every `PatStore` read (`verify`, `list`, `findById`,
`recheck`), so a stopped token fails where it resolves and nothing is written to stop it;
`limitedBy` (`token`, `user`, `tenant`, `global`) says which bound wins. `chain_created_at` is set
on insert by the trigger `qod_pat_chain_created_at` (Liquibase `0069`) from the parent's, so a chain
shares one clock. A root token's requested expiry is clamped to the bound when at most
`PatLifetime.ClampSlack` (5 min) past it and refused `400 pat_ttl_exceeded` further, and one with
none gets the bound; a child is narrowed, never refused. `POST /api/tenant/setPatMaxTtl {tenant,
maxTtlSec, dryRun}` (`TenantHandlers`, `TenantScopeCheck`, no MCP tool, `qod tenant
set-pat-max-ttl`) answers `stops` (`PatStore.stoppedBy`, the tenant's live tokens the value would
stop) and `stopsCaller`; the write is audited `tenant.pat-max-ttl.set` under an actor and token id
resolved before it, as the write can stop the very token that made it. The user value rides
`user/create` / `user/update` (`patMaxTtlSec`, absent keeps, 0 clears; `qod user create|update
--pat-max-ttl`, `--clear-pat-max-ttl`) and MCP `create_user` / `update_user` (`pat_max_ttl_sec`);
whoami carries the caller's M (`patMaxTtlSec`, null for none or when it could not be read), which
the console's Access tokens form and Quick Connect (the shorter of 90 days and M) read. Manifests
carry both (export writes 0 for none; import keeps a value above the ceiling with one ERROR line,
as the ceiling caps it at use).

**Expiry warnings and Replace.** `PatLifetime.expiring` (less than min(7 days, a quarter of the
lifetime) left, the lifetime being the effective expiry minus the token's own `created_at`, not the
chain's) is the one rule of every channel; `worthWarning` (not revoked, a day of life, used in the
last 7 days) filters the email and the banner, and `stoppedByMaximum` means a maximum ended the
token before its own stored expiry (`PatRecord.storedExpiresAt`), not a natural end at the bound it
stored (`reportStopped`: both). `PatNotices.warnable` decides what the email and the banner may name
at all: tokens created from a sign-in (no parent) and not replaced (`PatNotices.replaced`: the owner
holds a newer live token of the same name, exact case, that ends later or never); disabled users'
tokens are never candidates (`PatStore.warningCandidates`, and Main's `patNoticesFor` for whoami).
`PatExpiryMailer` (`ondemand/auth/`, leader only) runs only with `QOD_SMTP_HOST` and a schedule that
is on: `BootPreflight.patExpirySchedule` reads `QOD_PAT_EXPIRY_MAIL_CRON`
(`quack-on-demand.pat.expiryMailCron`, default `0 8 * * *`) as `PatExpirySchedule.On`, or `Off` when
empty or matching no minute within a year (`CronExpr.next`), which never refuses boot; only a value
that does not parse does. Boot prints the state on one stdout line (`patExpiryLine`, which also says
off without SMTP). The job checks once a minute against `qodstate_scheduled_run`
(`ScheduledRunStore`, a plain JDBC connection per call, row `pat-expiry-mail`, created at the first
check it runs with that check's time), claims a due slot (`CronExpr.due` since the row's
`last_run_at`, so missed runs give one catch-up run) by compare-and-set, and warns what becomes
expiring before `CronExpr#next` (`PatLifetime.warnAt`), one email per user row with an address
(`PatExpiryMailer.plan`; a user with none is skipped and nothing of theirs claimed), naming each
token's name, id, effective expiry in UTC, what sets it and its last use, and
`qod auth pat replace <id>`, linking the console's Access tokens page only when
`QOD_PUBLIC_BASE_URL` is set (`PatExpiryMailer.compose`), never a token value or hash. A check is a
chain of `IO.blocking` steps: the slot claim, then, once claimed, the candidates read and one step
per user's email (its claims of `expiry_warned_for`, its send, its releases), so a shutdown waits
for at most one blocking step (the slot claim, the candidates read, or one user's email); a failure
anywhere in a user's step (a claim, the send) puts back that user's claimed tokens
(`releaseWarning`, each best effort) and the run goes on with the next user, logged at ERROR with
the user id, never the address (`MailText.withoutAddress`). A run that fails after claiming its slot
(reading the candidates) is logged at ERROR and that slot's run is lost, the next scheduled run
catching up; a check that fails before the claim is logged at WARN and retried the next minute.
whoami carries `expiringTokens` and `stoppedTokens` for a session, best effort (a failed read
answers empty lists); a token gets empty lists without a read (`byToken`: its `pat/list` shows only
children). The console banner (`TokenExpiryBanner`) reads them, read again after the Access tokens
page creates, revokes or deletes a token (`refreshTokenNotices`), and is dismissed in `localStorage`
until the next sign-in or sign-out. `pat/list` marks `expiring`. `PatTokenHeaders` puts
`X-QoD-Token-Id`, `-Expires` (only when the token has an expiry) and `-Expiring` on every answer a
guarded `/api` route or the guard gives a token (`Session.pat`, `ManagerServer.withTokenHeaders`),
including the guard's refusals of it and the 500 that tapir's default exception handler answers
inside the routes when a route's logic raises; and on every `/data/v1` answer after authentication
(`PatPrincipal.life`, `RestEdgeHandlers.respond`), including `RestAuth.admit`'s tenant and
`rest`-tool 403s and the 502 `upstream_error` that `RestEdgeHandlers.outcome` answers for an error
raised after authentication. None on `/mcp`, on an answer to a request no token authenticated (the
guard's 401; on `/data/v1` the 401, or the 502 when authentication itself raises), on an unmatched
path's 404, or on a 500 answered outside the routes: http4s' own on `/api`, for an error that
escapes the guard's `OptionT`, and `RestEdgeRoutes.respond`'s `handleError` 500 on `/data/v1`. The
CLI prints one stderr line per run (`rest._warn_if_expiring`). Replace is client-only
(`qod auth pat replace`, `cli/src/qod_cli/pat_replace.py`; the console's Replace,
`replaceFormValues` and `replaceAxis` in `ui/src/auth/patLifetime.ts`): list, create, optional
revoke, which cascades to the tokens made from the old one (both clients say how many,
`live_descendants` / `liveDescendantCount`). Both copy every `scope` setting, `branchOnly` included
(the form's "Writes only on a branch"), and keep an empty axis empty, so a Replace never widens; the
lifetime is the old listed expiry minus its creation, capped at whoami's `patMaxTtlSec`, or that
maximum when it had none. The CLI refuses a non-positive `--expires-in` before any request, revokes
after the create, quietly, so under `--json` stdout holds only the new token's document (notes on
stderr), and, signed in with a token, refuses an id that token's `pat/list` does not show.
`CronExpr` reads ranges and lists (day of week 0 to 6, Sunday 0), maintenance policies included.

**An admin's view of a user's tokens** (`POST /api/user/pat/list` `{userId}` and `revoke`
`{userId, id}`; `qod user pat list|revoke`; the console's Personal access tokens card of the admin
user view; no MCP tool). `TenantScopeCheck.rejectForUser`: a tenant admin reaches their own tenant's
users only, a superuser anyone's; a disabled user's tokens included. It never mints, deletes or
returns a token value. A revoke cascades, kills and broadcasts as the owner's own does
(`PatHandlers.afterRevoke`), audits `by=admin` with the user's tenant, and answers one
`404 not_found` for an unknown, another user's or an already revoked id (an unknown user is
`404 not_found` too). A PAT whose owner is the named user sees and revokes only its own subtree, as
on `/api/auth/pat`; one with an `RO` ceiling lists only (`ReadOnlyCeilingRoutes.ReadsByPost`). A
refused revoke or delete, the owner's or an admin's, is audited with the id it was sent only when
that has a token id's shape (`PatHandlers.isPatId`), as a pasted token would be stored otherwise.

**A superuser's scoped token in SQL** (`edge/policy/SuperuserToken`, asked by
`FlightSqlRouter.executeWith` ahead of the policy steps, so every REST and MCP statement passes it,
with the history and audit rows of any refusal). A node asks for no verdict on a superuser's
statement, so nothing there reads the token. With a ceiling of `RO`, and with `branchOnly` on a pool
that is no branch's, only a lone read runs (`FlightSqlRouter.repeatable`), and one calling no
superuser-only function (`function-classes.tsv`), nor `nextval`, `query`, `mysql_query` or
`mysql_execute`: `access denied: this token may only read`, or the `write_requires_branch` text. Any
other ceiling refuses a statement of a kind it does not cover, in a batch too (`RW` no DDL). It reads
the statement's text alone; `roles` narrows nothing, a superuser holding none. The system caller
carries no restriction, so it never meets it, and a tenant user's token is the node's to hold.

**What a scoped token keeps of its owner's standing** (GHSA-vg6c-5r7v-wqr8). No admin route and no
admin MCP tool holds a token to its `roles`, `databases`, `pools` or `branchOnly` axis or to a verb
ceiling of `RW` or `DDL`, so a token carrying one holds none of its owner's admin or platform
standing anywhere, as `dropAdmin` does (`TokenRestriction.dropsAdmin`, applied in
`PatAuthenticator.resolve`). `dropsAdmin` is written as what keeps the standing (the expiry,
`maxRows`, `stmtTimeoutMs`, `tools`, a ceiling in `KeepsAdminCeilings`: `RO`, which every route
honours, or `ALL`), so a new restriction axis drops it until it is added there on purpose. `tools` lists MCP tools and
`rest`, never an `/api` route, so a token restricted on it holds none on `/api`
(`dropsAdminOnApi`, `PatAuthenticator.resolveOnApi`) and keeps on MCP the admin tools it lists, as
`McpRoutes.mayUse` checks the axis per call. Two views of one token follow: `sessionOf` / `scopeOf` /
`isAdmin` / `platformCallerOf` (and `CredentialScopes.sessionOf` / `scopeOf`) are the API's, read by
the guard and every handler a non-admin reaches; `mcpSessionOf` / `CredentialScopes.mcpScopeOf` are
MCP's, wired into MCP's tools and into the handlers MCP shares that `/api` reaches only through
admin routes (`UserHandlers`' self guard, `FederatedSourceHandlers`, audit attribution), where the
guard refuses such a token and both views agree. A handler a non-admin reaches on `/api` must read
the API's view.
