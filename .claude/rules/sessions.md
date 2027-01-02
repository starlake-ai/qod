---
paths:
  - "src/main/scala/ai/starlake/quack/ondemand/api/{SessionTokenStore,AuthHandlers,ProfileHandlers}*.scala"
  - "src/main/scala/ai/starlake/quack/ondemand/auth/**"
  - "src/main/scala/ai/starlake/quack/ondemand/ManagerServer.scala"
  - "src/main/scala/ai/starlake/quack/ondemand/state/SessionSecretStore.scala"
  - "ui/src/auth/**"
---

# Session model, profile sessions, the account standing check

## Session model - JWT in HttpOnly cookie

`SessionTokenStore` is a stateless JWT signer/verifier (HS256, secret from `manager.auth.management.sessionJwtSecret`). `mintWithScope` returns the compact JWT; `get` parses + verifies + reconstructs the `Session` from claims. Revocation: bounded in-process jti denylist (lost on restart; the documented trade-off for going stateless).

On the wire:
- `AuthHandlers.login` returns the session's canonical JWT in the JSON body (`LoginResponse.token`, for the CLI and scripts, which send it as `X-API-Key`) AND its browser form as `Set-Cookie: qod_session=<jwt>; HttpOnly; Secure; SameSite=Lax; Path=/api`, with no `Max-Age`, so the browser drops it when it closes (unless it restores its session, as Chrome's "Continue where you left off" does).
- `ManagerServer.apiKeyGuard` admits a session or a live PAT and nothing else, on the `X-API-Key` header (CLI, scripts; the name is historical) OR the `qod_session` cookie (browser), plus `Authorization: Bearer` on `/api/scim/**`. `/mcp`, outside the guard, admits only a live PAT as `Authorization: Bearer`, or, while MCP OAuth is on, an OAuth access token on the MCP URL its grant names ("MCP OAuth for chat clients" in .claude/rules/mcp-oauth.md); sessions are refused there.
- UI does not stash a token in localStorage; fetch's same-origin credentials policy auto-attaches the cookie.

**A session ends with its account** (GHSA-4wr4-7rgg-v3fj). A session token carries `account` (the
user name of the `qodstate_user` rows its rights come from: the login's own name, or the verified
email that matched, `UserGrant.matchedEmail`) and `standing` (16 hex of a SHA-256 over those rows'
id, tenant, kind and password hash). The rows are `AccountStanding.rowsOf`: the tenant-less one for a
superuser or staff, one per managed tenant for an admin, else the user's own. `AccountStanding.holds`
compares it with the rows on every use, so a session ends when one of them is locked, deleted,
created again, promoted, demoted or given another password, by any writer, a manifest import or
`qod admin reset-password` included; unlocking makes an unexpired one good again. Roles, groups,
grants and the email are not in it. A token with neither claim (minted before 0.20.0) never holds.
The digest is served from memory for 5 s under the policy generation (`PolicyVersionCache`), and a
mismatch reads the rows again before it refuses. A user's own password change or reset moves no
generation: `AccountStanding.invalidateAll` covers it on the replica that served it, and the others
follow within 5 s. `CredentialScopes` applies it for the guard, the handlers, whoami, refresh, the
SSO ticket, modules (`ManagerContext`), and both SQL front doors through `lookupResult`, where an
ended session reads `Revoked`, never `Invalid`: with `JWT_SECRET_KEY` equal
to the session secret (the Starflow pairing) an `Invalid` one would go on to the bearer chain, which
takes its signature. Never read `SessionTokenStore.get` for authority: it knows signature, expiry and
logout only. Rows that cannot be read are neither a yes nor a no: `503 auth_unavailable` on REST,
`UNAVAILABLE` on the SQL doors. A password login reads its rows before it checks the password
(`AuthHandlers.readBefore`), so a reset that lands meanwhile ends the session it opens. A login whose
account has no enabled row (a custom `QOD_AUTH_DB_*_QUERY` over another table) is `403
not_provisioned`, and a lock or a new password in such a table ends nothing: only `qodstate_user` is
read. Under `identitySource=oidc` a password login stands on the rows that gave its rights, not on
the one whose password it checked when they differ. Every password write makes a new hash, so a SCIM
PUT or a manifest import that repeats a plain password ends that user's sessions each time. Signing
out needs no live check (`ManagerServer`, `signingOut`): any session token of this manager is
denylisted, or an ended one would be good again after an unlock. Personal access tokens take no part: `PatAuthenticator` reads their owner's row.

Cookie attributes are configurable: `sessionCookieSecure` (env `QOD_SESSION_COOKIE_SECURE`, default `true`), `sessionCookiePath` (env `QOD_SESSION_COOKIE_PATH`, default `/api` -- override behind a path-rewriting reverse proxy). **Lifetime and the idle timeout.** A session lives at most `QOD_SESSION_MAX_LIFETIME_SEC` (`sessionMaxLifetimeSec`, 8 h; formerly `QOD_SESSION_IDLE_TTL_SEC`, which `checkRetiredSettings` now refuses when non-blank, since ignoring a shortened lifetime would lengthen every session) from its login, the `auth_time` claim. `mintWithScope` answers the canonical token, whose `exp` is that deadline: the login body's, and the one `ssoTicket` hands Starlake. The cookie holds `SessionTokenStore.browserToken` of it: the same claims and jti, `exp` at most `QOD_SESSION_BROWSER_IDLE_SEC` (default 1800, 0 off) away and never past the absolute deadline. The console renews it through `POST /api/auth/refresh` (cookie only, `AuthHandlers.refresh`, through `liveSession` like whoami, not audited; on the profile and staff allowlists), at most once a minute and only on the user's own input (`ui/src/auth/idleSession.ts`: pointer, keyboard, wheel, touch, scroll, and input inside a same-origin framed console link), never on a request a page makes by itself, so a page that polls keeps no unattended session alive; at the deadline it asks whoami (`expiresInSec`), since another tab may have renewed the shared cookie, and on a 401 returns to the login form with a notice. An OIDC console then redirects to its identity provider, whose own session may sign the user straight back in. `SessionTokenStore.canonical` maps any form back to the canonical token byte for byte (HS256 over claims built in one order), so Starlake's back-channel logout, which names a session by its token's SHA-256, gets the hash of the canonical form whichever form the logout presented. `revoke` denylists the jti until the absolute deadline, not the presented form's `exp`, so a logout ends every form. A `qod login` token is the canonical one and has no idle timeout. The secret is resolved by `BootPreflight.withSessionSecret` (over `SessionSecretStore`, `ondemand/state/`) right after the Liquibase apply and before anything reads it: a non-empty (after trim) `QOD_SESSION_JWT_SECRET` wins, is used as given and is never written to the database; otherwise the first boot generates one and stores it in `qodstate_boot_secret` (Liquibase `0049`, row `session_jwt`; Postgres generates the value, 96 hex digits from three `gen_random_uuid()`, at least as strong as `SessionTokenStore.randomSecret()`, so it never travels as a bind parameter that statement logging would record), and every later boot and every HA replica reads it (`INSERT ... ON CONFLICT (name) DO NOTHING` then `SELECT`, so replicas booting together converge on one value). Sessions and password-reset links therefore survive restarts. While a value is configured the stored row is left untouched, so removing the env falls back to it. Boot prints one line naming the source (`from QOD_SESSION_JWT_SECRET (quack-on-demand.auth.management.sessionJwtSecret)`, `generated and stored in the control plane`, `stored in the control plane`), never the value (println, not the logger, so the default ERROR level can't swallow it); `/api/config` shows the configured key only as `(set)` / `(unset)`, and neither manifest export nor telemetry reads the table. Every consumer takes the resolved `mgrCfg`: `SessionTokenStore`, `ResetTokenStore`, the management `OidcStateCodec` and `SqlTokenOidcService`. Rotation: change `QOD_SESSION_JWT_SECRET`, or, for the stored one, `DELETE FROM qodstate_boot_secret WHERE name = 'session_jwt'` and restart every replica; either way every session and outstanding reset link dies. Set a value only when another service verifies the sessions: Starflow (`qod start --with-starflow` generates one into the profile, Compose's `SESSION_JWT_SECRET` feeds both `QOD_SESSION_JWT_SECRET` and the `JWT_SECRET_KEY` bearer provider). **Trust boundary (read is not write):** a writer of the control-plane database (the Postgres admin, or anyone holding the control-plane login, nodes that inherit it included) gains nothing new, since it can already rewrite `qodstate_user`. A read-only holder (a `pg_dump` backup, a snapshot, a read replica, a SELECT-only role) now also gets the management plane: on an install with no `QOD_SESSION_JWT_SECRET` it can forge a superuser session. That comes on top of the credentials the same database already stores, among them: each tenant-db's catalog `pgPassword` and duckdb-file `encryptionKey` (`qodstate_tenant_db.metastore_params`), its object-store keys (`object_store_params`), inline federation secrets (`qodstate_federated_secret.value`), the node-key secret (`qodstate_node_authz`), the manager's bearer to each node's `/quack` endpoint (`qodstate_node.token`), tenant OIDC client secrets (`qodstate_tenant.auth_client_secret`), tenant OPA tokens (`qodstate_tenant.opa_token`), each user's own S3 keys (`qodstate_user_s3_credential.secret_access_key`, `session_token`) and each tenant's export destination keys (`qodstate_export_destination.secret_access_key`). Protect control-plane backups and replicas like the secret itself; when they are less trusted than the manager, pin `QOD_SESSION_JWT_SECRET` from an external secret store: nothing is persisted then, and backups never carry it.

Forced password change: `qodstate_user.must_change_password` (set via `mustChangePassword`
on `user/create` / `user/update`) makes `DatabaseAuthenticator` refuse the password on BOTH
the REST login (401 `password_change_required`) and the FlightSQL handshake, until the user
swaps it through the public pre-session `POST /api/auth/change-password` (current password
is the credential; new must differ; clears the flag). The auth queries MUST project
`(password_hash, kind, enabled, must_change_password)` - a shorter custom
`QOD_AUTH_DB_SYSTEM_QUERY` / `QOD_AUTH_DB_TENANT_QUERY` fails boot and every login.

**Regular-user profile sessions.** The manager UI is not admin-exclusive: a tenant-scoped
`kind=user` principal can log in through their tenant, by password or through the tenant's own
OIDC SSO (the blank/system login, by password or system OIDC, serves only tenant-scoped admins,
superusers and staff). `AuthHandlers.mintSessionFor` accepts a `Tenant(t)` login from any
principal holding a row on `t`, not just an admin, and mints a non-admin, profile-only
session (`LoginResponse.admin = false`), named by the row that matched and not by the token's user
name (a verified email can match a row of another name), since the usage, statement and token routes find
the caller by (`profile.tenant`, `profile.username`). An admin's session keeps the token's name, so those
routes miss a row of another name; `ProfileCaller` (exports, S3 credentials, MCP's OAuth grants) reads the
account the session stands on and finds it. `ManagerServer.apiKeyGuard` demotes such sessions (and
a non-admin's PATs) to a fixed allowlist (`isProfileApi`: `/api/auth/whoami`,
`/api/auth/logout`, `/api/auth/refresh`, `/api/profile/usage`, `/api/profile/statements`, `/api/profile/pools`,
`/api/profile/databases`, the caller's own `/api/auth/pat/{create,list,revoke,delete}`, their own S3 credentials
`/api/profile/s3/{list,add,remove}`, their own OAuth grants of MCP `/api/profile/apps/{list,revoke}`,
their own query exports `/api/export/{start,get,list,cancel,link,open,destinations}`,
and `/api/auth/sso/ticket` when the Starlake integration is on; `isBranchApi`: `POST /api/branch/{create,propose,discard}` and the `GET`s
`/api/branch/tenant/<t>/database/<d>/branches[/<b>[/changes|/diff|/schema-diff]]`, matched on method and
whole segments, never a prefix, which also skip the guard's URL-tenant check since `BranchHandlers.gate`
decides) and answers `403 admin_required` on everything else; the UI mounts
only Quick Connect (`/connect`, their landing) and the Profile sections for them.
`GET /api/profile/pools` (`qod profile pools`) answers
`{"pools":[{"tenant":...,"tenantDb":...,"pool":...,"status":...}]}` (the field names and
`status` values of `/api/pool/list`, `ready`, `disabled` or `blocked`, nothing else) for the pools of the
caller's tenants (every tenant for a superuser) that it may connect to, each decided by the
FlightSQL handshake's own `PoolSupervisor.authorizeHandshakeDetailed` for the request
`ExecCaller.authzRequest` builds, and narrowed by a PAT's `databases` / `pools`; a denied
pool is omitted, and an unavailable decision (the tenant's OPA unreachable) answers
`503 authz_unavailable`. Starflow lists pools through it with the user's own session (a
starlake-api change), so it holds no QoD credential of its own.
`GET /api/profile/databases` (`qod profile databases`) answers
`{"databases":[{"tenant":...,"tenantDb":...,"tableCount":...,"branchOf":...}]}`: the databases of
exactly the pools `/api/profile/pools` lists (`ProfileHandlers.connectable`, one decision for both),
each once, so a database the caller holds no pool grant on is never named; `tableCount` is the
database list's (`TenantDbHandlers.tableCountFor`, read only for the listed rows), `branchOf` the
parent's id on a branch (`TenantDbResponse` carries it too). It exists for Quick Connect, since a tenant
user cannot read `/api/database/list`.
