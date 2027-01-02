---
paths:
  - "src/main/scala/ai/starlake/quack/spi/**"
  - "src/main/scala/ai/starlake/quack/ondemand/module/**"
  - "src/main/scala/ai/starlake/quack/ondemand/api/PlatformHandlers.scala"
  - "ui/src/modules/**"
  - "ui/src/nav/**"
---

# Manager module SPI, platform staff, console pages and links

## Manager module SPI (hosted-service plug-in)

`ai.starlake.quack.spi` defines `ManagerModule`: jars on the classpath declaring
`META-INF/services/ai.starlake.quack.spi.ManagerModule` are loaded at boot
(`ModuleLoader` in `ondemand/module/`), get their Liquibase changelog applied
(`qodhosted_*` tables on the control-plane DB), contribute Tapir endpoints /
public path prefixes / static SPA mounts to `ManagerServer`, receive async
`ManagerEvent`s (bounded lossy queues - freshness signals, not ledgers), and can
register HA-leader-gated recurring tasks. Zero-module boot is unchanged OSS
behavior. See docs/superpowers/specs/2026-07-18-manager-module-spi-design.md.

## Platform staff and console pages (issue #274)

A **staff** user is a `qodstate_user` row of kind `staff` with tenant NULL (a CHECK constraint,
`ck_qodstate_user_staff_tenantless`, in changeset `0061-platform-roles`, which the supervisor
checks first, `400 invalid_kind`). It holds platform roles, never tenant roles or groups. Three tables
(`0061`): `qodstate_platform_role` (names unique ignoring case, a `lower(name)` index),
`qodstate_platform_role_permission` and `qodstate_user_platform_role`, both cascading. A role
bundles permission names that manager modules declare, `<module name>.<rest>` over `[a-z0-9._]`;
the `platform.` prefix is reserved for core, which declares none, so a staff user can do nothing in
core that a non-admin cannot. A superuser stays tenant NULL + kind `admin` and holds every
permission implicitly. A stored permission no loaded module declares is kept, inert, and boot prints
one stderr `WARN:` line per such role and permission (`PlatformPermissionReport`). Superusers manage
it all (`403 superuser_required` otherwise): REST `GET /api/platform/permission/list`,
`GET /api/platform/role/list`, `POST /api/platform/role/create|update|delete`,
`GET /api/platform/staff/list`, and `user/create` / `user/update` with `kind: "staff"` and
`platformRoles` (omitted on update keeps the set, `[]` clears it, a kind change away from staff drops
it, `admin` to `staff` meets the `last_superuser` guard, and a `user/create` naming an existing
superuser with another kind is `409 name_taken`, nothing written, as the create upserts and would
otherwise demote it past that guard); CLI `qod platform permission list`,
`qod platform role list|create|update|delete`, `qod platform staff list`, `qod user create|update
--kind staff --platform-role NAME` / `--clear-platform-roles`; the console's Settings > Staff page.
No MCP tool (`McpCoverageSpec` exclusion).

**Resolution.** `PoolSupervisor.staffPrincipal(username)` reads the enabled tenant-less staff row and
its permissions through a cache (60 s, 10000 entries, served only under the policy generation it was
loaded in) cleared with the effective-set cache in `invalidateEffectiveCacheLocal`, so every RBAC or
user write, a peer's `qod_rbac` and the snapshot refresh drop it. `CredentialScopes`
(`ondemand/auth/`) is the one resolver from a credential (session JWT, then PAT) to its session and
scope, used by the guard, the handlers, whoami and `ManagerContext`: a staff session is checked
against its live row on every request, so it ends at once when the row stops qualifying (disabled,
deleted, no longer staff) although its JWT is still valid, and its scope is built from the row alone
(never superuser, no tenant, the row's permissions), never copied into the JWT. A staff PAT gets its
owner's permissions unless it has `dropAdmin`, which collapses it to none. Staff sign in through the
bare `/ui/` login (`LoginRealm.System`: password, or system OIDC under `identitySource=oidc`); a
tenant login never binds a staff row, and an identity holding an admin grant signs in as that admin.
The session's role is `staff`, `LoginResponse.staff` and whoami's `staff` / `permissions` say so.
Under system OIDC a staff user's QoD user name must equal the IdP's `preferred_username`: a row
matched only by verified email signs in, then every request answers 401, as the live check looks the
row up by name (it fails closed). Every other session is checked too, but only for whether its
account's rows are unchanged ("A session ends with its account" in .claude/rules/sessions.md): its scope
stays the one minted at login. Staff is read from a tenant-less row only: a session or PAT naming a tenant is never staff,
whatever its role or kind reads (`ManagerServer.isStaffSession`, `PatAuthenticator.sessionOf`).

**Guard.** `ManagerServer.apiKeyGuard` gives a staff session or PAT its own allowlist, everything
else `403 admin_required`: `StaffProfilePaths` (whoami, logout, the session's renewal, its own PATs; an explicit list, so
the S3, pool, usage, statement and undrop profile routes stay closed, and so does the Starlake SSO
ticket: staff hold no Starlake grant), `GET /api/console/pages` (`ConsolePagesPath`) and the
`staffPathPrefixes` modules declare, matched on whole decoded segments, never the joined path. On a
staff prefix the guard skips the URL tenant check for staff, so the module decides with
`PermissionCheck`. **A module route under a staff prefix that forgets its permission check is
therefore open to staff holding no permission and to every tenant admin**, since the guard admits
admins to every `/api` route.

**Data plane.** Staff have none. `PoolSupervisor.authorizeHandshakeDetailed`, the gate of every data
path, binds a tenant-less row only when its kind is `admin` and refuses any other as an unknown user
(PR #275), so a staff row is refused on FlightSQL, the native front door, MCP `run_sql` and the admin
REST SQL routes; `/mcp` refuses a tenant-less PAT whose owner is not `admin`
(`McpRoutes.admitsPat`, 401), and `RestAuth` refuses every tenant-less PAT on `/data/v1`. A staff
row therefore never reaches `AuthzDecider`, which is why the platform role tables carry no
policy-version trigger.

**SPI.** `ManagerModule` gains `permissions: List[PlatformPermission]`, `staffPathPrefixes` and
`consolePages: List[ConsolePage]`, all defaulted and read after `start()`.
`ModuleSurfaces.validate(modules, ModuleSurfaces.coreApiSegments)` runs in Main after
`moduleStart` and before the server is built, and its refusal aborts the boot naming the module and
the item. A module that declares any of the three needs a `[a-z0-9-]+` name, unique among such
modules, that is not a core `/api/<segment>` (`coreApiSegments`: every core endpoint's first segment
plus the reserved `platform` and `console`), since the guard trusts a staff prefix to cover only that
module's routes. Its permissions must be `<module name>.<rest>`, not `platform.`, declared once
across all modules; each staff prefix must lie under `/api/<module name>/`; each page id is
`[a-z0-9-]+`, once per module, its permission one the module declares, its bundle under one of the
module's own static mounts. Prefixes and bundles are checked segment by segment (plain segments over
`[A-Za-z0-9._-]`, none empty, `.` or `..`; a root mount covers no bundle). `ManagerContext` gains
`platformCallerOf: Option[String] => Option[PlatformCaller]` (stable SPI, in `spi/Platform.scala`
with `PermissionCheck.require`, `403 permission_required` naming the permission, and
`PlatformCaller.auditDetail(p)` for the module's audit row). It answers None for a tenant user or a
credential that does not resolve, and may answer `Some` with no permissions (a staff user whose roles
grant nothing): check `has`, never `isDefined`. It can read the database (a PAT, a cold staff cache),
so call it inside `IO.blocking`.

**Console pages.** `GET /api/console/pages` answers the pages whose permission the caller `has`
(`{pages: [{module, id, label, path, bundle}]}`, module load order then declaration order; a tenant
user gets none). The page route is `/ui/x/<module>/<id>` (`ModulePage`, `ui/src/modules/`). A
superuser sees a Platform section beside the rest of the nav; a staff user gets a staff layout,
the Platform section and Settings > Profile only, lands on their first page or on Profile when they
have none, and a route they cannot see redirects there. Console contract 1: the bundle exports
`qodConsoleContract = 1` and `mount(el, ctx)`, which returns its unmount function or a Promise of
it; `ctx` holds `contract`, `apiBase` (`/api`), `basePath`, `user` (`{username, superuser,
permissions}`), `subpath`, `onLocationChange(cb)`, `navigate(path)` (relative to `basePath`, never
leaving the page, or an absolute `/ui/...` path), `theme` (always `dark`: the console has no light
theme) and `onUnauthorized()`, which ends the session the way the console's Sign out does, under
OIDC a full IdP logout. The CSS tokens of `ui/src/styles.css` (`--bg`, `--bg-elev`, `--bg-card`,
`--border`, `--text`, `--text-mute`, `--text-soft`, `--accent`, `--accent-fg`, `--good`, `--warn`,
`--bad`, `--link`, `--shadow`, `--radius`, `--mono`, `--sans`) are the styling contract. A failed
import, another contract, a throwing mount or a mount returning no function shows an error panel
naming the module; each mount renders into an element of its own, so a slow mount the viewer left
cannot overwrite the next page. Full contract: the SPI design doc's "Console page contract 1".

**Console links.** `ManagerModule.consoleLinks: List[ConsoleLink]` (defaulted, read after
`start()`, in `spi/Platform.scala` with `ConsoleLinkAudience` `Tenant | Staff | Everyone`) adds
entries to the console sidebar that show one of the module's own pages (a tenant portal) inside the
console. `ModuleSurfaces.validate` checks each for every module, with or without a platform
surface: id `[a-z0-9-]+` once per module, a non-blank label, and an `href` that is an origin-relative
path of plain segments (a trailing `/` allowed) at or under one of the module's static mounts, a
root mount covering every path. The links ride the open `GET /api/config/client` (`consoleLinks`,
audience on the wire `tenant` / `staff` / `everyone`), so no guard change was needed and anyone can
read them: never a secret in a link, and the target page gates itself. The console
(`ui/src/nav/consoleLinks.ts`) puts them at the top of every layout's sidebar: a tenant admin or a
regular user sees `tenant` links, a staff user or a superuser `staff` links, everyone `everyone`
links; each opens a console panel at `/ui/link/<module>/<id>` (`ui/src/modules/LinkPanel.tsx`) that
frames the page in the content area, the sidebar kept; a link the session
may not see redirects to its landing page. The page is same-origin, so the session cookie rides, and
it must not forbid framing (no `X-Frame-Options` / `frame-ancestors` on the module's mount).
A link takes an optional `group: ConsoleLinkGroup` (`Top` by default, or `Audit`; wire `top` /
`audit`, `group` on each `consoleLinks` entry): `Audit` puts it under the Audit group, after its own
entries, so it shows to tenant admins on a deployment with telemetry like that group
(`groupedLinkItems` / `withGroupLinks` in `consoleLinks.ts`); the panel route serves it all the same.

**Manifest.** A top-level `platformRoles` section (`name`, `description`, `permissions`) and each
tenant-less user's `platformRoles`. Import upserts the listed roles by name, ignoring case, and
leaves unlisted roles in place; every tenant-less user the manifest lists gets exactly its listed
set (a non-staff row none). A staff user's role must be defined in the manifest's own
`platformRoles`, else the import is refused. An undeclared permission imports, inert.
Design: docs/superpowers/specs/2026-11-21-platform-staff-roles-console-pages-design.md.
