---
paths:
  - "ui/**"
  - "project/UiBuild.scala"
  - "src/main/scala/ai/starlake/quack/ondemand/ConsoleFiles.scala"
---

# The console: build, serving, Quick Connect

The UI is built into `src/main/resources/ui` by [project/UiBuild.scala](project/UiBuild.scala) as a resourceGenerator, so `sbt compile`/`sbt assembly` will run `npm ci` + `npm run build` automatically. `npm ci` runs when `ui/node_modules` holds no install or one older than `ui/package-lock.json` (npm's record of it, `node_modules/.package-lock.json`), so a pull or branch switch that changes the UI's dependencies installs them. There is no manual UI build step for a regular Scala compile.

`ConsoleFiles` serves the build. Vite names each file under `assets/` after its content, so a browser
keeps it for good, and `UiBuild` writes a `.gz` beside each, which goes to a browser that takes gzip;
`index.html` is asked for again each time. Each page is a file of its own, loaded when it is first
opened (`lazy` in `App.tsx`): import a new page that way, and a large library only from the pages that
use it, as `ConsoleFilesSpec` holds a first visit under 100 KB. A console left open over an upgrade
asks for files the new build does not have: `/ui/assets/` answers those `404`, never the page, and
`PageBoundary` then loads the console again when the manager serves another build
(`reloadOnUpgrade.ts`), else says why the page could not be shown.

**Quick Connect** (`/ui/connect`, `ui/src/pages/QuickConnect.tsx`, `ui/src/components/ConnectCard.tsx`,
pure helpers in `ui/src/connect/quickConnect.ts` and `ui/src/nav/quickConnectNav.ts`): the first
sidebar entry, above the module links, of a tenant admin and a tenant user (`QUICK_CONNECT_NAV`,
rules `notStaff` and `notSuperuser`), and their landing: the profile layout's catch-all and the
admin layout's bare `/` (with or without `?tenant=`) and unknown paths go there (`adminCatchAll`;
old bookmarks still map through `legacyRedirect`); a superuser keeps the dashboard and staff their
first page. While MCP OAuth is on, a chat client card comes first ("MCP OAuth for chat clients" in .claude/rules/mcp-oauth.md
above). Then one card: a database select (always shown; `name (N tables)`, `(1 table)`, `(no tables
yet)`, the bare name when the count is unknown or -1; branches hidden), read from
`/api/database/list` for a tenant admin and `/api/profile/databases` for anyone else; a pool select
of that database's pools from `/api/profile/pools` (a database change selects its first pool);
a Token select: New token (the default) or one of the caller's own PATs (`/api/auth/pat/list`)
that `usableTokens` keeps, neither revoked nor expired and not restricted away from the database or
the pool, newest first, `(read only)` after a `verbCeiling: 'RO'` one. An existing token's secret was
shown only once, so its setups carry `TOKEN_PLACEHOLDER` (`<YOUR_TOKEN>`) and a note saying to
replace it; its own ceiling drives the dbt read-only note. For a new token: a required Name, which
`tokenNameTaken` refuses when any listed token of the caller holds it (trimmed, case-insensitive,
dead ones included, since the Access tokens page lists them until deleted; the check is the UI's
alone, the server accepts duplicates), and
Read only (default, `verbCeiling: 'RO'`) or Read and write; Create token mints one PAT scoped to
the database under that name, expiring in the shorter of 90 days and the caller's maximum token
lifetime (whoami's `patMaxTtlSec`), `dropAdmin: true`, then adds it to the page's
list (`createdEntry`) without reading the list again and clears the name. Changing the database,
the access or the token pick hides the new token; changing the pool only updates the setups
(`ConnectTabs` with a fixed `pool`, and the dbt read-only note), and drops a pick the new pool
does not allow. A "Manage
access tokens" link opens Profile > Access tokens. Beside the MCP, Python, JDBC, dbt and CLI tabs,
ODBC carries the token as the password of the user `token`, and DuckDB (shown only while the native
front door is on) takes the user's name and password, as the front door refuses personal access
tokens. `useQuickConnect` holds the page's state. A pool page's Connections tab (`PoolConnectPanel`)
shows only how to connect to that pool, its database and pool fixed, and creates nothing: a tenant
admin gets every tab with `<YOUR_TOKEN>` in place of the token and the "Manage access tokens" link;
a superuser, whose token FlightSQL refuses, gets the Python, JDBC and ODBC setups, and DuckDB while
the front door is on, with `<user>` / `<password>` and `superuser=true`.
