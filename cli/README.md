# qod: Quack on Demand

**The open-source, agent-safe data plane for DuckDB and DuckLake.** Turn DuckDB into a server for your whole team, with row-level security and column masking. BI tools, Python and AI agents can connect to it.

```bash
uvx qod@latest serve --demo          # try it, with sample data
uvx qod@latest serve ./sales.duckdb  # serve your own
```

On an Intel Mac, [use Docker](https://github.com/starlake-ai/qod#try-it).

![In one DuckDB session, the admin's query shows customers from several segments with their phone numbers. The same query run as alice returns only BUILDING customers, with phone numbers masked.](https://raw.githubusercontent.com/starlake-ai/qod/main/assets/readme/demo.gif)

[GitHub](https://github.com/starlake-ai/qod) · [Quickstart](https://docs.starlake.ai/qod/getting-started/quickstart) · [Docs](https://docs.starlake.ai/qod) · [Discord](https://discord.gg/rmNHUsJMxK)

This package is the `qod` command. It starts Quack on Demand, administers it (tenants, databases, pools, access rules, audit) and runs SQL on it with `qod sql`.

## Install

With [uv](https://docs.astral.sh/uv/), `uvx qod@latest` runs it without installing. To install it:

```bash
pip install qod
```

`qod-cli`, the original name, remains as a [compatibility alias](https://github.com/starlake-ai/qod/tree/main/cli/shim-qod-cli). To work on the CLI, run `pip install -e 'cli[dev]'` from the root of a checkout.

When a newer `qod` is on PyPI, commands run in a terminal print a one-line note on
stderr with the upgrade command for the way qod was installed (`uvx qod@latest`,
`uv tool upgrade qod`, `pipx upgrade qod` or `<python> -m pip install --upgrade qod`).
PyPI is asked at most once a day, and a failed attempt (no internet access) is
silent and cached too. Set `QOD_NO_UPDATE_CHECK=1` to turn the check off.

## Demo

`qod serve --demo` runs the self-contained manager demo (embedded Postgres, seeded
TPC-H sample, RLS/CLS showcase) without any local checkout: it downloads the
manager jar for the latest release from GitHub Releases (falling back to the
release stamped into the CLI build when the lookup fails and a cached jar
exists), verifies it against the published sha256, caches it under the user
cache dir, and launches QoD with the required settings. If no Java 25+ is
found it downloads a cached Temurin 25 JRE (the Microsoft Build of OpenJDK 25 on
Windows on ARM, which Temurin 25 does not cover; announced, never prompted).
`--jar <path>` runs a local jar instead; `--version X.Y.Z`
pins a different release; extra arguments are passed through to the jar's
demo subcommand. To serve your own data instead (persistent, secure defaults,
no external Postgres), use `qod serve <target>`.

## Serve your own data

`qod serve <target>` takes a `.duckdb` file, a parquet or csv file, a directory
of them, a quoted glob or a remote prefix. In a directory, each file and each
subdirectory becomes a view. A subdirectory's view reads its parquet or its csv
files at any depth. One holding both is served as parquet, with a warning that
names a csv file left out. It also warns about parquet files it reads under a
name starting with `.` or `_` (`_temporary/`, `_delta_log/`), other than a
partition such as `_year=2024/`, and about a subdirectory it cannot read. Never
delete a `_delta_log/`: the Delta table needs it. Serve that table's data files
with `--table` instead.

Without `--name`, a glob is named after its pattern: `'lake/sales_*.parquet'` is
`sales`, `'lake/*.parquet'` is `lake`. A path that exists is always taken as a
path, even with `[` or `*` in its name.

A pool serves one database, and the default pool is `bi`: give a second target
its own, `qod serve ./other.duckdb --pool other`.

If a manager already runs on the port, `qod serve` adds your data to it. If
another program answers there, it stops with an error.

## Run a manager

`qod start` boots a real manager against your own Postgres (pointed at by
`QOD_PG_HOST` / `QOD_PG_PORT` / `QOD_PG_USER` / `QOD_PG_PASSWORD`) with the
same provisioning as the demo, plus the libduckdb native client. It honors
the `scripts/run-jar.sh` env-var surface: `QOD_VERSION` (release pin or
`latest`), `JAVA_BIN`, `JAVA_OPTS`, `JAR_CACHE_DIR`, `DUCKDB_VERSION`,
`DUCKDB_CACHE_DIR`, the `LOAD_TPCH` / `LOAD_TPCDS` / `LOAD_SSB` / `LOAD_TPC`
benchmark seeders, `DEMO=full|minimal`, and `NUKE=1`. The duckdb CLI and
libduckdb are cached per release under the platform user cache dir
(`qod/duckdb/<version>/{bin,lib}`, the `DUCKDB_CACHE_DIR` layout), and the
manager is handed that cache through `DUCKDB_CACHE_DIR`. State (DuckLake data,
TLS certs) anchors under the platform user data dir. `qod stop` finds the
running manager by its ports and tears it and its nodes down (SIGTERM, then
SIGKILL after `FORCE_AFTER` seconds).

### Configure `qod start` once with `qod setup`

Run `qod setup` before your first `qod start` so you don't have to export
the same env vars every time. With no flags on a terminal it prompts for
Postgres coordinates, admin credentials and the auth/TLS toggles, and writes
them to the CLI config file (same file/path as
the connection profiles below, under a separate `[start]` table - see
`qod setup --help`):

```bash
qod setup                                    # guided prompts
qod setup --pg-host db.internal --pg-password hunter2 --no-tls --non-interactive
qod setup --set QOD_MIN_PORT=21900           # any other QOD_*/PROXY_* var
qod setup --show                             # inspect what is stored (secrets redacted)
qod setup --unset QOD_API_KEY --non-interactive  # the fix qod start / qod serve suggest for a stored key
```

`qod start` merges this file UNDER the real process env, so an actual shell
`export QOD_PG_HOST=...` still wins - `qod setup` only fills in what you
haven't exported. `qod serve --demo` (and its deprecated alias `qod start --demo`) ignores it:
the demo is intentionally self-contained (embedded ephemeral Postgres), so a
stored external-Postgres config would be surprising there.

The manager has no static API key: `qod start` and `qod serve` (with or without
`--demo`) refuse to launch while `QOD_API_KEY` is set in your shell or stored in
this `[start]` table, and the message says which. `unset QOD_API_KEY`, or drop a
stored one with the last `qod setup` line above.

## Quick start

```bash
qod login --url http://localhost:20900 --username admin
qod tenant list
qod sql "SELECT 1" --tenant acme --pool bi
```

`qod login` prompts for the password (it is never a command-line flag, so it
never lands in shell history), mints a session, and stores the session token
plus the edge host/port/TLS settings in the active profile - one login
configures both the REST plane and the SQL plane.

For CI and scripts, `qod login --password-stdin` reads the password from the
first line of stdin instead of prompting (no flag or env var ever carries a
password):

```bash
printf '%s\n' "$QOD_CI_PASSWORD" | qod login --url https://qod.example.com --username ci-bot --password-stdin
```

Or skip the login: set `QOD_TOKEN` to a personal access token, minted once from a
session with `qod auth pat create --name ci` (it is printed once). There is no
static API key; a 401 says "run qod login, or set QOD_TOKEN to a personal access
token".

## Configuration

Settings resolve in this order for every field, highest priority first:

1. Command-line flag (e.g. `--tenant`, `--url`)
2. `QOD_*` environment variable
3. Value saved in the active profile
4. Built-in default

Profiles are named sections in a TOML file at `~/.qod/config.toml` on every
platform (`%USERPROFILE%\.qod\config.toml` on Windows). A file left at the
former platform config directory (`~/.config/qod`, `~/Library/Application
Support/qod`, `%APPDATA%\qod`) is moved there on first use.
`QOD_CONFIG_FILE` overrides the full path. The file is written with mode
0600 because it can hold a session token and an opt-in SQL password. Select
a profile with `--profile NAME` or `QOD_PROFILE`; the default profile is
named `default`.

`QOD_DATA_DIR` moves the durable state (embedded Postgres, DuckLake data,
certificates) away from the platform user data dir; with `QOD_CONFIG_FILE` it
gives a fully separate install.

The embedded Postgres of `qod serve` is PostgreSQL 18. A data folder that an
earlier release made with PostgreSQL 14 is moved at its first start, once, and
the old one is kept beside it as `pgdata-14`: delete it once you are satisfied,
as it holds passwords and keys. The move needs free disk for a second copy plus
512 MB, and downloads the PostgreSQL 14 programs (27 to 97 MB), deleted
afterwards. Without network access, or on a Linux with a glibc older than 2.34,
set `QOD_PG14_BIN` to the `bin` folder of a PostgreSQL 14 you installed.

| Setting | Env var | Default | Notes |
|---|---|---|---|
| `manager_url` | `QOD_MANAGER_URL` | `http://localhost:20900` | REST plane base URL. |
| `token` | `QOD_TOKEN` | `""` | The only credential, sent as `X-API-Key`: the session `qod login` writes, or a personal access token (`qod auth pat create`), usually through `QOD_TOKEN`. |
| `edge_host` | `QOD_HOST` | `localhost` | FlightSQL edge host. |
| `edge_port` | `QOD_PORT` | `31338` | FlightSQL edge port. |
| `edge_tls` | `QOD_TLS` | `true` | TLS to the edge. |
| `edge_tls_verify` | `QOD_TLS_VERIFY` | `false` | Verify the edge TLS cert; off by default since the edge ships a self-signed cert. |
| `tenant` | `QOD_TENANT` | `""` | Default tenant for `qod sql`. |
| `pool` | `QOD_POOL` | `""` | Default pool for `qod sql`. |
| `sql_user` | `QOD_USER` | `""` | FlightSQL username; set by `qod login`. |
| `sql_password` | `QOD_PASSWORD` | `""` | FlightSQL password; opt-in storage, see "SQL plane" below. |
| `superuser` | `QOD_SUPERUSER` | `false` | Send the superuser call header on `qod sql`. `qod login` sets it from the login's answer. |

## Command reference

Output columns below are one-line purposes; run `qod <noun> <verb> --help`
for the full flag list of any command.

### Top level

| Command | Purpose |
|---|---|
| `qod login` | Mint a session, store it and the edge settings in the active profile (`--password-stdin` reads the password from stdin, for CI). |
| `qod logout` | Revoke the current session token. |
| `qod whoami` | Verify the current session. |
| `qod health` | Liveness plus pool/node counts (open endpoint). |
| `qod usage` | Usage accounting rollups. |
| `qod sql` | Run SQL against the FlightSQL edge; one-shot or interactive REPL. |

### auth - mode discovery, self-service password change, personal access tokens

| Verb | Purpose |
|---|---|
| `mode` | Show the auth mode (db or oidc) the manager expects. |
| `change-password` | Change your own password (works pre-login; prompts for current and new). |
| `forgot-password` | Request a password-reset link (always answers 200; account existence stays hidden). |
| `reset-password` | Redeem a single-use reset link token and set a new password (prompts for both). |
| `pat create` | Mint a personal access token (printed once); scope flags narrow it below your own grants. |
| `pat list` | List your PATs (never shows token values). |
| `pat revoke` | Revoke a PAT immediately. |
| `pat delete` | Delete a revoked or expired PAT from the listing. |

### config - server-published configuration

| Verb | Purpose |
|---|---|
| `client` | Edge host/port/TLS for client bootstrapping (open endpoint). |
| `server` | Effective manager configuration. |

### tenant - tenant CRUD

| Verb | Purpose |
|---|---|
| `list` | List tenants. |
| `create` | Create a tenant. |
| `delete` | Delete a tenant (must have no pools). |
| `set-disabled` | Enable or disable a tenant. |
| `set-auth` | Change a tenant's auth provider/config; the write-only OIDC client secret comes from `--client-secret-prompt` or `--client-secret-stdin` (never argv), `--clear-client-secret` removes it (at most one of the three), and adding or changing a `clientSecretRef` needs a superuser. |

### database - tenant databases (DuckLake catalogs)

| Verb | Purpose |
|---|---|
| `list` | List databases for a tenant. |
| `create` | Create a tenant database. |
| `update` | Update a tenant database's metastore/object-store/init settings. |
| `delete` | Delete a tenant database. |

### pool - pool lifecycle and pool-level access grants

| Verb | Purpose |
|---|---|
| `list` | List pools. |
| `create` | Create a pool. |
| `scale` | Change a pool's target size and role distribution. |
| `stop` | Stop a pool's nodes. |
| `delete` | Delete a pool. |
| `set-disabled` | Enable or disable a pool. |
| `set-resources` | Set CPU/memory requests for a pool's nodes. |
| `set-pod-template` | Set the Kubernetes pod template YAML for a pool. |
| `permission list` | List pool access grants. |
| `permission grant` | Grant pool access to a user or group. |
| `permission revoke` | Revoke a pool access grant. |

### node - node lifecycle and statement inspection

| Verb | Purpose |
|---|---|
| `quarantine` | Take a node out of routing rotation. |
| `unquarantine` | Return a node to routing rotation. |
| `restart` | Restart a node. |
| `set-max-concurrent` | Set a node's max concurrent statement limit. |
| `statements` | Recent statement history, newest first. |
| `active-statements` | Currently running statements. |

### statement - statement control

| Verb | Purpose |
|---|---|
| `kill` | Kill a running statement by id. |

### user - user principals

| Verb | Purpose |
|---|---|
| `list` | List users. |
| `create` | Create a user (tenant-scoped, or `--superuser` for tenant-less); `--email` for password-reset links. |
| `update` | Update a user's tenant, password, role, or email. |
| `delete` | Delete a user. |
| `effective` | Closure of roles, groups, table permissions, and pool grants. |

### role - roles, table permissions, and row/column policies

| Verb | Purpose |
|---|---|
| `list` | List roles for a tenant. |
| `create` | Create a role. |
| `delete` | Delete a role. |
| `permission list` | List table permissions attached to a role. |
| `permission grant` | Grant a table permission to a role. |
| `permission revoke` | Revoke a table permission from a role. |
| `row-policy list` | List row-level security predicates on a role. |
| `row-policy create` | Add a named row-level security predicate (`--name`; `--command` `ALL`, the default, or `SELECT`, which today both filter reads). `--command INSERT`, `UPDATE` or `DELETE` and `--with-check-sql` are refused until governed writes ship. |
| `row-policy update` | Change a row policy's predicate (`--predicate-sql`), name (`--name`) or role (`--role-id`); `--with-check-sql` is refused until governed writes ship. |
| `row-policy delete` | Delete a row-level security predicate. |
| `column-policy list` | List column-level security policies on a role. |
| `column-policy create` | Add a column-level security policy. |
| `column-policy update` | Update a column-level security policy. |
| `column-policy delete` | Delete a column-level security policy. |

### group - groups

| Verb | Purpose |
|---|---|
| `list` | List groups for a tenant. |
| `create` | Create a group. |
| `delete` | Delete a group. |

### membership - RBAC membership edges

| Verb | Purpose |
|---|---|
| `user-role add` | Add a user to a role. |
| `user-role remove` | Remove a user from a role. |
| `user-group add` | Add a user to a group. |
| `user-group remove` | Remove a user from a group. |
| `group-role add` | Add a role to a group. |
| `group-role remove` | Remove a role from a group. |
| `group-role list` | List roles held by a group. |

### catalog - DuckLake catalog browsing, time travel, and recovery

| Verb | Purpose |
|---|---|
| `schemas` | List schemas in a tenant database. |
| `tables` | List tables in a schema. |
| `describe` | Describe a table's columns, optionally as of a snapshot/tag/timestamp. |
| `snapshots` | List snapshots for a tenant database, optionally filtered to a table. |
| `history` | Snapshot history for a table (operation, author, time range filters). |
| `preview` | Preview table rows, optionally as of a snapshot/tag/timestamp. |
| `data-diff` | Row-level diff of a table between two snapshot selectors. |
| `schema-diff` | Schema diff of a table between two snapshot selectors. |
| `recoverable` | Dropped tables still recoverable via undrop. |
| `undrop` | Recover a dropped table, optionally under a different name. |

### tag - snapshot tags (create, delete, protect)

| Verb | Purpose |
|---|---|
| `create` | Tag a snapshot, optionally marking it protected. |
| `delete` | Delete a tag. |
| `protect` | Change a tag's protected flag. |

### maintenance - managed maintenance policies and runs

| Verb | Purpose |
|---|---|
| `policy` | Show the maintenance policy for a scope. |
| `policy-upsert` | Create or update a maintenance policy. |
| `policy-delete` | Delete a maintenance policy. |
| `run` | Trigger a maintenance run. |
| `runs` | List past maintenance runs. |

### manifest - topology manifest export/import (YAML)

| Verb | Purpose |
|---|---|
| `export` | Export the whole control-plane topology as YAML. |
| `import` | Import a topology manifest (YAML) into the control plane. |

### federation - federated sources per (tenant, tenant-db)

| Verb | Purpose |
|---|---|
| `list` | List federated sources. |
| `get` | Show one federated source. |
| `create` | Create a federated source. |
| `delete` | Delete a federated source. |
| `secret list` | List secrets referenced by a federated source's setup SQL. |
| `secret set` | Set a secret (inline value or external reference). |
| `secret delete` | Delete a secret. |

### audit - audit log

| Verb | Purpose |
|---|---|
| `list` | List audit log entries with filters. |
| `actions` | Distinct audit action names, for filter values. |

### history - statement history and trends

| Verb | Purpose |
|---|---|
| `statements` | List past statements with filters. |
| `trends` | Aggregate statement trends over time. |

### profile - your own profile: usage, recent statements and pools (any session or PAT)

| Verb | Purpose |
|---|---|
| `usage` | Your own daily statement counts. |
| `statements` | Your own most recent statements. |
| `pools` | The pools you may connect to (tenant, database, pool, status). |

## REST parity gate

Every REST operation published in the generated OpenAPI specification must be
reachable from the CLI with every parameter. A parity test (strict, no exceptions
beyond documented exclusions) runs with the pytest suite.

**How it works:** The test loads `cli/tests/resources/openapi.yaml` (regenerated
from the Scala manager source), extracts every HTTP method/path pair, and
compares it against the CLI's REGISTRY (all commands with their flags). Gaps are
reported as missing commands or missing parameters on existing commands.

**How to add a command:** Stack
`@covers(method, path, {param: "--flag" or "(descriptive value)"})` directly on
the Typer command function, one decorator per REST operation the command
performs (see `login` in `src/qod_cli/commands/auth.py` for a stacked example).
Always include the params dict for parameterized endpoints: a `@covers` without
params registers zero params and fails the gate. Parameters are matched by
name; descriptive value strings (e.g., `"(prompted)"` for the login password,
`"(computed from the dry-run response, gated by --yes)"`) are allowed for
params whose value is not a plain flag - the gate compares **keys only**, so
these annotations serve as documentation without affecting the test.

**How to justify an exclusion:** Some REST endpoints are not CLI-reachable by
design (e.g., OIDC redirect targets). Add them to the `EXCLUSIONS` set in
`cli/tests/test_rest_parity.py` with an inline comment explaining why.

**Keeping the inventory current:** The OpenAPI contract copy lives at
`cli/tests/resources/openapi.yaml`, regenerated via:

```bash
sbt "runMain ai.starlake.quack.docs.GenOpenApi cli/tests/resources/openapi.yaml <version>"
```

A Scala test (`OpenApiFreshnessSpec`) ensures this file stays in sync with the
manager source; commit both the `@covers` markers and the regenerated YAML file
when adding or changing commands.

## Output

Human-readable Rich tables are the default. Pass `--json` (a top-level flag,
before the noun) for the raw JSON response body - the stable interface for
scripting. `qod sql` additionally supports `--csv`.

Exit codes: `0` success, `1` a server/API error (the server's error body is
shown verbatim, e.g. `tenant_forbidden`), `2` a usage error (missing or
invalid arguments, the Typer/Click default).

## SQL plane

`qod sql "SELECT ..."` runs one statement and prints the result; `qod sql`
with no statement argument opens an interactive REPL (statements end with
`;`, `\q` or Ctrl-D exits, errors from one statement do not exit the REPL).

`qod sql --workload aws` (or `workload = "aws"` in the active profile) signs in with the AWS
credentials the workload already holds, as the tenant user its role is mapped to. Install the
`qod[aws]` extra first; a tenant and a pool are required (`--tenant` and `--pool`, or the
profile's), TLS too, and the edge certificate is always verified (`QOD_TLS_CA_FILE` for a private
CA). `--workload ""` (or `QOD_WORKLOAD=`) turns a profile's workload off. Tenant admins manage
issuers and mappings with `qod tenant workload ...`. See
[Workload identity for Flight SQL](https://github.com/starlake-ai/qod/blob/main/examples/python/WORKLOAD_IDENTITY.md).

For password connections, credentials are resolved in this order:

1. `QOD_PASSWORD` environment variable
2. `sql_password` in the active profile (opt-in; not written by `qod login`)
3. An interactive prompt, once per invocation

`sql_user` comes from `qod login` (or `QOD_USER`/`--tenant` overrides).
`--superuser` sends the superuser call header instead of a tenant/pool pair.
TLS to the edge defaults to on with certificate verification off, since the
edge ships a self-signed certificate; set `edge_tls_verify = true` or
`QOD_TLS_VERIFY=true` to opt into verification against a real certificate.
