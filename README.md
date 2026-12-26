<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/public/svg/lockupA-dark.svg">
    <img src="assets/public/svg/lockupA-light.svg" alt="Quack on Demand" width="320" />
  </picture>
</p>

# Quack on Demand

**The open-source, agent-safe data plane for DuckDB and DuckLake.** One governed endpoint for people, BI tools and AI agents: table, row and column level security decided inside the engine, branch-based writes a human merges, heavy queries split across the DuckDB nodes of a pool, and Arrow Flight SQL, ADBC, MCP and native DuckDB on the wire, on any cloud or on-prem.

[![Build](https://github.com/starlake-ai/qod/actions/workflows/snapshot.yml/badge.svg)](https://github.com/starlake-ai/qod/actions/workflows/snapshot.yml)
[![GitHub Release](https://img.shields.io/github/v/release/starlake-ai/qod?label=release)](https://github.com/starlake-ai/qod/releases/latest)
[![PyPI Downloads](https://static.pepy.tech/badge/qod)](https://pepy.tech/projects/qod)
[![Docker Pulls](https://img.shields.io/docker/pulls/starlakeai/quack-on-demand.svg)](https://hub.docker.com/r/starlakeai/quack-on-demand)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)
[![Discord](https://img.shields.io/badge/discord-join-5865F2?logo=discord&logoColor=white)](https://discord.gg/rmNHUsJMxK)

```bash
uvx qod@latest serve --demo             # the full gateway on your laptop: no install, no Postgres
uvx qod@latest serve ./sales.duckdb     # the same gateway over YOUR DuckDB file, persistent + secured
```

![Admin console - live per-node metrics, statement history, Users page](assets/metrics.jpg)

## Why

DuckLake gives you a lakehouse catalog and DuckDB gives you the engine. Between them and a room full of analysts sits the part DuckLake [leaves out](https://ducklake.select/faq) by design: concurrent users, authentication, authorization and connection routing.

Quack on Demand is that part. People, BI tools and AI agents connect to one endpoint, each sees only what they may, and your data stays in your own bucket, on any cloud or on-prem.

## Who is this for?

**Use Quack on Demand if you want to:**

- Expose a DuckLake / DuckDB warehouse to multiple teams or apps over a standard wire protocol (Arrow Flight SQL: works with JDBC, ODBC, ADBC, PyArrow, DBeaver, Spark, and other Flight-aware clients)
- Authenticate users against your existing identity provider (Keycloak / Azure AD / Google / Cognito / JWT / database) and enforce table-level RBAC at query time
- Run several tenants on shared infrastructure without giving each one a private DuckDB process to manage; each tenant owns a separate DuckLake catalog DB

**Look elsewhere if you:**

- Just need a single embedded DuckDB inside one application: use DuckDB directly
- Need a distributed engine for hundreds of workers, with task-level retries and distributed writes: look at Trino / Dremio / StarRocks. Quack on Demand distributes a lone `SELECT` over a pool's DuckLake tables across a few nodes up to a few dozen, and reruns a failed run on one node; writes run on one node

## See it work

The demo boots a small TPC-H warehouse with row, column and table security already on. It needs [uv](https://docs.astral.sh/uv/) and nothing else; on an Intel Mac, use Docker.

```bash
uvx qod@latest serve --demo
# or
docker run --rm -p 20900:20900 -p 31338:31338 -p 9494:9494 starlakeai/quack-on-demand demo
```

Then query it from any DuckDB 2.0, with no driver in between:

```sql
ATTACH 'quack:localhost:9494' AS qod (TYPE quack, TOKEN 'tenant=acme&pool=bi&user=alice&password=demo-alice');
SELECT c_name, c_phone, c_mktsegment FROM qod.tpch1.customer LIMIT 5;
```

- `alice` / `demo-alice` is an analyst: phone numbers read `***`, only `BUILDING`-segment customers appear, and a table they have no grant on is refused.
- `acme-admin` / `demo-acme-admin` runs the same query and sees everything.

The admin console is at `http://localhost:20900/ui/` (tenant `acme`), and Arrow Flight SQL listens on `localhost:31338`. Ctrl-C stops the demo and deletes its data. Its logins are public, so use it to evaluate and never in production.

## Serve your own data

```bash
uvx qod@latest serve ./sales.duckdb          # an existing DuckDB file
uvx qod@latest serve ./warehouse/            # a directory of parquet / csv
uvx qod@latest serve s3://bucket/sales/      # a remote prefix
uvx qod@latest serve                         # a fresh, empty DuckLake to load into
```

This one persists and is secured: TLS on Flight SQL, database authentication, and an admin password you choose on the first run. It prints the JDBC, ADBC and ODBC connection strings when it is up.

| Command | What it is | Needs |
|---|---|---|
| `qod serve --demo` | throwaway showcase on sample data, insecure by design | nothing |
| `qod serve ./your-data` | persistent gateway over your own data, secure defaults | nothing |
| `qod start` | your deployment: your own Postgres, your config | Postgres + `qod setup` |

The [quickstart](https://docs.starlake.ai/qod/getting-started/quickstart) covers each one, and Docker Compose.

## What you get

- **Security decided inside the engine.** Table grants, row policies and column masks apply to the plan DuckDB resolved, not to the SQL text, on every node and for every client. A tenant can hand the decision to its own OPA policy. [Access control](https://docs.starlake.ai/qod/operating/rbac-model)
- **Agents that can write safely.** Agents connect over MCP with their own identity and grants, and write on a zero-copy branch that a different person merges. [Branches](https://docs.starlake.ai/qod/operating/branching) · [MCP](https://docs.starlake.ai/qod/connecting/mcp)
- **The tools you already use.** Arrow Flight SQL for JDBC, ODBC, ADBC, Power BI, Tableau and DBeaver, native `ATTACH` for DuckDB, and an opt-in read-only REST edge. [Clients](https://docs.starlake.ai/qod/connecting/clients) · [REST](https://docs.starlake.ai/qod/connecting/rest-data-edge)
- **Your identity provider.** OIDC single sign-on, SCIM, cloud workload identities and scoped personal access tokens. [Authentication](https://docs.starlake.ai/qod/operating/authentication)
- **Compute that follows demand.** Pools of DuckDB nodes that scale out under load, suspend when idle and wake on the first query. [Autoscaling](https://docs.starlake.ai/qod/operating/autoscaling)
- **Heavy queries split across nodes.** Off by default, per pool, and used only when it is predicted to pay. [Distributed queries](https://docs.starlake.ai/qod/operating/distributed-queries)

The [full feature list](FEATURES.md) also covers time travel, undrop, federation, encryption, auditing and high availability.

### Benchmark

At scale factor 1000, eight nodes ran the 22 TPC-H queries **5.4 times** faster than one node (190.1 s against 1,021.3 s) and 98 of the 99 TPC-DS queries **4.9 times** faster (438.8 s against 2,146.9 s). You can [browse every query, its stages and its timing](https://qod-demo.starlake.ai).

How it was measured: AWS m8gd.8xlarge nodes (32 vCPU, 128 GiB) over Parquet on S3 Standard. TPC-H takes the fastest of 3 runs per query, on eight nodes on 2026-12-12 and on one node on 2026-12-05. TPC-DS takes the median of 3, on eight nodes on 2026-12-12 and on one node on 2026-12-08 and 09; Q78 runs out of memory on one node and is left out.

## Run it in production

The manager runs against your own Postgres and object store:

- [One server](https://docs.starlake.ai/qod/operating/deploy-single-server), [Docker Compose](https://docs.starlake.ai/qod/operating/deploy-docker), [Kubernetes](https://docs.starlake.ai/qod/operating/deploy-kubernetes) or [a fleet of servers](https://docs.starlake.ai/qod/operating/deploy-fleet)
- Terraform for AWS, Google Cloud, Azure and OVHcloud: [qod-deployment](https://github.com/starlake-ai/qod-deployment)

Before exposing it beyond localhost, read [Production hardening](https://docs.starlake.ai/qod/operating/hardening) and [TLS](https://docs.starlake.ai/qod/operating/tls), and change the default metastore password (`QOD_PG_PASSWORD`). Every setting is in the [configuration reference](https://docs.starlake.ai/qod/reference/configuration).

## Integrations

- [dbt adapter](https://github.com/starlake-ai/dbt-qod-adapter) (alpha), [Power BI connector](https://github.com/starlake-ai/qod-powerbi-connector) (beta), [JDBC driver](https://github.com/starlake-ai/qod-jdbc), [n8n node](https://github.com/starlake-ai/qod-n8n-node)
- Runnable clients in [`examples/`](examples/): [Python](examples/python/), [TypeScript](examples/typescript/), [Java](examples/java/) and [Rust](examples/rust/)
- An operator skill for Claude Code, GitHub Copilot and Gemini CLI: `qod skill install`, or in Claude Code `/plugin marketplace add starlake-ai/qod`, then `/plugin install quack-on-demand@quack-on-demand`

## Documentation

Guides, configuration and REST API: https://docs.starlake.ai/qod

## Community and contributing

Ask questions on [Discord](https://discord.gg/rmNHUsJMxK), and report a bug or propose a feature with the issue templates. Pull requests are welcome: see [CONTRIBUTING.md](CONTRIBUTING.md) for the dev loop, start with a [`good first issue`](https://github.com/starlake-ai/qod/issues?q=is%3Aissue+is%3Aopen+label%3A%22good+first+issue%22), and read the [code of conduct](CODE_OF_CONDUCT.md).

## License

Apache 2.0.
