<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/public/svg/lockupA-dark.svg">
    <img src="assets/public/svg/lockupA-light.svg" alt="Quack on Demand" width="280" />
  </picture>
</p>

<h1 align="center">Quack on Demand</h1>

<p align="center"><b>The open-source, agent-safe data plane for DuckDB and DuckLake.</b></p>

<p align="center">
  <a href="https://github.com/starlake-ai/qod/actions/workflows/snapshot.yml"><img src="https://github.com/starlake-ai/qod/actions/workflows/snapshot.yml/badge.svg" alt="Build" /></a>
  <a href="https://github.com/starlake-ai/qod/releases/latest"><img src="https://img.shields.io/github/v/release/starlake-ai/qod?label=release" alt="GitHub release" /></a>
  <a href="https://github.com/starlake-ai/qod"><img src="https://img.shields.io/github/stars/starlake-ai/qod?label=stars" alt="GitHub stars" /></a>
  <a href="https://pepy.tech/projects/qod"><img src="https://static.pepy.tech/badge/qod" alt="PyPI downloads" /></a>
  <a href="https://hub.docker.com/r/starlakeai/quack-on-demand"><img src="https://img.shields.io/docker/pulls/starlakeai/quack-on-demand.svg" alt="Docker pulls" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache%202.0-blue.svg" alt="License" /></a>
  <a href="https://discord.gg/rmNHUsJMxK"><img src="https://img.shields.io/badge/discord-join-5865F2?logo=discord&logoColor=white" alt="Discord" /></a>
</p>

<p align="center">
  <a href="https://docs.starlake.ai/qod/getting-started/quickstart">Quickstart</a> ·
  <a href="https://docs.starlake.ai/qod">Docs</a> ·
  <a href="FEATURES.md">Features</a> ·
  <a href="https://qod-demo.starlake.ai">Benchmark</a> ·
  <a href="https://discord.gg/rmNHUsJMxK">Discord</a>
</p>

Turn DuckDB into a server for your whole team, with row-level security and column masking. Below, two users run the same query and each sees only the data they are allowed to see:

<p align="center">
  <img src="assets/readme/demo.gif" alt="In one DuckDB session, the admin's query shows customers from several segments with their phone numbers. The same query run as alice returns only BUILDING customers, with phone numbers masked." width="800" />
</p>

## Try it

You need [uv](https://docs.astral.sh/uv/) and nothing else:

```bash
uvx qod@latest serve --demo
```

Then, from any DuckDB 2.0:

```sql
ATTACH 'quack:localhost:9494' AS alice (TYPE quack,
  TOKEN 'tenant=acme&pool=bi&user=alice&password=demo-alice');
SELECT c_name, c_phone, c_mktsegment FROM alice.tpch1.customer LIMIT 4;
```

Connect as `acme-admin` / `demo-acme-admin` to see everything, or open the console at `http://localhost:20900/ui/` (tenant `acme`). Ctrl-C stops the demo and deletes its data. Its passwords are public: never use it in production.

<details>
<summary>With Docker (also for Intel Macs)</summary>

```bash
docker run --rm -p 20900:20900 -p 31338:31338 -p 9494:9494 starlakeai/quack-on-demand demo
```

</details>

## Use your own data

```bash
uvx qod@latest serve ./sales.duckdb       # a DuckDB file
uvx qod@latest serve ./warehouse/         # a folder of Parquet or CSV
uvx qod@latest serve s3://bucket/sales/   # a bucket
```

These keep their state, use TLS on Flight SQL and ask you to choose an admin password.

## How it works

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/readme/architecture-dark.svg">
  <img src="assets/readme/architecture-light.svg" alt="BI tools, Python, DuckDB and AI agents connect to Quack on Demand, which signs them in and routes each statement to a DuckDB node. The nodes enforce the access rules and read DuckLake data in your own bucket." width="100%" />
</picture>

- **Security inside the engine.** Table grants, row filters and column masks apply to the plan DuckDB resolves, whatever the client. [Access control](https://docs.starlake.ai/qod/operating/rbac-model)
- **Agents that write safely.** They connect over MCP and write on a zero-copy branch that a different person merges. [Branches](https://docs.starlake.ai/qod/operating/branching) · [MCP](https://docs.starlake.ai/qod/connecting/mcp)
- **Your tools and your sign-in.** Power BI, Tableau, DBeaver, dbt and more, with OIDC single sign-on and SCIM. [Clients](https://docs.starlake.ai/qod/connecting/clients) · [Authentication](https://docs.starlake.ai/qod/operating/authentication)
- **Compute that follows demand.** Pools grow under load, sleep when idle and wake on the first query. [Autoscaling](https://docs.starlake.ai/qod/operating/autoscaling)

Time travel, federation, encryption, auditing and the rest are in the [full feature list](FEATURES.md).

![The admin console: node health, latency and recent statements](assets/metrics.jpg)

## Faster on more nodes

A heavy `SELECT` over DuckLake tables can run on several DuckDB nodes at once, when that is predicted to pay. Off by default, set per pool. [Distributed queries](https://docs.starlake.ai/qod/operating/distributed-queries)

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/readme/benchmark-dark.svg">
  <img src="assets/readme/benchmark-light.svg" alt="Scale factor 1000, eight nodes against one. TPC-H: 190 s against 1,021 s, 5.4 times faster. TPC-DS: 439 s against 2,147 s, 4.9 times faster." width="100%" />
</picture>

[Browse every query and its timing](https://qod-demo.starlake.ai).

<details>
<summary>How it was measured</summary>

AWS m8gd.8xlarge nodes (32 vCPU, 128 GiB) over Parquet on S3 Standard, scale factor 1000.

- **TPC-H**, 22 queries: 190.1 s on eight nodes (2026-12-12) against 1,021.3 s on one (2026-12-05), fastest of 3 runs per query.
- **TPC-DS**, 98 of the 99 queries: 438.8 s on eight nodes (2026-12-12) against 2,146.9 s on one (2026-12-08 and 09), median of 3. Q78 runs out of memory on one node and is left out.

</details>

The console shows how a distributed query ran: its stages, the data they exchanged and what every node was doing.

![One query in the console: its SQL, a graph of four stages from the table scans to the final result, and a timeline of the four nodes that ran it](assets/readme/distributed-run.png)

## Run it in production

Deploy on [one server](https://docs.starlake.ai/qod/operating/deploy-single-server), [Docker Compose](https://docs.starlake.ai/qod/operating/deploy-docker), [Kubernetes](https://docs.starlake.ai/qod/operating/deploy-kubernetes), [a fleet of servers](https://docs.starlake.ai/qod/operating/deploy-fleet) or [Cloud Run](examples/cloud-run/) (read-only), or with [Terraform](https://github.com/starlake-ai/qod-deployment) on AWS, Google Cloud, Azure and OVHcloud.

Before you expose it beyond localhost, change the default metastore password (`QOD_PG_PASSWORD`) and read [Production hardening](https://docs.starlake.ai/qod/operating/hardening).

**Not for you if** you only need DuckDB inside one application (use DuckDB directly), or you need hundreds of workers or distributed writes (look at Trino, Dremio or StarRocks).

## Integrations

[dbt](https://github.com/starlake-ai/dbt-qod-adapter) (alpha) · [Power BI](https://github.com/starlake-ai/qod-powerbi-connector) (beta) · [JDBC](https://github.com/starlake-ai/qod-jdbc) · [n8n](https://github.com/starlake-ai/qod-n8n-node) · examples in [Python](examples/python/), [TypeScript](examples/typescript/), [Java](examples/java/) and [Rust](examples/rust/)

To operate Quack on Demand from Claude Code, install the Quack on Demand plugin:

```text
/plugin marketplace add starlake-ai/qod
/plugin install quack-on-demand@quack-on-demand
```

For GitHub Copilot or Gemini CLI, run `uvx qod@latest skill install --platform copilot` or `--platform gemini`.

## Join in

If Quack on Demand is useful to you, a star helps others find it. Ask questions on [Discord](https://discord.gg/rmNHUsJMxK), or pick a [`good first issue`](https://github.com/starlake-ai/qod/issues?q=is%3Aissue+is%3Aopen+label%3A%22good+first+issue%22). [CONTRIBUTING.md](CONTRIBUTING.md) explains the dev loop, and the [code of conduct](CODE_OF_CONDUCT.md) applies.

[Apache 2.0](LICENSE)
