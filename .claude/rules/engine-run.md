---
paths:
  - "src/main/scala/ai/starlake/quack/split/engine/{EngineRunner,Exchange,RunProfile,PlanWrite,Replanner}*.scala"
  - "src/main/scala/ai/starlake/quack/split/SplitFeedback.scala"
  - "src/main/scala/ai/starlake/quack/edge/quack/QuackEngineNodes.scala"
  - "native/qod-node/src/{exchange,stage}*"
  - "src/test/scala/**/Engine*.scala"
  - "scripts/dev/engine-benchmark*"
---

# Distributed queries: the run, its time limit, history, metrics, tests

**The run** (`split.engine.EngineRunner`, its node calls `edge.quack.QuackEngineNodes`). In order:
the coordinator and idle nodes that exchange are claimed (`held`, which routing ignores; fewer than 2
is `nodes_busy`); the writer, `qod_plan_write(spec)` on the coordinator as the system principal after
the pool's USE, renders every task's statement (`split.engine.PlanWrite`; a refusal is `plan_drift`
or `plan_refused`, counted by code, and `bad_spec` / `bad_stage_graph`, the manager's bugs, are logged
at ERROR by code only); the snapshot is pinned (`SplitPinStore`, a 120 s lease renewed every 40 s),
until the run ends without an answer or its answer is closed, so the final stage and the rows it
streams read the run's snapshot;
every receiving node is opened as the system principal with `qod_exchange_open('<directive>')`
(`exchange_open_failed` when one refuses or fails, else `timeout` when one outlasts its bound); each
claimed node runs one producer task at a time as the
caller holding the task's stage directive (`NodePrincipal.forStage`, `NodeHandles` `stage`), a stage
starting once every producer of each exchange it reads answered, its directive counting each
partition it reads by sending node (`StageSender`, the sum of that node's tasks' answers, which the
node's `qod_input` holds each sender's rows to, and whose total it gives DuckDB as the partition's
exact row estimate, so a task orders its joins over exchange inputs by their sizes, not as a table
function's one row); each task runs once in a run, so no node sends a
partition the same rows twice; the final stage runs on the
coordinator through the door's own node call, so its bytes reach the client as the node wrote them;
every node is closed with `qod_exchange_close('<run>')` as the system principal on every end. Each
receiver's credential is minted under that node's key (`ExchangeTokens`, the format qod-node's
`exchange_tokens.hpp` reads). A run that ends before the answer's first byte reruns the statement on
one node (`engine_rerun`) under its reason (`task_failed`, `task_refused`, `exchange_incomplete`,
`exchange_send_failed`, `exchange_open_failed`, `plan_drift`, `timeout`, `run_timeout`,
`gather_overrun`, `broadcast_overrun`, ...); the failures among them cool the shape down for
`QOD_SPLIT_COOLDOWN_MIN` (`SplitFeedback.CoolingReasons`, the one place cooling is decided). A
refused task does not: it says something about the caller. Nor does `timeout`, a call past its own
bound (the writer's or an open's, `max(planTimeoutMs, 10 s)`; an open that a node refused or
failed reads `exchange_open_failed`, which cools): owner ruling, load is not the shape's fault.
`run_timeout` does. `broadcast_overrun` and `gather_overrun`, the exchange guard's reasons
(`ExchangeGuard`, over `EnginePlan.plannedBytes`, `EnginePlan.readBytes` after key ranges and
shares, and the planner's own `broadcastMaxBytes`), cool it only when the run taught nothing new
(`SplitFeedback.OverrunReasons`, `EngineRunner`'s `taughtAnew`): a policy holder's run, which
teaches nothing, and an overrun of an operator (the root feeding the exchange, or the operator whose
rows it counts) that the attempt's plan priced from a learned correction, since learning then did not
cure it. An overrun of an operator priced without one, in either attempt, taught its shape what the
exchange held, and the shape's next plan prices it at that, so that plan moves those rows another way
or is judged against that price: a shape whose plan misjudges several operators learns each, an
overrun at a time. The guard judges every broadcast, whatever runs its producer's root, a
CTE's definition included, against the largest of `QOD_ENGINE_BROADCAST_MAX_BYTES`, 64 MiB
(`ExchangeGuard.BroadcastFloorBytes`: under it a rerun never pays, since DuckDB counts a chunk at its
allocation) and eight times the bytes the planner priced it at (`ExchangeGuard.broadcastLimit`; a
CTE's definition has no price): the planner broadcasts only what it prices under the setting, but
DuckDB holds bytes its price does not count, and ending the attempt costs its producers' work and a
re-plan, so only a misestimate by more than that margin ends it; and every gather closing a partial aggregate (its
producing stage's root in `OpMode.Partial`, so a split aggregate's partials) against the most of
1 GiB, eight times the bytes the planner priced it at and a quarter of the bytes the chosen plan
reads; a hash or range exchange, and a gather of a result its producer runs whole, is never judged.
The first producer answer that takes a judged exchange past its limit ends the attempt before that
exchange's readers start (the first such exchange by id). Every split the decider makes carries a
`Replanner` over its facts, snapshot and nodes and the key ranges its decision handed the planner's
second step (none when the read found none, was skipped or failed, or the catalog's permit was
busy). After an overrun the replanner plans the statement once more, with what the attempt measured
(`Measured`) merged over what the decision planned with: no facts call and no key range read, the
second step run again with those key ranges, so a ranged plan the planner refused once, the decision
then running the plan with none, is tried with them again and, refused again, falls back the same way. With ranges
it waits for the catalog's permit within its bound and answers one node past it. It is bounded by
`QOD_SPLIT_PLAN_TIMEOUT_MS` and what is left of the run's time, and its plan is judged as a decision
is, without the cool-down or the quiet period; a failure answers one node, logged under the step
`replan`. A second attempt then runs that plan on the same nodes, caller and slot under a new run
id, with its own writer call, opens and stages, its pin holding the snapshot before the first
attempt's is released, within `QOD_ENGINE_RUN_TIMEOUT_SEC` from the first attempt's start (its
writer and pin bounded by what is left of it). The statement reruns on one node under the overrun's
reason instead when the replanner answers one node, when its plan moves the overrun's producing
operator in the same mode by the same exchange kind (`Measured.sameMove`), when the run's time is
spent, or when the second attempt overruns too: at most one re-plan per statement. An answered
re-plan's feedback judges the second attempt alone, its own time and tasks, so the first attempt's
work cools nothing (the shape's next run plans with what the overrun taught), while `qod_split_gain`
reports the whole run. Its record holds both attempts' tasks, so metering counts both, and the
answering attempt's stage count and profile; a second attempt that ran no task keeps the first
attempt's record and profile. Each overrun logs one WARN line once what follows it is known, naming
the run, the exchange's kind and id, the bytes and the limit, and whether the statement re-plans or
reruns on one node; none when the statement is killed during the re-plan.
`qod_engine_runs_total{outcome="replanned"}` counts each second attempt, beside the statement's own
outcome. A
kill during the writer, the opens or the stages ends the run there. A kill or the run's limit while
the final stage runs has its node interrupt it:
the door's call sends a CANCEL_REQUEST on its own connection, again every 200 ms until the call ends
(`NodeInterrupt`, the `interrupt` of `FlightSqlRouter.NodeSend`, `EngineRunning.FinalStage`), and
the run ends through the node's answer, killed or `run_timeout`, an answer that arrived meanwhile
closed; one stopped before its send sends nothing. A task or final stage its node answers with
DuckDB's interrupt (`EngineReasons.interrupted`: its statement cancelled there, a send blocked on a peer
included, which plan 4 keeps an interrupt) ends the run as a kill does: never a failed task, never
run again, cooling nothing. A task's error is read on its prefix after DuckDB's `<type> Error: `
(`EngineReasons.ofTask`; plan 4's texts are plain, never DuckDB's JSON): every failed send reads
`QoD: exchange_send_failed: <node>: <reason>`, a receiver's refusal (`QoD: exchange stream refused:
...`, matched on that prefix only), a credential that expired and a peer that does not answer
alike. A node's exchange port is derived (its node port plus one), never proved, so a port that
serves nothing fails the sends to it (`exchange_send_failed`, a rerun on one node). A node that
stops gives its open streams 3 s, then they fail, so a restart mid-run reads as a failed task or
send within seconds; a peer that vanished fails them within about 50 s (gRPC keepalive); neither
waits for the run's expiry. Nothing of the writer's answer, a task's SQL or a node's error is logged or recorded.

**The time limit.** `QOD_ENGINE_RUN_TIMEOUT_SEC` (`quack-on-demand.engine.runTimeoutSec`, default
3600, refused at boot outside 1 to 86400) bounds a run from its start (before the writer), and every
directive and exchange credential it signs expires then. Past it before the answer's first byte
reaches the client (a final stage still running is interrupted on its node): `run_timeout`, then a
rerun on one node, and the shape cools, since its next run
would spend the same time before its rerun. After the first byte: the answer still open
is cut and the statement fails, never run again. Nodes check expiry against their own clocks, so at
86400 a node whose clock trails the manager's refuses the open (`exchange_open_failed`) and the
statement reruns on one node. Every credential's `expires` is the run's: it is also its send's
deadline on the node (plan 4: the time left before it, at least 5 s), so a credential minted to
expire sooner would cut streams short. A send blocked on a peer therefore fails when the run's limit
falls: a task's failed send within `EngineRunner.ExpiryMargin` (1 s) of the limit, and any task's or
the final stage's end past it, reads `run_timeout`.

**History and metrics.** A run's history row reads `run_mode` `engine` (answered, or killed) or
`engine_rerun`, its stage count (`fragments`, a column older than the engine), its tasks (node, mode
`stage` or `final`, duration, outcome `ok` / `failed` / `refused` / `cancelled`, never SQL) and its
compute time (`computeMs`, every task's duration, a rerun's included), which metering counts, and its
profile (`run_profile` JSONB, Liquibase `0067`, `split.engine.RunProfile`, format `v` 1): each stage's
operators labelled from the facts (projections left out) with DuckDB's estimates, its cuts, each
exchange's kind, keys and the bytes its producers sent, and every task's node, start offset, duration,
rows and bytes sent, outcome and cut range; no SQL and no row value but the cut bounds. A statement
with bound values (`EngineRunRequest.boundValues`) is distributed like any other, on the finished SQL
under the shape of the client's text, and its profile leaves out every figure a value shows in: a
limit's count, the estimates, the rows sent and the cut ranges (`RunProfile.of`, whose flag has no
default). Hold anything new a profile, a task or an engine log line carries to that. At most 256 KiB
(ranges dropped first, then the tasks, counted in `tasksDropped`); left out of the audit sink's lines.
`GET /api/history/statements/{id}/run` (an admin, under the history list's tenant scope) and `GET
/api/profile/statements/{id}/run` (the caller's own rows, a profile route matched as a template on
whole segments, `ManagerServer.ProfileApiRoutes`) answer `{runMode, shapeShown, profile}`, the same 404
for a missing, another's or a one-node row (`HistoryHandlers.runOf`); `qod history run <id>` and `qod
profile statement-run <id>` print it. `GET /api/profile/statements` reads statement history (the
caller's user name within the tenants it sees, the admin list's rows), not the replica's ring. The
console's statement list (`StatementTable`, a pill from `ui/src/history/runPill.ts`) opens
`StatementDrawer`: the SQL as sent, or laid out by `sql-formatter` (DuckDB dialect) once its "show as
sent" box, checked by default, is cleared, and, for a run with a profile, the stage graph
(`RunGraph`, `graphLayout.ts`) and node timeline (`RunTimeline`, `timelineLayout.ts`), linked by
selection. Meters, per tenant and pool:
`qod_engine_runs_total{outcome=completed|rerun|failed|replanned}`, `qod_engine_stages`,
`qod_engine_tasks_total{outcome}`, `qod_engine_exchange_bytes`,
`qod_engine_stream_bytes_per_sec` (each producer task's stream to one partition that carried at least
one 4 MiB flow-control window: its bytes over the task's time, a lower bound of the stream's rate),
`qod_engine_writer_refusals_total{code}` (`EngineInstruments`), beside `qod_split_decisions_total`,
`qod_split_fallback_total{reason}` (the decider's reasons, `timeout` for either decision bound among
them, and the run's, `run_timeout` included), `qod_split_gain` and `qod_split_decide_duration_ms`
(`SplitInstruments`). **For a principal
holding column or row policies** (neither a superuser nor the system principal,

`EngineRun.shapeShown`): no stage count and no tasks in history, no `qod_engine_stages`, no
`qod_engine_tasks_total` and no `qod_engine_stream_bytes_per_sec`, because the planner measures
tables before any row predicate applies, so the stages, the tasks and their streams follow rows the
policies hide, and `/metrics` answers anyone; the run mode and the
compute time stay, for metering, and the console's line names the mode alone.

**Tests.** `EngineTpchE2ESpec` (workflow `engine e2e`, Linux; `QOD_ENGINE_TPCH_E2E=1` runs it
elsewhere) loads TPC-H at SF1 into DuckLake (`QOD_ENGINE_TPCH_SF` changes the scale), splits each of
the 22 queries on four nodes under forcing settings (`EngineTpchWorld.forced`, `learn = false`), but
q01 and q17, which the planner prices cheaper on one node at that scale
(`TpchLakePlans.OneNodeForcedAtSf1`), and compares it with one node's answer, for a user under a row
policy and a mask too, then cuts every stream (a relay in front of each node's exchange port, `ExchangeRelays`), freezes a worker past the
run's time and kills one mid-stage: each ends in `engine_rerun` with the right answer, and the
nodes' `exchange_runs` and `exchange_partitions` return to 0. A client that cancels its stream
while a frozen worker holds the run ends it as a kill, recorded `cancelled`, with the same return to
0. `EngineDifferentialSpec` (qod-node.yml's
Linux leg) is the differential test, a gate before `distributed` is released. It generates its queries over
TPC-H and over `EventsData`, a data set unlike TPC's built by `stage_sql_diff_test --setup` (a key holding half
the rows, NULL keys, UUID and case-sensitive VARCHAR join keys, a `NOT IN` list holding a NULL), planned over two
layouts: files in key order with the hot key's real file bounds, and in arrival order, where no join key cuts.
Each query is planned under four profiles (`EngineDifferentialSpec.Profiles`): the defaults, `eager`,
which splits whatever the planner can cut, `shared`, which runs every share the facts offer, and
`skewed`, under which every operator's rows and every aggregate's partials are wrong by a factor
between a hundredth and a hundred, drawn per statement (`skewOf`). Under `skewed` too every answer
must equal the query's own, and every profile's floors hold: at least 80% of the generated TPC-H
queries split, their graphs taken together holding every exchange kind the profile allows and every
op mode (over the events, three fifths split, their graphs holding every op mode and a hash
exchange). Only the TPC-H rollups need not all split under `skewed`: wrong sizes are meant to move
decisions.
`TpchLakePlanSpec` plans recorded DuckLake TPC-H facts and catalogs without nodes, on idle pools,
under the product's settings and the forcing ones, and pins each answer with the planner's predicted
times (`one_node_sec`, `split_sec`, `gain`): `TpchLake`'s layout at SF1 on four nodes
(`src/test/resources/engine/tpch-lake`, checked against a fresh recording by `TpchLakeRecordingSpec`)
and a user's SF1000 catalog in two schemas, `by_key` and `by_date` (`lineitem` and `orders` sorted by
their key or by their date), on the benchmark's eight nodes (`TpchLakePlans.BenchmarkNodes`) and on
four for comparison (`src/test/resources/engine/tpch-sf1000`, checked by `TpchSf1000RecordingSpec`
against the `pg_dump` file `QOD_SF1000_DUMP` names, restored into a fresh database whose data path is
moved to a missing folder, so no byte of data is read; the recording holds no path). On eight nodes
at SF1000 the product's settings distribute every TPC-H query but q14 in `by_date`
(`one_node_cheaper`: its month lies in 12 date-sorted files, so one node reads little, and a cut by
date leaves `part` to exchange whole; `TpchLakePlans.OneNodeAtSf1000`); on four they also keep on one
node (`not_worth_it`) q09 and q11 in `by_key`, and q11, q12 and q15 in `by_date`. These and the TPC-DS
plans (`TpcdsLakePlanSpec`, `TpcdsKeyRangesSpec`) follow the default prices; the hand-built cases, the
TPC-H shapes and qod-node's golden stage graphs are planned at `FakeCatalog.Prices`, written out, so a
default can move without reshaping them. `scripts/dev/engine-benchmark.sh` runs the benchmark
(`EngineBenchmark`, opt-in), one CSV line per measured run: both times (one node's empty when not
compared), run mode and reason, stages, tasks, bytes read, and over the statement's runs the decision
time and the streams between nodes with their mean rate, read from `/metrics` before and after
(`qod_split_decide_duration_ms` and `qod_engine_stream_bytes_per_sec`, `_sum` and `_count`); it prints
each table's data files, each stream rate beside what one 4 MiB window allows per round trip, the
`plan_drift` count and the decisions' bases. Local mode (`EngineBenchmarkSpec`, `QOD_BENCH_ENGINE=1`):
a manager in-process over TPC-H in `TpchLake`'s layout at `QOD_BENCH_SF`, a split pool against a
one-node pool at emulated round trips; under the forcing settings it fails a TPC-H query not
distributed, under the product's a statement one node answers under `QOD_SPLIT_MIN_SECONDS` whose
split median exceeds one node's by more than 10 % and 25 ms. Remote mode (`EngineBenchmarkRemoteSpec`,
`engine-benchmark.sh remote`; `QOD_BENCH_URL`, one manager's REST address, and `QOD_BENCH_TOKEN`, a
tenant admin's personal access token): one pool of a running manager, each statement distributed, then
on one node with the pool's split off (`pool/setSplit`, turned back on whatever happens), each one-node
run held to `QOD_BENCH_ONE_NODE_BOUND_SEC` and killed past it, its statement then `not compared`, never
a pass; every compared answer must equal one node's, and `QOD_BENCH_EXPECT` judges the decisions
(`pinned`: the SF1000 pins of `QOD_BENCH_SCHEMA` on eight nodes, on a pool of eight, and no learned
rate; `distribute`; `report`: none). `QOD_BENCH_ONE_NODE=false` skips the one-node pass (the split
stays on, every statement is `not compared`, no answer is checked), and with it
`QOD_BENCH_ONE_NODE_BASELINE` names an earlier run's CSV whose one-node medians, at the run's scale
and schema (`EngineBenchmark.baseline`, columns by name), the summary and the CSV's `baseline_one_ms`
give instead; it is read before any query runs.
`EngineBenchmarkFleetSpec` (`QOD_BENCH_FLEET=1`) runs the remote mode on one machine: an SF 0.1 catalog
in both schemas on a local S3-compatible store (`weed`), dumped, restored and registered by a
superuser, served by a fleet pool of two `qod fleet join` nodes. The SF1000 runbook on cloud machines
is `scripts/dev/engine-benchmark.md`. Times depend on the host's load: the script records the machine
and its load average beside the CSV.
