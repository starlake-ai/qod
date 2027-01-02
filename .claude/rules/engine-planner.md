---
paths:
  - "src/main/scala/ai/starlake/quack/split/**"
  - "native/qod-node/src/{facts,plan_facts,shared_scans,stage_sql,plan_write}*"
---

# Distributed queries: the decision, the cost model, the planner

## Distributed queries (the engine)

A lone SELECT over a pool's DuckLake catalog may run on several idle nodes of the pool as a stage
graph, on a pool whose split is on (`POST /api/pool/setSplit`, off by default) while `QOD_SPLIT_ENABLED`
holds (default true; every replica must agree). Every node of the pool that may read must serve the
exchange (`exchange=true`, Linux and macOS builds), else every statement runs on one node with
`no_exchange`: a Windows pool never distributes. Config: the `split` block (`QOD_SPLIT_*`: the gate,
the rule and the cooldown) and the `engine` block (`QOD_ENGINE_*`: the planner's stages, workers,
broadcast and partition sizes, and `QOD_ENGINE_RUN_TIMEOUT_SEC`).
`QOD_ENGINE_EXCHANGE_COMPRESSION` (`lz4` by default, `zstd` or `none`) compresses exchange streams; a
profile's exchange carries `wireBytes`, the bytes on the wire, beside `bytes`. `wireBytes` is summed
over every stream: a partition sent to several nodes counts once per node, so `wireBytes` can exceed
`bytes`. A join may move its other side into the cut ranges of a range-cut side (`range` exchange),
and the planner prices a broadcast against a small table's whole read in every task. A grouping-sets
aggregate (ROLLUP, CUBE, GROUPING SETS: `Search.rolledUp`) runs whole over one task's rows or over
rows every task holds, or, when its calls decompose, is split: each task's partial grouped at its
finest grouping and gathered into one final task that makes the sets, or, when `Search.hashesSets`
holds (1 to 63 groups, no two of one key, no set listed twice), each task's partial making every
set, each row carrying a hidden set id (`GROUPING()` of every group), hashed on the groups' values
or on a subset another operator partitions on that every nonempty set holds a group of, never on
the set id, into several final tasks that regroup by set id and groups, so the final's rows sit
where a parent on those columns needs them. Its input is never hashed for it, as a coarser set
needs every task's rows, and the stage writer refuses a whole one over rows a stage's tasks split.
A writer of an earlier build refuses a hashed one (`bad_stage_graph`) and the statement runs on one
node.
An aggregate that is not a grouping-sets one, whose DISTINCT calls are count, sum or avg of one
argument, the same column cast or not in each, and whose other calls decompose, none ordered
(`Search.dedupArgument`, qod-node's `DedupArgument`), splits by deduplicating that column where its
input does not already keep each group in one task: each task's partial groups by the groups and the
column, a DISTINCT call's FILTER kept as a count per group and value, and the final runs the DISTINCT
calls over the values the partials kept and merges the other calls' partials. A grouped one's final is
always hashed on its groups (so none is offered when a group does not hash), never gathered, as no
statistic bounds a partial's rows per group and value; a global one's is gathered. The planner also
needs the column's type to hash, with no collation, and not to be an ENUM. The stage graph says only
partial and final: the writer tells the split from the aggregate. A lone count of distinct values (no
group, no FILTER) keeps its own split, its input hashed on the value; DISTINCT calls over several
columns run whole. Design:
docs/superpowers/specs/2026-12-03-distributed-select-engine-design.md.

**Duplicates removed before an exchange** (qod-node's `GroupBeforeExchanges`, `facts_plan.cpp`). The
planner splits aggregates, never a `Distinct` or a set operation, so the facts write a removal of
duplicates as an aggregate: a plain DISTINCT (a UNION's too) becomes a GROUP BY on the same columns
with no aggregate call, and each input of an INTERSECT or an EXCEPT without ALL gets one on all its
columns, unless the plan shows that the input holds no duplicates (`UniqueColumns`). Everything the
engine does for an aggregate then applies: partials, learned sizes, a hash on some of the columns, key
ranges, shared scans. It runs after JOIN_ORDER, so the join order and the estimates are DuckDB's own,
and before the shares, in plan A and plan B alike, so their table indexes stay aligned. The statement
one node runs is never changed. A `Distinct` operator is still in the facts, and runs whole, for a
DISTINCT ON and for a DISTINCT on something else than its input's columns, each once (DuckDB compares a
normalized value of an INTERVAL, a TIMETZ, a BIT or a VARIANT); every ALL form keeps its inputs.
DuckDB does not know how many distinct rows a DuckLake table holds, so the first run of a statement
can gather nearly unique rows into one task; its next runs are priced at what that run measured. The
search prices the bytes an exchange carries, never the time a partial takes, so partials that remove
almost nothing still win by those few bytes, on every run, as for any GROUP BY. A run's profile names
a GROUP BY with no aggregate call `Distinct` (`RunProfile.labelOf`).

**The decision** (`split.SplitDecider`, before any node is claimed). The gate: a lone SELECT outside a
transaction, at least 2 idle nodes that may read, the caller running no other distributed query
(`SplitCallers`, else `caller_busy`), tables of the pool's catalog sized from `ducklake_table_stats`,
the largest over `QOD_SPLIT_MIN_BYTES`, and the rate times their size reaching `QOD_SPLIT_MIN_SECONDS`.
Then the facts call on the router's pick (the coordinator) as the caller (`QuackHttpAdapter.factsCall`),
read by `split.engine.PlanFacts`: text past 16 MiB (`MaxTextBytes`, the FlightSQL edge's default
message limit) is `facts_too_large`, never parsed; an answer it cannot read, text nesting past 64
levels included, is `facts_unreadable` (quiet: types compare as text, so an alias can
over-refuse), and facts deeper than 128 operators read as `plan_too_deep`. Then the planner in two
steps (`EnginePlanner.prepare`, then `finish`, each inside `TooDeep.orElse`, `plan_too_deep`) at the
catalog's current snapshot, on the idle nodes, with the pool's cost model, the key range read
between them ("Key ranges" below); facts holding a join past 256 conditions are `facts_too_large`,
and a catalog read that throws (`Leaves.measure`, `Leaves.narrowed`) is `plan_failed`. Then the
rule, in order: cooling down; a refusal of the planner's (`invalid_graph` is a manager bug, logged
at ERROR by code); a column a producer stage would send that the exchange cannot carry
(`exchange_type`: an ENUM, `split.engine.ExchangeTypes`, refused before the run since an ENUM reads
back as VARCHAR; a named ENUM type prints its name, so the node's `qod_exchange_send` refusal at the
task's bind is the backstop and reruns the statement on one node); a predicted one-node time under
`QOD_SPLIT_MIN_SECONDS`, or under the predicted distributed time times `QOD_SPLIT_MIN_GAIN`
(`not_worth_it`); then split. Two bounds, in ms (1 to 60000, refused at boot otherwise):
`QOD_SPLIT_GATE_TIMEOUT_MS` (`split.gateTimeoutMs`, default 50) bounds the gate's read of table
sizes not read in the last 10 s (`SplitCatalog.SizeSeconds`), which every lone SELECT of a split
pool may wait, those that never distribute included, so it stays small; `QOD_SPLIT_PLAN_TIMEOUT_MS`
(`split.planTimeoutMs`, default 500) bounds the facts call, the key range read and the planner
together, for statements past the gate only. Past either the statement runs on one node (`timeout`)
and its shape does not cool (owner ruling): its next statement is decided again, so a shape whose
decisions always time out pays up to the bounds on every statement.
`qod_split_decide_duration_ms{tenant, pool, outcome}` (`split` or `one_node`, buckets 1 ms to 60 s)
times the facts call, the key range read and the planner together, for statements past the gate only
(nothing for one the gate decided), so the bound can be set from what statements take. A DuckLake
cut column's type travels to the writer as DuckDB prints it (`SplitType`: `TIMESTAMP WITH TIME ZONE`
for DuckLake's `timestamptz`, the spelling the stage writer renders; it reads `TIMESTAMPTZ` too).

**The cost model** (`split.engine.CostModel`, `ExchangeRates`). A stage's work is the stored bytes its
busiest node scans at the shape's rate (`secPerGib`) and the bytes it receives from exchanges, rows at
their width in memory, at `CostModel.ReceiveSecPerGib` (0.6 s per GiB, no setting, taken from the
recorded durations of stage tasks that read no table: a GiB of rows in memory costs a stage much less
than a GiB of columns read from files). A stage takes its work plus a fixed 0.25 s. A hash or range
exchange is sent while its stage works, so the stage takes the longer of the two, never their sum
(Ganguly, Hasan and Krishnamurthy, SIGMOD 1992); the stage of a CTE's definition shares its work among
its readers' exchanges (`Search.readersOf`), so none of it hides two. A gather or a broadcast adds its
whole sending (`Search.sendingSec`): one node receives every byte, DuckDB's estimate of a join's rows
is often far too low, and with that sending hidden the planner gathered raw join rows into one task
where it had aggregated or spread them, which no exchange guard judges.
A get reads, in each file it keeps, the stored size of the columns it outputs or filters on
(`ducklake_file_column_stats.column_size_bytes`, a nested column's summed over its leaves visible at
the snapshot, read for every file in one statement by `SplitCatalog.readBytes` and cached with the
column statistics) plus the file's footer, never more than the file nor less than one byte, so a
`count(*)` costs its footers. A file whose sizes the catalog lacks counts whole, and so does every
file of a get whose read columns the facts may hide: a row policy, a masked column, a name the table
does not hold, or no filter reported while DuckDB estimates fewer rows than the table holds
(`Leaves.readsOf`). Inlined rows count whole. One node's seconds, a broadcast small table read in
every task and the balance of the cut ranges are priced so (`Leaf.columnBytes`, `Leaf.readOf`); every
threshold that is a size compares the files' bytes (`Leaf.fileBytes`): `QOD_SPLIT_MIN_BYTES`,
`QOD_SPLIT_SMALL_TABLE_BYTES`, `QOD_ENGINE_DIMENSION_MAX_BYTES`, the exchange guard's quarter of the
bytes read, the share of files a key range keeps, and history's `bytes_read`.
An exchange moves each node's bytes at the pool's learned rate: the median of the last 32 rates of
producer tasks that sent at least 64 MiB, each its bytes over its duration, and
`CostModel.DefaultExchangeBytesPerSec` (1.5 s per GiB, about 683 MiB/s, taken from the recorded
durations of stage tasks that read no table) until a pool has one. The three defaults (a read, a
receive, a send) sit on the same dear side of what was recorded, so change one only with the others.
Only a stage that reads no table teaches the exchange rate (`EngineRunner`), as a task that scans lasts
as long as its scan; a pool with no such stage stays at the default. The median, never the best: a task
whose rows stay on its own node sends at memory speed. Rates are kept per replica and per pool, in
memory: a restart, or another replica, starts from the default. A shape's rate is the median of its
last 20 measured runs that read at least 64 MiB of columns, a measured run being a one-node run whose
first answer waits for every row the node reads (`SplitDecider.pipelineBreaker`, which walks the path
the first answer comes up: an ORDER BY, a top-n, an aggregate, a DISTINCT, a window with a partitioned
or ordered call, a set operation other than UNION ALL; under a LIMIT, a DISTINCT or a grouping with no
aggregate call streams) (`ShapeStats`, per replica, loaded from statement history at boot, only from
rows that record the columns' bytes, `column_bytes`, Liquibase `0081`: a row written before it priced
whole files, a unit the rate no longer has), else its pool's, else `QOD_SPLIT_DEFAULT_SEC_PER_GIB`
(2.0 s per GiB of columns read).
Both rates are learned only with `QOD_SPLIT_LEARN=true` (`quack-on-demand.split.learn`, default
false). By default neither is, from runs or from history: every decision reads the two defaults. It is
off because statements that split faster still stay on one node with it on, for two reasons.
`SplitDecider.gate` multiplies the shape's rate by each table's size counted once, while the rate was
learned over every read of the statement, so a statement that reads one table several times looks short
(`not_worth_it`), and one the gate refuses teaches nothing, so nothing corrects it. And a pool that has
learned how fast it reads but no exchange rate still prices its exchanges at the default. Turn it back
on by default only once both are fixed and a benchmark with it on is no slower than with it off. Sizes
are learned whatever it says ("Learned sizes" below).
Groups DuckDB does not know (owner ruling): DuckDB counts a key's distinct values only on its own
tables, so over a DuckLake table it estimates a GROUP BY at half its input rows (an expression) or all
of them (a column), and over any table when the key is an aggregate's result. An estimate of at least
half the input, the half rounded down, reads as unknown (`CostModel.groupsUnknown`): the partials are
then priced at their expected rows (`CostModel.expectedPartialRows`, the least expected cost of Chu, Halpern and
Seshadri, PODS 1999): the assumed bound, each task's partial at no more than its rows and
`CostModel.AssumedGroups` (100,000), plus `CostModel.UnknownGroupsWeight` (1%) of the gap up to the
most the input allows (DuckDB's estimate of the groups per task, at most the input's rows), and the
exchange, the final stage and the exchange guard's planned bytes from that, so a plan that gathers
the partials into one task pays for the chance that the groups do not shrink; a lower estimate is
used as it is. No setting changes either constant. The risk: a GROUP BY on a nearly unique key, an
id over a large table, is distributed and shuffles every row, which may take longer than one node
would. A deduplicating split's partial is priced at the larger of the aggregate's own partial and
the column's values read as unknown (their expected rows, as above), each row wider by the column,
or, once a run measured its partials (`Sizes.partialLearned`), at what it measured; those partials
bound the aggregate's groups from above only, never from below (`Measured.groupsWithin`), as a task
sends a row per group and value; a global one over a nearly unique column (an order number) gathers
about every row into its final, which the gather guard judges. A gathered grouping-sets split is
priced as a GROUP BY at its finest grouping and its final's work over the sets is not, so a rollup
over a nearly unique key tuple gathered into its one final task may take longer than one node would.
A hashed one's partials are priced over every set (`CostModel.setPartialRows`: the finest grouping's
for a set of every group, one row per task for the empty set, and each other set's as groups nothing
counts, bounded by the finest grouping's), each row wider by its set id; hashed on a subset of few
values, few final tasks receive rows, a skew the model does not price. Both splits start from the
finest grouping's partials (`Sizes.pricedPartials`), priced from the aggregate's rows unless none of
its sets is its finest grouping (`holdsFinest`; GROUPING SETS ((g), (x)), never a ROLLUP or a CUBE):
its rows then count its sets' groups, never its finest grouping's, so neither DuckDB's estimate of
them nor a figure a run measured or corrected is read as its finest groups, and its finest partials
are priced as groups nothing counts, their expected rows with its input as the most groups. A cut
whose every file holds NULLs saves nothing, so such a statement stays on one node
(`one_node_cheaper`).

**Learned sizes** (`split.engine.LearnedSizes`, `Measured`, `Sizes`, `OperatorSignature`). What runs
measure of a statement's operators is learned always, with no switch (`QOD_SPLIT_LEARN` gates the
rates only), in a `LearnedSizes.Store` (`of` reads it, `learn` teaches it) kept in memory per
replica, so a restart forgets it and a replica learns only from its own runs: by pool, then
statement shape (at most `LearnedSizes.MaxShapesPerPool`, 1000 shapes per pool, the least recently
used forgotten first), then `OperatorSignature` (an operator's kind, what it computes, its output
types and its inputs' signatures; never a constant, an IN list's length, a LIMIT count, an estimate
or a column id), each figure of a `Correction` the latest measurement of it. At the end of each
attempt that answered or ended on an overrun, every producing stage whose tasks all answered (and
the overrun's, scaled to its tasks) teaches (`Measured`). An aggregate run as a partial bounds its
own rows: partials of `s` rows from `t` tasks put them within `s / t` and `s` (a gathered
grouping-sets aggregate's within `s / t`, or one row when none of its sets is the finest grouping,
and `s` times its sets; a hashed one's, whose partials hold every set, within `s / t` and `s`), the
aggregates bounded bottom-up; partials scaled from the tasks that answered an overrun
(`Observed.extrapolated`) bound them from below only, since the tasks still running may hold groups
the answered ones did not; and it teaches its partials' rows over what the plan priced them at
before any learned factor (`Sizes.pricedPartials`), a hashed grouping-sets aggregate's factor
counting every set's rows. Hashed partials teach nothing about a grouping-sets aggregate none of
whose sets is the finest grouping, no bound and no factor: they bound only its sets' rows, which say
nothing about its finest grouping, and the stage of its finals measures its rows when it counts
them. A root run whole or as a final teaches its rows (below a projection, an order or a window,
which keep their input's rows, those of the first operator that is none of them) over what the plan
assumed from its inputs, with every operator the run measured counted at its measured rows and the
aggregates' bounds in place; and its bytes per row, only from an exchange that carried at least 2048
rows (`Measured.RowsPerChunk`) per chunk collection its producers opened, since DuckDB counts a
whole chunk at its allocation. Each producer task's answer reports those collections in its last
column (qod-node's `qod_exchange_send`, one per thread and partition it sends to and one more after
each flush); when a node of an earlier build writes the run's stages, its tasks answer without the
count, which teaches rows but no width (a node of an earlier build running this release's task fails
at bind instead). Each figure is taught over the sizes the attempt was planned with
(`EnginePlan.sizes`, its kept shares included), so the shape's next plan with the same shares
assumes back what the run measured. An attempt killed, failed or timed out teaches nothing; a
re-planned run's first attempt has taught from its overrun already. The decider reads what was
learned once the planner's first step has measured the facts and sets it on that step's answer
(`Prepared.corrections`); the second step prices every operator through `Sizes`: DuckDB's estimate
scaled by what its inputs learned or a key range kept, then by its own correction, each cap the
larger of its bound and the estimate, a limit or a top-n never under the smaller of its estimate and
its input's rows past its offset, so a plan with nothing learned and no key range plans on the
estimates. A key range's kept share ("Key ranges" below) scales only its get and the operators
between it and its join (`Sizes.keptUntil`): that join and everything above it read the fact as if
the get kept every file, since the range drops only rows that join drops anyway and DuckDB's
estimate of the join already counts the dimension's filter. The search multiplies an aggregate's
priced partials by its learned factor, never past its input's rows, and an aggregate whose rows a
run measured or corrected has its partials priced as groups DuckDB knows (each task at most its rows
and the groups), never at the expected rows of groups it does not ("The cost model" above), save a
grouping-sets aggregate none of whose sets is its finest grouping, whose rows never price its finest
partials; it prices an operator's bytes at its learned bytes per row in place of its type widths.
One node's seconds read none of it. A statement with no shape reads and teaches nothing; a policy
holder's run teaches nothing, and a get its policies mask or filter signs apart, as does every
operator above it. A read of the store that fails plans the statement without what was learned,
logged at ERROR.

**Key ranges** (`split.engine.KeyRanges`, `KeyRangeSql`, `Leaves.narrowed`). For each equality join
that restricts a large fact get (above `QOD_SPLIT_SMALL_TABLE_BYTES`, its key a plain unmasked
integral, decimal or date column that cuts well, judged on the bytes of its files, as how a key
cuts the files is their layout's) to a small filtered dimension (its gets within
`QOD_ENGINE_DIMENSION_MAX_BYTES`, default 64 MiB, none row-filtered, at least one filter term),
along a path on which a fact row whose key matches no dimension row cannot reach the answer (inner
joins, the preserved side of a left or right join, the kept side of a semi, anti or mark join,
non-rolled aggregates; see `KeyRanges`' scaladoc), the planner asks the least and the greatest key
the dimension keeps: at most 8 asks, one `UNION ALL` read of at most 64 KiB, every table named
`AT (VERSION => N)` at the planner's snapshot, run by the decider on the coordinator as the system
principal (`QuackHttpAdapter.systemRows`) within half of what is left of `QOD_SPLIT_PLAN_TIMEOUT_MS`
and never more than half of it. The answer narrows the fact's files (`>= lo`, `<= hi` on the
column's statistics) before the search, the cuts are found again on what remains, and every read of
the fact in the stage graph carries `keep` (`col >= lo AND col <= hi`, `false` when the read found
no key), which qod-node's stage writer adds to every task. The decider skips the read when the
shape is cooling down or one node's predicted seconds are under `QOD_SPLIT_MIN_SECONDS`, as no range
changes that decision. A read that fails, is refused (logged at ERROR: the manager's own SQL refused,
or the node failed to run it) or times out plans the statement without ranges; so does a busy
catalog permit at the second step. A ranged plan the planner would refuse while the plan without
ranges splits answers the plan without ranges (`finish`), and a ranged `invalid_graph` is still logged at ERROR. A graph of fewer than two stages is
`one_node_cheaper` (`StageGraph.tooFewStages`, which the node refuses); a final stage that is not
last is `invalid_graph`. One node is priced on the files the ranges keep too, whichever of the two
plans is judged, and so are the bytes its run teaches a rate from (`BytesRead.columns`, history's
`column_bytes`): DuckDB hands a join's least and greatest key to the scan under it, so one node skips
the files a range drops, and a statement whose range keeps few of them stays there. History's
`bytes_read` counts the files before any range. A one-node run whose ranges were not read (the read
failed, or was skipped) teaches over every file, so its shape's rate reads low until later runs
outvote it. The exchange guard judges the narrowed bytes of the reads the chosen
plan runs (`EnginePlan.readBytes`: the gets it reaches, a chosen share's cover in place of the parts
it covers). The search prices a narrowed get, and the operators between it and its key range's join,
at the share of files the range keeps, and that join and what lies above it as if the get kept every
file (`Sizes.keptUntil`, "Learned sizes" above); a fact narrowed to few files may still be read
whole by one task rather than cut, or cut by the bounds of a larger read of its family in its stage,
which may leave all its files in one range. The decider's read is pinned to the run's snapshot, so a range holds every key the run's tasks meet. `0` turns the reads off.

**Shared scans** (qod-node's `shared_scans.cpp`, `split.engine.Sharing`). The facts call groups the
parts of a statement that read the same tables through the same joins and groupings, and differ only
in their predicates, their aggregate calls or the columns they read. The parts are plain aggregates
over inner joins, filters and projections, and those regions themselves. For each group it builds,
on a second planning of the statement, a covering part: the shared predicates, the OR of the others,
each part's calls under its own `FILTER`, and a count per part for grouped parts, whose groups no
row of the part reaches stay absent. Each part gets a compensation that reads the cover. A group is
offered only when everything a cover evaluates over rows a part never saw raises nothing
(`MayRaise`). An aggregate call itself is exempt, as its `FILTER` keeps the part's own rows; its
arguments, its `FILTER` and its `ORDER BY` keys are not, since DuckDB computes them over every row.
Aggregates grouping on a type whose equal values may differ (FLOAT, DOUBLE, INTERVAL, VARIANT, or a type
holding one: 0.0 and -0.0, 30 days and a month) are grouped only when alike in full
(`GroupsEqualValuesThatDiffer`), as a cover would keep one part's value for another; the reads under
them still group.
At most 8 groups are offered. A part that is a materialized CTE's definition is never grouped, since
it cannot be replaced, and a group is dropped when a later DuckDB pass narrows a compensation's
columns below its part's width. A cover's references read its columns by position, so a projection
over the cover keeps the order they had where it was built. A part's own columns can still move
after the shares are built (a pass that swaps a join's children moves the join's columns, each
keeping its binding), so each compensation is put in its part's final order, column by column
through their bindings, and a group whose part's final columns are not the ones recorded before
that pass is dropped. The planner adds shares greedily while one lowers the predicted time
(`Sharing.choose`, each round the share that lowers it most); no setting turns sharing off or
changes how shares are chosen. The
one-node baseline counts the statement's own reads only, while the exchange guard judges the reads the
chosen plan runs (`EnginePlan.readBytes`). A chosen share's cover runs once, as a CTE definition in
a stage of its own, and its compensations read its answer; the stage graph names the shares a run
takes (`shared`). A refused shared plan falls back to the plan with no share, at the same key
ranges, before the key ranges' own fallback and before one node (`EnginePlanning.sharedRefusal`; a
shared `invalid_graph` is still logged at ERROR). The writer refuses a share the facts do not offer
(`bad stage graph: shared`). Sharing never crosses a statement, so never a principal, a snapshot or
a policy set. Each task applies the node's policies when it binds, the cover's scans included.

**Windows and full joins split by key** (`split.engine.Placement`, `Search`). A full join whose two
inputs are hashed alike on its plain equality pairs places its rows by each pair merged
(`HashKey.merges`): a matched row's two values are equal, and a row one side alone holds sits where
that side's value hashes, so every row sits where the first non-NULL of the pair hashes. A
projection column merging that pair (its facts' `merge`, in either order) carries the placement, so
a window, an aggregate or a distinct on it runs where the join ran. A merge alone covers nothing,
and a range placement under a full join is opaque; a `COALESCE` left inside an aggregate's key
expression is an expression key and plans as any expression key does. `PlanFacts.check` refuses a
`merge` naming other than two distinct columns before it, of its type, that its projection's child
outputs (`facts_unreadable`). An aggregate, a window, a distinct or an equality join also hashes on
each nonempty strict subset of its keys that another operator's partition keys come from, at most
`Search.MaxSubsets` (8) per operator, the larger first, each in its keys' order (Selinger et al.'s
interesting orders, as partitionings; Zhou, Larson and Chaiken, ICDE 2010). The operators that
prompt subsets are those that partition (`Search.partitionKeys`): an equality join on its pairs,
unless it only broadcasts or gathers (null-aware, or of no known type); a plain aggregate on its
groups, never a grouping-sets one; a window on its keys, or on the column keys all its calls share
when they partition differently; a distinct on its columns. An operator's keys come from every
column `Search.lineage` finds back through `from`, a compensation's copies, a merged column's two
columns and the plain pairs of inner joins, and a join's cast pair counts by its uncast side only,
the side a hash on the pair keeps together. A hash on a subset costs what the hash on all the keys
costs, so on equal cost the plan with fewer subset exchanges wins (`PNode.subsetMoves`), then the
distribution as before: a coarser partitioning, whose skew the cost model does not price, is chosen
only where it costs less. An aggregate offers its input hashed on such a subset and run whole, and
its partials hashed on it into the final: the writer (`CheckPartialAggregate`) accepts a partial
aggregate hashed on a nonempty subsequence of its groups, in their order, each as its group's type,
as each group's partials still meet in one task, where the final regroups them by every group.
When `Search.hashesSets` holds, a grouping-sets aggregate's partials may also be hashed the same
way, on all its groups or on such a subset that every nonempty set holds a group of (a set holding
none would land whole in one task); otherwise they are only gathered. A window whose calls partition
differently hashes on the column keys every call shares, and gathers when they share none. With the
groups unknown, an aggregate's partials are priced at their expected rows ("The cost model" above:
the assumed bound plus 1% (`CostModel.UnknownGroupsWeight`) of the gap up to the most the input
allows), so a plan that gathers them into one task pays for the chance that they do not shrink. The
stage graph stays format 3: a writer of an earlier build refuses a partial hashed on some of its
groups (`bad stage graph`), an error and never a wrong answer. The planner trace is a test tool:
`QOD_PLAN_TRACE=q51,q97 sbt "testOnly *TpcdsPlanTraceSpec"` writes `target/plan-trace/<query>.txt`
for each TPC-DS query it names (the alternatives each search priced, then the planner's answer),
planned from the recorded SF1000 facts as `TpcdsKeyRangesSpec` plans them; with no `QOD_PLAN_TRACE`
it cancels.
