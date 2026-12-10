package ai.starlake.quack.split.engine

/** Holds a run's broadcasts and its gathers that close a partial aggregate to [[Slack]] times what
  * the plan priced them at, never under a floor. The planner broadcasts only what it estimates
  * under `broadcastMaxBytes` (design: Phase 5, D7), so a broadcast past that setting is a
  * misestimate, and every reader task would hold all of it; but DuckDB holds bytes the estimate
  * does not count (a chunk at its allocation, strings), and an attempt the guard ends costs its
  * producers' work and a re-plan. So a broadcast is judged only past the larger of
  * `broadcastMaxBytes`, [[BroadcastFloorBytes]] and [[Slack]] times its planned bytes
  * ([[broadcastLimit]]): a misestimate by a margin a reader holds runs on. A broadcast is judged
  * whatever its producer's root runs, a CTE's definition included (which has no planned figure: the
  * setting is its limit). A gather that closes a partial aggregate holds the aggregate's partials,
  * split at its finest grouping, gathered into the one task that runs the final. That reader is one
  * task, so such a gather far past its price means the plan was chosen for work it does not have:
  * that task would do alone what the plan meant to spread. A gather of a result its producer runs
  * whole (a join, a filter, a projection, a final already spread) is never judged. TPC-DS q67 at
  * scale factor 1000: its rollup, split at its finest grouping and priced at
  * [[CostModel.AssumedGroups]] (before the expected rows of [[CostModel.expectedPartialRows]]),
  * planned 0.12 GiB for the gather and sent about 80 GiB, and its one final task outlasted the
  * whole statement on one node. The attempt ends at the first producer answer that takes a
  * broadcast or such a gather past its limit, logged at WARN (`broadcast_overrun` or
  * `gather_overrun`): a plan that carries a [[Replanner]] plans once more with what the attempt
  * measured, and the statement runs on one node when it has none, when that plan is not a second
  * attempt, or when the second attempt overruns too. The shape cools down only when the run taught
  * nothing ([[ai.starlake.quack.split.SplitFeedback.OverrunReasons]]): what it measured otherwise
  * prices the exchange in the shape's next plan.
  */
object ExchangeGuard:

  /** How far past its planned bytes a gather or a broadcast may grow: only a misestimate is judged,
    * never an exchange the planner priced large and chose anyway.
    */
  val Slack: Double = 8

  /** What any gather may hold: a small gather is never worth a rerun. A constant, not
    * `broadcastMaxBytes` (its default), so a profile that shrinks broadcasts does not shrink it.
    */
  val FloorBytes: Long = 1L << 30

  /** What any broadcast may hold, whatever `broadcastMaxBytes` says: a broadcast under it is never
    * worth a rerun. What DuckDB holds counts a chunk at its allocation, so a few rows can pass a
    * small setting. A constant, so a profile that shrinks the setting keeps its broadcasts.
    */
  val BroadcastFloorBytes: Long = 64L << 20

  /** The share of the bytes the distributed plan reads (its files' bytes after pruning and after
    * its key ranges, [[EnginePlan.readBytes]]) any gather may hold: past it, the one task reading
    * the gather holds a large share of the run's whole input. A gather of narrow keys that do not
    * shrink (TPC-DS q97) stays well under it and keeps its gain. Not the statement's unnarrowed
    * bytes ([[EnginePlanning.bytesRead]]): a key range keeping a quarter of a fact or less would
    * put that share past everything the run reads, and the guard would never end it.
    */
  val ReadShare: Double = 0.25

  /** The most bytes (as DuckDB holds them) a gather planned at `planned` bytes may receive, in a
    * plan that reads `readBytes` bytes of files (after pruning and after its key ranges).
    */
  def limit(planned: Double, readBytes: Long): Double =
    math.max(FloorBytes.toDouble, math.max(planned * Slack, readBytes * ReadShare))

  /** The most bytes (as DuckDB holds them) a broadcast planned at `planned` bytes may receive: the
    * larger of `broadcastMaxBytes`, [[BroadcastFloorBytes]] and [[Slack]] times `planned`; the
    * first two when it has no planned figure (a CTE's definition).
    */
  def broadcastLimit(planned: Option[Double], broadcastMaxBytes: Long): Double =
    math.max(
      math.max(broadcastMaxBytes, BroadcastFloorBytes).toDouble,
      planned.fold(0.0)(_ * Slack)
    )

  /** An exchange past its limit: its kind, what its producers sent so far, and the limit. */
  final case class Overrun(exchange: Int, kind: ExchangeKind, sent: Long, limit: Double)

  /** The first exchange of `graph`, by id, whose producers sent past its limit, with what they sent
    * and that limit; `sent` is what they reported so far, by exchange ([[RunState.exchangeBytes]]).
    * Judged: every broadcast, against [[broadcastLimit]] of its `planned` figure and
    * `broadcastMaxBytes` (the planner's own setting); and every gather whose producing stage's root
    * runs in [[OpMode.Partial]] that `planned` holds a figure for, against [[limit]] of it and
    * `readBytes` (what the plan reads, after its key ranges, [[EnginePlan.readBytes]]). Never a
    * hash or a range exchange, nor a gather of a root run whole.
    */
  def overrun(
      graph: StageGraph,
      planned: Map[Int, Double],
      readBytes: Long,
      sent: Map[Int, Long],
      broadcastMaxBytes: Long
  ): Option[Overrun] =
    val broadcasts = graph
      .exchangesOf(ExchangeKind.Broadcast)
      .map(e =>
        Overrun(
          e.id,
          ExchangeKind.Broadcast,
          sent.getOrElse(e.id, 0L),
          broadcastLimit(planned.get(e.id), broadcastMaxBytes)
        )
      )
    val gathers = graph
      .exchangesOf(ExchangeKind.Gather)
      .filter(closesPartial(graph, _))
      .flatMap(e =>
        planned
          .get(e.id)
          .map(p =>
            Overrun(e.id, ExchangeKind.Gather, sent.getOrElse(e.id, 0L), limit(p, readBytes))
          )
      )
    (broadcasts ++ gathers).sortBy(_.exchange).find(o => o.sent.toDouble > o.limit)

  /** Whether `e`'s producing stage runs its root as an aggregate's partial. */
  private def closesPartial(graph: StageGraph, e: Exchange): Boolean =
    val producer = graph.stage(e.from)
    producer.ops.exists(o => o.op == producer.root && o.mode == OpMode.Partial)
