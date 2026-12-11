package ai.starlake.quack.observability.metrics

import io.micrometer.core.instrument.{DistributionSummary, MeterRegistry}

/** The distributed engine's meters, with tenant and pool labels (design: "Configuration, metrics,
  * history"): `qod_engine_runs_total{outcome}` for each run whose writer answered (`completed`: its
  * final stage answered; `rerun`: it ended before the answer's first byte and the statement ran on
  * one node; `failed`: it ended without an answer and the statement did not run again, a kill or a
  * token revocation; `replanned`: an attempt an overrun ended that planned the statement again,
  * counted beside the statement's own outcome), `qod_engine_stages` (the run's stage count),
  * `qod_engine_tasks_total{outcome}` (`ok`, `failed`, `refused`, `cancelled`) and
  * `qod_engine_stream_bytes_per_sec` (each producer task's stream to one partition past one
  * flow-control window, [[EngineInstruments.StreamFloorBytes]]: its bytes over the task's whole
  * time, so a lower bound of the stream's own rate), the three left out for a principal holding
  * column or row policies ([[ai.starlake.quack.split.engine.EngineRun.shapeShown]]),
  * `qod_engine_exchange_bytes` (the bytes a run's producers sent) and
  * `qod_engine_writer_refusals_total{code}`, the writer's refusals by code
  * ([[ai.starlake.quack.split.engine.PlanWrite.Codes]], anything else recorded as `other`), and,
  * once per attempt after its closes and never for such a principal, what its tasks measured of
  * themselves: `qod_engine_measured_operators_total{outcome}` (each target a task's report names,
  * exchange inputs aside: `matched` when exactly one operator of the plan has its key, else
  * `unmatched`) and `qod_engine_task_reports_total{outcome}` (each task the attempt ran: `reported`
  * when its node answered a report of it, else `unreported`). Every label set stays bounded. These
  * are operators' meters: no principal reads them.
  */
final class EngineInstruments(registry: MeterRegistry):

  def run(
      tenant: String,
      pool: String,
      outcome: String,
      stages: Option[Int],
      exchangeBytes: Long
  ): Unit =
    registry
      .counter(EngineInstruments.Runs, "tenant", tenant, "pool", pool, "outcome", outcome)
      .increment()
    stages.foreach(n => summary(EngineInstruments.Stages, tenant, pool).record(n.toDouble))
    summary(EngineInstruments.ExchangeBytes, tenant, pool).record(exchangeBytes.toDouble)

  /** A producer task's stream of `bytes` to one partition, the task lasting `ms`. */
  def stream(tenant: String, pool: String, bytes: Long, ms: Long): Unit =
    if bytes >= EngineInstruments.StreamFloorBytes && ms > 0 then
      summary(EngineInstruments.StreamRate, tenant, pool).record(bytes * 1000.0 / ms)

  def task(tenant: String, pool: String, outcome: String): Unit =
    registry
      .counter(EngineInstruments.Tasks, "tenant", tenant, "pool", pool, "outcome", outcome)
      .increment()

  /** An attempt's in-stage measurement: the targets its reports named that matched an operator of
    * the plan and those that did not, and the tasks it ran that reported and those that did not.
    */
  def inStage(
      tenant: String,
      pool: String,
      matched: Long,
      unmatched: Long,
      reported: Long,
      unreported: Long
  ): Unit =
    def count(name: String, outcome: String, n: Long): Unit =
      registry
        .counter(name, "tenant", tenant, "pool", pool, "outcome", outcome)
        .increment(n.toDouble)
    count(EngineInstruments.MeasuredOperators, "matched", matched)
    count(EngineInstruments.MeasuredOperators, "unmatched", unmatched)
    count(EngineInstruments.TaskReports, "reported", reported)
    count(EngineInstruments.TaskReports, "unreported", unreported)

  def writerRefusal(tenant: String, pool: String, code: String): Unit =
    val label =
      if ai.starlake.quack.split.engine.PlanWrite.Codes.contains(code) then code else "other"
    registry
      .counter(EngineInstruments.WriterRefusals, "tenant", tenant, "pool", pool, "code", label)
      .increment()

  private def summary(name: String, tenant: String, pool: String): DistributionSummary =
    DistributionSummary.builder(name).tag("tenant", tenant).tag("pool", pool).register(registry)

object EngineInstruments:
  val Runs              = "qod_engine_runs_total"
  val Stages            = "qod_engine_stages"
  val Tasks             = "qod_engine_tasks_total"
  val ExchangeBytes     = "qod_engine_exchange_bytes"
  val WriterRefusals    = "qod_engine_writer_refusals_total"
  val StreamRate        = "qod_engine_stream_bytes_per_sec"
  val MeasuredOperators = "qod_engine_measured_operators_total"
  val TaskReports       = "qod_engine_task_reports_total"

  /** A stream's flow-control window (plan 4: 4 MiB, fixed): a smaller stream is sent in one window,
    * which no round trip slows, so its rate says nothing of the network.
    */
  val StreamFloorBytes: Long = 4L << 20

  val Completed = "completed"
  val Rerun     = "rerun"
  val Failed    = "failed"

  /** An attempt an overrun ended and that re-planned (design: Phase 5, D8): counted once per
    * re-plan, beside the statement's own outcome.
    */
  val Replanned = "replanned"

  /** No-op twin backed by an empty CompositeMeterRegistry, as SplitInstruments.noop. */
  val noop: EngineInstruments =
    new EngineInstruments(new io.micrometer.core.instrument.composite.CompositeMeterRegistry())
