package ai.starlake.quack.observability.metrics

import io.micrometer.core.instrument.{DistributionSummary, MeterRegistry}

/** The distributed engine's meters, with tenant and pool labels (design: "Configuration, metrics,
  * history"): `qod_engine_runs_total{outcome}` for each run whose writer answered (`completed`: its
  * final stage answered; `rerun`: it ended before the answer's first byte and the statement ran on
  * one node; `failed`: it ended without an answer and the statement did not run again, a kill or a
  * token revocation), `qod_engine_stages` (the run's stage count) and
  * `qod_engine_tasks_total{outcome}` (`ok`, `failed`, `refused`, `cancelled`), both left out for a
  * principal holding column or row policies
  * ([[ai.starlake.quack.split.engine.EngineRun.shapeShown]]), `qod_engine_exchange_bytes` (the
  * bytes a run's producers sent) and `qod_engine_writer_refusals_total{code}`, the writer's
  * refusals by code ([[ai.starlake.quack.split.engine.PlanWrite.Codes]], anything else recorded as
  * `other`). Every label set stays bounded. These are operators' meters: no principal reads them.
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

  def task(tenant: String, pool: String, outcome: String): Unit =
    registry
      .counter(EngineInstruments.Tasks, "tenant", tenant, "pool", pool, "outcome", outcome)
      .increment()

  def writerRefusal(tenant: String, pool: String, code: String): Unit =
    val label =
      if ai.starlake.quack.split.engine.PlanWrite.Codes.contains(code) then code else "other"
    registry
      .counter(EngineInstruments.WriterRefusals, "tenant", tenant, "pool", pool, "code", label)
      .increment()

  private def summary(name: String, tenant: String, pool: String): DistributionSummary =
    DistributionSummary.builder(name).tag("tenant", tenant).tag("pool", pool).register(registry)

object EngineInstruments:
  val Runs           = "qod_engine_runs_total"
  val Stages         = "qod_engine_stages"
  val Tasks          = "qod_engine_tasks_total"
  val ExchangeBytes  = "qod_engine_exchange_bytes"
  val WriterRefusals = "qod_engine_writer_refusals_total"

  val Completed = "completed"
  val Rerun     = "rerun"
  val Failed    = "failed"

  /** No-op twin backed by an empty CompositeMeterRegistry, as SplitInstruments.noop. */
  val noop: EngineInstruments =
    new EngineInstruments(new io.micrometer.core.instrument.composite.CompositeMeterRegistry())
