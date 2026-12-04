package ai.starlake.quack.observability.metrics

import io.micrometer.core.instrument.{DistributionSummary, MeterRegistry}

/** The split decision's meters (spec: "Configuration and metrics"), with tenant and pool labels:
  * `qod_split_decisions_total{decision, basis}` for a decision judged by a rate (basis
  * `shape_rate`, `pool_rate`, `default_rate`, `gate`, `cooling_down` or `remembered`),
  * `qod_split_fallback_total{reason}` for every statement that ran on one node, decided so or after
  * its run ended, and `qod_split_gain` for a completed engine run with a baseline. The engine run's
  * own meters are [[EngineInstruments]]'. Reasons arrive labelled by their callers
  * ([[ai.starlake.quack.split.SplitDecision.label]]), so the label sets stay bounded.
  */
final class SplitInstruments(registry: MeterRegistry):

  def decision(tenant: String, pool: String, decision: String, basis: String): Unit =
    registry
      .counter(
        SplitInstruments.Decisions,
        "tenant",
        tenant,
        "pool",
        pool,
        "decision",
        decision,
        "basis",
        basis
      )
      .increment()

  def fallback(tenant: String, pool: String, reason: String): Unit =
    registry
      .counter(SplitInstruments.Fallbacks, "tenant", tenant, "pool", pool, "reason", reason)
      .increment()

  def gain(tenant: String, pool: String, gain: Double): Unit =
    summary(SplitInstruments.Gain, tenant, pool).record(gain)

  private def summary(name: String, tenant: String, pool: String): DistributionSummary =
    DistributionSummary.builder(name).tag("tenant", tenant).tag("pool", pool).register(registry)

object SplitInstruments:
  val Decisions = "qod_split_decisions_total"
  val Fallbacks = "qod_split_fallback_total"
  val Gain      = "qod_split_gain"

  /** No-op twin backed by an empty CompositeMeterRegistry, as AuthzInstruments.noop. */
  val noop: SplitInstruments =
    new SplitInstruments(new io.micrometer.core.instrument.composite.CompositeMeterRegistry())
