package ai.starlake.quack.observability.metrics

import io.micrometer.core.instrument.MeterRegistry

/** The split decision's counters (spec: "Configuration and metrics"), with tenant and pool labels:
  * `qod_split_decisions_total{decision, basis}` for a decision judged by a rate (basis
  * `shape_rate`, `pool_rate`, `default_rate`, `gate` or `cooling_down`), and
  * `qod_split_fallback_total{reason}` for every statement decided onto one node. Reasons arrive
  * labelled (`SplitDecision.label`), so the label set stays bounded.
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

object SplitInstruments:
  val Decisions = "qod_split_decisions_total"
  val Fallbacks = "qod_split_fallback_total"

  /** No-op twin backed by an empty CompositeMeterRegistry, as AuthzInstruments.noop. */
  val noop: SplitInstruments =
    new SplitInstruments(new io.micrometer.core.instrument.composite.CompositeMeterRegistry())
