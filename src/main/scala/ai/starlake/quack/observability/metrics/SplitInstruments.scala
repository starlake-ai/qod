package ai.starlake.quack.observability.metrics

import io.micrometer.core.instrument.{DistributionSummary, MeterRegistry}

/** The split decision's and the split runs' meters (spec: "Configuration and metrics"), with tenant
  * and pool labels: `qod_split_decisions_total{decision, basis}` for a decision judged by a rate
  * (basis `shape_rate`, `pool_rate`, `default_rate`, `gate`, `cooling_down` or `remembered`),
  * `qod_split_fallback_total{reason}` for every statement that ran on one node, decided so or after
  * its run ended; for each run whose fragments launched, `qod_split_total{mode, outcome}`
  * (`completed`, `rerun`), `qod_split_fragments`, `qod_split_seconds`,
  * `qod_split_small_table_bytes` and, where measured, `qod_split_bytes_read_ratio`;
  * `qod_split_gain` for a completed run with a baseline; `qod_split_writer_refusals_total{member}`
  * for each spec the writer refused, by the spec member it named; and
  * `qod_split_drop_failures_total` for each partial table a run could not drop, left on its
  * coordinator until the node restarts. Reasons arrive labelled by their callers; the class bounds
  * `member` itself ([[SplitInstruments.WriterMembers]], anything else recorded as `other`), so the
  * label sets stay bounded.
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

  def run(
      tenant: String,
      pool: String,
      mode: String,
      outcome: String,
      fragments: Int,
      seconds: Double,
      smallTableBytes: Long,
      bytesReadRatio: Option[Double]
  ): Unit =
    registry
      .counter(
        SplitInstruments.Runs,
        "tenant",
        tenant,
        "pool",
        pool,
        "mode",
        mode,
        "outcome",
        outcome
      )
      .increment()
    summary(SplitInstruments.FragmentCount, tenant, pool).record(fragments.toDouble)
    summary(SplitInstruments.Seconds, tenant, pool).record(seconds)
    summary(SplitInstruments.SmallTableBytes, tenant, pool).record(smallTableBytes.toDouble)
    bytesReadRatio.foreach(r => summary(SplitInstruments.BytesReadRatio, tenant, pool).record(r))

  def gain(tenant: String, pool: String, gain: Double): Unit =
    summary(SplitInstruments.Gain, tenant, pool).record(gain)

  def writerRefusal(tenant: String, pool: String, member: String): Unit =
    val label = if SplitInstruments.WriterMembers.contains(member) then member else "other"
    registry
      .counter(SplitInstruments.WriterRefusals, "tenant", tenant, "pool", pool, "member", label)
      .increment()

  def dropFailure(tenant: String, pool: String): Unit =
    registry.counter(SplitInstruments.DropFailures, "tenant", tenant, "pool", pool).increment()

  private def summary(name: String, tenant: String, pool: String): DistributionSummary =
    DistributionSummary.builder(name).tag("tenant", tenant).tag("pool", pool).register(registry)

object SplitInstruments:
  val Decisions       = "qod_split_decisions_total"
  val Fallbacks       = "qod_split_fallback_total"
  val Runs            = "qod_split_total"
  val Gain            = "qod_split_gain"
  val FragmentCount   = "qod_split_fragments"
  val Seconds         = "qod_split_seconds"
  val BytesReadRatio  = "qod_split_bytes_read_ratio"
  val SmallTableBytes = "qod_split_small_table_bytes"
  val WriterRefusals  = "qod_split_writer_refusals_total"
  val DropFailures    = "qod_split_drop_failures_total"

  /** The members of the writer's spec a refusal can name: the only values of the `member` label of
    * [[WriterRefusals]], any other text being recorded as `other`.
    */
  val WriterMembers: Set[String] =
    Set("v", "sql", "snapshot", "fragments", "combine", "schema", "cuts", "run", "cap", "spec")

  /** No-op twin backed by an empty CompositeMeterRegistry, as AuthzInstruments.noop. */
  val noop: SplitInstruments =
    new SplitInstruments(new io.micrometer.core.instrument.composite.CompositeMeterRegistry())
