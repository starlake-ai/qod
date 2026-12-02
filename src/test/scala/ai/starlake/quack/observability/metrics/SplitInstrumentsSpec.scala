package ai.starlake.quack.observability.metrics

import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import io.micrometer.prometheusmetrics.{
  PrometheusConfig as MmPrometheusConfig,
  PrometheusMeterRegistry
}
import scala.jdk.CollectionConverters.*

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class SplitInstrumentsSpec extends AnyFlatSpec with Matchers:

  "SplitInstruments" should "count decisions by basis and one-node runs by reason, per tenant and pool" in {
    val reg = new SimpleMeterRegistry
    val si  = new SplitInstruments(reg)
    si.decision("acme", "bi", "split", "shape_rate")
    si.decision("acme", "bi", "split", "shape_rate")
    si.decision("acme", "bi", "one_node", "gate")
    si.fallback("acme", "bi", "not_worth_it")
    reg
      .counter(
        SplitInstruments.Decisions,
        "tenant",
        "acme",
        "pool",
        "bi",
        "decision",
        "split",
        "basis",
        "shape_rate"
      )
      .count() shouldBe 2.0
    reg
      .counter(
        SplitInstruments.Decisions,
        "tenant",
        "acme",
        "pool",
        "bi",
        "decision",
        "one_node",
        "basis",
        "gate"
      )
      .count() shouldBe 1.0
    reg
      .counter(SplitInstruments.Fallbacks, "tenant", "acme", "pool", "bi", "reason", "not_worth_it")
      .count() shouldBe 1.0
  }

  it should "export both counters under the spec's Prometheus names" in {
    val prom = new PrometheusMeterRegistry(MmPrometheusConfig.DEFAULT)
    val si   = new SplitInstruments(prom)
    si.decision("acme", "bi", "one_node", "cooling_down")
    si.fallback("acme", "bi", "cooling_down")
    val lines = prom.scrape().linesIterator.toList
    lines.exists(_.startsWith("qod_split_decisions_total{")) shouldBe true
    lines.exists(_.startsWith("qod_split_fallback_total{")) shouldBe true
  }

  it should "take counts through noop without a registry" in {
    noException should be thrownBy SplitInstruments.noop.fallback("acme", "bi", "timeout")
  }

  it should "count a run by mode and outcome and record its shape, per tenant and pool" in {
    val reg = new SimpleMeterRegistry
    val si  = new SplitInstruments(reg)
    si.run("acme", "bi", "split_scan", "completed", 4, 2.5, 1024L, Some(1.1))
    si.run("acme", "bi", "split_scan", "rerun", 2, 0.5, 0L, None)
    si.gain("acme", "bi", 3.0)
    si.writerRefusal("acme", "bi", "combine")
    def counter(name: String, tags: String*) =
      reg.counter(name, ("tenant" +: "acme" +: "pool" +: "bi" +: tags)*).count()
    counter(SplitInstruments.Runs, "mode", "split_scan", "outcome", "completed") shouldBe 1.0
    counter(SplitInstruments.Runs, "mode", "split_scan", "outcome", "rerun") shouldBe 1.0
    counter(SplitInstruments.WriterRefusals, "member", "combine") shouldBe 1.0
    def summary(name: String) = reg.find(name).tags("tenant", "acme", "pool", "bi").summary()
    Option(summary(SplitInstruments.FragmentCount)).map(_.totalAmount()) shouldBe Some(6.0)
    Option(summary(SplitInstruments.Seconds)).map(_.totalAmount()) shouldBe Some(3.0)
    Option(summary(SplitInstruments.SmallTableBytes)).map(_.count()) shouldBe Some(2L)
    Option(summary(SplitInstruments.BytesReadRatio)).map(_.count()) shouldBe Some(1L)
    Option(summary(SplitInstruments.Gain)).map(_.totalAmount()) shouldBe Some(3.0)
  }

  it should "record a writer refusal's member only when it is one of the writer's members" in {
    val reg = new SimpleMeterRegistry
    val si  = new SplitInstruments(reg)
    si.writerRefusal("acme", "bi", "qod_split_write: sql: SELECT secret")
    si.writerRefusal("acme", "bi", "combine")
    val members = reg
      .find(SplitInstruments.WriterRefusals)
      .counters()
      .asScala
      .map(_.getId.getTag("member"))
      .toSet
    members shouldBe Set("other", "combine")
  }

  it should "leave no ratio series when a run measured none" in {
    val reg = new SimpleMeterRegistry
    val si  = new SplitInstruments(reg)
    si.run("acme", "bi", "split_scan", "completed", 2, 1.0, 10L, None)
    reg.find(SplitInstruments.BytesReadRatio).summary() shouldBe null
  }

  it should "export the run metrics under the spec's Prometheus names" in {
    val prom = new PrometheusMeterRegistry(MmPrometheusConfig.DEFAULT)
    val si   = new SplitInstruments(prom)
    si.run("acme", "bi", "split_scan", "completed", 2, 1.0, 10L, Some(1.0))
    si.gain("acme", "bi", 2.0)
    si.writerRefusal("acme", "bi", "v")
    si.dropFailure("acme", "bi")
    val lines = prom.scrape().linesIterator.toList
    lines should contain("""qod_split_drop_failures_total{pool="bi",tenant="acme"} 1.0""")
    for prefix <- List(
        "qod_split_total{",
        "qod_split_gain_count{",
        "qod_split_fragments_count{",
        "qod_split_seconds_count{",
        "qod_split_bytes_read_ratio_count{",
        "qod_split_small_table_bytes_count{",
        "qod_split_writer_refusals_total{"
      )
    do withClue(prefix)(lines.exists(_.startsWith(prefix)) shouldBe true)
  }
