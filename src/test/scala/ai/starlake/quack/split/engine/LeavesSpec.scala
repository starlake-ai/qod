package ai.starlake.quack.split.engine

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** Every get measured at the snapshot and the cuts it may be read by: one set of bounds shared by
  * the gets an equality join pairs, and each get's own best cut.
  */
class LeavesSpec extends AnyFlatSpec with Matchers:

  private def measure(facts: PlanFacts): Either[String, Leaves] =
    Leaves.measure(facts, FakeCatalog.TpchSf100, "memory", 1L, 8, EngineSettings.Default)

  "Leaves.measure" should "cut Q4's orders and lineitem on the order key with one set of bounds" in:
    val facts          = TpchFacts.load("q04", 10000L)
    val leaves         = measure(facts).toOption.get
    def table(op: Int) = facts.op(op).body.asInstanceOf[OpBody.Get].table
    val families       =
      leaves.cuts.toList.flatMap((op, cuts) => cuts.map(c => (table(op), c))).groupBy(_._2.family)
    val shared = families.values.find(_.map(_._1).toSet == Set("orders", "lineitem")).get
    shared.map(_._2.column.name).toSet shouldBe Set("o_orderkey", "l_orderkey")
    shared.map(_._2.bounds).distinct.size shouldBe 1
    shared.head._2.tasks shouldBe 8

  it should "measure each get's bytes from the files it reads" in:
    val facts  = TpchFacts.load("q06", 10000L)
    val leaves = measure(facts).toOption.get
    leaves.bytesRead shouldBe 96L * 256 * 1024 * 1024

  it should "give a cut the bytes of each of its ranges and the column holding its value" in:
    val facts = TpchFacts.load("q06", 10000L)
    val cut   = measure(facts).toOption.get.cuts(0).head
    cut.rangeBytes.size shouldBe cut.tasks
    cut.rangeBytes.sum shouldBe 96L * 256 * 1024 * 1024
    cut.spec.ranges.size shouldBe cut.tasks
    cut.spec.ranges.head shouldBe RangeSpec(None, Some(cut.bounds.head.text), true)

  it should "refuse a get that is not a DuckLake table of the pool's catalog" in:
    val b = new FactsBuilder
    val t = b.get("lineitem", List("l_orderkey" -> "BIGINT"), 10, kind = "duckdb")
    measure(b.build(b.projection(t, t.cols))) shouldBe Left("unknown_size")
