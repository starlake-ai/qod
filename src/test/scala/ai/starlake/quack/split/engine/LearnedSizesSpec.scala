package ai.starlake.quack.split.engine

import ai.starlake.quack.model.PoolKey
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** [[LearnedSizes]]: what runs of a shape taught, by pool, shape and operator signature, read back
  * by operator id for another statement of the same shape.
  */
class LearnedSizesSpec extends AnyFlatSpec with Matchers:
  import EnginePlannerSpec.{BigCols, SmallCols}

  private val Pool  = PoolKey("acme", "acme_lake", "bi")
  private val Other = PoolKey("acme", "acme_lake", "etl")

  /** big, filtered on g = `value` in its scan, joined to small: (facts, the join's id). */
  private def statement(value: String): (PlanFacts, Int) =
    val b   = new FactsBuilder
    val big =
      b.get("big", BigCols, 1000000L, filters = List(GetFilter("g", "=", "BIGINT", List(value))))
    val small  = b.get("small", SmallCols, 1000L)
    val joined = b.join("inner", big, small, List(big.cols(1) -> small.cols(0)), 50000L)
    (b.build(b.projection(joined, joined.cols)), joined.op)

  "learned sizes" should "answer nothing for a shape no run taught" in {
    val (facts, _) = statement("5")
    new LearnedSizes().of(Pool, "s1", facts) shouldBe Map.empty
  }

  it should "answer what a run of the shape taught, by operator, for another statement of that shape" in {
    val learned      = new LearnedSizes
    val (taught, op) = statement("5")
    learned.learn(Pool, "s1", taught, Map(op -> Correction(rows = Some(40.0))))
    val (next, nextOp) = statement("7")
    learned.of(Pool, "s1", next) shouldBe Map(nextOp -> Correction(rows = Some(40.0)))
  }

  it should "keep the latest measurement of each figure" in {
    val learned     = new LearnedSizes
    val (facts, op) = statement("5")
    learned.learn(Pool, "s1", facts, Map(op -> Correction(rows = Some(40.0), rowBytes = Some(8.0))))
    learned.learn(Pool, "s1", facts, Map(op -> Correction(rows = Some(2.0))))
    learned.of(Pool, "s1", facts) shouldBe Map(
      op -> Correction(rows = Some(2.0), rowBytes = Some(8.0))
    )
  }

  it should "keep pools and shapes apart, and learn nothing from no measurement" in {
    val learned     = new LearnedSizes
    val (facts, op) = statement("5")
    learned.learn(Pool, "s1", facts, Map(op -> Correction(rows = Some(40.0))))
    learned.learn(Pool, "s2", facts, Map.empty)
    learned.of(Other, "s1", facts) shouldBe Map.empty
    learned.of(Pool, "s2", facts) shouldBe Map.empty
  }

  it should "forget the least recently used shape past MaxShapesPerPool" in {
    val learned     = new LearnedSizes
    val (facts, op) = statement("5")
    val taught      = Map(op -> Correction(rows = Some(3.0)))
    (0 until LearnedSizes.MaxShapesPerPool).foreach(i => learned.learn(Pool, s"s$i", facts, taught))
    learned.of(Pool, "s0", facts) shouldBe taught // s0 is now the most recently used
    learned.learn(Pool, "new", facts, taught)
    learned.of(Pool, "s0", facts) shouldBe taught
    learned.of(Pool, "s1", facts) shouldBe Map.empty
    learned.of(Pool, "new", facts) shouldBe taught
  }
