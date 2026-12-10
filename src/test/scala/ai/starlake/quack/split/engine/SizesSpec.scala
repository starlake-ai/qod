package ai.starlake.quack.split.engine

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** [[Sizes]]: the rows the planner assumes for each operator, DuckDB's estimates scaled bottom-up
  * by the share of a get's files a key range keeps and by what runs taught ([[Correction]]).
  */
class SizesSpec extends AnyFlatSpec with Matchers:
  import EnginePlannerSpec.{Big2Cols, BigCols, SmallCols}

  /** big (1,000,000 rows) joined to small (1,000) into 50,000 rows, semi-joined to big2 (2,000)
    * into 40,000, grouped on big's g into 500 groups (DuckDB's count, under half its input: known),
    * a top 10 of those, and a projection.
    */
  private final case class Chain(
      facts: PlanFacts,
      big: Node,
      small: Node,
      joined: Node,
      big2: Node,
      semi: Node,
      known: Node,
      top: Node
  )

  private def chain(): Chain =
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, 1000000L)
    val small  = b.get("small", SmallCols, 1000L)
    val joined = b.join("inner", big, small, List(big.cols(1) -> small.cols(0)), 50000L)
    val big2   = b.get("big2", Big2Cols, 2000L)
    val semi   = b.join("semi", joined, big2, List(big.cols(0) -> big2.cols(0)), 40000L)
    val known  = b.aggregate(semi, List(big.cols(1)), List(("sum", Some(big.cols(2)), false)), 500L)
    val top    = b.topN(known, List(known.cols(0)), 10L)
    val facts  = b.build(b.projection(top, top.cols))
    Chain(facts, big, small, joined, big2, semi, known, top)

  "Sizes" should "assume DuckDB's estimates when no range narrows a get and nothing is learned" in {
    val c     = chain()
    val sizes = Sizes(c.facts)
    c.facts.operators.foreach { op =>
      withClue(s"op ${op.id}: ")(sizes.rows(op.id) shouldBe math.max(op.estimate, 1L).toDouble)
      sizes.base(op.id) shouldBe sizes.rows(op.id)
    }
    sizes.partialRows(c.known.op, c.semi.op, 8) shouldBe CostModel.partialRows(500, 40000, 8)
  }

  it should "scale a get by the share of its files a key range keeps, and every operator above it" in {
    val c     = chain()
    val sizes = Sizes(c.facts, kept = Map(c.big.op -> 0.25))
    sizes.rows(c.big.op) shouldBe 250000.0
    sizes.rows(c.joined.op) shouldBe 12500.0
    sizes.rows(c.semi.op) shouldBe 10000.0
    // 500 groups DuckDB counted stay 500 over 10,000 rows; the top 10 stays 10.
    sizes.rows(c.known.op) shouldBe 500.0
    sizes.rows(c.top.op) shouldBe 10.0
  }

  it should "scale a join by both inputs, and a semi join by the side it keeps only" in {
    val c      = chain()
    val bigger = Sizes(c.facts, corrections = Map(c.small.op -> Correction(rows = Some(4.0))))
    bigger.rows(c.joined.op) shouldBe 200000.0
    bigger.rows(c.semi.op) shouldBe 160000.0
    val right = Sizes(c.facts, corrections = Map(c.big2.op -> Correction(rows = Some(10.0))))
    right.rows(c.semi.op) shouldBe 40000.0
  }

  it should "keep a left join's left rows however its right side shrinks" in {
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, 1000000L)
    val small  = b.get("small", SmallCols, 1000L)
    val joined = b.join("left", big, small, List(big.cols(1) -> small.cols(0)), 1000000L)
    val facts  = b.build(b.projection(joined, joined.cols))
    val sizes  = Sizes(facts, corrections = Map(small.op -> Correction(rows = Some(0.001))))
    sizes.rows(joined.op) shouldBe 1000000.0
  }

  it should "keep an aggregate of known groups, and scale one of unknown groups with its input" in {
    val b       = new FactsBuilder
    val big     = b.get("big", BigCols, 1000000L)
    val known   = b.aggregate(big, List(big.cols(1)), List(("sum", Some(big.cols(2)), false)), 500L)
    val facts   = b.build(b.projection(known, known.cols))
    val b2      = new FactsBuilder
    val big2    = b2.get("big", BigCols, 1000000L)
    val unknown =
      b2.aggregate(big2, List(big2.cols(0)), List(("sum", Some(big2.cols(2)), false)), 500000L)
    val facts2 = b2.build(b2.projection(unknown, unknown.cols))
    Sizes(facts, kept = Map(big.op -> 0.1)).rows(known.op) shouldBe 500.0
    // Fewer rows than DuckDB's groups: at most the rows.
    Sizes(facts, kept = Map(big.op -> 0.0001)).rows(known.op) shouldBe 100.0
    Sizes(facts2, kept = Map(big2.op -> 0.1)).rows(unknown.op) shouldBe 50000.0
  }

  it should "apply an operator's own correction after its inputs', and take a known figure as it is" in {
    val c     = chain()
    val sizes = Sizes(c.facts, corrections = Map(c.joined.op -> Correction(rows = Some(3.0))))
    sizes.base(c.joined.op) shouldBe 50000.0
    sizes.rows(c.joined.op) shouldBe 150000.0
    sizes.rows(c.semi.op) shouldBe 120000.0
    val known = sizes.withKnown(Map(c.joined.op -> 7.0))
    known.base(c.joined.op) shouldBe 50000.0
    known.rows(c.joined.op) shouldBe 7.0
    known.rows(c.semi.op) shouldBe 40000.0 * 7 / 50000 +- 1e-9
  }

  it should "price partial results as the cost model does, times their learned factor, never past the input" in {
    val c       = chain()
    val partial = (f: Double) =>
      Sizes(c.facts, corrections = Map(c.known.op -> Correction(partial = Some(f))))
        .partialRows(c.known.op, c.semi.op, 8)
    partial(3.0) shouldBe 12000.0
    partial(1000.0) shouldBe 40000.0
  }

  /** big (`input` rows) grouped on g into `groups` groups, and a projection: the facts, the get and
    * the aggregate.
    */
  private def grouping(input: Long, groups: Long): (PlanFacts, Node, Node) =
    val b   = new FactsBuilder
    val big = b.get("big", BigCols, input)
    val agg = b.aggregate(big, List(big.cols(1)), List(("sum", Some(big.cols(2)), false)), groups)
    (b.build(b.projection(agg, agg.cols)), big, agg)

  it should "price the partials of groups DuckDB counted as counted, however a key range shrinks the input" in {
    // 1,000,000 groups counted over 10,000,000 rows; the range keeps 1,500,000, under twice the groups.
    val (facts, big, agg) = grouping(10000000L, 1000000L)
    val sizes             = Sizes(facts, kept = Map(big.op -> 0.15))
    sizes.rows(big.op) shouldBe 1500000.0
    sizes.rows(agg.op) shouldBe 1000000.0
    sizes.pricedPartials(agg.op, big.op, 8) shouldBe 1500000.0
    sizes.partialRows(agg.op, big.op, 8) shouldBe 1500000.0
  }

  it should "price the partials of groups DuckDB does not know as the cost model does, over the scaled sizes" in {
    // 5,000,000 groups over 10,000,000 rows: DuckDB's guess, not a count.
    val (facts, big, agg) = grouping(10000000L, 5000000L)
    val sizes             = Sizes(facts, kept = Map(big.op -> 0.5))
    sizes.rows(agg.op) shouldBe 2500000.0
    sizes.partialRows(agg.op, big.op, 8) shouldBe CostModel.partialRows(2500000, 5000000, 8)
    sizes.partialRows(agg.op, big.op, 8) should be < 5000000.0
  }

  it should "price the partials of groups a run measured as counted" in {
    val (facts, big, agg) = grouping(10000000L, 5000000L)
    val corrected         = Sizes(facts, corrections = Map(agg.op -> Correction(rows = Some(1.5))))
    corrected.rows(agg.op) shouldBe 7500000.0
    corrected.partialRows(agg.op, big.op, 8) shouldBe 10000000.0
    Sizes(facts)
      .withKnown(Map(agg.op -> 7500000.0))
      .partialRows(agg.op, big.op, 8) shouldBe 10000000.0
  }

  it should "price partials as the cost model does over DuckDB's estimates when nothing is kept or learned" in
    List(1000000L, 5000000L).foreach { groups =>
      val (facts, big, agg) = grouping(10000000L, groups)
      withClue(s"$groups groups: ") {
        Sizes(facts).partialRows(agg.op, big.op, 8) shouldBe
          CostModel.partialRows(groups.toDouble, 10000000.0, 8)
      }
    }

  it should "read a set operation's rows from its inputs, and a CTE reference's from its definition" in {
    val b     = new FactsBuilder
    val g1    = b.get("big", BigCols, 1000L)
    val p1    = b.projection(g1, List(g1.cols(0)))
    val g2    = b.get("big2", Big2Cols, 3000L)
    val p2    = b.projection(g2, List(g2.cols(0)))
    val union = b.setOperation("union", all = true, List(p1, p2), 4000L)
    val facts = b.unchecked(union)
    Sizes(facts, kept = Map(g1.op -> 0.5)).rows(union.op) shouldBe 3500.0
    val c    = new FactsBuilder
    val defn = c.get("small", SmallCols, 100L)
    val ref  = c.cteRef(0, defn)
    val body = c.projection(ref, ref.cols)
    val cte  = c.materializedCte(0, defn, body)
    val ctes = Sizes(c.unchecked(cte), kept = Map(defn.op -> 0.1))
    ctes.rows(ref.op) shouldBe 10.0
    ctes.rows(cte.op) shouldBe 10.0
  }

  it should "never assume fewer than one row, nor more than MaxRows" in {
    val c = chain()
    Sizes(c.facts, corrections = Map(c.joined.op -> Correction(rows = Some(1e-12))))
      .rows(c.joined.op) shouldBe 1.0
    val huge = Correction(rows = Some(Double.MaxValue))
    Sizes(c.facts, corrections = Map(c.big.op -> huge, c.small.op -> huge))
      .rows(c.joined.op) shouldBe Sizes.MaxRows
  }

  it should "price an operator's bytes per row only where a run measured them" in {
    val c     = chain()
    val sizes = Sizes(c.facts, corrections = Map(c.joined.op -> Correction(rowBytes = Some(44.0))))
    sizes.rowBytes(c.joined.op) shouldBe Some(44.0)
    sizes.rowBytes(c.semi.op) shouldBe None
  }

  "a correction" should "take each figure a later one holds, and keep the others" in {
    Correction(rows = Some(2.0), rowBytes = Some(8.0))
      .updated(Correction(partial = Some(3.0))) shouldBe
      Correction(Some(2.0), Some(3.0), Some(8.0))
    Correction.merge(
      Map(1 -> Correction(rows = Some(2.0))),
      Map(1 -> Correction(rows = Some(5.0)), 2 -> Correction(partial = Some(0.5)))
    ) shouldBe Map(1 -> Correction(rows = Some(5.0)), 2 -> Correction(partial = Some(0.5)))
  }

  "a kept share" should "be what a key range keeps of a get's files, for the gets it narrowed only" in {
    def leaves(bytes: Map[Int, Long]): Leaves =
      Leaves(bytes.map((op, b) => op -> Leaf(op, 1L, Nil, Nil, 0L, b, Nil, Nil)), Map.empty)
    Sizes.keptShares(
      leaves(Map(0 -> 800L, 1 -> 100L, 2 -> 0L)),
      leaves(Map(0 -> 200L, 1 -> 100L, 2 -> 0L))
    ) shouldBe Map(0 -> 0.25)
  }
