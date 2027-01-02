package ai.starlake.quack.split.engine

import ai.starlake.quack.split.{Bound, CatalogColumn, SplitType}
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

  it should "keep a right join's right rows however its left side shrinks" in {
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, 1000000L)
    val small  = b.get("small", SmallCols, 1000L)
    val joined = b.join("right", big, small, List(big.cols(1) -> small.cols(0)), 1000L)
    val facts  = b.build(b.projection(joined, joined.cols))
    // As an inner join, 1 row; the right side keeps its 1,000.
    Sizes(facts, corrections = Map(big.op -> Correction(rows = Some(0.001))))
      .rows(joined.op) shouldBe 1000.0
    // As an inner join, 2 rows; the right side keeps its 2,000.
    Sizes(
      facts,
      corrections =
        Map(big.op -> Correction(rows = Some(0.001)), small.op -> Correction(rows = Some(2.0)))
    ).rows(joined.op) shouldBe 2000.0
  }

  it should "keep a full join's larger side however the other shrinks" in {
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, 1000000L)
    val small  = b.get("small", SmallCols, 1000L)
    val joined = b.join("full", big, small, List(big.cols(1) -> small.cols(0)), 1000000L)
    val facts  = b.build(b.projection(joined, joined.cols))
    // As an inner join, 1,000 rows; the left side keeps its 1,000,000.
    Sizes(facts, corrections = Map(small.op -> Correction(rows = Some(0.001))))
      .rows(joined.op) shouldBe 1000000.0
    // As an inner join, 100 rows; the right side, now the larger, keeps its 1,000.
    Sizes(facts, corrections = Map(big.op -> Correction(rows = Some(0.0001))))
      .rows(joined.op) shouldBe 1000.0
  }

  it should "scale an anti join by its left side only, at most the larger of its rows and the estimate" in {
    // DuckDB may estimate an anti join above its left input (1,500 over 1,000).
    val b     = new FactsBuilder
    val small = b.get("small", SmallCols, 1000L)
    val big2  = b.get("big2", Big2Cols, 2000L)
    val anti  = b.join("anti", small, big2, List(small.cols(0) -> big2.cols(0)), 1500L)
    val facts = b.build(b.projection(anti, anti.cols))
    Sizes(facts, corrections = Map(big2.op -> Correction(rows = Some(10.0))))
      .rows(anti.op) shouldBe 1500.0
    Sizes(facts, corrections = Map(small.op -> Correction(rows = Some(0.5))))
      .rows(anti.op) shouldBe 750.0
    // 1,800 as scaled, past both the left's 1,200 rows and the estimate: the estimate binds.
    Sizes(facts, corrections = Map(small.op -> Correction(rows = Some(1.2))))
      .rows(anti.op) shouldBe 1500.0
    // 6,000 as scaled, past the left's 4,000 rows, the larger: they bind.
    Sizes(facts, corrections = Map(small.op -> Correction(rows = Some(4.0))))
      .rows(anti.op) shouldBe 4000.0
  }

  it should "cap an estimate past MaxRows, so that nothing learned moves nothing above it" in {
    val b        = new FactsBuilder
    val huge     = b.get("big", BigCols, 2000000000000000000L)
    val filtered = b.filter(huge, 1000L)
    val facts    = b.build(b.projection(filtered, filtered.cols))
    val sizes    = Sizes(facts)
    facts.operators.foreach { op =>
      val bounded = math.min(math.max(op.estimate, 1L).toDouble, Sizes.MaxRows)
      withClue(s"op ${op.id}: ")(sizes.rows(op.id) shouldBe bounded)
    }
    sizes.rows(filtered.op) shouldBe 1000.0
  }

  it should "apply a correction to the base as reported, at least one row" in {
    val b        = new FactsBuilder
    val small    = b.get("small", SmallCols, 100L)
    val filtered = b.filter(small, 50L)
    val facts    = b.build(b.projection(filtered, filtered.cols))
    val fifty    = Correction(rows = Some(50.0))
    // The range keeps half a row of the get, and so of the filter: each base is one row.
    val onGet = Sizes(facts, kept = Map(small.op -> 0.005), corrections = Map(small.op -> fifty))
    onGet.base(small.op) shouldBe 1.0
    onGet.rows(small.op) shouldBe onGet.base(small.op) * 50
    val onFilter =
      Sizes(facts, kept = Map(small.op -> 0.005), corrections = Map(filtered.op -> fifty))
    onFilter.base(filtered.op) shouldBe 1.0
    onFilter.rows(filtered.op) shouldBe onFilter.base(filtered.op) * 50
  }

  it should "scale a limit with no count with its input, as any operator passing rows through" in {
    val b     = new FactsBuilder
    val big   = b.get("big", BigCols, 1000L)
    val skip  = b.limit(big, 990L)
    val built = b.build(b.projection(skip, skip.cols))
    // OFFSET 10 alone: no count caps its rows.
    val offset = built.op(skip.op).copy(body = OpBody.Limit(None, Some(10L)))
    val facts  = built.copy(operators = built.operators.updated(skip.op, offset))
    Sizes(facts, corrections = Map(big.op -> Correction(rows = Some(4.0))))
      .rows(skip.op) shouldBe 3960.0
    Sizes(facts, kept = Map(big.op -> 0.5)).rows(skip.op) shouldBe 495.0
  }

  it should "price a top-n at its count when its input holds it, however far its input's factor falls" in {
    // A top 100 over the projection of an aggregate DuckDB counts at 621,657,276 groups, which a
    // run bounded at 5,721,144: its input's factor is under a hundredth, yet the input holds far
    // more than 100 rows, so the top 100 outputs 100.
    val b   = new FactsBuilder
    val big = b.get("big", BigCols, 1300000000L)
    val agg =
      b.aggregate(big, List(big.cols(1)), List(("sum", Some(big.cols(2)), false)), 621657276L)
    val proj  = b.projection(agg, agg.cols)
    val top   = b.topN(proj, List(proj.cols(0)), 100L)
    val facts = b.build(b.projection(top, top.cols))
    val sizes =
      Sizes(facts, corrections = Map(agg.op -> Correction(rows = Some(5721144.0 / 621657276.0))))
    sizes.rows(proj.op) shouldBe (5721144.0 +- 1e-3)
    sizes.rows(top.op) shouldBe 100.0
    sizes.rows(top.op + 1) shouldBe 100.0
  }

  it should "price a limit or a top-n over an input under its count at its input's rows past its offset" in {
    // big estimated at 10,000 rows, runs found 50: a top 100, a top 100 past 10 rows, a limit 100
    // past 10 rows, each estimated at 100 by DuckDB.
    def over(build: (FactsBuilder, Node) => Node): Double =
      val b     = new FactsBuilder
      val big   = b.get("big", BigCols, 10000L)
      val op    = build(b, big)
      val facts = b.build(b.projection(op, op.cols))
      Sizes(facts, corrections = Map(big.op -> Correction(rows = Some(0.005)))).rows(op.op)
    over((b, big) => b.topN(big, List(big.cols(0)), 100L)) shouldBe 50.0
    over((b, big) => b.topN(big, List(big.cols(0)), 100L, offset = 10L)) shouldBe 40.0
    over((b, big) => b.limit(big, 100L, offset = Some(10L))) shouldBe 40.0
    // Grown past its count, its input leaves a limit at its count, as before.
    val b     = new FactsBuilder
    val few   = b.get("big", BigCols, 50L)
    val cap   = b.limit(few, 100L)
    val facts = b.build(b.projection(cap, cap.cols))
    Sizes(facts, corrections = Map(few.op -> Correction(rows = Some(8.0)))).rows(cap.op) shouldBe
      100.0
  }

  it should "assume every limit's and top-n's estimate exactly when nothing is learned" in {
    val b     = new FactsBuilder
    val big   = b.get("big", BigCols, 1000L)
    val skip  = b.limit(big, 990L, offset = Some(5L))
    val top   = b.topN(skip, List(big.cols(0)), 10L, offset = 3L)
    val small = b.get("small", SmallCols, 5L)
    val cap   = b.limit(small, 100L)
    val both  = b.join("inner", top, cap, List(big.cols(1) -> small.cols(0)), 7L)
    val built = b.build(b.topN(both, List(big.cols(0)), 4L))
    // DuckDB may estimate a limit under its count and its input's rows: 7 for a top 100 of 1,000.
    val low = built.op(top.op).copy(estimate = 7L, body = OpBody.TopN(Nil, 100L, 0L))
    List(built, built.copy(operators = built.operators.updated(top.op, low))).foreach { facts =>
      val sizes = Sizes(facts)
      facts.operators.foreach(op =>
        withClue(s"op ${op.id}: ")(sizes.rows(op.id) shouldBe math.max(op.estimate, 1L).toDouble)
      )
    }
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
    // 1,000,000 groups counted over 10,000,000 rows; the range keeps 1,500,000, under twice the
    // groups.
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

  it should "price the partials of unknown groups as expected, never deciding again on scaled sizes" in {
    // DuckDB guesses half an odd input for an expression key: 500,000 groups over 1,000,001 rows.
    val (facts, big, agg) = grouping(1000001L, 500000L)
    val sizes             = Sizes(facts, corrections = Map(big.op -> Correction(rows = Some(2.0))))
    sizes.rows(big.op) shouldBe 2000002.0
    sizes.rows(agg.op) shouldBe 1000000.0
    // 100,000 groups per task, plus 1% of the gap up to the input; not the worst case, 2,000,002.
    sizes.partialRows(agg.op, big.op, 8) shouldBe 812000.02 +- 1e-6
    sizes.pricedPartials(agg.op, big.op, 8) shouldBe
      CostModel.expectedPartialRows(1000000, 2000002, 8)
    Sizes(facts).partialRows(agg.op, big.op, 8) shouldBe CostModel.partialRows(500000, 1000001, 8)
  }

  /** big (`input` rows) grouped by `sets` of (g, x) (positions in (g, x)), DuckDB estimating
    * `groups` rows, and a projection: the facts, the get and the aggregate.
    */
  private def groupingSets(
      input: Long,
      groups: Long,
      sets: List[List[Int]]
  ): (PlanFacts, Node, Node) =
    val b   = new FactsBuilder
    val big = b.get("big", BigCols, input)
    val agg = b.aggregate(
      big,
      List(big.cols(1), big.cols(3)),
      List(("sum", Some(big.cols(2)), false)),
      groups,
      sets = Some(sets)
    )
    (b.build(b.projection(agg, agg.cols)), big, agg)

  it should "price the partials of grouping sets without the finest grouping as groups nothing counts" in {
    // GROUPING SETS ((g), (x)) over 10,000,000 rows: its rows count the groups of (g) and of (x),
    // never those of (g, x), the only grouping its gathered partials send. So whatever counts its
    // rows (DuckDB's estimate of 200, a run's correction, rows known), its partials are priced at
    // the expected rows of groups nothing counts, the input as the most: 100,000 per task plus 1%
    // of the gap up to 10,000,000, never min(10,000,000, 200 x 8).
    val apart    = List(List(0), List(1))
    val expected = CostModel.expectedPartialRows(10000000, 10000000, 8)
    expected shouldBe (892000.0 +- 1e-6)
    val (counted, cBig, cAgg) = groupingSets(10000000L, 200L, apart)
    Sizes(counted).rows(cAgg.op) shouldBe 200.0
    Sizes(counted).pricedPartials(cAgg.op, cBig.op, 8) shouldBe (expected +- 1e-6)
    Sizes(counted).partialRows(cAgg.op, cBig.op, 8) shouldBe (expected +- 1e-6)
    // DuckDB's guess of 5,000,000, corrected by a run to 500 rows, or 500 rows known.
    val (facts, big, agg) = groupingSets(10000000L, 5000000L, apart)
    val corrected = Sizes(facts, corrections = Map(agg.op -> Correction(rows = Some(0.0001))))
    corrected.rows(agg.op) shouldBe (500.0 +- 1e-9)
    corrected.pricedPartials(agg.op, big.op, 8) shouldBe (expected +- 1e-6)
    Sizes(facts).withKnown(Map(agg.op -> 500.0)).pricedPartials(agg.op, big.op, 8) shouldBe
      (expected +- 1e-6)
  }

  it should "price the partials of a rollup whose rows a run measured as counted" in {
    // ROLLUP (g, x) holds its finest grouping, so its rows count at least the finest groups: the
    // same correction or known rows price its partials at min(10,000,000, 500 x 8), as before.
    val rollup            = List(List(0, 1), List(0), Nil)
    val (facts, big, agg) = groupingSets(10000000L, 5000000L, rollup)
    val corrected = Sizes(facts, corrections = Map(agg.op -> Correction(rows = Some(0.0001))))
    corrected.rows(agg.op) shouldBe (500.0 +- 1e-9)
    corrected.pricedPartials(agg.op, big.op, 8) shouldBe (4000.0 +- 1e-6)
    Sizes(facts).withKnown(Map(agg.op -> 500.0)).pricedPartials(agg.op, big.op, 8) shouldBe
      (4000.0 +- 1e-6)
  }

  it should "price a hashed grouping-sets aggregate's partials over every set" in {
    // ROLLUP (g, x) from 8 tasks whose finest partials send 2,000,000 rows: those for (g, x); for
    // (g), 100,000 per task plus 1% of the gap up to 2,000,000; for (), one row per task.
    CostModel.setPartialRows(2000000, 8, List(List(0, 1), List(0), Nil), 2) shouldBe
      (2000000.0 + 800000.0 + 0.01 * 1200000.0 + 8.0) +- 1e-6
    // A coarser set never prices past the finest partials: 300,000 rows from 8 tasks, twice.
    CostModel.setPartialRows(300000, 8, List(List(0, 1), List(1)), 2) shouldBe 600000.0 +- 1e-6
    // No set listed is one set of every group.
    CostModel.setPartialRows(5000, 4, Nil, 3) shouldBe 5000.0
  }

  it should "keep a set operation exactly at its estimate with nothing learned, however large" in {
    // 93,810,945 times 96,869,145 passes 2^53: that product divided back rounds under 93,810,945.
    val b     = new FactsBuilder
    val g1    = b.get("big", BigCols, 50000000L)
    val p1    = b.projection(g1, List(g1.cols(0)))
    val g2    = b.get("big2", Big2Cols, 46869145L)
    val p2    = b.projection(g2, List(g2.cols(0)))
    val union = b.setOperation("union", all = false, List(p1, p2), 93810945L)
    val above = b.projection(union, union.cols)
    val sizes = Sizes(b.unchecked(above))
    sizes.rows(union.op) shouldBe 93810945.0
    sizes.rows(above.op) shouldBe 93810945.0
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
    // Its files' bytes, whatever the get reads of them.
    def leaves(bytes: Map[Int, Long]): Leaves =
      Leaves(
        bytes.map((op, b) => op -> Leaf(op, 1L, Nil, Nil, Map.empty, 0L, b / 3, b, Nil, Nil)),
        Map.empty
      )
    Sizes.keptShares(
      leaves(Map(0 -> 800L, 1 -> 100L, 2 -> 0L)),
      leaves(Map(0 -> 200L, 1 -> 100L, 2 -> 0L))
    ) shouldBe Map(0 -> 0.25)
  }

  /** big (1,000,000 rows) under a filter (800,000) joined to small (1,000) by `first` into 50,000
    * rows, joined to big2 (2,000) by `second` into 40,000, and projected.
    */
  private final case class Narrowed(
      facts: PlanFacts,
      big: Node,
      filter: Node,
      small: Node,
      first: Node,
      second: Node,
      top: Node
  )

  private def narrowed(): Narrowed =
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, 1000000L)
    val filter = b.filter(big, 800000L)
    val small  = b.get("small", SmallCols, 1000L)
    val first  = b.join("inner", filter, small, List(big.cols(1) -> small.cols(0)), 50000L)
    val big2   = b.get("big2", Big2Cols, 2000L)
    val second = b.join("inner", first, big2, List(big.cols(0) -> big2.cols(0)), 40000L)
    val top    = b.projection(second, second.cols)
    Narrowed(b.build(top), big, filter, small, first, second, top)

  it should "scale a get and what lies under its key range's join, never the join nor what is above it" in {
    val n     = narrowed()
    val sizes =
      Sizes(n.facts, kept = Map(n.big.op -> 0.25), keptUntil = Map(n.big.op -> n.first.op))
    sizes.rows(n.big.op) shouldBe 250000.0
    sizes.rows(n.filter.op) shouldBe 200000.0
    // The range drops only rows the join drops anyway: DuckDB's estimate of it counts them.
    sizes.rows(n.first.op) shouldBe 50000.0
    sizes.base(n.first.op) shouldBe 50000.0
    sizes.rows(n.second.op) shouldBe 40000.0
    sizes.rows(n.top.op) shouldBe 40000.0
  }

  it should "still carry a get's correction to its key range's join and above" in {
    val n     = narrowed()
    val sizes = Sizes(
      n.facts,
      kept = Map(n.big.op -> 0.25),
      corrections = Map(n.big.op -> Correction(rows = Some(2.0))),
      keptUntil = Map(n.big.op -> n.first.op)
    )
    sizes.rows(n.filter.op) shouldBe 400000.0
    sizes.rows(n.first.op) shouldBe 100000.0
    sizes.rows(n.top.op) shouldBe 80000.0
  }

  it should "give its key range's join its estimate when the range keeps no file" in {
    val n     = narrowed()
    val sizes =
      Sizes(n.facts, kept = Map(n.big.op -> 0.0), keptUntil = Map(n.big.op -> n.first.op))
    sizes.rows(n.big.op) shouldBe 1.0
    sizes.rows(n.filter.op) shouldBe 1.0
    sizes.rows(n.first.op) shouldBe 50000.0
    sizes.rows(n.top.op) shouldBe 40000.0
  }

  it should "carry rows measured under a key range's join, at its narrowed read, to the join as the factor they measured" in {
    val n                                                                        = narrowed()
    def sizes(corrections: Map[Int, Correction], known: Map[Int, Double]): Sizes =
      Sizes(
        n.facts,
        kept = Map(n.big.op -> 0.25),
        corrections = corrections,
        keptUntil = Map(n.big.op -> n.first.op)
      ).withKnown(known)
    // The filter measured at 150,000 rows over the narrowed read, 0.75 of its base there (800,000
    // x 0.25): they stand there, and the join reads the filter at 0.75 of the read kept whole,
    // 600,000 rows, so 50,000 x 0.75 = 37,500.
    val measured = sizes(Map.empty, Map(n.filter.op -> 150000.0))
    measured.rows(n.filter.op) shouldBe 150000.0
    measured.rows(n.first.op) shouldBe 37500.0
    // A correction of the get counts once: the filter's base held it when it measured 0.375 of
    // 400,000 (800,000 x 0.25 x 2), and 0.375 of the read kept whole (1,600,000) is 600,000 again.
    val corrected =
      sizes(Map(n.big.op -> Correction(rows = Some(2.0))), Map(n.filter.op -> 150000.0))
    corrected.rows(n.filter.op) shouldBe 150000.0
    corrected.rows(n.first.op) shouldBe 37500.0
    // The dimension side's measured rows (4,000 of small's 1,000 estimated) reach it:
    // 50,000 x 0.75 x 4.
    val dimension = sizes(Map.empty, Map(n.filter.op -> 150000.0, n.small.op -> 4000.0))
    dimension.rows(n.first.op) shouldBe 150000.0
  }

  it should "stop at the lowest join when several asks narrow one get" in {
    val n     = narrowed()
    val range = KeyRange.Within(Bound(BigDecimal(1), "1"), Bound(BigDecimal(9), "9"))
    def ask(join: Int): KeyAsk =
      KeyAsk(
        n.big.op,
        CatalogColumn(100, "k", "int64"),
        SplitType.of("int64").get,
        join,
        GetColumn(join - 1, "id"),
        List(join - 1),
        Nil,
        Nil
      )
    val asks = List(ask(n.second.op), ask(n.first.op))
    Sizes.keptUntil(asks, Map(0 -> range, 1 -> range)) shouldBe Map(n.big.op -> n.first.op)
    // Only the answered asks count.
    Sizes.keptUntil(asks, Map(0 -> range)) shouldBe Map(n.big.op -> n.second.op)
    Sizes.keptUntil(asks, Map.empty) shouldBe Map.empty
    val upper =
      Sizes(n.facts, kept = Map(n.big.op -> 0.25), keptUntil = Map(n.big.op -> n.second.op))
    upper.rows(n.first.op) shouldBe 12500.0
    upper.rows(n.second.op) shouldBe 40000.0
  }

  it should "carry rows measured over two narrowed reads at nested joins, each at the factor it measured" in {
    // big (1,000,000, a quarter kept) under f1 (800,000) and big2 (200,000, half kept) under f2
    // (100,000), joined by j1 into 400,000 where big's share stops; j1 joined to small (1,000) by
    // j2 into 40,000 where big2's share stops. j1 lies on big2's narrowed path.
    val b     = new FactsBuilder
    val big   = b.get("big", BigCols, 1000000L)
    val f1    = b.filter(big, 800000L)
    val big2  = b.get("big2", Big2Cols, 200000L)
    val f2    = b.filter(big2, 100000L)
    val j1    = b.join("inner", f1, f2, List(big.cols(0) -> big2.cols(0)), 400000L)
    val small = b.get("small", SmallCols, 1000L)
    val j2    = b.join("inner", j1, small, List(big.cols(1) -> small.cols(0)), 40000L)
    val facts = b.build(b.projection(j2, j2.cols))
    val kept  = Map(big.op -> 0.25, big2.op -> 0.5)
    val until = Map(big.op -> j1.op, big2.op -> j2.op)
    val known = Sizes(facts, kept = kept, keptUntil = until)
      .withKnown(Map(f1.op -> 150000.0, f2.op -> 30000.0, j1.op -> 60000.0))
    // f1 measured 0.75 of its narrowed base (800,000 x 0.25), f2 0.6 of its (100,000 x 0.5).
    known.base(f1.op) shouldBe 200000.0
    known.base(f2.op) shouldBe 50000.0
    // j1 reads f1 at 0.75 of the read kept whole, 600,000, and f2 as measured (big2's share stops
    // above): 400,000 x 0.75 x 0.3 = 90,000, measured at 60,000, two thirds of it.
    known.base(j1.op) shouldBe (90000.0 +- 1e-6)
    known.rows(j1.op) shouldBe 60000.0
    // j2 reads j1 with both shares out: f1 at 600,000 and f2 at 0.6 of 100,000, 60,000, make j1's
    // base 400,000 x 0.75 x 0.6 = 180,000, and j1 at the two thirds it measured, 120,000. So j2
    // is 40,000 x 120,000 / 400,000 = 12,000.
    known.base(j2.op) shouldBe (12000.0 +- 1e-6)
    known.rows(j2.op) shouldBe (12000.0 +- 1e-6)
    // The same factors taught as corrections: the next plan assumes back every figure.
    val taught = List(f1, f2, j1)
      .map(o => o.op -> Correction(rows = Some(known.rows(o.op) / known.base(o.op))))
      .toMap
    val next = Sizes(facts, kept = kept, corrections = taught, keptUntil = until)
    facts.operators.foreach(op =>
      withClue(s"op ${op.id}: ")(next.rows(op.id) shouldBe (known.rows(op.id) +- 1e-6))
    )
  }
