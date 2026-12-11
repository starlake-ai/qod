package ai.starlake.quack.split.engine

import ai.starlake.quack.model.PoolKey
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** [[Measured]]: what each producing stage of a run sent, and the corrections it teaches over the
  * sizes the plan assumed.
  */
class MeasuredSpec extends AnyFlatSpec with Matchers:
  import EnginePlannerSpec.{BigCols, SmallCols}

  // q03: stage 0 (5 tasks, root op 2 run whole) -> broadcast e0 -> stage 1 (8 tasks, root op 7,
  // its aggregate's partial) -> gather e1 -> stage 2, the final.
  private val Graph = ScheduleSpec.golden("q03")
  private val Facts = TpchStageGraphsSpec.facts("q03")

  private def answered(state: RunState, s: Int, t: Int, rows: List[SentRows]): RunState =
    state.start(s, t, 0).finish(s, t, 0, rows).fold(e => fail(e), identity)

  /** Every task of stage 0 answered, each sending e0 10 rows of 100 bytes. */
  private def producersDone: RunState =
    (0 until 5).foldLeft(RunState.start(Schedule(Graph, 3)))((st, t) =>
      answered(st, 0, t, List(SentRows(0, 0, 10L, 100L)))
    )

  // q01: stage 0 (8 tasks, root op 1, its aggregate's partial) -> hash e0 -> stage 1 (8 tasks,
  // root op 3, a projection over the projection op 2 over op 1's final) -> gather e1 -> the final.
  private val Q01      = ScheduleSpec.golden("q01")
  private val Q01Facts = TpchStageGraphsSpec.facts("q01")

  /** big (1,000,000 rows) read narrowed by a key range keeping a quarter of its files, filtered
    * into 800,000 rows, joined to small (1,000) into 50,000 at the join the range stops at, and a
    * projection above: the facts, the filter, the join, the projection, the sizes a plan assumed of
    * them (runs having taught big twice its estimate), and what one run of it observed: the filter
    * run whole at 150,000 rows of 16 bytes, the join run whole at 30,000 rows of 32 bytes, each
    * from 8 tasks that opened a chunk collection each.
    */
  private final case class NarrowedRead(
      facts: PlanFacts,
      filter: Node,
      join: Node,
      above: Node,
      sizes: Sizes,
      observed: List[Observed]
  )

  private def narrowedRead: NarrowedRead =
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, 1000000L)
    val filter = b.filter(big, 800000L)
    val small  = b.get("small", SmallCols, 1000L)
    val join   = b.join("inner", filter, small, List(big.cols(1) -> small.cols(0)), 50000L)
    val above  = b.projection(join, join.cols)
    val facts  = b.build(above)
    val sizes  = Sizes(
      facts,
      kept = Map(big.op -> 0.25),
      corrections = Map(big.op -> Correction(rows = Some(2.0))),
      keptUntil = Map(big.op -> join.op)
    )
    val observed = List(
      Observed(filter.op, OpMode.Whole, 8, 150000L, 2400000L, Some(8L)),
      Observed(join.op, OpMode.Whole, 8, 30000L, 960000L, Some(8L))
    )
    NarrowedRead(facts, filter, join, above, sizes, observed)

  "the golden graphs" should "hold the producers these cases rely on" in {
    Graph.stage(0).root shouldBe 2
    Facts.op(2).body shouldBe a[OpBody.Get]
    Graph.stage(1).root shouldBe 7
    Graph.stage(1).ops.find(_.op == 7).map(_.mode) shouldBe Some(OpMode.Partial)
    Facts.op(7).body shouldBe a[OpBody.TopN]
    Q01.stage(0).root shouldBe 1
    Q01.stage(0).ops.find(_.op == 1).map(_.mode) shouldBe Some(OpMode.Partial)
    Q01Facts.op(1).body shouldBe a[OpBody.Aggregate]
    Q01.stage(1).root shouldBe 3
    Q01Facts.op(3).body shouldBe OpBody.Projection
    Q01Facts.op(3).children shouldBe List(2)
    Q01Facts.op(2).body shouldBe OpBody.Projection
    Q01Facts.op(2).children shouldBe List(1)
    List(1, 2, 3).map(Q01Facts.op(_).estimate).distinct.size shouldBe 1
  }

  "a run's observations" should "hold each stage whose every task answered, read from its first output" in {
    Measured.observed(Graph, producersDone, None) shouldBe
      List(Observed(2, OpMode.Whole, 5, 50L, 500L))
  }

  it should "carry the chunk collections the stage's tasks opened, summed, and none when one did not say" in {
    val counted = (0 until 5).foldLeft(RunState.start(Schedule(Graph, 3)))((st, t) =>
      answered(st, 0, t, List(SentRows(0, 0, 10L, 100L, 0L, Some(t + 1L))))
    )
    Measured.observed(Graph, counted, None) shouldBe
      List(Observed(2, OpMode.Whole, 5, 50L, 500L, Some(15L)))
    // Four tasks of a node that counts, one of an earlier node.
    val mixed = (0 until 5).foldLeft(RunState.start(Schedule(Graph, 3)))((st, t) =>
      answered(st, 0, t, List(SentRows(0, 0, 10L, 100L, 0L, Option.when(t != 3)(2L))))
    )
    Measured.observed(Graph, mixed, None) shouldBe
      List(Observed(2, OpMode.Whole, 5, 50L, 500L, None))
  }

  it should "scale the exchange that overran to its stage's tasks, marked extrapolated" in {
    val two = (0 until 2).foldLeft(producersDone)((st, t) =>
      answered(st, 1, t, List(SentRows(1, 0, 1000L, 10000L)))
    )
    Measured.observed(Graph, two, Some(1)) shouldBe List(
      Observed(2, OpMode.Whole, 5, 50L, 500L),
      Observed(7, OpMode.Partial, 8, 8000L, 80000L, extrapolated = true)
    )
    Measured.observed(Graph, two, None) shouldBe List(Observed(2, OpMode.Whole, 5, 50L, 500L))
    // The collections scale as the rows do, rounded up: 3 from 2 of 8 tasks count as 12, 5 from 3
    // as 14.
    val counted = (0 until 2).foldLeft(producersDone)((st, t) =>
      answered(st, 1, t, List(SentRows(1, 0, 1000L, 10000L, 0L, Some(1L + t))))
    )
    Measured.observed(Graph, counted, Some(1)).last shouldBe
      Observed(7, OpMode.Partial, 8, 8000L, 80000L, Some(12L), extrapolated = true)
    val odd = (0 until 3).foldLeft(producersDone)((st, t) =>
      answered(st, 1, t, List(SentRows(1, 0, 1000L, 10000L, 0L, Some(if t == 0 then 3L else 1L))))
    )
    Measured.observed(Graph, odd, Some(1)).last.collections shouldBe Some(14L)
  }

  "what a run teaches" should "be a root's rows over what the plan assumed from its inputs, and its bytes per row" in {
    val sizes = Sizes(Facts)
    val c     =
      Measured.corrections(
        Facts,
        sizes,
        List(Observed(2, OpMode.Whole, 5, 10240L, 102400L, Some(5L)))
      )
    c(2).rows.get * sizes.base(2) shouldBe (10240.0 +- 1e-9)
    c(2).rowBytes shouldBe Some(10.0)
    c(2).partial shouldBe None
  }

  it should "teach bytes per row only from an exchange that sent 2048 rows per chunk collection its producers opened" in {
    // Stage 0's 5 tasks opened 7 collections: 14,336 rows teach a width, one row fewer teaches none
    // (what DuckDB holds counts a chunk per collection at its allocation), though it still teaches
    // the rows.
    def taught(rows: Long, collections: Option[Long]): Correction =
      Measured.corrections(
        Facts,
        Sizes(Facts),
        List(Observed(2, OpMode.Whole, 5, rows, rows * 40, collections))
      )(2)
    taught(14336L, Some(7L)).rowBytes shouldBe Some(40.0)
    taught(14335L, Some(7L)).rowBytes shouldBe None
    taught(14335L, Some(7L)).rows shouldBe defined
    // An exchange whose producers did not say what they opened (an earlier node) teaches no width,
    // however many rows it sent, and still teaches the rows.
    taught(1L << 30, None).rowBytes shouldBe None
    taught(1L << 30, None).rows shouldBe defined
    // Nor does a count of no collection beside rows, which no producer that sent a row can report.
    taught(1L << 30, Some(0L)).rowBytes shouldBe None
    taught(1L << 30, Some(0L)).rows shouldBe defined
  }

  it should "teach no bytes per row from a run that measured no byte, keeping the figure learned" in {
    val c = Measured.corrections(
      Facts,
      Sizes(Facts),
      List(Observed(2, OpMode.Whole, 5, 10240L, 0L, Some(5L)))
    )
    c(2).rows shouldBe defined
    c(2).rowBytes shouldBe None
    val learned = new LearnedSizes
    val pool    = PoolKey("acme", "acme_lake", "bi")
    learned.learn(pool, "q03", Facts, Map(2 -> Correction(rowBytes = Some(10.0))))
    learned.learn(pool, "q03", Facts, c)
    learned.of(pool, "q03", Facts)(2) shouldBe Correction(rows = c(2).rows, rowBytes = Some(10.0))
  }

  it should "teach a projection's rows to the operator below it, and its bytes per row to the projection" in {
    val sizes = Sizes(Q01Facts)
    val c     = Measured.corrections(
      Q01Facts,
      sizes,
      List(Observed(3, OpMode.Whole, 8, 16384L, 1638400L, Some(8L)))
    )
    c.keySet shouldBe Set(1, 3)
    c(1).rows.get * sizes.base(1) shouldBe (16384.0 +- 1e-9)
    c(1).rowBytes shouldBe None
    c(3) shouldBe Correction(rowBytes = Some(100.0))
    Measured.counted(Q01Facts, 3) shouldBe 1
    Measured.counted(Q01Facts, 1) shouldBe 1
    // The projections above the aggregate keep its rows.
    Sizes(Q01Facts, corrections = c).rows(3) shouldBe (16384.0 +- 1e-6)
  }

  it should "be a partial aggregate's rows over the partial rows the cost model prices, its groups as observed" in {
    val observed = List(
      Observed(1, OpMode.Partial, 8, 800L, 80000L),
      Observed(3, OpMode.Whole, 8, 4L, 400L)
    )
    val c     = Measured.corrections(Q01Facts, Sizes(Q01Facts), observed)
    val known = Sizes(Q01Facts).withKnown(Map(1 -> 4.0))
    val child = Q01Facts.op(1).children.head
    c(1).partial.get * CostModel.partialRows(known.rows(1), known.rows(child), 8) shouldBe
      (800.0 +- 1e-6)
    // The aggregate's rows measured whole stand: the bound its partials give does not move them.
    c(1).rows.get * Sizes(Q01Facts).base(1) shouldBe (4.0 +- 1e-9)
  }

  /** big (1,000,000 rows), learned at `bigFactor` of that, grouped by `groups` (the positions in
    * (g, x) of each set, the finest grouping when None), DuckDB estimating `estimate` groups, under
    * a projection: the facts, big, the aggregate and the plan's sizes.
    */
  private def grouping(
      estimate: Long,
      sets: Option[List[List[Int]]] = None,
      bigFactor: Double = 1.0
  ): (PlanFacts, Node, Node, Sizes) =
    val b    = new FactsBuilder
    val big  = b.get("big", BigCols, 1000000L)
    val keys = if sets.isEmpty then List(big.cols(1)) else List(big.cols(1), big.cols(3))
    val agg = b.aggregate(big, keys, List(("sum", Some(big.cols(2)), false)), estimate, sets = sets)
    val facts  = b.build(b.projection(agg, agg.cols))
    val learnt = Map(big.op -> Correction(rows = Some(bigFactor))).filter(_ => bigFactor != 1.0)
    (facts, big, agg, Sizes(facts, corrections = learnt))

  /** What one run teaches of `agg` from its partials, `sent` rows from 8 tasks (scaled from fewer
    * when `extrapolated`), and the sizes the next plan of the shape assumes with it.
    */
  private def partialsSent(
      facts: PlanFacts,
      agg: Node,
      sizes: Sizes,
      sent: Long,
      extrapolated: Boolean = false
  ): (Correction, Sizes) =
    val o = Observed(agg.op, OpMode.Partial, 8, sent, sent * 32, extrapolated = extrapolated)
    val c = Measured.corrections(facts, sizes, List(o))
    (c(agg.op), sizes.copy(corrections = Correction.merge(sizes.corrections, c)))

  it should "bound an aggregate by what its partials sent: at most that, at least one task's share" in {
    // DuckDB guesses 600,000 groups of 1,000,000 rows (unknown): the plan assumes 600,000.
    val (facts, _, agg, sizes) = grouping(600000L)
    sizes.rows(agg.op) shouldBe 600000.0
    // 40,000 partial rows from 8 tasks: at most 40,000 groups, so 600,000 is brought down to it.
    val (down, downNext) = partialsSent(facts, agg, sizes, 40000L)
    down.rows.get * 600000.0 shouldBe (40000.0 +- 1e-6)
    downNext.rows(agg.op) shouldBe (40000.0 +- 1e-6)
    downNext.rows(agg.op + 1) shouldBe (40000.0 +- 1e-6)
    // 960,000 from 8 tasks: between 120,000 and 960,000 groups, so 600,000 stands.
    val (inside, _) = partialsSent(facts, agg, sizes, 960000L)
    inside.rows shouldBe None
    inside.partial shouldBe defined
    // The same aggregate where runs taught big at a thousandth (1,000 rows): it assumes 600 groups,
    // under the 10,000 that 80,000 partial rows from 8 tasks prove, so it is raised to 10,000.
    val (fewer, _, fewerAgg, small) = grouping(600000L, bigFactor = 0.001)
    small.rows(fewerAgg.op) shouldBe (600.0 +- 1e-9)
    val (up, upNext) = partialsSent(fewer, fewerAgg, small, 80000L)
    up.rows.get * 600.0 shouldBe (10000.0 +- 1e-6)
    upNext.rows(fewerAgg.op) shouldBe (10000.0 +- 1e-6)
    // DuckDB counting 500 groups, under the 10,000 those partials prove: raised to 10,000.
    val (counted, _, countedAgg, countedSizes) = grouping(500L)
    val (raised, raisedNext) = partialsSent(counted, countedAgg, countedSizes, 80000L)
    raised.rows.get * 500.0 shouldBe (10000.0 +- 1e-6)
    raisedNext.rows(countedAgg.op) shouldBe (10000.0 +- 1e-6)
  }

  it should "bound a deduplicating aggregate by its partials from above only" in {
    // count(DISTINCT x) grouped by g: each task's partial sends a row per group and value of x
    // (Search.dedupArgument), so 960,000 partial rows from 8 tasks prove at most 960,000 groups
    // and no fewer than one: DuckDB's 500 counted groups stand, where a plain aggregate's would be
    // raised to 120,000.
    val b     = new FactsBuilder
    val big   = b.get("big", BigCols, 1000000L)
    val agg   = b.aggregate(big, List(big.cols(1)), List(("count", Some(big.cols(2)), true)), 500L)
    val facts = b.build(b.projection(agg, agg.cols))
    val sizes = Sizes(facts)
    val (kept, keptNext) = partialsSent(facts, agg, sizes, 960000L)
    kept.rows shouldBe None
    keptNext.rows(agg.op) shouldBe 500.0
    // The partials are learned as they were sent: the next deduplicating split is priced at them.
    sizes.partialLearned(agg.op) shouldBe false
    keptNext.partialLearned(agg.op) shouldBe true
    keptNext.partialRows(agg.op, big.op, 8) shouldBe (960000.0 +- 1e-6)
    // 400 partial rows prove at most 400 groups: 500 is brought down to them.
    val (_, downNext) = partialsSent(facts, agg, sizes, 400L)
    downNext.rows(agg.op) shouldBe (400.0 +- 1e-6)
  }

  it should "bound an aggregate from below only by partials scaled from the tasks that answered" in {
    // 40,000 partial rows scaled from the tasks that answered an overrun: the tasks still running
    // may hold groups the answered ones did not, so DuckDB's 600,000 stands (a complete stage's
    // 40,000 brings it down, above). Its partials' rows over what they were priced at are taught.
    val (facts, _, agg, sizes) = grouping(600000L)
    val (kept, keptNext)       = partialsSent(facts, agg, sizes, 40000L, extrapolated = true)
    kept.rows shouldBe None
    kept.partial shouldBe defined
    keptNext.rows(agg.op) shouldBe 600000.0
    // 80,000 scaled from the answered tasks prove at least 10,000 groups (each task's partials
    // are groups that exist, and 10,000 is their mean): 600 assumed groups are raised to 10,000,
    // as for a complete stage.
    val (fewer, _, fewerAgg, small) = grouping(600000L, bigFactor = 0.001)
    val (up, upNext) = partialsSent(fewer, fewerAgg, small, 80000L, extrapolated = true)
    up.rows.get * 600.0 shouldBe (10000.0 +- 1e-6)
    upNext.rows(fewerAgg.op) shouldBe (10000.0 +- 1e-6)
    // A rollup whose 1,000,000 assumed rows pass its sets' 90,000 from 30,000 scaled partial rows:
    // no most either.
    val rollup                     = Some(List(List(0, 1), List(0), Nil))
    val (rolled, _, rolledAgg, rs) = grouping(1000000L, rollup)
    partialsSent(rolled, rolledAgg, rs, 30000L, extrapolated = true)._1.rows shouldBe None
  }

  it should "price the next plan's partials at what they sent, with the aggregate bounded" in {
    val (facts, big, agg, sizes) = grouping(600000L)
    // Brought down to 40,000 groups: the partials priced counted, min(1,000,000, 40,000 x 8), and
    // learned at 40,000 over that.
    val (down, downNext) = partialsSent(facts, agg, sizes, 40000L)
    down.partial.get shouldBe (0.125 +- 1e-12)
    downNext.partialRows(agg.op, big.op, 8) shouldBe (40000.0 +- 1e-6)
    // Within the bound, the aggregate unmoved: priced as expected, and learned over that.
    val (_, insideNext) = partialsSent(facts, agg, sizes, 960000L)
    insideNext.rows(agg.op) shouldBe 600000.0
    insideNext.partialRows(agg.op, big.op, 8) shouldBe (960000.0 +- 1e-6)
    // Raised to 10,000 groups DuckDB counted at 500: 80,000 partial rows again.
    val (counted, countedBig, countedAgg, countedSizes) = grouping(500L)
    val (_, raisedNext) = partialsSent(counted, countedAgg, countedSizes, 80000L)
    raisedNext.partialRows(countedAgg.op, countedBig.op, 8) shouldBe (80000.0 +- 1e-6)
  }

  it should "bound a grouping-sets aggregate by its finest grouping, its partials' rows times its sets" in {
    // A rollup of (g, x): its sets (g, x), (g) and (), DuckDB at about its input, 1,000,000. Its
    // partials hold its finest grouping, (g, x): 30,000 rows from 8 tasks prove 3,750 to 30,000
    // finest groups, so the three sets hold at most 90,000 rows.
    val rollup                   = Some(List(List(0, 1), List(0), Nil))
    val (facts, big, agg, sizes) = grouping(1000000L, rollup)
    val (down, downNext)         = partialsSent(facts, agg, sizes, 30000L)
    down.rows.get * 1000000.0 shouldBe (90000.0 +- 1e-6)
    downNext.rows(agg.op) shouldBe (90000.0 +- 1e-6)
    downNext.partialRows(agg.op, big.op, 8) shouldBe (30000.0 +- 1e-6)
    // The rollup where big was learned at a thousandth: 1,000 assumed, under the 10,000 finest
    // groups 80,000 partial rows from 8 tasks prove, which the rollup's set (g, x) holds: raised.
    val (fewer, _, fewerAgg, small) = grouping(1000000L, rollup, bigFactor = 0.001)
    val (up, upNext)                = partialsSent(fewer, fewerAgg, small, 80000L)
    up.rows.get * 1000.0 shouldBe (10000.0 +- 1e-6)
    upNext.rows(fewerAgg.op) shouldBe (10000.0 +- 1e-6)
    // GROUPING SETS ((g), (x)) holds no set of the finest grouping: its rows may be far fewer than
    // the finest groups (100 g by 100 x make 10,000 finest groups and 200 rows), so nothing raises
    // its 1,000.
    val apart                      = Some(List(List(0), List(1)))
    val (sets, _, setsAgg, sizes2) = grouping(1000000L, apart, bigFactor = 0.001)
    val (unmoved, _)               = partialsSent(sets, setsAgg, sizes2, 80000L)
    unmoved.rows shouldBe None
    // GROUPING SETS ((g, x), (x)) lists the finest grouping, so its rows are at least the finest
    // groups: raised to 10,000, and at most 80,000 x 2 sets.
    val listed                       = Some(List(List(0, 1), List(1)))
    val (named, _, namedAgg, sizes3) = grouping(1000000L, listed, bigFactor = 0.001)
    val (raised, _)                  = partialsSent(named, namedAgg, sizes3, 80000L)
    raised.rows.get * 1000.0 shouldBe (10000.0 +- 1e-6)
    val (wide, _, wideAgg, sizes4) = grouping(1000000L, listed)
    val (lowered, _)               = partialsSent(wide, wideAgg, sizes4, 80000L)
    lowered.rows.get * 1000000.0 shouldBe (160000.0 +- 1e-6)
  }

  it should "teach a root measured whole above a bounded aggregate over the aggregate so bounded" in {
    // big (1,000,000 rows) grouped on g, DuckDB guessing 600,000 groups, joined to small (1,000)
    // into 300,000. The aggregate's partials sent 40,000 rows from 8 tasks, so it is bounded at
    // 40,000, and the join, run whole, sent 30,000.
    val b   = new FactsBuilder
    val big = b.get("big", BigCols, 1000000L)
    val agg =
      b.aggregate(big, List(big.cols(1)), List(("sum", Some(big.cols(2)), false)), 600000L)
    val small = b.get("small", SmallCols, 1000L)
    val join  = b.join("inner", agg, small, List(agg.cols(0) -> small.cols(0)), 300000L)
    val facts = b.build(b.projection(join, join.cols))
    val c     = Measured.corrections(
      facts,
      Sizes(facts),
      List(
        Observed(agg.op, OpMode.Partial, 8, 40000L, 1280000L),
        Observed(join.op, OpMode.Whole, 8, 30000L, 960000L)
      )
    )
    // The join's base reads the aggregate bounded, 300,000 x 40,000 / 600,000 = 20,000 rows,
    // measured at 30,000 (over its unbounded 300,000, the next plan would assume 2,000).
    c(join.op).rows.get shouldBe (1.5 +- 1e-12)
    val next = Sizes(facts, corrections = c)
    next.rows(agg.op) shouldBe (40000.0 +- 1e-6)
    next.rows(join.op) shouldBe (30000.0 +- 1e-6)
    next.partialRows(agg.op, big.op, 8) shouldBe (40000.0 +- 1e-6)
  }

  it should "bound nested aggregates bottom-up, each over the bounds below it" in {
    // big grouped on (g, x), DuckDB guessing 900,000 groups, then on g, guessing 500,000 (both
    // unknown); their partials sent 80,000 and 16,000 rows from 8 tasks. The first is bounded at
    // 80,000, so the second assumes 500,000 x 80,000 / 900,000, about 44,444 rows, past its
    // 16,000: bounded there, over that base (over its unbounded 500,000, the next plan would
    // assume about 1,422).
    val b     = new FactsBuilder
    val big   = b.get("big", BigCols, 1000000L)
    val inner = b.aggregate(
      big,
      List(big.cols(1), big.cols(3)),
      List(("sum", Some(big.cols(2)), false)),
      900000L
    )
    val outer =
      b.aggregate(inner, List(inner.cols(0)), List(("sum", Some(inner.cols(2)), false)), 500000L)
    val facts = b.build(b.projection(outer, outer.cols))
    // The outer aggregate's stage listed first: the bounds go by operator, from the bottom.
    val c = Measured.corrections(
      facts,
      Sizes(facts),
      List(
        Observed(outer.op, OpMode.Partial, 8, 16000L, 512000L),
        Observed(inner.op, OpMode.Partial, 8, 80000L, 2560000L)
      )
    )
    val next = Sizes(facts, corrections = c)
    next.rows(inner.op) shouldBe (80000.0 +- 1e-6)
    next.rows(outer.op) shouldBe (16000.0 +- 1e-6)
    next.partialRows(inner.op, big.op, 8) shouldBe (80000.0 +- 1e-6)
    next.partialRows(outer.op, inner.op, 8) shouldBe (16000.0 +- 1e-6)
  }

  it should "be nothing for a stage that sent no row, nor for a partial that is not an aggregate's" in {
    Measured.corrections(Facts, Sizes(Facts), List(Observed(2, OpMode.Whole, 5, 0L, 0L))) shouldBe
      Map.empty
    // q03's op 7 is a top-n run as a partial.
    Measured.corrections(
      Facts,
      Sizes(Facts),
      List(Observed(7, OpMode.Partial, 8, 80L, 800L))
    ) shouldBe
      Map.empty
  }

  it should "be over the narrowed read under a key range's join, and over the read kept whole at the join" in {
    val n = narrowedRead
    val c = Measured.corrections(n.facts, n.sizes, n.observed)
    c.keySet shouldBe Set(n.filter.op, n.join.op)
    // The filter's base counts the share: its 800,000 rows times big's 0.25 x 2, 400,000 rows,
    // measured at 150,000.
    n.sizes.base(n.filter.op) shouldBe 400000.0
    c(n.filter.op) shouldBe Correction(rows = Some(0.375), rowBytes = Some(16.0))
    // The join reads the filter without the share, at the factor it measured: 0.375 of 1,600,000
    // (800,000 x 2), 600,000 rows. Its base is 50,000 x 600,000 / 800,000, 37,500 rows, measured
    // at 30,000. The filter's narrowed 150,000 rows would make that base 9,375; leaving the
    // filter's measurement out, 100,000.
    c(n.join.op).rows.get shouldBe (0.8 +- 1e-12)
    c(n.join.op).rowBytes shouldBe Some(32.0)
    c(n.join.op).partial shouldBe None
  }

  it should "teach over a narrowed read what the next plan, with the same share, assumes back" in {
    val n    = narrowedRead
    val c    = Measured.corrections(n.facts, n.sizes, n.observed)
    val next = Sizes(
      n.facts,
      n.sizes.kept,
      Correction.merge(n.sizes.corrections, c),
      keptUntil = n.sizes.keptUntil
    )
    next.rows(n.filter.op) shouldBe (150000.0 +- 1e-6)
    next.rows(n.join.op) shouldBe (30000.0 +- 1e-6)
    next.rows(n.above.op) shouldBe (30000.0 +- 1e-6)
  }

  "in-stage figures" should "be taught over their base, the exchange's figure kept where both exist" in {
    val n         = narrowedRead
    val joinOnly  = n.observed.filter(_.op == n.join.op)
    val exchanges = Measured.corrections(n.facts, n.sizes, n.observed)
    val both      = Measured.corrections(
      n.facts,
      n.sizes,
      joinOnly,
      Map(n.join.op -> 99999.0, n.filter.op -> 150000.0)
    )
    // The join: its exchange's 30,000 rows win over its tasks' conflicting 99,999, over the base
    // the filter's in-stage figure gives it (D9: in-stage figures are known): as when only its
    // exchange measured it, the filter known at 150,000, and as when both were measured at their
    // exchanges; 30,000 over a base of 37,500, never 99,999 over it.
    val exchangeOnly =
      Measured.corrections(n.facts, n.sizes, joinOnly, Map(n.filter.op -> 150000.0))
    both(n.join.op).rows shouldBe exchangeOnly(n.join.op).rows
    both(n.join.op).rows shouldBe exchanges(n.join.op).rows
    both(n.join.op).rows.get shouldBe (0.8 +- 1e-12)
    // The filter: as if its exchange had measured it at 150,000 rows.
    both(n.filter.op).rows shouldBe exchanges(n.filter.op).rows
    // So the next plan of the shape assumes both back.
    val next = Sizes(
      n.facts,
      n.sizes.kept,
      Correction.merge(n.sizes.corrections, both),
      keptUntil = n.sizes.keptUntil
    )
    next.rows(n.filter.op) shouldBe (150000.0 +- 1e-6)
    next.rows(n.join.op) shouldBe (30000.0 +- 1e-6)
  }

  it should "keep its tasks' count over an exchange's figure extrapolated from an overrun, and the exchange's width" in {
    val n        = narrowedRead
    val filterAt = n.observed.filter(_.op == n.filter.op)
    val joinAt   = n.observed.filter(_.op == n.join.op)
    val counted  = Map(n.join.op -> 40000.0)
    val yielded  = Measured.corrections(
      n.facts,
      n.sizes,
      filterAt ++ joinAt.map(_.copy(extrapolated = true)),
      counted
    )
    // The join's rows: its tasks' 40,000 over its base of 37,500, as when no exchange measured it.
    val tasksOnly = Measured.corrections(n.facts, n.sizes, filterAt, counted)
    yielded(n.join.op).rows shouldBe tasksOnly(n.join.op).rows
    yielded(n.join.op).rows.get shouldBe (40000.0 / 37500.0 +- 1e-12)
    // Its bytes per row still come from the exchange, which alone measures them.
    val exchanges = Measured.corrections(n.facts, n.sizes, n.observed)
    yielded(n.join.op).rowBytes shouldBe exchanges(n.join.op).rowBytes
    yielded(n.filter.op) shouldBe exchanges(n.filter.op)
    // An exchange's exact figure still wins over its tasks' count.
    Measured
      .corrections(n.facts, n.sizes, n.observed, counted)(n.join.op)
      .rows shouldBe exchanges(n.join.op).rows
  }

  it should "teach nothing of no row, nor of an operator the facts do not hold" in {
    val n = narrowedRead
    Measured.corrections(n.facts, n.sizes, Nil, Map(n.filter.op -> 0.0)) shouldBe Map.empty
    Measured.corrections(
      n.facts,
      n.sizes,
      Nil,
      Map(-1 -> 5.0, n.facts.operators.size -> 5.0)
    ) shouldBe Map.empty
  }

  /** A fact stage whose first join a task withholds (the q14 / q38 regression): `fact` (1,000,000
    * rows) joined to `dim`, a filtered dimension (10,000 rows), into `first` (1,000,000), under
    * `second`, its join to `other` (1,000), (1,000,000), under `root`, a projection with no parent.
    * DuckDB pushes `second`'s dynamic filter into the fact scan, so no task's figure of `first` is
    * reported; `dim`'s is, being the build side no dynamic filter reaches.
    */
  private final case class Withheld(
      facts: PlanFacts,
      fact: Node,
      dim: Node,
      first: Node,
      other: Node,
      second: Node,
      root: Node
  )

  private def withheld: Withheld =
    val b    = new FactsBuilder
    val fact = b.get("big", BigCols, 1000000L)
    val dim  = b.get(
      "days",
      SmallCols,
      10000L,
      filters = List(GetFilter("s", "=", "VARCHAR", List("x")))
    )
    val first  = b.join("inner", fact, dim, List(fact.cols(1) -> dim.cols(0)), 1000000L)
    val other  = b.get("items", SmallCols, 1000L)
    val second = b.join("inner", first, other, List(fact.cols(3) -> other.cols(0)), 1000000L)
    val root   = b.projection(second, second.cols)
    Withheld(b.build(root), fact, dim, first, other, second, root)

  "an in-stage figure" should "teach only when the operator its rows feed is measured, so no unmeasured operator moves" in {
    val w       = withheld
    val figures = Map(w.fact.op -> 400000.0, w.dim.op -> 250.0, w.second.op -> 900000.0)
    val c       = Measured.corrections(w.facts, Sizes(w.facts), Nil, figures)
    // The dimension's rows and the fact's feed the withheld join, which nothing measured: were
    // they taught, the next plan would move that join by their factors, and the second join's
    // figure would be taught over the join so moved.
    c.keySet should not contain w.dim.op
    c.keySet should not contain w.fact.op
    // The second join's rows feed the root, through the projection.
    c.keySet shouldBe Set(w.second.op)
    val next = Sizes(w.facts, corrections = c)
    next.rows(w.first.op) shouldBe w.facts.op(w.first.op).estimate.toDouble
    next.rows(w.second.op) shouldBe (900000.0 +- 1e-6)
  }

  it should "teach under an operator measured at its exchange or in its tasks" in {
    val w       = withheld
    val figures = Map(w.fact.op -> 400000.0, w.dim.op -> 250.0, w.second.op -> 900000.0)
    // The withheld join measured at its exchange: what feeds it teaches.
    val atExchange = Measured.corrections(
      w.facts,
      Sizes(w.facts),
      List(Observed(w.first.op, OpMode.Whole, 8, 380000L, 0L)),
      figures
    )
    atExchange.keySet shouldBe Set(w.fact.op, w.dim.op, w.first.op, w.second.op)
    // Or in its tasks.
    val inTasks = Measured.corrections(
      w.facts,
      Sizes(w.facts),
      Nil,
      figures + (w.first.op -> 380000.0)
    )
    inTasks.keySet shouldBe Set(w.fact.op, w.dim.op, w.first.op, w.second.op)
    // Measured, the join is taught over its inputs' figures, and the next plan assumes them back.
    val next = Sizes(w.facts, corrections = inTasks)
    next.rows(w.dim.op) shouldBe (250.0 +- 1e-9)
    next.rows(w.first.op) shouldBe (380000.0 +- 1e-6)
    next.rows(w.second.op) shouldBe (900000.0 +- 1e-6)
  }

  it should "teach at the facts' root, which feeds no operator" in {
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, 1000000L)
    val small  = b.get("small", SmallCols, 1000L)
    val join   = b.join("inner", big, small, List(big.cols(1) -> small.cols(0)), 50000L)
    val facts  = b.build(join)
    val taught = Measured.corrections(facts, Sizes(facts), Nil, Map(join.op -> 30000.0))
    taught.keySet shouldBe Set(join.op)
  }

  it should "drop the whole chain under an unmeasured operator, a snowflake dimension's join and its get alike" in {
    // A snowflake dimension under the withheld join: `days` joined to `months`, then `first`
    // joining the fact to it, under `second`, measured in its tasks. The dimension join's figure
    // feeds the withheld join and does not teach, so neither does `days`'s, which feeds it.
    val b      = new FactsBuilder
    val fact   = b.get("big", BigCols, 1000000L)
    val days   = b.get("days", SmallCols, 10000L)
    val months = b.get("months", SmallCols, 100L)
    val dim    = b.join("inner", days, months, List(days.cols(0) -> months.cols(0)), 10000L)
    val first  = b.join("inner", fact, dim, List(fact.cols(1) -> dim.cols(0)), 1000000L)
    val other  = b.get("items", SmallCols, 1000L)
    val second = b.join("inner", first, other, List(fact.cols(3) -> other.cols(0)), 1000000L)
    val facts  = b.build(b.projection(second, second.cols))
    val taught = Measured.corrections(
      facts,
      Sizes(facts),
      Nil,
      Map(days.op -> 365.0, dim.op -> 365.0, second.op -> 900000.0)
    )
    taught.keySet shouldBe Set(second.op)
    // Measured at its exchange, the withheld join teaches the chain under it, whole.
    Measured
      .corrections(
        facts,
        Sizes(facts),
        List(Observed(first.op, OpMode.Whole, 8, 380000L, 0L)),
        Map(days.op -> 365.0, dim.op -> 365.0, second.op -> 900000.0)
      )
      .keySet shouldBe Set(days.op, dim.op, first.op, second.op)
  }

  it should "teach along a chain of figures that reaches an operator measured at its exchange" in {
    // `top` (a join under a second join, `above`, nothing measures) measured at its exchange; `mid`
    // feeds it and `get` feeds `mid`, each with a figure: both teach, through `mid`'s own.
    val b       = new FactsBuilder
    val get     = b.get("big", BigCols, 1000000L)
    val small   = b.get("small", SmallCols, 1000L)
    val mid     = b.join("inner", get, small, List(get.cols(1) -> small.cols(0)), 1000000L)
    val third   = b.get("third", SmallCols, 1000L)
    val top     = b.join("inner", mid, third, List(get.cols(3) -> third.cols(0)), 1000000L)
    val other   = b.get("items", SmallCols, 1000L)
    val above   = b.join("inner", top, other, List(get.cols(0) -> other.cols(0)), 1000000L)
    val facts   = b.build(b.projection(above, above.cols))
    val figures = Map(get.op -> 400000.0, mid.op -> 300000.0)
    val atTop   = List(Observed(top.op, OpMode.Whole, 8, 200000L, 0L))
    Measured.corrections(facts, Sizes(facts), atTop, figures).keySet shouldBe
      Set(get.op, mid.op, top.op)
    // With `top` unmeasured, the chain feeds nothing measured and teaches nothing.
    Measured.corrections(facts, Sizes(facts), Nil, figures) shouldBe Map.empty
  }

  it should "teach under an aggregate its exchange measured as partials" in {
    // A join feeding an aggregate run as a partial, under a join nothing measures: the partials
    // bound the aggregate's rows from what is measured below it, so the join's figure teaches.
    val b     = new FactsBuilder
    val big   = b.get("big", BigCols, 1000000L)
    val small = b.get("small", SmallCols, 1000L)
    val join  = b.join("inner", big, small, List(big.cols(1) -> small.cols(0)), 1000000L)
    val agg   = b.aggregate(join, List(big.cols(1)), List(("sum", Some(big.cols(2)), false)), 1000L)
    val other = b.get("items", SmallCols, 1000L)
    val above = b.join("inner", agg, other, List(agg.cols(0) -> other.cols(0)), 1000L)
    val facts = b.build(b.projection(above, above.cols))
    val figures = Map(join.op -> 50000.0)
    Measured.corrections(facts, Sizes(facts), Nil, figures) shouldBe Map.empty
    val partials = List(Observed(agg.op, OpMode.Partial, 8, 4000L, 0L))
    Measured.corrections(facts, Sizes(facts), partials, figures).keySet should contain(join.op)
  }

  it should "teach under a top-n its exchange measured as partials" in {
    // A join feeding a top-n run as a partial, under a count nothing measures: the top-n's rows are
    // the least of its limit and its input, so the join's figure teaches.
    val b       = new FactsBuilder
    val big     = b.get("big", BigCols, 1000000L)
    val small   = b.get("small", SmallCols, 1000L)
    val join    = b.join("inner", big, small, List(big.cols(1) -> small.cols(0)), 1000000L)
    val top     = b.topN(join, List(big.cols(2)), 100L)
    val count   = b.aggregate(top, Nil, List(("count_star", None, false)), 1L)
    val facts   = b.build(b.projection(count, count.cols))
    val figures = Map(join.op -> 50000.0)
    Measured.corrections(facts, Sizes(facts), Nil, figures) shouldBe Map.empty
    val partials = List(Observed(top.op, OpMode.Partial, 8, 800L, 0L))
    Measured.corrections(facts, Sizes(facts), partials, figures).keySet shouldBe Set(join.op)
  }

  it should "teach a CTE definition's figure only when every one of its reads feeds what is measured" in {
    // `defn` (a join) defines a CTE read twice, by `read1` under `use1` and by `read2` under
    // `use2`, both joined by `above`. The definition's rows feed its reads, not the materialized
    // CTE above it, and each read would move the join over it.
    val b       = new FactsBuilder
    val big     = b.get("big", BigCols, 1000000L)
    val small   = b.get("small", SmallCols, 1000L)
    val defn    = b.join("inner", big, small, List(big.cols(1) -> small.cols(0)), 1000000L)
    val read1   = b.cteRef(0, defn)
    val third   = b.get("third", SmallCols, 1000L)
    val use1    = b.join("inner", read1, third, List(read1.cols(3) -> third.cols(0)), 1000000L)
    val read2   = b.cteRef(0, defn)
    val fourth  = b.get("fourth", SmallCols, 1000L)
    val use2    = b.join("inner", read2, fourth, List(read2.cols(3) -> fourth.cols(0)), 1000000L)
    val above   = b.join("inner", use1, use2, List(read1.cols(0) -> read2.cols(0)), 1000000L)
    val cte     = b.materializedCte(0, defn, above)
    val facts   = b.build(b.projection(cte, cte.cols))
    val figures = Map(defn.op -> 50000.0)
    def at(nodes: Node*) = nodes.toList.map(n => Observed(n.op, OpMode.Whole, 8, 40000L, 0L))
    // Its reads feed joins nothing measures.
    Measured.corrections(facts, Sizes(facts), Nil, figures) shouldBe Map.empty
    // One read's join measured at its exchange, the other's not: the other would move.
    Measured.corrections(facts, Sizes(facts), at(use1), figures).keySet should not contain defn.op
    // Both measured at their exchanges.
    Measured.corrections(facts, Sizes(facts), at(use1, use2), figures).keySet should contain(
      defn.op
    )
    // Or holding figures that teach, `above` carrying the answer past the materialized CTE and the
    // projection; one of them alone is not enough.
    Measured
      .corrections(facts, Sizes(facts), Nil, figures + (use1.op -> 40000.0))
      .keySet shouldBe Set(use1.op)
    Measured
      .corrections(facts, Sizes(facts), Nil, figures + (use1.op -> 40000.0) + (use2.op -> 40000.0))
      .keySet shouldBe Set(defn.op, use1.op, use2.op)
  }

  it should "drop every figure under a share's compensation" in {
    // Two filtered sums put together by a union, and one share of both: a cover summing under the
    // OR of the filters, each compensation a projection over a filter of its read of the cover.
    // A compensation's root hangs from no parent: its rows feed the part it replaces.
    val b      = new FactsBuilder
    val blocks = List(0, 1).map { _ =>
      val g = b.get("big", BigCols, 1000000L)
      b.aggregate(b.filter(g, 100000L), Nil, List(("sum", Some(g.cols(2)), false)), 1L)
    }
    val root  = b.setOperation("union", all = true, blocks, 2L)
    val get   = b.get("big", BigCols, 1000000L)
    val cover = b.aggregate(
      b.filter(get, 200000L),
      Nil,
      blocks.map(_ => ("sum", Some(get.cols(2)), false)),
      1L
    )
    val parts = blocks.zipWithIndex.map { (block, i) =>
      val read        = b.cteRef(0, cover)
      val kept        = b.filter(read, 1L)
      val (top, from) = b.compensation(kept, block, List(Some(read.cols(i))))
      (read, kept, ShareConsumer(block.op, top.op, from))
    }
    val facts           = b.buildShared(root, List(Share(0, 0, cover.op, parts.map(_._3))))
    val inCompensations = parts.map(p => p._2.op -> 1.0).toMap
    Measured.corrections(facts, Sizes(facts), Nil, inCompensations) shouldBe Map.empty
    // The cover's reads sit in the compensations, so its figure is dropped too, unless every read
    // is measured at an exchange.
    val coverFigure = Map(cover.op -> 1.0)
    Measured.corrections(facts, Sizes(facts), Nil, coverFigure) shouldBe Map.empty
    val reads = parts.map(p => Observed(p._1.op, OpMode.Whole, 8, 1L, 0L))
    Measured.corrections(facts, Sizes(facts), reads, coverFigure).keySet should contain(cover.op)
    Measured
      .corrections(facts, Sizes(facts), reads.take(1), coverFigure)
      .keySet should not contain cover.op
  }

  it should "teach only when every operator signed as its own is fed, as what is learned of one is read by all" in {
    // Two channels reading the same filtered dimension, so two gets with one signature: `days1`
    // under `join1`, measured at its exchange, and `days2` under `withheld`, which nothing
    // measures, under `join2`, measured at its exchange.
    val b    = new FactsBuilder
    def days = b.get(
      "days",
      SmallCols,
      10000L,
      filters = List(GetFilter("s", "=", "VARCHAR", List("x")))
    )
    val fact1    = b.get("big", BigCols, 1000000L)
    val days1    = days
    val join1    = b.join("inner", fact1, days1, List(fact1.cols(1) -> days1.cols(0)), 1000000L)
    val fact2    = b.get("big", BigCols, 1000000L)
    val days2    = days
    val withheld = b.join("inner", fact2, days2, List(fact2.cols(1) -> days2.cols(0)), 1000000L)
    val items    = b.get("items", SmallCols, 1000L)
    val join2    =
      b.join("inner", withheld, items, List(fact2.cols(3) -> items.cols(0)), 1000000L)
    val root = b.setOperation(
      "union",
      all = true,
      List(b.projection(join1, List(join1.cols(0))), b.projection(join2, List(join2.cols(0)))),
      2000000L
    )
    val facts = b.build(root)
    OperatorSignature.of(facts)(days1.op) shouldBe OperatorSignature.of(facts)(days2.op)
    def at(nodes: Node*) = nodes.toList.map(n => Observed(n.op, OpMode.Whole, 8, 25000L, 0L))
    val figures          = Map(days1.op -> 250.0)
    // `days1`'s figure would reach `days2` and move the join nothing measures.
    Measured
      .corrections(facts, Sizes(facts), at(join1, join2), figures)
      .keySet should not contain days1.op
    // Once that join is measured too, both gets are fed.
    Measured
      .corrections(facts, Sizes(facts), at(join1, join2, withheld), figures)
      .keySet should contain(days1.op)
  }

  it should "not keep an aggregate's final figure for its partials alone, under a consumer nothing measures" in {
    // big grouped on g and split: its partials observed at their exchange, its final counted in
    // the consumer stage, under `consumer`, a join nothing measures, under `top`, measured.
    val b   = new FactsBuilder
    val big = b.get("big", BigCols, 1000000L)
    val agg =
      b.aggregate(big, List(big.cols(1)), List(("sum", Some(big.cols(2)), false)), 100000L)
    val dim      = b.get("days", SmallCols, 1000L)
    val consumer = b.join("inner", agg, dim, List(agg.cols(0) -> dim.cols(0)), 100000L)
    val other    = b.get("items", SmallCols, 1000L)
    val top      = b.join("inner", consumer, other, List(agg.cols(0) -> other.cols(0)), 100000L)
    val facts    = b.build(b.projection(top, top.cols))
    val partials = Observed(agg.op, OpMode.Partial, 8, 4000L, 0L)
    def at(nodes: Node*) =
      partials :: nodes.toList.map(n => Observed(n.op, OpMode.Whole, 8, 20000L, 0L))
    val figure = Map(agg.op -> 900.0)
    // Its partials bound it, and its final's figure teaches nothing beside them: no exchange
    // carried that figure, and the consumer would move by it.
    Measured.corrections(facts, Sizes(facts), at(top), figure) shouldBe
      Measured.corrections(facts, Sizes(facts), at(top))
    // Once its consumer is measured, the figure teaches.
    val fed = Measured.corrections(facts, Sizes(facts), at(consumer, top), figure)
    fed(agg.op).rows should not be Measured
      .corrections(facts, Sizes(facts), at(consumer, top))(agg.op)
      .rows
  }

  it should "drop a figure fed only through one the signature check drops, in the round after" in {
    // `withheld` and `twin` sign alike (big joined to items). `twin`, measured, sits under `w`,
    // which nothing measures, so `withheld`'s figure drops in a first round; `items1`, whose twin
    // `items2` is fed by `twin`, was fed only through that figure, so it drops in the next.
    val b        = new FactsBuilder
    val fact1    = b.get("big", BigCols, 1000000L)
    val items1   = b.get("items", SmallCols, 1000L)
    val withheld = b.join("inner", fact1, items1, List(fact1.cols(1) -> items1.cols(0)), 100000L)
    val days     = b.get("days", SmallCols, 1000L)
    val above    = b.join("inner", withheld, days, List(fact1.cols(0) -> days.cols(0)), 100000L)
    val fact2    = b.get("big", BigCols, 1000000L)
    val items2   = b.get("items", SmallCols, 1000L)
    val twin     = b.join("inner", fact2, items2, List(fact2.cols(1) -> items2.cols(0)), 100000L)
    val months   = b.get("months", SmallCols, 100L)
    val w        = b.join("inner", twin, months, List(fact2.cols(0) -> months.cols(0)), 100000L)
    val weeks    = b.get("weeks", SmallCols, 100L)
    val top      = b.join("inner", w, weeks, List(fact2.cols(0) -> weeks.cols(0)), 100000L)
    val root     = b.setOperation(
      "union",
      all = true,
      List(b.projection(above, List(above.cols(0))), b.projection(top, List(top.cols(0)))),
      200000L
    )
    val facts            = b.build(root)
    def at(nodes: Node*) = nodes.toList.map(n => Observed(n.op, OpMode.Whole, 8, 25000L, 0L))
    val figures          = Map(withheld.op -> 50000.0, items1.op -> 250.0)
    Measured
      .corrections(facts, Sizes(facts), at(above, twin, top), figures)
      .keySet should contain noneOf (withheld.op, items1.op)
    // With `w` measured, `twin` is fed, so both teach.
    Measured
      .corrections(facts, Sizes(facts), at(above, twin, w, top), figures)
      .keySet should contain allOf (withheld.op, items1.op)
  }

  it should "teach only what needs no feeding when the figures do not settle within the most rounds" in {
    // A cascade of `levels` levels: level k holds `a(k)`, with a figure, and `u(k)` and `v(k)`,
    // measured, all signed alike (each joins the level below to `dim`; the bottom level reads
    // big). `a(k)` sits under `u(k - 1)`, `u(k)` under `a(k - 1)`, `v(k)` under `v(k - 1)`; level
    // 1 under `j`, measured, but `v(1)` under `w`, which nothing measures. So `a(1)` drops in the
    // first round, and `a(k)`, whose twin `u(k)` was fed through `a(k - 1)`'s figure, in round k.
    // `solo`, under the measured `m`, teaches once they settle; `rooted`, a producing stage's
    // root, needs no feeding.
    def cascade(levels: Int): (PlanFacts, List[Node], Node, Node, List[Observed]) =
      val b                  = new FactsBuilder
      def level(child: Node) =
        val dim = b.get("dim", SmallCols, 100L)
        b.join("inner", child, dim, List(child.cols(0) -> dim.cols(0)), 1000L)
      def big    = b.get("big", BigCols, 1000000L)
      val bottom = (big, big, big)
      // (a(k), u(k), v(k)) of each level, level 1 first.
      val tower = (2 to levels).foldLeft(List(bottom)) { (acc, _) =>
        val (a, u, v) = acc.head
        (level(u), level(a), level(v)) :: acc
      }
      val (a1, u1, v1) = tower.head
      val j            = b.join("inner", a1, u1, List(a1.cols(0) -> u1.cols(0)), 1000L)
      val weeks        = b.get("weeks", SmallCols, 100L)
      val w            = b.join("inner", v1, weeks, List(v1.cols(0) -> weeks.cols(0)), 1000L)
      val solo         = b.get("solo", SmallCols, 1000L)
      val m            = b.join("inner", w, solo, List(v1.cols(0) -> solo.cols(0)), 1000L)
      val r1           = b.get("r1", SmallCols, 1000L)
      val r2           = b.get("r2", SmallCols, 1000L)
      val rooted       = b.join("inner", r1, r2, List(r1.cols(0) -> r2.cols(0)), 1000L)
      val root         = b.setOperation(
        "union",
        all = true,
        List(j, m, rooted).map(n => b.projection(n, List(n.cols(0)))),
        3000L
      )
      val measured = j :: m :: tower.flatMap((_, u, v) => List(u, v))
      (
        b.build(root),
        tower.map(_._1),
        solo,
        rooted,
        measured.map(n => Observed(n.op, OpMode.Whole, 8, 500L, 0L))
      )
    def taught(levels: Int): (Set[Int], List[Node], Node, Node) =
      val (facts, as, solo, rooted, observed) = cascade(levels)
      val figures = as.map(_.op -> 250.0).toMap + (solo.op -> 250.0) + (rooted.op -> 250.0)
      (
        Measured.corrections(facts, Sizes(facts), observed, figures, Set(rooted.op)).keySet,
        as,
        solo,
        rooted
      )
    // One round less than the most: every `a(k)` drops, `solo` and `rooted` teach.
    val (settled, as7, solo7, rooted7) = taught(Measured.MaxSettleRounds - 1)
    settled.intersect(as7.map(_.op).toSet) shouldBe empty
    settled should contain allOf (solo7.op, rooted7.op)
    // As many as the most: past them, only `rooted`.
    val (cut, as8, solo8, rooted8) = taught(Measured.MaxSettleRounds)
    cut.intersect(as8.map(_.op).toSet) shouldBe empty
    cut should not contain solo8.op
    cut should contain(rooted8.op)
  }

  it should "teach a producing stage's root its tasks measured as its exchange would, and what feeds it" in {
    // A dimension joined in its own stage (`build`, the stage's root) and broadcast into `probe`, a
    // join under `top`: an attempt that ended before any exchange was observed.
    val b       = new FactsBuilder
    val days    = b.get("days", SmallCols, 10000L)
    val months  = b.get("months", SmallCols, 100L)
    val build   = b.join("inner", days, months, List(days.cols(0) -> months.cols(0)), 10000L)
    val fact    = b.get("big", BigCols, 1000000L)
    val probe   = b.join("inner", fact, build, List(fact.cols(1) -> build.cols(0)), 1000000L)
    val items   = b.get("items", SmallCols, 1000L)
    val top     = b.join("inner", probe, items, List(fact.cols(3) -> items.cols(0)), 1000000L)
    val facts   = b.build(b.projection(top, top.cols))
    val figures = Map(days.op -> 365.0, build.op -> 365.0)
    Measured
      .corrections(facts, Sizes(facts), Nil, figures, Set(build.op))
      .keySet shouldBe Set(days.op, build.op)
    // Not standing for its exchange, the root feeds a join nothing measures.
    Measured.corrections(facts, Sizes(facts), Nil, figures) shouldBe Map.empty
  }

  it should "keep an overrun root's count over its extrapolated exchange figure under a reader mid-plan" in {
    // `root`, whose exchange overran, feeds `reader`, a join under `top`: nothing above it ran.
    val b       = new FactsBuilder
    val big     = b.get("big", BigCols, 1000000L)
    val small   = b.get("small", SmallCols, 1000L)
    val root    = b.join("inner", big, small, List(big.cols(1) -> small.cols(0)), 100000L)
    val other   = b.get("items", SmallCols, 1000L)
    val reader  = b.join("inner", root, other, List(big.cols(3) -> other.cols(0)), 100000L)
    val third   = b.get("third", SmallCols, 1000L)
    val top     = b.join("inner", reader, third, List(big.cols(0) -> third.cols(0)), 100000L)
    val facts   = b.build(b.projection(top, top.cols))
    val overrun = List(Observed(root.op, OpMode.Whole, 8, 80000L, 0L, extrapolated = true))
    val yielded = Measured.corrections(facts, Sizes(facts), overrun, Map(root.op -> 40000.0))
    val exact   = Measured.corrections(
      facts,
      Sizes(facts),
      List(Observed(root.op, OpMode.Whole, 8, 40000L, 0L)),
      Map.empty
    )
    yielded(root.op).rows shouldBe exact(root.op).rows
    yielded(root.op).rows should not be Measured
      .corrections(facts, Sizes(facts), overrun, Map.empty)(root.op)
      .rows
  }

  it should "not read an operator as carrying the answer past a measured materialized CTE" in {
    // A materialized CTE at the top, measured at its exchange, over its body `join`: `big`'s rows
    // feed the join, which nothing measures; the CTE is taught over it.
    val b       = new FactsBuilder
    val defn    = b.get("d", SmallCols, 100L)
    val big     = b.get("big", BigCols, 1000000L)
    val read    = b.cteRef(0, defn)
    val join    = b.join("inner", big, read, List(big.cols(1) -> read.cols(0)), 50000L)
    val cte     = b.materializedCte(0, defn, join)
    val facts   = b.build(b.projection(cte, cte.cols))
    val atCte   = List(Observed(cte.op, OpMode.Whole, 8, 40000L, 0L))
    val figures = Map(big.op -> 400000.0)
    Measured.corrections(facts, Sizes(facts), atCte, figures).keySet should not contain big.op
    // The join measured in its tasks, under the measured CTE, feeds it through its own figure.
    Measured
      .corrections(facts, Sizes(facts), atCte, figures + (join.op -> 40000.0))
      .keySet should contain allOf (big.op, join.op)
  }

  "a re-plan" should "repeat the move an overrun ended on only when it moves the same root, in the same mode, by the same kind" in {
    Measured.sameMove(Graph, Graph, 0) shouldBe true
    Measured.sameMove(Graph, Graph, 1) shouldBe true
    // q07's broadcast is fed by op 11, q01's gather by a stage run whole.
    Measured.sameMove(Graph, ScheduleSpec.golden("q07"), 0) shouldBe false
    Measured.sameMove(Graph, ScheduleSpec.golden("q01"), 1) shouldBe false
  }
