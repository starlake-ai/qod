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
      Observed(filter.op, OpMode.Whole, 8, 150000L, 2400000L, Some(8L), partialsHashed = false),
      Observed(join.op, OpMode.Whole, 8, 30000L, 960000L, Some(8L), partialsHashed = false)
    )
    NarrowedRead(facts, filter, join, above, sizes, observed)

  "the golden graphs" should "hold the producers these cases rely on" in {
    Graph.stage(0).root shouldBe 2
    Facts.op(2).body shouldBe a[OpBody.Get]
    Graph.stage(1).root shouldBe 7
    Graph.stage(1).ops.find(_.op == 7).map(_.mode) shouldBe Some(OpMode.Partial)
    Facts.op(7).body shouldBe a[OpBody.TopN]
    Graph.exchange(Graph.stage(1).outputs.head).kind shouldBe ExchangeKind.Gather
    Q01.stage(0).root shouldBe 1
    Q01.stage(0).ops.find(_.op == 1).map(_.mode) shouldBe Some(OpMode.Partial)
    Q01Facts.op(1).body shouldBe a[OpBody.Aggregate]
    Q01.exchange(Q01.stage(0).outputs.head).kind shouldBe ExchangeKind.Hash
    Q01.stage(1).root shouldBe 3
    Q01Facts.op(3).body shouldBe OpBody.Projection
    Q01Facts.op(3).children shouldBe List(2)
    Q01Facts.op(2).body shouldBe OpBody.Projection
    Q01Facts.op(2).children shouldBe List(1)
    List(1, 2, 3).map(Q01Facts.op(_).estimate).distinct.size shouldBe 1
  }

  "a run's observations" should "hold each stage whose every task answered, read from its first output" in {
    Measured.observed(Graph, producersDone, None) shouldBe
      List(Observed(2, OpMode.Whole, 5, 50L, 500L, partialsHashed = false))
  }

  it should "carry the chunk collections the stage's tasks opened, summed, and none when one did not say" in {
    val counted = (0 until 5).foldLeft(RunState.start(Schedule(Graph, 3)))((st, t) =>
      answered(st, 0, t, List(SentRows(0, 0, 10L, 100L, 0L, Some(t + 1L))))
    )
    Measured.observed(Graph, counted, None) shouldBe
      List(Observed(2, OpMode.Whole, 5, 50L, 500L, Some(15L), partialsHashed = false))
    // Four tasks of a node that counts, one of an earlier node.
    val mixed = (0 until 5).foldLeft(RunState.start(Schedule(Graph, 3)))((st, t) =>
      answered(st, 0, t, List(SentRows(0, 0, 10L, 100L, 0L, Option.when(t != 3)(2L))))
    )
    Measured.observed(Graph, mixed, None) shouldBe
      List(Observed(2, OpMode.Whole, 5, 50L, 500L, None, partialsHashed = false))
  }

  it should "scale the exchange that overran to its stage's tasks, marked extrapolated" in {
    val two = (0 until 2).foldLeft(producersDone)((st, t) =>
      answered(st, 1, t, List(SentRows(1, 0, 1000L, 10000L)))
    )
    Measured.observed(Graph, two, Some(1)) shouldBe List(
      Observed(2, OpMode.Whole, 5, 50L, 500L, partialsHashed = false),
      Observed(7, OpMode.Partial, 8, 8000L, 80000L, extrapolated = true, partialsHashed = false)
    )
    Measured.observed(Graph, two, None) shouldBe List(
      Observed(2, OpMode.Whole, 5, 50L, 500L, partialsHashed = false)
    )
    // The collections scale as the rows do, rounded up: 3 from 2 of 8 tasks count as 12, 5 from 3
    // as 14.
    val counted = (0 until 2).foldLeft(producersDone)((st, t) =>
      answered(st, 1, t, List(SentRows(1, 0, 1000L, 10000L, 0L, Some(1L + t))))
    )
    Measured.observed(Graph, counted, Some(1)).last shouldBe
      Observed(
        7,
        OpMode.Partial,
        8,
        8000L,
        80000L,
        Some(12L),
        extrapolated = true,
        partialsHashed = false
      )
    val odd = (0 until 3).foldLeft(producersDone)((st, t) =>
      answered(st, 1, t, List(SentRows(1, 0, 1000L, 10000L, 0L, Some(if t == 0 then 3L else 1L))))
    )
    Measured.observed(Graph, odd, Some(1)).last.collections shouldBe Some(14L)
  }

  it should "say when a partial's rows went into a hash exchange" in {
    // q01: stage 0's partial aggregate feeds the hash exchange e0; stage 0 of Graph runs a get.
    val done = (0 until Q01.stage(0).tasks).foldLeft(RunState.start(Schedule(Q01, 3)))((st, t) =>
      answered(st, 0, t, List(SentRows(0, 0, 10L, 100L)))
    )
    Measured.observed(Q01, done, None).map(o => (o.op, o.partialsHashed)) shouldBe
      List((1, true))
    Measured.observed(Graph, producersDone, None).map(_.partialsHashed) shouldBe List(false)
    // q03's stage 1 runs its top-n as a partial into the gather e1: a partial, not hashed.
    val gathered = (0 until Graph.stage(1).tasks).foldLeft(producersDone)((st, t) =>
      answered(st, 1, t, List(SentRows(1, 0, 10L, 100L)))
    )
    Measured.observed(Graph, gathered, None).map(o => (o.op, o.mode, o.partialsHashed)) shouldBe
      List((2, OpMode.Whole, false), (7, OpMode.Partial, false))
  }

  "what a run teaches" should "be a root's rows over what the plan assumed from its inputs, and its bytes per row" in {
    val sizes = Sizes(Facts)
    val c     =
      Measured.corrections(
        Facts,
        sizes,
        List(Observed(2, OpMode.Whole, 5, 10240L, 102400L, Some(5L), partialsHashed = false))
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
        List(Observed(2, OpMode.Whole, 5, rows, rows * 40, collections, partialsHashed = false))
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
      List(Observed(2, OpMode.Whole, 5, 10240L, 0L, Some(5L), partialsHashed = false))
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
      List(Observed(3, OpMode.Whole, 8, 16384L, 1638400L, Some(8L), partialsHashed = false))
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
      Observed(1, OpMode.Partial, 8, 800L, 80000L, partialsHashed = false),
      Observed(3, OpMode.Whole, 8, 4L, 400L, partialsHashed = false)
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
    val o = Observed(
      agg.op,
      OpMode.Partial,
      8,
      sent,
      sent * 32,
      extrapolated = extrapolated,
      partialsHashed = false
    )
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

  it should "bound a grouping-sets aggregate whose partials were hashed as a plain one" in {
    // ROLLUP (g, x) made in each of 8 tasks: 30,000 partial rows are its own rows per task, so its
    // rows lie within 3,750 and 30,000 (gathered, the partials would prove at most 90,000).
    val rollup                 = Some(List(List(0, 1), List(0), Nil))
    val (facts, _, agg, sizes) = grouping(1000000L, rollup)
    val o = Observed(agg.op, OpMode.Partial, 8, 30000L, 30000L * 32, partialsHashed = true)
    val c = Measured.corrections(facts, sizes, List(o))
    c(agg.op).rows.get * 1000000.0 shouldBe (30000.0 +- 1e-6)
    // Its set (g, x) is the finest grouping, so its partials count the finest partials among
    // every set's: the partial factor is taught.
    c(agg.op).partial shouldBe defined
  }

  it should "learn nothing about grouping sets without the finest grouping from hashed partials" in {
    // GROUPING SETS ((g), (x)) made in each of 8 tasks, big learned at a thousandth: 1,000 assumed
    // rows. 80,000 hashed partial rows from 8 tasks bound the sets' rows within 10,000 and 80,000,
    // but the planner reads a grouping-sets aggregate's rows as its finest groups when it prices a
    // gathered split, and these partials hold no group of (g, x): neither a rows correction nor a
    // partial factor. Gathered, the same partials are the finest ones and teach both.
    val apart                  = Some(List(List(0), List(1)))
    val (facts, _, agg, sizes) = grouping(1000000L, apart, bigFactor = 0.001)
    sizes.rows(agg.op) shouldBe (1000.0 +- 1e-9)
    val o = Observed(agg.op, OpMode.Partial, 8, 80000L, 80000L * 32, partialsHashed = true)
    Measured.corrections(facts, sizes, List(o)) shouldBe Map.empty
    val gathered = Measured.corrections(facts, sizes, List(o.copy(partialsHashed = false)))
    gathered(agg.op).partial shouldBe defined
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
        Observed(agg.op, OpMode.Partial, 8, 40000L, 1280000L, partialsHashed = false),
        Observed(join.op, OpMode.Whole, 8, 30000L, 960000L, partialsHashed = false)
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
        Observed(outer.op, OpMode.Partial, 8, 16000L, 512000L, partialsHashed = false),
        Observed(inner.op, OpMode.Partial, 8, 80000L, 2560000L, partialsHashed = false)
      )
    )
    val next = Sizes(facts, corrections = c)
    next.rows(inner.op) shouldBe (80000.0 +- 1e-6)
    next.rows(outer.op) shouldBe (16000.0 +- 1e-6)
    next.partialRows(inner.op, big.op, 8) shouldBe (80000.0 +- 1e-6)
    next.partialRows(outer.op, inner.op, 8) shouldBe (16000.0 +- 1e-6)
  }

  it should "be nothing for a stage that sent no row, nor for a partial that is not an aggregate's" in {
    Measured.corrections(
      Facts,
      Sizes(Facts),
      List(Observed(2, OpMode.Whole, 5, 0L, 0L, partialsHashed = false))
    ) shouldBe
      Map.empty
    // q03's op 7 is a top-n run as a partial.
    Measured.corrections(
      Facts,
      Sizes(Facts),
      List(Observed(7, OpMode.Partial, 8, 80L, 800L, partialsHashed = false))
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

  "a re-plan" should "repeat the move an overrun ended on only when it moves the same root, in the same mode, by the same kind" in {
    Measured.sameMove(Graph, Graph, 0) shouldBe true
    Measured.sameMove(Graph, Graph, 1) shouldBe true
    // q07's broadcast is fed by op 11, q01's gather by a stage run whole.
    Measured.sameMove(Graph, ScheduleSpec.golden("q07"), 0) shouldBe false
    Measured.sameMove(Graph, ScheduleSpec.golden("q01"), 1) shouldBe false
  }
