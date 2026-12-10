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
    * run whole at 150,000 rows of 16 bytes, the join run whole at 30,000 rows of 32 bytes.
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
      Observed(filter.op, OpMode.Whole, 8, 150000L, 2400000L),
      Observed(join.op, OpMode.Whole, 8, 30000L, 960000L)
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

  it should "scale the exchange that overran to its stage's tasks" in {
    val two = (0 until 2).foldLeft(producersDone)((st, t) =>
      answered(st, 1, t, List(SentRows(1, 0, 1000L, 10000L)))
    )
    Measured.observed(Graph, two, Some(1)) shouldBe List(
      Observed(2, OpMode.Whole, 5, 50L, 500L),
      Observed(7, OpMode.Partial, 8, 8000L, 80000L)
    )
    Measured.observed(Graph, two, None) shouldBe List(Observed(2, OpMode.Whole, 5, 50L, 500L))
  }

  "what a run teaches" should "be a root's rows over what the plan assumed from its inputs, and its bytes per row" in {
    val sizes = Sizes(Facts)
    val c     = Measured.corrections(Facts, sizes, List(Observed(2, OpMode.Whole, 5, 50L, 500L)))
    c(2).rows.get * sizes.base(2) shouldBe (50.0 +- 1e-9)
    c(2).rowBytes shouldBe Some(10.0)
    c(2).partial shouldBe None
  }

  it should "teach no bytes per row from a run that measured no byte, keeping the figure learned" in {
    val c = Measured.corrections(Facts, Sizes(Facts), List(Observed(2, OpMode.Whole, 5, 50L, 0L)))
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
    val c     = Measured.corrections(Q01Facts, sizes, List(Observed(3, OpMode.Whole, 8, 4L, 400L)))
    c.keySet shouldBe Set(1, 3)
    c(1).rows.get * sizes.base(1) shouldBe (4.0 +- 1e-9)
    c(1).rowBytes shouldBe None
    c(3) shouldBe Correction(rowBytes = Some(100.0))
    Measured.counted(Q01Facts, 3) shouldBe 1
    Measured.counted(Q01Facts, 1) shouldBe 1
    // The projections above the aggregate keep its rows.
    Sizes(Q01Facts, corrections = c).rows(3) shouldBe (4.0 +- 1e-6)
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
    c(1).rows shouldBe defined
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

  "a re-plan" should "repeat the move an overrun ended on only when it moves the same root, in the same mode, by the same kind" in {
    Measured.sameMove(Graph, Graph, 0) shouldBe true
    Measured.sameMove(Graph, Graph, 1) shouldBe true
    // q07's broadcast is fed by op 11, q01's gather by a stage run whole.
    Measured.sameMove(Graph, ScheduleSpec.golden("q07"), 0) shouldBe false
    Measured.sameMove(Graph, ScheduleSpec.golden("q01"), 1) shouldBe false
  }
