package ai.starlake.quack.split.engine

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** [[InStage]]: one figure per facts operator from a run's task reports. */
class InStageSpec extends AnyFlatSpec with Matchers:
  import EnginePlannerSpec.{BigCols, SmallCols}

  private val b     = new FactsBuilder
  private val big   = b.get("big", BigCols, 1000L)
  private val small = b.get("small", SmallCols, 10L)
  private val f     = b.filter(small, 5L)
  private val j     = b.join("inner", big, f, List(big.cols(1) -> small.cols(0)), 100L)
  private val agg   = b.aggregate(j, List(j.cols(0)), List(("count_star", None, false)), 10L)
  private val facts = b.build(agg)
  private val cut   = CutSpec(
    "k",
    "BIGINT",
    Vector(RangeSpec(None, Some("5"), nulls = true), RangeSpec(Some("5"), None, nulls = false))
  )
  // Stage 0 (2 tasks) reads big cut in two and small whole, filters small, joins, and runs the
  // aggregate as a partial into a gather; stage 1, the final, runs the aggregate's final over it.
  private val s0 = Stage(
    0,
    agg.op,
    2,
    List(big, small, f, j).map(n => StageOp(n.op, OpMode.Whole)) :+ StageOp(agg.op, OpMode.Partial),
    List(StageRead(big.op, Some(cut)), StageRead(small.op, None)),
    Nil,
    List(0)
  )
  private val s1 =
    Stage(
      1,
      agg.op,
      1,
      List(StageOp(agg.op, OpMode.Final)),
      Nil,
      List(StageInput(0, agg.op, 0)),
      Nil
    )
  private val graph =
    StageGraph(List(s0, s1), List(Exchange(0, ExchangeKind.Gather, 0, Nil, 1, List(1))), 1, Nil)

  /** Task 0 and task 1 of stage 0, and the final task: the rows of each operator. */
  private val rows: (Int, Int, Int) => Long = (s, t, id) =>
    if s == 1 then 5L
    else if id == j.op then if t == 0 then 30L else 50L
    else if id == f.op then 7L
    else if id == small.op then 10L
    else if id == big.op then if t == 0 then 100L else 200L
    else if id == agg.op then if t == 0 then 3L else 4L
    else 1L

  private def entries(r: (Int, Int, Int) => Long = rows) =
    TaskReportFixture.entries(facts, graph, r)

  /** Every task reported, task `task` of stage 0 with its aggregates grouping on 9 columns: its
    * aggregate keys apart from the facts', so the join under it has a parent of another key there.
    */
  private def regrouped(task: Int): List[TaskEntry] = entries().map {
    case TaskEntry.Reported(r) if r.stage == 0 && r.task == task =>
      TaskEntry.Reported(
        r.copy(ops = r.ops.map(o => if o.kind == "aggregate" then o.copy(groups = Some(9)) else o))
      )
    case e => e
  }

  "a stage's figures" should "sum over its tasks where its input is cut, and take a whole one once" in {
    val got = InStage.measure(facts, graph, entries()).rows
    got(j.op) shouldBe 80.0
    got(big.op) shouldBe 300.0
    got(f.op) shouldBe 7.0
    got(agg.op) shouldBe 5.0
    // The small scan's figure is read at the filter above it, its key's target.
    got.get(small.op) shouldBe None
  }

  it should "take none when the tasks of a whole read disagree" in {
    val disagree = InStage
      .measure(
        facts,
        graph,
        entries((s, t, id) =>
          if s == 0 && t == 1 && (id == f.op || id == small.op) then rows(s, t, id) + 1
          else rows(s, t, id)
        )
      )
      .rows
    disagree.get(f.op) shouldBe None
    disagree(j.op) shouldBe 80.0
  }

  it should "teach nothing for a stage missing a task's report" in {
    val missing = entries().map {
      case TaskEntry.Reported(r) if r.stage == 0 && r.task == 1 =>
        TaskEntry.Unreported(0, 1, "mismatch")
      case e => e
    }
    val got = InStage.measure(facts, graph, missing).rows
    got.keySet shouldBe Set(agg.op)
  }

  it should "skip an operator its stage runs as a partial" in {
    val producers = entries().filter {
      case TaskEntry.Reported(r) => r.stage == 0
      case _                     => false
    }
    InStage.measure(facts, graph, producers).rows.get(agg.op) shouldBe None
  }

  it should "count targets matched and unmatched, exchange inputs aside, and the tasks that reported" in {
    val got = InStage.measure(facts, graph, regrouped(task = 0))
    // Targets: big, f, j and the aggregate in each producer task (task 0's aggregate keyed apart),
    // and the final's aggregate; the final's input is no target.
    (got.matched, got.unmatched, got.reported) shouldBe (8L, 1L, 3L)
  }

  it should "take none for a target that teaches in only some of its stage's tasks" in {
    // Task 1's join is under an aggregate of another key (amendment E2): it does not teach there,
    // so the stage keeps no figure for it, neither task 0's 30 rows nor the sum of both tasks'.
    val got = InStage.measure(facts, graph, regrouped(task = 1)).rows
    got.get(j.op) shouldBe None
    got(big.op) shouldBe 300.0
    got(f.op) shouldBe 7.0
  }

  it should "teach nothing for a stage whose task indexes are not each of its tasks once" in {
    // Task 0 reported twice and task 1 not at all: as many reports as tasks, one index missing.
    val task0 = entries().collect {
      case e @ TaskEntry.Reported(r) if r.stage == 0 && r.task == 0 => e
    }
    val doubled = entries().flatMap {
      case TaskEntry.Reported(r) if r.stage == 0 && r.task == 1 => task0
      case e                                                    => List(e)
    }
    InStage.measure(facts, graph, doubled).rows.keySet shouldBe Set(agg.op)
  }

  it should "take no figure of no row" in {
    // The final task's aggregate answered no row: nothing to teach.
    val none =
      InStage.measure(facts, graph, entries((s, t, id) => if s == 1 then 0L else rows(s, t, id)))
    none.rows.get(agg.op) shouldBe None
    none.rows(j.op) shouldBe 80.0
  }

  /** The plan of [[overChain]]: its facts, the chain (the statement's body under its ctes), the
    * filter of y, the scan of z, their join, the join of the chain with it, and the count.
    */
  private final case class OverChain(
      facts: PlanFacts,
      body: Node,
      fy: Node,
      z: Node,
      jz: Node,
      jy: Node,
      cnt: Node
  ):
    /** Stage 0 computes the chain into a gather; stage 1, the final, joins it with filtered y
      * joined with z, and counts.
      */
    val graph: StageGraph =
      val y  = facts.op(fy.op).children.head
      val s0 = Stage(
        0,
        body.op,
        1,
        (0 to body.op).toList.map(StageOp(_, OpMode.Whole)),
        List(StageRead(0, None)),
        Nil,
        List(0)
      )
      val s1 = Stage(
        1,
        cnt.op,
        1,
        List(y, fy.op, z.op, jz.op, jy.op, cnt.op).map(StageOp(_, OpMode.Whole)),
        List(StageRead(y, None), StageRead(z.op, None)),
        List(StageInput(0, jy.op, 0)),
        Nil
      )
      StageGraph(List(s0, s1), List(Exchange(0, ExchangeKind.Gather, 0, Nil, 1, List(1))), 1, Nil)

    /** Every task's report: the filter 5 rows, the join under it 6, the chain's join 7, the count
      * 3, any other operator 10.
      */
    def entries: List[TaskEntry] =
      val rows = Map(fy.op -> 5L, jz.op -> 6L, jy.op -> 7L, cnt.op -> 3L)
      TaskReportFixture.entries(facts, graph, (_, _, id) => rows.getOrElse(id, 10L))

  /** A chain of ctes over x, `level` making each cte of two references of the one below (with
    * `extras` more of that level over the top cte, unioned all, as the statement's body), joined
    * with y filtered and joined with z, and counted.
    */
  private def overChain(
      levels: Int,
      level: FactsBuilder => (Node, Node) => Node,
      extras: Int = 0
  ): OverChain =
    import ResultKeySpec.*
    val b    = new FactsBuilder
    val x    = b.get("x", SmallCols, 100L)
    val defs = cteLevels(b, x, levels, level(b))
    val body =
      if extras == 0 then underCtes(b, defs.init, defs.last)
      else
        val top  = defs.size - 1
        val more =
          (1 to extras).map(_ => level(b)(b.cteRef(top, defs.last), b.cteRef(top, defs.last)))
        underCtes(b, defs, b.setOperation("union", all = true, more.toList, 100L))
    val y   = b.get("y", SmallCols, 10L)
    val fy  = b.filter(y, 5L)
    val z   = b.get("z", SmallCols, 10L)
    val jz  = b.join("inner", fy, z, List(fy.cols.head -> z.cols.head), 6L)
    val jy  = b.join("inner", body, jz, List(body.cols.head -> jz.cols.head), 7L)
    val cnt = b.aggregate(jy, List(jy.cols(0)), List(("count_star", None, false)), 3L)
    OverChain(b.build(cnt), body, fy, z, jz, jy, cnt)

  "a run whose plan holds a key past the budget" should "teach the operators below it and none above" in {
    // Union all levels double their key: level 8 holds 513 nodes, level 9 1025.
    val within = 8
    List(within, 40).foreach { levels =>
      withClue(s"$levels levels: ") {
        val plan  = overChain(levels, ResultKeySpec.unionLevel)
        val got   = InStage.measure(plan.facts, plan.graph, plan.entries)
        val keyed = ResultKey.ofFacts(plan.facts)
        got.rows(plan.fy.op) shouldBe 5.0
        got.rows(plan.z.op) shouldBe 10.0
        got.reported shouldBe 2L
        if levels == within then
          keyed(plan.body.op).key.nodes should be <= ResultKey.MaxKeyNodes
          got.rows(plan.jz.op) shouldBe 6.0
          got.rows(plan.jy.op) shouldBe 7.0
          got.rows(plan.cnt.op) shouldBe 3.0
        else
          // The chain's key passes the budget: the join over it and the count have none, and the
          // join under it, whose parent has none, agrees with no parent (amendment E2).
          List(plan.body.op, plan.jy.op, plan.cnt.op).foreach(keyed.get(_) shouldBe None)
          keyed.get(plan.jz.op) should not be None
          got.rows.keySet shouldBe Set(plan.fy.op, plan.z.op)
      }
    }
  }

  "a run's reports" should "count those of its graph's stages, as a measurement does" in {
    InStage.reported(graph, entries()) shouldBe InStage.measure(facts, graph, entries()).reported
    InStage.reported(graph, entries()) shouldBe 3L
    val stray = TaskEntry.Reported(TaskReport(7, 0, Vector.empty))
    InStage.reported(
      graph,
      stray :: TaskEntry.Unreported(0, 0, "mismatch") :: entries()
    ) shouldBe 3L
    InStage.reported(graph, Nil) shouldBe 0L
  }

  "a measurement with no report" should "answer nothing before keying any operator" in {
    // Null facts: keying anything would throw.
    InStage.measure(null, graph, Nil) shouldBe InStage.Empty
    InStage.measure(
      null,
      graph,
      List(TaskEntry.Unreported(0, 0, "mismatch"), TaskEntry.Unreported(1, 0, "mismatch"))
    ) shouldBe InStage.Empty
  }

  "a measurement whose keys take more work than the budget" should "answer nothing" in {
    // Full joins of the level 7 cte (383 nodes a side, each side's text written to order them),
    // over and over: within the budget per key, past it in all.
    def measured(extras: Int): (OverChain, InStage.Result, Long) =
      val plan = overChain(7, ResultKeySpec.joinLevel(_, "full"), extras)
      val work = ResultKey.Context
        .bounded(
          plan.facts,
          plan.graph,
          ResultKey.MaxKeyNodes,
          Long.MaxValue,
          ResultKey.MaxKeyDepth
        )
        .work
      (plan, InStage.measure(plan.facts, plan.graph, plan.entries), work)
    val (_, past, pastWork) = measured(1100)
    info(s"facts tree work: $pastWork with 1100 joins, past ${ResultKey.MaxMeasureWork}")
    pastWork should be > ResultKey.MaxMeasureWork
    past shouldBe InStage.Empty
    val (plan, under, underWork) = measured(256)
    info(s"facts tree work: $underWork with 256 joins")
    underWork should be < ResultKey.MaxMeasureWork
    under.rows(plan.fy.op) shouldBe 5.0
    under.reported shouldBe 2L
  }
