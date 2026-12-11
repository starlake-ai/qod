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
