package ai.starlake.quack.split.engine

import ai.starlake.quack.ondemand.telemetry.StatementTask
import io.circe.parser.parse
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** [[RunProfile]]: what statement history keeps of a distributed run for the console's diagram,
  * built from the q01 facts and its golden graph (stage 0 scans `lineitem` cut on `l_orderkey` in 8
  * ranges and aggregates partially, hash `e0` on the group keys, stage 1 finishes the aggregate and
  * projects, gather `e1`, stage 2 orders on the coordinator).
  */
class RunProfileSpec extends AnyFlatSpec with Matchers:

  private val Graph = ScheduleSpec.golden("q01")
  private val Facts = TpchStageGraphsSpec.facts("q01")

  private def task(
      stage: Int,
      t: Int,
      node: String,
      start: Long,
      ms: Long,
      sent: Option[List[SentRows]],
      status: String = StatementTask.Ok
  ) = RunTask(stage, t, node, start, ms, status, sent)

  private val Tasks = List(
    task(0, 0, "n0", 0L, 900L, Some(List(SentRows(0, 0, 10L, 1000L), SentRows(0, 1, 5L, 500L)))),
    task(0, 1, "n1", 0L, 800L, Some(List(SentRows(0, 0, 2L, 200L)))),
    task(1, 0, "n0", 950L, 300L, Some(List(SentRows(1, 0, 4L, 64L)))),
    task(2, 0, "n0", 1300L, 40L, None)
  )

  private val Profile = RunProfile.of(Facts, Graph, Tasks, wallMs = 1400L, boundValues = false)

  "RunProfile.of" should "label each stage's operators in plan order with their split mode" in {
    Profile.stages.map(_.id) shouldBe List(0, 1, 2)
    Profile.stages.map(_.tasks) shouldBe List(8, 8, 1)
    Profile.stages.map(_.isFinal) shouldBe List(false, false, true)
    Profile.stages(0).ops.map(_.label) shouldBe
      List("Scan lineitem", "Aggregate by l_returnflag, l_linestatus (partial)")
    Profile.stages(0).ops.head.estimate shouldBe Some(12035L)
    // The projection carries nothing worth a line.
    Profile.stages(1).ops.map(_.label) shouldBe
      List("Aggregate by l_returnflag, l_linestatus (final)")
    Profile.stages(2).ops.map(_.label) shouldBe List("Order by l_returnflag, l_linestatus")
  }

  it should "carry each read's cut and each task's range" in {
    Profile.stages(0).cuts shouldBe List(ProfileCut("lineitem", Some("l_orderkey"), 8))
    Profile.stages(1).cuts shouldBe Nil
    val first = Profile.tasks.find(t => t.stage == 0 && t.task == 0).get
    first.range shouldBe Some(ProfileRange(None, Some("7501"), nulls = true))
    Profile.tasks.find(t => t.stage == 0 && t.task == 1).get.range shouldBe
      Some(ProfileRange(Some("7501"), Some("15001"), nulls = false))
    Profile.tasks.find(_.stage == 1).get.range shouldBe None
  }

  it should "sum each exchange's bytes from what its producers sent, and name its keys" in {
    Profile.exchanges.map(e => (e.id, e.kind, e.from, e.readers, e.partitions)) shouldBe
      List((0, "hash", 0, List(1), 8), (1, "gather", 1, List(2), 1))
    Profile.exchanges.map(_.bytes) shouldBe List(1700L, 64L)
    Profile.exchanges.head.keys shouldBe List("l_returnflag", "l_linestatus")
    Profile.exchanges(1).keys shouldBe Nil
  }

  it should "sum each exchange's wire bytes apart from its bytes, 0 for one no task sent to" in {
    val wired = List(
      task(0, 0, "n0", 0L, 900L, Some(List(SentRows(0, 0, 10L, 1000L, 300L)))),
      task(0, 1, "n1", 0L, 800L, Some(List(SentRows(0, 1, 10L, 1000L, 200L)))),
      task(2, 0, "n0", 1300L, 40L, None)
    )
    val p = RunProfile.of(Facts, Graph, wired, wallMs = 1400L, boundValues = false)
    p.exchanges.map(e => (e.id, e.bytes, e.wireBytes)) shouldBe
      List((0, 2000L, Some(500L)), (1, 0L, Some(0L)))
    val json = RunProfile.json(p)
    json should include("\"wireBytes\":500")
    json should include("\"bytes\":2000")
    RunProfile.json(
      p.copy(exchanges = p.exchanges.map(_.copy(wireBytes = None)))
    ) should not include
      "wireBytes"
  }

  it should "keep each task's start, duration, rows, bytes and status, the final task's rows unknown" in {
    val t = Profile.tasks.find(t => t.stage == 0 && t.task == 0).get
    (t.node, t.startMs, t.durationMs, t.rows, t.bytes, t.status) shouldBe
      ("n0", 0L, 900L, Some(15L), Some(1500L), StatementTask.Ok)
    val last = Profile.tasks.last
    (last.stage, last.rows, last.bytes) shouldBe (2, None, None)
    Profile.wallMs shouldBe 1400L
  }

  it should "leave out every figure a bound value can show in, and keep the rest" in {
    // q10 ends in a top 20, a count a client can bind (`LIMIT ?`); its reads are cut.
    val graph = ScheduleSpec.golden("q10")
    val facts = TpchStageGraphsSpec.facts("q10")
    val tasks = graph.stages.map { s =>
      task(s.id, 0, "n0", 0L, 10L, Some(List(SentRows(0, 0, 20L, 1000L, 300L))))
    }
    def of(bound: Boolean) =
      RunProfile.of(facts, graph, tasks, wallMs = 10L, boundValues = bound)
    val shown  = of(bound = false)
    val hidden = of(bound = true)

    def top(p: RunProfile) = p.stages.flatMap(_.ops.map(_.label)).filter(_.startsWith("Top"))
    top(shown).head should startWith("Top 20 by ")
    top(hidden).head should startWith("Top rows by ")
    // How many rows an operator is to give, and how many a task gave, follow the limit too.
    shown.stages.flatMap(_.ops).forall(_.estimate.isDefined) shouldBe true
    hidden.stages.flatMap(_.ops).flatMap(_.estimate) shouldBe Nil
    shown.tasks.flatMap(_.rows).toSet shouldBe Set(20L)
    hidden.tasks.flatMap(_.rows) shouldBe Nil
    // The cuts cover the files the filters left.
    shown.tasks.flatMap(_.range) should not be empty
    hidden.tasks.flatMap(_.range) shouldBe Nil

    hidden.exchanges shouldBe shown.exchanges
    hidden.stages.map(_.cuts) shouldBe shown.stages.map(_.cuts)
    hidden.stages.map(_.ops.size) shouldBe shown.stages.map(_.ops.size)
    hidden.tasks.map(t => (t.stage, t.node, t.durationMs, t.bytes, t.status)) shouldBe
      shown.tasks.map(t => (t.stage, t.node, t.durationMs, t.bytes, t.status))
    val json = RunProfile.json(hidden)
    List("estimate", "\"rows\"", "range\":{").filter(json.contains) shouldBe Nil
  }

  it should "leave the count out of a limit under a bound value" in {
    val facts = Facts.copy(operators =
      Facts.operators.map(o =>
        if o.id == 0 then o.copy(body = OpBody.Limit(Some(42L), None)) else o
      )
    )
    def first(bound: Boolean) =
      RunProfile.of(facts, Graph, Tasks, 10L, boundValues = bound).stages.head.ops.head.label
    first(bound = false) shouldBe "Limit 42"
    first(bound = true) shouldBe "Limit"
  }

  it should "call a grouping with no aggregate call a distinct, what a DISTINCT reads as in the facts" in {
    def labels(change: OpBody.Aggregate => OpBody.Aggregate) =
      val facts = Facts.copy(operators =
        Facts.operators.map(o =>
          o.body match
            case a: OpBody.Aggregate => o.copy(body = change(a))
            case _                   => o
        )
      )
      RunProfile
        .of(facts, Graph, Tasks, 10L, boundValues = false)
        .stages
        .flatMap(_.ops.map(_.label))
        .filter(l => l.startsWith("Distinct") || l.startsWith("Aggregate"))
    labels(_.copy(aggregates = Nil)) shouldBe List("Distinct (partial)", "Distinct (final)")
    // A ROLLUP with no call makes a row per set too.
    labels(_.copy(aggregates = Nil, sets = List(List(0, 1), List(0)))) shouldBe List(
      "Aggregate by l_returnflag, l_linestatus (partial)",
      "Aggregate by l_returnflag, l_linestatus (final)"
    )
  }

  "RunProfile.json" should "write version 1 with no SQL" in {
    val json = parse(RunProfile.json(Profile)).toOption.get
    json.hcursor.get[Int]("v") shouldBe Right(1)
    json.hcursor.downField("stages").downArray.get[Boolean]("final") shouldBe Right(false)
    RunProfile.json(Profile) should not include "SELECT"
    RunProfile.json(Profile) should not include "tasksDropped"
  }

  it should "drop every task's range first, then the tasks, to stay within its bound" in {
    val many  = (0 until 8).toList.map(t => task(0, t, s"n$t", 0L, 10L, Some(Nil)))
    val p     = RunProfile.of(Facts, Graph, many, wallMs = 10L, boundValues = false)
    val full  = RunProfile.json(p)
    val noRng = RunProfile.json(p, maxBytes = full.length - 1)
    noRng should not include "\"range\""
    noRng should include("\"tasks\"")
    val graphOnly = RunProfile.json(p, maxBytes = noRng.length - 1)
    graphOnly should include("\"tasksDropped\":8")
    parse(graphOnly).toOption.get.hcursor.downField("tasks").values.map(_.size) shouldBe Some(0)
  }
