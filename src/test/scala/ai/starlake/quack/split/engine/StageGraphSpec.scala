package ai.starlake.quack.split.engine

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** The stage graph format (version 1): its JSON and the rules every graph keeps. */
class StageGraphSpec extends AnyFlatSpec with Matchers:

  private val ranges =
    Vector(RangeSpec(None, Some("100"), true), RangeSpec(Some("100"), None, false))

  /** A two-task scan and partial aggregate hashed into two partitions, a final aggregate per
    * partition, and the final stage gathering its rows.
    */
  private val graph = StageGraph(
    List(
      Stage(
        0,
        1,
        2,
        List(StageOp(0, OpMode.Whole), StageOp(1, OpMode.Partial)),
        List(StageRead(0, Some(CutSpec("k", "BIGINT", ranges)))),
        Nil,
        List(0)
      ),
      Stage(1, 1, 2, List(StageOp(1, OpMode.Final)), Nil, List(StageInput(0, 1, 0)), List(1)),
      Stage(2, 2, 1, List(StageOp(2, OpMode.Whole)), Nil, List(StageInput(1, 2, 0)), Nil)
    ),
    List(
      Exchange(0, ExchangeKind.Hash, 0, List(ExchangeKey(3, "BIGINT")), 2, List(1)),
      Exchange(1, ExchangeKind.Gather, 1, Nil, 1, List(2))
    ),
    2
  )

  "StageGraph.json" should "write the format's keys, sorted, and read back the same graph" in:
    val text = StageGraph.json(graph)
    text should startWith(
      """{"exchanges":[{"from":0,"id":0,"keys":[{"col":3,"type":"BIGINT"}],"kind":"hash""""
    )
    text should include(""""cut":{"column":"k","ranges":[{"hi":"100","lo":null,"nulls":true}""")
    text should include(""""final":2""")
    text should include(""""v":1""")
    StageGraph.parse(text) shouldBe Right(graph)

  it should "refuse another version" in:
    StageGraph.parse(StageGraph.json(graph).replace(""""v":1""", """"v":2""")).isLeft shouldBe true

  "StageGraph.check" should "accept a graph keeping every rule" in:
    StageGraph.check(graph) shouldBe None

  it should "refuse a final stage of several tasks" in:
    val bad = graph.copy(stages = graph.stages.updated(2, graph.stages(2).copy(tasks = 2)))
    StageGraph.check(bad) shouldBe Some("the final stage has more than one task")

  it should "refuse a cut whose ranges are not the stage's tasks" in:
    val read = StageRead(0, Some(CutSpec("k", "BIGINT", ranges.take(1))))
    val bad = graph.copy(stages = graph.stages.updated(0, graph.stages(0).copy(reads = List(read))))
    StageGraph.check(bad).get should include("contiguous ranges")

  it should "refuse a hash exchange whose reader does not run one task per partition" in:
    val bad = graph.copy(stages = graph.stages.updated(1, graph.stages(1).copy(tasks = 3)))
    StageGraph.check(bad) shouldBe Some(
      "hash exchange 0 has a reader whose task count is not its partitions"
    )

  it should "refuse an exchange read by a stage it does not list" in:
    val bad =
      graph.copy(exchanges = graph.exchanges.updated(1, graph.exchanges(1).copy(readers = Nil)))
    StageGraph.check(bad) shouldBe Some("stage 2 reads exchange 1 without being its reader")

  it should "refuse a stage that feeds nothing before the final one" in:
    val bad = graph.copy(stages = graph.stages.updated(1, graph.stages(1).copy(outputs = Nil)))
    StageGraph.check(bad) shouldBe Some("stage 1 feeds no exchange")
