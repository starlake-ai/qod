package ai.starlake.quack.split.engine

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** The planner's rules (design: distributed SELECT engine, "Planner") on hand-built plans over
  * three 8 GiB tables and a small one: which inputs may sit whole in every task, when a join or an
  * aggregate keeps its input's placement, what runs once, and why a statement is not planned.
  */
class EnginePlannerSpec extends AnyFlatSpec with Matchers:
  import EnginePlannerSpec.*

  "EnginePlanner" should "join two tables cut on the joined column in one stage" in:
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, BigRows)
    val big2   = b.get("big2", Big2Cols, BigRows)
    val joined = b.join("inner", big, big2, List(big.cols(0) -> big2.cols(0)), BigRows)
    val g      = graph(b.build(summed(b, joined, big2.cols(1))))
    val stage  = holding(g, joined.op)
    stage.tasks shouldBe 8
    stage.reads.map(r => r.op -> r.cut.map(_.column)) shouldBe
      List(big.op -> Some("k"), big2.op -> Some("k"))
    stage.inputs shouldBe Nil

  it should "read a small table whole in every task of a join" in:
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, BigRows)
    val small  = b.get("small", SmallCols, SmallRows)
    val joined = b.join("inner", big, small, List(big.cols(1) -> small.cols(0)), BigRows)
    val g      = graph(b.build(summed(b, joined, big.cols(2))))
    val stage  = holding(g, joined.op)
    stage.tasks shouldBe 8
    stage.reads.find(_.op == small.op).flatMap(_.cut) shouldBe None

  it should "never put the side an outer join keeps whole in every task" in:
    def joinStage(joinType: String): (StageGraph, Stage, Node) =
      val b      = new FactsBuilder
      val small  = b.get("small", SmallCols, SmallRows)
      val big    = b.get("big", BigCols, BigRows)
      val joined = b.join(joinType, small, big, List(small.cols(0) -> big.cols(1)), BigRows)
      val g      = graph(b.build(summed(b, joined, big.cols(2))))
      (g, holding(g, joined.op), small)
    // A left join keeps every row of `small`: both sides are hashed on the key.
    val (left, leftStage, _) = joinStage("left")
    leftStage.tasks should be > 1
    leftStage.reads shouldBe Nil
    leftStage.inputs.map(i => left.exchange(i.exchange).kind) shouldBe List(
      ExchangeKind.Hash,
      ExchangeKind.Hash
    )
    // A right join keeps every row of `big`: `small` may sit whole in every task.
    val (_, rightStage, small) = joinStage("right")
    rightStage.tasks shouldBe 8
    rightStage.reads.find(_.op == small.op).flatMap(_.cut) shouldBe None
    rightStage.inputs shouldBe Nil

  it should "join in one task a full join with no equality" in:
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, BigRows)
    val big3   = b.get("big3", Big3Cols, BigRows)
    val joined = b.join("full", big, big3, List(big.cols(1) -> big3.cols(1)), BigRows, op = "<")
    val facts  = b.build(summed(b, joined, big.cols(2)))
    plan(facts).outcome match
      case Right(p)     => holding(p.graph, joined.op).tasks shouldBe 1
      case Left(reason) => reason shouldBe "one_node_cheaper"

  it should "hash both sides of a full join on its keys" in:
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, BigRows)
    val big3   = b.get("big3", Big3Cols, BigRows)
    val joined = b.join("full", big, big3, List(big.cols(1) -> big3.cols(1)), BigRows)
    val g      = graph(b.build(summed(b, joined, big.cols(2))))
    val stage  = holding(g, joined.op)
    stage.tasks should be > 1
    stage.inputs.map(i => g.exchange(i.exchange).kind) shouldBe List(
      ExchangeKind.Hash,
      ExchangeKind.Hash
    )

  it should "only put the right side of a null-aware mark join whole in every task" in:
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, BigRows)
    val small  = b.get("small", SmallCols, SmallRows)
    val marked =
      b.join("mark", big, small, List(big.cols(1) -> small.cols(0)), BigRows, nullAware = true)
    val g     = graph(b.build(summed(b, marked, big.cols(2))))
    val stage = holding(g, marked.op)
    stage.tasks shouldBe 8
    stage.reads.find(_.op == small.op).flatMap(_.cut) shouldBe None
    stage.inputs.filter(_.op == marked.op) shouldBe Nil

  it should "join a null-aware mark join over two big inputs in one task" in:
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, BigRows)
    val big3   = b.get("big3", Big3Cols, BigRows)
    val marked =
      b.join("mark", big, big3, List(big.cols(1) -> big3.cols(1)), BigRows, nullAware = true)
    val facts = b.build(summed(b, marked, big.cols(2)))
    plan(facts).outcome match
      case Right(p)     => holding(p.graph, marked.op).tasks shouldBe 1
      case Left(reason) => reason shouldBe "one_node_cheaper"

  it should "run once a limit over rows every task holds" in:
    val b       = new FactsBuilder
    val big     = b.get("big", BigCols, BigRows)
    val small   = b.get("small", SmallCols, SmallRows)
    val limited = b.limit(small, 10)
    val joined  = b.join("inner", big, limited, List(big.cols(1) -> small.cols(0)), BigRows)
    val g       = graph(b.build(summed(b, joined, big.cols(2))))
    holding(g, limited.op).tasks shouldBe 1
    holding(g, joined.op).tasks shouldBe 8

  it should "split a count of distinct values with no group on a hash of the value" in:
    val b     = new FactsBuilder
    val big   = b.get("big", BigCols, BigRows)
    val count = b.aggregate(big, Nil, List(("count", Some(big.cols(3)), true)), 1)
    val g     = graph(b.build(b.projection(count, count.cols)))
    g.exchanges.map(e => e.kind -> e.keys.map(_.col)) shouldBe
      List(ExchangeKind.Hash -> List(big.cols(3)), ExchangeKind.Gather -> Nil)
    g.stages.flatMap(_.ops.filter(_.op == count.op).map(_.mode)) shouldBe List(
      OpMode.Partial,
      OpMode.Final
    )

  it should "hash on its group keys an aggregate that does not split" in:
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, BigRows)
    val median =
      b.aggregate(big, List(big.cols(1)), List(("median", Some(big.cols(2)), false)), BigRows / 10)
    val g     = graph(b.build(b.projection(median, median.cols)))
    val stage = holding(g, median.op)
    stage.tasks should be > 1
    stage.inputs.map(i => g.exchange(i.exchange).keys.map(_.col)) shouldBe List(List(big.cols(1)))

  it should "aggregate whole where its input is cut on its group key" in:
    val b   = new FactsBuilder
    val big = b.get("big", BigCols, BigRows)
    val sum =
      b.aggregate(big, List(big.cols(0)), List(("sum", Some(big.cols(2)), false)), BigRows / 4)
    val g     = graph(b.build(b.projection(sum, sum.cols)))
    val stage = holding(g, sum.op)
    stage.reads.map(_.cut.map(_.column)) shouldBe List(Some("k"))
    g.exchanges.map(_.kind) shouldBe List(ExchangeKind.Gather)

  it should "concatenate a UNION ALL of three inputs spread over as many tasks" in:
    val b      = new FactsBuilder
    val inputs = threeKeys(b)
    val union  = b.setOperation("union", all = true, inputs.map(_._2), 3 * BigRows)
    val g      = graph(b.build(summed(b, union, union.cols(0))))
    val stage  = holding(g, union.op)
    stage.tasks shouldBe 8
    stage.reads.map(_.op).toSet shouldBe inputs.map(_._1.op).toSet
    stage.inputs shouldBe Nil

  it should "hash every input of a UNION of three inputs on all its columns" in:
    val b      = new FactsBuilder
    val inputs = threeKeys(b)
    val union  = b.setOperation("union", all = false, inputs.map(_._2), BigRows)
    val g      = graph(b.build(summed(b, union, union.cols(0))))
    val stage  = holding(g, union.op)
    stage.inputs.map(_.slot) shouldBe List(0, 1, 2)
    stage.inputs.map(i => g.exchange(i.exchange).kind).distinct shouldBe List(ExchangeKind.Hash)
    stage.inputs.map(i => g.exchange(i.exchange).keys.map(_.col)) shouldBe
      inputs.map(_._2.cols)

  it should "refuse with fewer than two nodes" in:
    val b   = new FactsBuilder
    val big = b.get("big", BigCols, BigRows)
    plan(b.build(b.projection(big, big.cols)), nodes = 1).outcome shouldBe Left("nodes_busy")

  it should "refuse a get it cannot measure" in:
    val b = new FactsBuilder
    val t = b.get("big", BigCols, BigRows, kind = "duckdb")
    plan(b.build(b.projection(t, t.cols))).outcome shouldBe Left("unknown_size")
    val c = new FactsBuilder
    val u = c.get("missing", BigCols, BigRows)
    plan(c.build(c.projection(u, u.cols))).outcome shouldBe Left("unknown_size")
    val d = new FactsBuilder
    val v = d.get("big", BigCols, BigRows, catalog = "other")
    plan(d.build(d.projection(v, v.cols))).outcome shouldBe Left("unknown_size")

  it should "refuse gets of several catalogs" in:
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, BigRows)
    val other  = b.get("big2", Big2Cols, BigRows, catalog = "elsewhere")
    val joined = b.join("inner", big, other, List(big.cols(0) -> other.cols(0)), BigRows)
    plan(b.build(b.projection(joined, List(big.cols(2))))).outcome shouldBe Left("multi_catalog")

  it should "refuse a delim join" in:
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, BigRows)
    val delim  = b.delimGet(List("BIGINT"), 10)
    val joined = b.join("inner", big, delim, List(big.cols(1) -> delim.cols(0)), BigRows)
    plan(b.build(b.projection(joined, List(big.cols(2))))).outcome shouldBe Left("delim_join")

  it should "refuse a plan needing more stages than allowed" in:
    val facts = TpchFacts.load("q10", 10000L)
    plan(
      facts,
      catalog = FakeCatalog.TpchSf100,
      settings = EngineSettings.Default.copy(maxStages = 3)
    ).outcome shouldBe Left("too_many_stages")

  it should "refuse a plan one node runs faster" in:
    val b      = new FactsBuilder
    val small  = b.get("small", SmallCols, SmallRows)
    val small2 = b.get("small", SmallCols, SmallRows)
    val joined = b.join("inner", small, small2, List(small.cols(0) -> small2.cols(0)), SmallRows)
    val p      = plan(b.build(b.projection(joined, List(small.cols(1)))))
    p.outcome shouldBe Left("one_node_cheaper")
    p.oneNodeSec.isDefined shouldBe true

  it should "pass on the facts' refusal and refuse facts it cannot read" in:
    val refused = EnginePlanner.plan(
      Right(FactsAnswer.Refused("volatile_function")),
      Catalog,
      "memory",
      1L,
      8,
      EngineSettings.Default,
      Cost
    )
    refused shouldBe EnginePlanning(None, Left("volatile_function"))
    EnginePlanner
      .plan(Left("bad json"), Catalog, "memory", 1L, 8, EngineSettings.Default, Cost)
      .outcome shouldBe Left("facts_unreadable")

object EnginePlannerSpec:
  import org.scalatest.Assertions.fail

  private val Mib = 1024L * 1024

  val BigRows   = 200000000L
  val SmallRows = 100000L

  val BigCols   = List("k" -> "BIGINT", "g" -> "BIGINT", "v" -> "DECIMAL(15,2)", "x" -> "BIGINT")
  val Big2Cols  = List("k" -> "BIGINT", "w" -> "DECIMAL(15,2)")
  val Big3Cols  = List("j" -> "BIGINT", "k" -> "BIGINT")
  val SmallCols = List("id" -> "BIGINT", "s" -> "VARCHAR")

  /** Three tables of 8 GiB in 32 files, each written in order of its first column, and a table of
    * 10 MiB in one file.
    */
  val Catalog: FakeCatalog = new FakeCatalog(
    List(
      FakeCatalog.Table(
        "big",
        BigRows,
        32,
        256 * Mib,
        List("k" -> "int64", "g" -> "int64", "v" -> "decimal(15,2)", "x" -> "int64"),
        Some("k"),
        BigRows
      ),
      FakeCatalog.Table(
        "big2",
        BigRows,
        32,
        256 * Mib,
        List("k" -> "int64", "w" -> "decimal(15,2)"),
        Some("k"),
        BigRows
      ),
      FakeCatalog.Table(
        "big3",
        BigRows,
        32,
        256 * Mib,
        List("j" -> "int64", "k" -> "int64"),
        Some("j"),
        BigRows
      ),
      FakeCatalog.Table(
        "small",
        SmallRows,
        1,
        10 * Mib,
        List("id" -> "int64", "s" -> "varchar"),
        Some("id"),
        SmallRows
      )
    )
  )

  val Cost: CostModel = CostModel(2.5)

  def plan(
      facts: PlanFacts,
      nodes: Int = 8,
      catalog: FakeCatalog = Catalog,
      settings: EngineSettings = EngineSettings.Default
  ): EnginePlanning =
    EnginePlanner.plan(
      Right(FactsAnswer.Described(facts)),
      catalog,
      "memory",
      1L,
      nodes,
      settings,
      Cost
    )

  /** `input`'s `col` summed and projected: an analytic query's small result. */
  def summed(b: FactsBuilder, input: Node, col: Int): Node =
    val sum = b.aggregate(input, Nil, List(("sum", Some(col), false)), 1)
    b.projection(sum, sum.cols)

  /** One BIGINT column of each big table, each projected alone: inputs of a set operation. */
  def threeKeys(b: FactsBuilder): List[(Node, Node)] =
    List("big" -> BigCols, "big2" -> Big2Cols, "big3" -> Big3Cols).map { (table, cols) =>
      val get = b.get(table, cols, BigRows)
      get -> b.projection(get, List(get.cols(0)))
    }

  /** The plan's stage graph, which must keep the format's rules. */
  def graph(facts: PlanFacts): StageGraph =
    plan(facts).outcome match
      case Right(p) =>
        StageGraph.check(p.graph).foreach(problem => fail(problem))
        p.graph
      case Left(reason) => fail(s"not planned: $reason")

  /** The stage running operator `op` whole. */
  def holding(g: StageGraph, op: Int): Stage =
    g.stages
      .find(_.ops.contains(StageOp(op, OpMode.Whole)))
      .getOrElse(fail(s"no stage runs $op whole"))
