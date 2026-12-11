package ai.starlake.quack.split.engine

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import java.nio.file.{Files, Paths}
import scala.jdk.CollectionConverters.*
import scala.util.Try
import scala.util.hashing.MurmurHash3

class ResultKeySpec extends AnyFlatSpec with Matchers:
  import EnginePlannerSpec.{BigCols, SmallCols}
  import ResultKey.*

  /** A one-stage graph, the final, reading `gets` whole and running `ops`. */
  private def oneStage(root: Node, ops: List[Node], gets: List[Node]): (Stage, StageGraph) =
    val stage = Stage(
      0,
      root.op,
      1,
      ops.map(n => StageOp(n.op, OpMode.Whole)),
      gets.map(g => StageRead(g.op, None)),
      Nil,
      Nil
    )
    stage -> StageGraph(List(stage), Nil, 0, Nil)

  /** The nearest operator above report operator `i` that does not pass its input's rows on. */
  private def above(ops: Vector[ReportedOp], i: Int): Option[Int] =
    val kids = TaskReports.tree(ops).get
    @annotation.tailrec
    def up(c: Int): Option[Int] =
      kids.indices.find(p => kids(p).contains(c)) match
        case Some(p) if Set("pass", "order", "window")(ops(p).kind) => up(p)
        case other                                                  => other
    up(i)

  private def scanOf(table: String, rows: Long = 10L): ReportedOp =
    ReportedOp("get", "TABLE_SCAN", 0, rows, table = Some(s"memory.main.$table"))

  "a region" should "key by its leaves, whatever the join order" in {
    def three(leftDeep: Boolean): PlanFacts =
      val b    = new FactsBuilder
      val x    = b.get("x", SmallCols, 100L)
      val y    = b.get("y", SmallCols, 100L)
      val z    = b.get("z", SmallCols, 100L)
      val root =
        if leftDeep then
          b.join(
            "inner",
            b.join("inner", x, y, List(x.cols(0) -> y.cols(0)), 50L),
            z,
            List(x.cols(0) -> z.cols(0)),
            20L
          )
        else
          b.join(
            "inner",
            x,
            b.join("inner", y, z, List(y.cols(0) -> z.cols(0)), 50L),
            List(x.cols(0) -> y.cols(0)),
            20L
          )
      b.build(root)
    val left  = three(leftDeep = true)
    val right = three(leftDeep = false)
    val whole = Region(Map(Get(0) -> 1, Get(1) -> 1, Get(2) -> 1))
    ofFacts(left)(left.operators.size - 1).key shouldBe whole
    ofFacts(right)(right.operators.size - 1).key shouldBe whole
  }

  it should "read a leaf set's figure at its topmost operator that is not a projection" in {
    val b      = new FactsBuilder
    val g      = b.get("x", SmallCols, 100L)
    val filter = b.filter(g, 40L)
    val above  = b.projection(filter, filter.cols)
    val keyed  = ofFacts(b.build(above))
    keyed(filter.op) shouldBe Keyed(Region(Map(Get(g.op) -> 1)), target = true)
    keyed(g.op).target shouldBe false
    keyed(above.op).target shouldBe false
  }

  "a filter over an operator that is no region" should "key apart from that operator" in {
    val b       = new FactsBuilder
    val g       = b.get("x", SmallCols, 100L)
    val agg     = b.aggregate(g, List(g.cols(1)), List(("count_star", None, false)), 10L)
    val having  = b.filter(agg, 4L)
    val keyed   = ofFacts(b.build(having))
    val grouped = Aggregate(1, 1, Region(Map(Get(g.op) -> 1)))
    keyed(agg.op) shouldBe Keyed(grouped, target = true)
    keyed(having.op) shouldBe Keyed(Region(Map(grouped -> 1)), target = true)
  }

  "a join that is not inner" should "normalize its kind and sides" in {
    joinKind("LEFT") shouldBe Some("left" -> false)
    joinKind("RIGHT") shouldBe Some("left" -> true)
    joinKind("RIGHT_SEMI") shouldBe Some("semi" -> true)
    joinKind("RIGHT_ANTI") shouldBe Some("anti" -> true)
    joinKind("OUTER") shouldBe Some("full" -> false)
    joinKind("full") shouldBe Some("full" -> false)
    joinKind("SINGLE") shouldBe None
    joinKind("INVALID") shouldBe None
  }

  it should "key a swapped task join as the facts' join" in {
    def keys(joinType: String, swapped: String) =
      val b           = new FactsBuilder
      val x           = b.get("x", SmallCols, 100L)
      val y           = b.get("y", SmallCols, 100L)
      val j           = b.join(joinType, x, y, List(x.cols(0) -> y.cols(0)), 50L)
      val facts       = b.build(j)
      val (stage, gr) = oneStage(j, List(x, y, j), List(x, y))
      // DuckDB put y on the probe side: the type as DuckDB names it, and the children swapped.
      val ops = Vector(
        ReportedOp("join", "HASH_JOIN", 2, 10L, join = Some(swapped)),
        scanOf("y"),
        scanOf("x")
      )
      (ofFacts(facts)(j.op).key, ofTask(facts, gr, stage, 0, ops)(0).key)
    val (left, right) = keys("left", "RIGHT")
    right shouldBe left
    left shouldBe Join("left", Region(Map(Get(0) -> 1)), Region(Map(Get(1) -> 1)))
    val (full, outer) = keys("full", "OUTER")
    outer shouldBe full
    val (semi, rightSemi) = keys("semi", "RIGHT_SEMI")
    rightSemi shouldBe semi
  }

  "a CTE reference" should "take its definition's key and leave the definition its target" in {
    val b       = new FactsBuilder
    val x       = b.get("x", SmallCols, 100L)
    val f       = b.filter(x, 40L)
    val r1      = b.cteRef(0, f)
    val r2      = b.cteRef(0, f)
    val j       = b.join("inner", r1, r2, List(r1.cols(0) -> r2.cols(0)), 30L)
    val cte     = b.materializedCte(0, f, j)
    val keyed   = ofFacts(b.build(cte))
    val defined = Region(Map(Get(x.op) -> 1))
    keyed(r1.op) shouldBe Keyed(defined, target = false)
    keyed(r2.op) shouldBe Keyed(defined, target = false)
    keyed(f.op) shouldBe Keyed(defined, target = true)
    keyed(j.op) shouldBe Keyed(Region(Map(Get(x.op) -> 2)), target = true)
    keyed(cte.op) shouldBe Keyed(Region(Map(Get(x.op) -> 2)), target = false)
  }

  "a union all" should "key alike however DuckDB nests it" in {
    val b           = new FactsBuilder
    val x           = b.get("x", SmallCols, 100L)
    val y           = b.get("y", SmallCols, 100L)
    val z           = b.get("z", SmallCols, 100L)
    val u           = b.setOperation("union", all = true, List(x, y, z), 300L)
    val facts       = b.build(u)
    val (stage, gr) = oneStage(u, List(x, y, z, u), List(x, y, z))
    val (ops, ids)  = TaskReportFixture.reportOf(facts, gr, stage, _ => 10L)
    ops.count(_.kind == "union") shouldBe 2
    val all = UnionAll(List(x, y, z).map(g => Region(Map(Get(g.op) -> 1))))
    ofFacts(facts)(u.op).key shouldBe all
    ofTask(facts, gr, stage, 0, ops)(ids.indexOf(u.op)).key shouldBe all
    val distinct = b.setOperation("union", all = false, List(x, y), 200L)
    ofFacts(b.unchecked(distinct)).get(distinct.op) shouldBe None
  }

  "a task that kept the planner's order" should "key every operator as the facts do" in {
    // Each cut column holding NULLs (the writer's OR of the NULL range listed as unwritten), then
    // none (DuckDB folds the OR into its bounds as terms).
    def run(nullFree: Boolean): Unit =
      var compared = 0
      var matched  = 0
      var taught   = 0
      val refused  = scala.collection.mutable.ListBuffer.empty[String]
      val moving   = scala.collection.mutable.ListBuffer.empty[String]
      val bounded  = scala.collection.mutable.ListBuffer.empty[String]
      var termed   = 0
      val checked  = (1 to 22).map(i => f"q$i%02d").flatMap { q =>
        val facts = TpchStageGraphsSpec.facts(q)
        Try(TpchStageGraphsSpec.planned(q)._2).toOption.map { graph =>
          val keyed   = ofFacts(facts)
          val targets = ResultKey.targets(facts)
          val moves   = statisticsMayMove(facts, graph)
          if moves then moving += q
          graph.stages.foreach { stage =>
            val (reported, ids) =
              TaskReportFixture.reportOf(facts, graph, stage, _ => 10L, nullFree = nullFree)
            // No limit cut a task short: what keeps a target from teaching is then its parent.
            val ops  = reported.map(_.copy(early = false))
            val mine = stage.ops.map(_.op).toSet
            val task = ofTask(facts, graph, stage, 0, ops)
            termed += ops.count(o => o.kind == "filter" && o.terms.nonEmpty)
            // Each task's scans hold its own cut bounds, set aside alike (rule F3): every task
            // teaches as task 0 does.
            (1 until stage.tasks).foreach { t =>
              val (other, _) =
                TaskReportFixture.reportOf(facts, graph, stage, _ => 10L, t, nullFree)
              withClue(s"$q stage ${stage.id} task $t: ") {
                ofTask(facts, graph, stage, t, other.map(_.copy(early = false)))
                  .map((i, k) => i -> k.teaches) shouldBe task.map((i, k) => i -> k.teaches)
              }
            }
            // A cut read whose column the facts bound too: in a task DuckDB's filter combiner can
            // keep the tighter of the two bounds alone (rule F3 then reads a facts term missing).
            stage.reads.foreach { r =>
              r.cut.foreach { cut =>
                facts.op(r.op).body match
                  case g: OpBody.Get if g.filters.exists(_.column.equalsIgnoreCase(cut.column)) =>
                    bounded += s"$q:${stage.id}:${r.op}"
                  case _ => ()
              }
            }
            task.foreach { (i, k) =>
              if moves then k.teaches shouldBe false
              if ids(i) >= 0 then
                compared += 1
                withClue(s"$q stage ${stage.id} op ${ids(i)}: ") {
                  keyed.get(ids(i)).map(_.key) shouldBe Some(k.key)
                  // A target of the stage's own operators is the same operator in both trees, and
                  // teaches unless a task's statistics may move a predicate of the statement (E4):
                  // its parent is the facts target's, or both are at the stage's top.
                  if k.target && !k.input then
                    targets.get(k.key).filter(mine).foreach { id =>
                      matched += 1
                      id shouldBe ids(i)
                      if k.teaches then taught += 1
                      else if moves then ()
                      else
                        // Refused only under an operator the task could not key (a scan two of
                        // the stage's reads of one table could claim alike leaves none, D7).
                        above(ops, i).map(task.contains) shouldBe Some(false)
                        refused += s"$q:${stage.id}:${ids(i)}"
                    }
                }
            }
          }
          q
        }
      }
      info(
        s"${if nullFree then "folded" else "NULL ranges as ORs"}: " +
          s"${checked.size} TPC-H queries planned, $compared keyed operators compared, " +
          s"$matched task targets matched, $taught taught, refused: ${refused.mkString(" ")}; " +
          s"statistics may move a predicate in ${moving.mkString(" ")}; cut reads whose column " +
          s"the facts bound too: ${bounded.size} ${bounded.mkString(" ")}; task filters holding " +
          s"terms: $termed"
      )
      checked.size should be >= 15
      compared should be > 100
      matched should be > 50
      taught should be > 140
      // q07 and q19: an OR over two tables JOIN_ORDER made an expression condition; q16, q20, q22:
      // a filter over a mark join; q18: a HAVING over an aggregate (amendment E4).
      moving.toList shouldBe List("q07", "q16", "q18", "q19", "q20", "q22")
    run(nullFree = false)
    run(nullFree = true)
  }

  "a task's scan" should "take no leaf when its table matches two of the stage's reads alike" in {
    val b           = new FactsBuilder
    val t1          = b.get("t", SmallCols, 100L)
    val t2          = b.get("t", SmallCols, 100L)
    val j           = b.join("inner", t1, t2, List(t1.cols(0) -> t2.cols(0)), 50L)
    val facts       = b.build(j)
    val (stage, gr) = oneStage(j, List(t1, t2, j), List(t1, t2))
    val (ops, _)    = TaskReportFixture.reportOf(facts, gr, stage, _ => 10L)
    ofTask(facts, gr, stage, 0, ops) shouldBe empty
  }

  it should "find its own leaf by the columns it reads, then by the columns its filters name" in {
    val b   = new FactsBuilder
    val t1  = b.get("t", SmallCols, 100L)
    val t2  = b.get("t", List("id" -> "BIGINT"), 100L)
    val j   = b.join("inner", t1, t2, List(t1.cols(0) -> t2.cols(0)), 50L)
    val u1  = b.get("u", SmallCols, 100L, filters = List(GetFilter("id", "=", "BIGINT", List("1"))))
    val u2  = b.get("u", SmallCols, 100L)
    val k   = b.join("inner", u1, u2, List(u1.cols(1) -> u2.cols(1)), 50L)
    val top = b.join("inner", j, k, List(t1.cols(0) -> u1.cols(0)), 10L)
    val facts       = b.build(top)
    val (stage, gr) = oneStage(top, List(t1, t2, j, u1, u2, k, top), List(t1, t2, u1, u2))
    val (ops, ids)  = TaskReportFixture.reportOf(facts, gr, stage, _ => 10L)
    ops(ids.indexOf(t1.op)).columns shouldBe List("id", "s")
    ops(ids.indexOf(t2.op)).columns shouldBe List("id")
    val keyed = ofTask(facts, gr, stage, 0, ops)
    List(t1, t2, u1, u2).foreach(g =>
      keyed(ids.indexOf(g.op)).key shouldBe Region(Map(Get(g.op) -> 1))
    )
    keyed(ids.indexOf(top.op)).key shouldBe ofFacts(facts)(top.op).key
  }

  it should "take no leaf when two of a task's scans claim the same one" in {
    val b           = new FactsBuilder
    val t           = b.get("t", SmallCols, 100L)
    val f           = b.filter(t, 10L)
    val facts       = b.build(f)
    val (stage, gr) = oneStage(f, List(t, f), List(t))
    // DuckDB scanned the table twice (a late materialization's rowid join): neither is the get's.
    val ops = Vector(
      ReportedOp("join", "HASH_JOIN", 2, 10L, join = Some("SEMI")),
      scanOf("t"),
      scanOf("t")
    )
    ofTask(facts, gr, stage, 0, ops) shouldBe empty
  }

  it should "not teach under an early limit, an outside dynamic filter, or streamed" in {
    val b              = new FactsBuilder
    val big            = b.get("big", BigCols, 1000L)
    val small          = b.get("small", SmallCols, 10L)
    val f              = b.filter(small, 5L)
    val j              = b.join("inner", big, f, List(big.cols(1) -> small.cols(0)), 100L)
    val l              = b.limit(j, 5L)
    val facts          = b.build(l)
    val (stage, graph) = oneStage(l, List(big, small, f, j, l), List(big, small))
    val (ops, ids)     = TaskReportFixture.reportOf(facts, graph, stage, _ => 10L)
    def at(id: Int)    = ids.indexOf(id)
    // Under the limit, which may stop reading early: nothing below it teaches.
    ofTask(facts, graph, stage, 0, ops)(at(j.op)).teaches shouldBe false
    ofTask(facts, graph, stage, 0, ops)(at(l.op)).teaches shouldBe true
    val unlimited = ops.map(o => if o.kind == "limit" then o.copy(early = false) else o)
    ofTask(facts, graph, stage, 0, unlimited)(at(j.op)).teaches shouldBe true
    // The join filters the small scan dynamically: the filter above that scan does not teach, the
    // join, which holds both, does.
    val filtered =
      unlimited.updated(at(small.op), unlimited(at(small.op)).copy(filteredBy = Some(at(j.op))))
    val keyed = ofTask(facts, graph, stage, 0, filtered)
    keyed(at(f.op)).teaches shouldBe false
    keyed(at(j.op)).teaches shouldBe true
    // Any operator may carry the mark (a cut-short CTE definition marks every one of it).
    val marked  = unlimited.updated(at(f.op), unlimited(at(f.op)).copy(filteredBy = Some(at(l.op))))
    val byLimit = ofTask(facts, graph, stage, 0, marked)
    byLimit(at(f.op)).teaches shouldBe false
    byLimit(at(j.op)).teaches shouldBe false
    byLimit(at(small.op)).teaches shouldBe true
    byLimit(at(l.op)).teaches shouldBe true
    // Streamed in the final stage: the client may have stopped reading.
    val streamed = unlimited.updated(at(j.op), unlimited(at(j.op)).copy(streamed = true))
    ofTask(facts, graph, stage, 0, streamed)(at(j.op)).teaches shouldBe false
  }

  it should "never be a target nor teach when it reads an exchange" in {
    val facts      = TpchStageGraphsSpec.facts("q01")
    val graph      = ScheduleSpec.golden("q01")
    val stage      = graph.stage(1)
    val (ops, ids) = TaskReportFixture.reportOf(facts, graph, stage, _ => 10L)
    val keyed      = ofTask(facts, graph, stage, 0, ops)
    val inputs     = ops.indices.filter(i => ops(i).exchange.isDefined)
    inputs should not be empty
    inputs.foreach { i =>
      val k = keyed(i)
      (k.input, k.target, k.teaches, k.split) shouldBe (true, false, false, true)
    }
    // The aggregate's final over the hashed partials: keyed as the facts' aggregate, and split.
    val agg = keyed(ids.indexOf(1))
    agg.key shouldBe ofFacts(facts)(1).key
    (agg.target, agg.teaches, agg.split) shouldBe (true, true, true)
  }

  "a join that ends on an empty build" should "teach nothing on its probe side" in {
    def built(joinType: String) =
      val b           = new FactsBuilder
      val big         = b.get("big", BigCols, 1000L)
      val pf          = b.filter(big, 500L)
      val small       = b.get("small", SmallCols, 10L)
      val f           = b.filter(small, 5L)
      val j           = b.join(joinType, pf, f, List(big.cols(1) -> small.cols(0)), 100L)
      val facts       = b.build(j)
      val (stage, gr) = oneStage(j, List(big, pf, small, f, j), List(big, small))
      val (ops, ids)  = TaskReportFixture.reportOf(
        facts,
        gr,
        stage,
        id => if id == f.op || id == j.op then 0L else 10L
      )
      (facts, stage, gr, ops, (id: Int) => ids.indexOf(id), (big, pf, small, f, j))
    val (facts, stage, gr, ops, at, (big, pf, small, f, j)) = built("inner")
    val keyed                                               = ofTask(facts, gr, stage, 0, ops)
    keyed(at(big.op)).teaches shouldBe false
    keyed(at(pf.op)).teaches shouldBe false
    keyed(at(j.op)).teaches shouldBe true
    keyed(at(f.op)).teaches shouldBe true
    keyed(at(small.op)).teaches shouldBe true
    // A build side with rows, and a join with rows, leave the probe side teaching.
    val fed = ops
      .updated(at(f.op), ops(at(f.op)).copy(rows = 1L))
      .updated(at(j.op), ops(at(j.op)).copy(rows = 1L))
    ofTask(facts, gr, stage, 0, fed)(at(pf.op)).teaches shouldBe true
    // A build side with rows and a join with none: the build rows may all have NULL keys, which an
    // inner or a semi join drops before its hash table, the probe then skipped (amendment D2).
    val nullKeys = ops.updated(at(f.op), ops(at(f.op)).copy(rows = 5L))
    val dropped  = ofTask(facts, gr, stage, 0, nullKeys)
    dropped(at(pf.op)).teaches shouldBe false
    dropped(at(big.op)).teaches shouldBe false
    dropped(at(f.op)).teaches shouldBe true
    List("SEMI", "RIGHT_SEMI").foreach { t =>
      val retyped = nullKeys.updated(at(j.op), nullKeys(at(j.op)).copy(join = Some(t)))
      withClue(t)(ofTask(facts, gr, stage, 0, retyped)(at(pf.op)).teaches shouldBe false)
    }
    // Every type DuckDB empties on an empty build (PhysicalJoin::EmptyResultIfRHSIsEmpty), the
    // join's physical type aside, and a cross product, which finishes on an empty right side.
    List("RIGHT", "SEMI", "RIGHT_SEMI", "RIGHT_ANTI").foreach { t =>
      val retyped =
        ops.updated(at(j.op), ops(at(j.op)).copy(physical = "NESTED_LOOP_JOIN", join = Some(t)))
      withClue(t)(ofTask(facts, gr, stage, 0, retyped)(at(pf.op)).teaches shouldBe false)
    }
    val crossed = ops.updated(at(j.op), ReportedOp("cross", "CROSS_PRODUCT", 2, 0L))
    ofTask(facts, gr, stage, 0, crossed)(at(pf.op)).teaches shouldBe false
    // A left join keeps every probe row on an empty build: its probe side ran to its end.
    val (lFacts, lStage, lGraph, lOps, lAt, (_, lpf, _, _, lj)) = built("left")
    val left = ofTask(lFacts, lGraph, lStage, 0, lOps)
    left(lAt(lpf.op)).teaches shouldBe true
    left(lAt(lj.op)).teaches shouldBe true
  }

  "a task's leaf" should "be a table scan or a qod_input, and key nothing above another" in {
    val b           = new FactsBuilder
    val x           = b.get("x", SmallCols, 100L)
    val y           = b.get("y", SmallCols, 100L)
    val j           = b.join("inner", x, y, List(x.cols(0) -> y.cols(0)), 50L)
    val facts       = b.build(j)
    val (stage, gr) = oneStage(j, List(x, y, j), List(x, y))
    // A materialized CTE DuckDB made in the task: its definition scans y, its body reads it back.
    val withCte = Vector(
      ReportedOp("join", "HASH_JOIN", 2, 10L, join = Some("INNER")),
      scanOf("x"),
      ReportedOp("other", "CTE", 2, 10L),
      scanOf("y"),
      ReportedOp("pass", "PROJECTION", 1, 10L),
      ReportedOp("other", "CTE_SCAN", 0, 10L)
    )
    ofTask(facts, gr, stage, 0, withCte).keySet shouldBe Set(1, 3)
    // A CTE scan, a column data scan and a dummy scan, each under a join.
    List("CTE_SCAN", "COLUMN_DATA_SCAN", "DUMMY_SCAN", "DELIM_SCAN").foreach { leaf =>
      val ops = Vector(
        ReportedOp("join", "HASH_JOIN", 2, 10L, join = Some("INNER")),
        ReportedOp("filter", "FILTER", 1, 10L),
        ReportedOp("other", leaf, 0, 10L),
        scanOf("y")
      )
      withClue(leaf)(ofTask(facts, gr, stage, 0, ops).keySet shouldBe Set(3))
    }
    // A scan of no table and no exchange (a table function's) is no leaf either.
    val function = Vector(
      ReportedOp("join", "HASH_JOIN", 2, 10L, join = Some("INNER")),
      ReportedOp("get", "TABLE_SCAN", 0, 10L),
      scanOf("y")
    )
    ofTask(facts, gr, stage, 0, function).keySet shouldBe Set(2)
  }

  "a delim join" should "key neither itself, nor its join, nor its distinct" in {
    val b           = new FactsBuilder
    val x           = b.get("x", SmallCols, 100L)
    val y           = b.get("y", SmallCols, 100L)
    val j           = b.join("inner", x, y, List(x.cols(0) -> y.cols(0)), 50L)
    val facts       = b.build(j)
    val (stage, gr) = oneStage(j, List(x, y, j), List(x, y))
    // As DuckDB lays out a left delim join (GetChildren: its child, its join, its distinct), its
    // join reading the cached child through a column data scan.
    val ops = Vector(
      ReportedOp("other", "LEFT_DELIM_JOIN", 3, 10L),
      scanOf("x"),
      ReportedOp("join", "HASH_JOIN", 2, 10L, join = Some("INNER")),
      ReportedOp("other", "COLUMN_DATA_SCAN", 0, 10L),
      scanOf("y"),
      ReportedOp("aggregate", "HASH_GROUP_BY", 0, 10L, groups = Some(1), sets = Some(1))
    )
    ofTask(facts, gr, stage, 0, ops).keySet shouldBe Set(1, 4)
  }

  "a filter over a window" should "key apart from the window's input, in both trees" in {
    val b      = new FactsBuilder
    val x      = b.get("x", SmallCols, 100L)
    val y      = b.get("y", SmallCols, 100L)
    val j      = b.join("inner", x, y, List(x.cols(0) -> y.cols(0)), 50L)
    val w      = b.window(j, List(List(x.cols(1))))
    val p      = b.projection(w, w.cols)
    val f      = b.filter(p, 10L)
    val facts  = b.build(f)
    val joined = Region(Map(Get(x.op) -> 1, Get(y.op) -> 1))
    val above  = Region(Map(joined -> 1))
    val keyed  = ofFacts(facts)
    keyed(j.op) shouldBe Keyed(joined, target = true)
    keyed(w.op) shouldBe Keyed(joined, target = false)
    keyed(p.op) shouldBe Keyed(joined, target = false)
    keyed(f.op) shouldBe Keyed(above, target = true)
    val (stage, gr) = oneStage(f, List(x, y, j, w, p, f), List(x, y))
    val (ops, ids)  = TaskReportFixture.reportOf(facts, gr, stage, _ => 10L)
    val task        = ofTask(facts, gr, stage, 0, ops)
    // Neither teaches: a filter over the window's rows may hold a predicate over both tables (E4).
    task(ids.indexOf(f.op)) shouldBe TaskKeyed(above, true, false, false, false)
    task(ids.indexOf(j.op)) shouldBe TaskKeyed(joined, true, false, false, false)
  }

  "a task whose plan moved a target" should "not teach a scan under a long IN list's mark join" in {
    val b           = new FactsBuilder
    val part        = b.get("part", SmallCols, 1000L)
    val in          = b.filter(part, 100L)
    val ps          = b.get("partsupp", SmallCols, 4000L)
    val j           = b.join("inner", in, ps, List(part.cols(0) -> ps.cols(0)), 400L)
    val facts       = b.build(j)
    val (stage, gr) = oneStage(j, List(part, in, ps, j), List(part, ps))
    val parts       = Region(Map(Get(part.op) -> 1))
    targets(facts)(parts) shouldBe in.op
    // DuckDB's IN_CLAUSE: the list a mark join against a chunk scan, the filter reading the mark.
    // The scan is the part's target there, its rows those of the whole table.
    val ops = Vector(
      ReportedOp("join", "HASH_JOIN", 2, 400L, join = Some("INNER")),
      ReportedOp("filter", "FILTER", 1, 100L),
      ReportedOp("join", "HASH_JOIN", 2, 1000L, join = Some("MARK")),
      scanOf("part", 1000L),
      ReportedOp("other", "COLUMN_DATA_SCAN", 0, 8L),
      scanOf("partsupp", 4000L)
    )
    val keyed = ofTask(facts, gr, stage, 0, ops)
    keyed.keySet shouldBe Set(3, 5)
    keyed(3) shouldBe TaskKeyed(parts, true, false, false, false)
    keyed(5).teaches shouldBe false
    // As planned, the filter is the part's target and teaches.
    val (planned, ids) = TaskReportFixture.reportOf(facts, gr, stage, _ => 10L)
    ofTask(facts, gr, stage, 0, planned)(ids.indexOf(in.op)).teaches shouldBe true
  }

  it should "not teach a join DuckDB moved under an aggregate in a window's place" in {
    val b           = new FactsBuilder
    val o           = b.get("orders", SmallCols, 1000L)
    val cu          = b.get("customer", SmallCols, 100L)
    val j           = b.join("inner", o, cu, List(o.cols(0) -> cu.cols(0)), 1000L)
    val w           = b.window(j, List(List(cu.cols(0))))
    val f           = b.filter(w, 300L)
    val facts       = b.build(f)
    val (stage, gr) = oneStage(f, List(o, cu, j, w, f), List(o, cu))
    val joined      = Region(Map(Get(o.op) -> 1, Get(cu.op) -> 1))
    targets(facts)(joined) shouldBe j.op
    // DuckDB's TOP_N_WINDOW_ELIMINATION: the filter on the row number over the window became an
    // arg_max aggregate per partition, its lists unnested.
    val ops = Vector(
      ReportedOp("other", "UNNEST", 1, 300L),
      ReportedOp("aggregate", "HASH_GROUP_BY", 1, 100L, groups = Some(1), sets = Some(1)),
      ReportedOp("join", "HASH_JOIN", 2, 1000L, join = Some("INNER")),
      scanOf("orders", 1000L),
      scanOf("customer", 100L)
    )
    val keyed = ofTask(facts, gr, stage, 0, ops)
    keyed(2) shouldBe TaskKeyed(joined, true, false, false, false)
    // The scans' parent is the facts targets', but a filter over the window's rows may hold a
    // predicate over both tables, so nothing teaches (E4).
    keyed.collect { case (i, k) if k.teaches => i } shouldBe empty
  }

  it should "teach at a stage's top only what the facts hold at its top" in {
    val b           = new FactsBuilder
    val x           = b.get("x", SmallCols, 100L)
    val f           = b.filter(x, 40L)
    val agg         = b.aggregate(f, List(x.cols(1)), List(("count_star", None, false)), 10L)
    val facts       = b.build(agg)
    val (stage, gr) = oneStage(agg, List(x, f, agg), List(x))
    val (ops, ids)  = TaskReportFixture.reportOf(facts, gr, stage, _ => 10L)
    val planned     = ofTask(facts, gr, stage, 0, ops)
    planned(ids.indexOf(agg.op)).teaches shouldBe true
    planned(ids.indexOf(f.op)).teaches shouldBe true
    // The aggregate gone, a rewrite the facts do not make: the filter, now on top, does not teach.
    val dropped = ofTask(facts, gr, stage, 0, ops.drop(1))
    dropped(0).target shouldBe true
    dropped(0).teaches shouldBe false
  }

  /** Whether facts of `shape`, over a large get x and a small get y, may have a task's statistics
    * move a predicate (amendment E4); `taking` the shares the graph runs.
    */
  private def mayMove(shape: (FactsBuilder, Node, Node) => PlanFacts, taking: List[Int] = Nil) =
    val b = new FactsBuilder
    val x = b.get("x", BigCols, 1000L)
    val y = b.get("y", SmallCols, 100L)
    statisticsMayMove(shape(b, x, y), StageGraph(Nil, Nil, 0, taking))

  private def termOn(col: Int): FilterTerm = FilterTerm(col, "=", "BIGINT", List("1"))

  "a filter a task's statistics may simplify" should "keep its statement from teaching" in {
    // (a.x = 1 OR b.y = 2) over a LEFT join, as qod-node describes it: a filter with no term, an OR
    // being none, over a join whose rows hold both tables' columns.
    def shaped(filtered: Boolean) =
      val b           = new FactsBuilder
      val a           = b.get("a", BigCols, 100000L)
      val y           = b.get("b", SmallCols, 1000L)
      val lj          = b.join("left", a, y, List(a.cols(1) -> y.cols(0)), 100000L)
      val root        = if filtered then b.filter(lj, 50000L) else lj
      val facts       = b.build(root)
      val (stage, gr) = oneStage(root, List(a, y, lj) ++ Option.when(filtered)(root), List(a, y))
      (facts, stage, gr, a)
    // The task's statistics proved b.y = 2 false and the filter pushdown they rerun moved a.x = 1
    // into a's scan: no filter is left, and the scan reads a hundredth of the table, under the
    // join the facts hold over the get.
    val ops = Vector(
      ReportedOp("join", "HASH_JOIN", 2, 1000L, join = Some("LEFT")),
      scanOf("a", 1000L),
      scanOf("b", 1000L)
    )
    val (facts, stage, gr, a) = shaped(filtered = true)
    val keyed                 = ofTask(facts, gr, stage, 0, ops)
    keyed(1).key shouldBe Region(Map(Get(a.op) -> 1))
    keyed(1).target shouldBe true
    keyed.filter(_._2.teaches) shouldBe empty
    statisticsMayMove(facts, gr) shouldBe true
    // Without the filter, the same task teaches: each target's parent is the facts target's.
    val (plain, plainStage, plainGraph, _) = shaped(filtered = false)
    statisticsMayMove(plain, plainGraph) shouldBe false
    ofTask(plain, plainGraph, plainStage, 0, ops).filterNot(_._2.teaches) shouldBe empty
  }

  it should "count a filter of terms alone over several tables' rows, the facts not telling it" in {
    // plan_facts.cpp lists a filter's column-against-constant conjuncts and drops any other, so a
    // filter of terms alone reads as one that also holds a predicate over several tables.
    def over(child: (FactsBuilder, Node, Node) => Node) =
      mayMove { (b, x, y) =>
        val c = child(b, x, y)
        b.unchecked(b.filter(c, 10L, List(termOn(c.cols.head))))
      }
    def on(b: FactsBuilder, x: Node, y: Node) = List(x.cols(1) -> y.cols(0))
    // One table's rows, or an aggregate's of one binding with no group to push a predicate into:
    // a predicate there, or wherever the task's filter pushdown carries it, holds one binding.
    over((_, x, _) => x) shouldBe false
    over((b, x, _) => b.projection(x, List(x.cols(1)))) shouldBe false
    over((b, x, y) => b.join("semi", x, y, on(b, x, y), 100L)) shouldBe false
    over((b, x, y) => b.join("right_anti", y, x, List(y.cols(0) -> x.cols(1)), 100L))
      .shouldBe(false)
    over((b, x, y) =>
      b.aggregate(
        b.join("inner", x, y, on(b, x, y), 100L),
        Nil,
        List(("count_star", None, false)),
        1L
      )
    ) shouldBe false
    over((b, x, _) => b.aggregate(x, List(x.cols(1)), Nil, 10L)) shouldBe false
    over { (b, x, y) =>
      val l = b.projection(x, List(x.cols(1)))
      b.setOperation("union", all = true, List(l, b.projection(y, List(y.cols(0)))), 9L)
    } shouldBe false
    over((b, x, _) => b.limit(b.filter(x, 50L), 5L)) shouldBe false
    // Rows holding several bindings: an outer, inner or mark join, a cross product, an aggregate
    // with groups and calls, a window; and what pushdown goes through to such rows: a projection,
    // a limit, a union's child, a CTE's definition, an aggregate's groups.
    over((b, x, y) => b.join("left", x, y, on(b, x, y), 100L)) shouldBe true
    over((b, x, y) => b.join("inner", x, y, on(b, x, y), 100L)) shouldBe true
    over((b, x, y) => b.join("mark", x, y, on(b, x, y), 100L)) shouldBe true
    over((b, x, _) => b.aggregate(x, List(x.cols(1)), List(("count_star", None, false)), 10L))
      .shouldBe(true)
    over((b, x, _) => b.window(x, List(List(x.cols(1))))) shouldBe true
    over((b, x, y) => b.projection(b.join("inner", x, y, on(b, x, y), 100L), List(x.cols(1))))
      .shouldBe(true)
    over { (b, x, y) =>
      val l = b.projection(b.join("inner", x, y, on(b, x, y), 100L), List(x.cols(1)))
      b.setOperation("union", all = true, List(l, b.projection(y, List(y.cols(0)))), 9L)
    } shouldBe true
    over((b, x, y) =>
      b.aggregate(b.join("inner", x, y, on(b, x, y), 100L), List(x.cols(1)), Nil, 9L)
    )
      .shouldBe(true)
    def overRef(definition: (FactsBuilder, Node, Node) => Node) =
      mayMove { (b, x, y) =>
        val d = definition(b, x, y)
        b.unchecked(b.materializedCte(3, d, b.filter(b.cteRef(3, d), 10L)))
      }
    overRef((b, x, _) => b.projection(x, List(x.cols(1)))) shouldBe false
    overRef((b, x, y) => b.join("inner", x, y, on(b, x, y), 100L)) shouldBe true
    over((b, x, y) => b.limit(b.join("full", x, y, on(b, x, y), 100L), 5L)) shouldBe true
    mayMove { (b, x, y) =>
      val j     = b.join("inner", x, y, on(b, x, y), 100L)
      val f     = b.filter(j, 10L)
      val facts = b.unchecked(f)
      facts.copy(operators =
        facts.operators.updated(j.op, facts.op(j.op).copy(body = OpBody.CrossProduct))
      )
    } shouldBe true
  }

  it should "count a join condition statistics may simplify, in the statement or a share" in {
    // A comparison, of columns or of expressions, comes back as a join condition and starts no
    // statistics pass; an expression condition or an any join may come back as a filter.
    def joinedBy(conditions: (Node, Node) => List[Condition]) =
      mayMove((b, x, y) => b.build(b.joinOn("inner", x, y, conditions(x, y), 100L)))
    def equal(x: Node, y: Node) =
      Condition(
        "=",
        Some(FactKey.Col(x.cols(1), None)),
        Some(FactKey.Col(y.cols(0), None)),
        Some("BIGINT"),
        Nil
      )
    joinedBy((x, y) => List(equal(x, y))) shouldBe false
    joinedBy((x, y) => List(equal(x, y).copy(op = "<"))) shouldBe false
    joinedBy((x, y) =>
      List(equal(x, y), Condition("expr", None, None, None, List(x.cols(3), y.cols(1))))
    )
      .shouldBe(true)
    joinedBy((x, y) =>
      List(equal(x, y).copy(left = Some(FactKey.Expr(List(x.cols(1), x.cols(3)), "BIGINT"))))
    ) shouldBe false
    mayMove { (b, x, y) =>
      val j     = b.join("inner", x, y, List(x.cols(1) -> y.cols(0)), 100L)
      val facts = b.unchecked(j)
      facts.copy(operators =
        facts.operators.updated(j.op, facts.op(j.op).copy(body = OpBody.AnyJoin("inner", Nil)))
      )
    } shouldBe true
    // A share's cover, the OR of its parts' predicates over their join, counts once a plan runs it.
    def shared(taking: List[Int]) =
      mayMove(
        { (b, x, y) =>
          val j     = b.join("inner", x, y, List(x.cols(1) -> y.cols(0)), 100L)
          val cx    = b.get("x", BigCols, 1000L)
          val cy    = b.get("y", SmallCols, 100L)
          val cover = b.filter(b.join("inner", cx, cy, List(cx.cols(1) -> cy.cols(0)), 100L), 50L)
          val gx    = b.get("x", BigCols, 1000L)
          val comp  = b.projection(gx, List(gx.cols(0)))
          b.uncheckedShared(j, List(Share(0, 9, cover.op, List(ShareConsumer(j.op, comp.op, Nil)))))
        },
        taking
      )
    shared(Nil) shouldBe false
    shared(List(0)) shouldBe true
  }

  it should "keep the targets of a statement whose region a filter tops from teaching" in {
    // DuckDB keeps (x.v > 1 OR y.s = 'a') over the inner join it cannot split, after JOIN_ORDER
    // too; a task's statistics can prune either side and move the rest into a scan.
    val b           = new FactsBuilder
    val x           = b.get("x", BigCols, 1000L)
    val y           = b.get("y", SmallCols, 100L)
    val j           = b.join("inner", x, y, List(x.cols(1) -> y.cols(0)), 100L)
    val f           = b.filter(j, 50L)
    val facts       = b.build(f)
    val (stage, gr) = oneStage(f, List(x, y, j, f), List(x, y))
    val ops         = Vector(
      ReportedOp("join", "HASH_JOIN", 2, 50L, join = Some("INNER")),
      scanOf("x", 50L),
      scanOf("y", 100L)
    )
    ofTask(facts, gr, stage, 0, ops).filter(_._2.teaches) shouldBe empty
    // A filter over each get and an equality join: nothing a task's statistics can move.
    val c           = new FactsBuilder
    val cx          = c.get("x", BigCols, 1000L)
    val fx          = c.filter(cx, 500L, List(termOn(cx.cols(3))))
    val cy          = c.get("y", SmallCols, 100L)
    val cj          = c.join("inner", fx, cy, List(cx.cols(1) -> cy.cols(0)), 100L)
    val plain       = c.build(cj)
    val (ps, pg)    = oneStage(cj, List(cx, fx, cy, cj), List(cx, cy))
    val (pOps, ids) = TaskReportFixture.reportOf(plain, pg, ps, _ => 10L)
    ofTask(plain, pg, ps, 0, pOps).filterNot(_._2.teaches) shouldBe empty
    ofTask(plain, pg, ps, 0, pOps).size shouldBe ids.size
  }

  /** Rule F's shape: a count over `joinType` join of c (100,000 rows) and d on c.k = d.k, d's get
    * holding `dFilters` and c's `cFilters`, in one stage of `tasks` tasks reading c by `cut`.
    */
  private def joinedOnKey(
      joinType: String,
      dFilters: List[GetFilter] = Nil,
      tasks: Int = 1,
      cut: Option[CutSpec] = None,
      cFilters: List[GetFilter] = Nil
  ) =
    val b     = new FactsBuilder
    val c     = b.get("c", BigCols, 100000L, filters = cFilters)
    val d     = b.get("d", BigCols, 1000L, filters = dFilters)
    val j     = b.join(joinType, c, d, List(c.cols(0) -> d.cols(0)), 1000L)
    val agg   = b.aggregate(j, Nil, List(("count_star", None, false)), 1L)
    val facts = b.build(agg)
    val stage = Stage(
      0,
      agg.op,
      tasks,
      List(c, d, j, agg).map(n => StageOp(n.op, OpMode.Whole)),
      List(StageRead(c.op, cut), StageRead(d.op, None)),
      Nil,
      Nil
    )
    (facts, stage, StageGraph(List(stage), Nil, 0, Nil), c, d, j, agg)

  private def bigint(column: String, op: String, value: Long): GetFilter =
    GetFilter(column, op, "BIGINT", List(value.toString))

  /** The report the fixture writes for task `task`, scan `scan`'s terms changed by `terms`. */
  private def withTerms(
      facts: PlanFacts,
      graph: StageGraph,
      stage: Stage,
      task: Int,
      scan: Node
  )(terms: List[GetFilter] => List[GetFilter]): (Vector[ReportedOp], Vector[Int]) =
    val (ops, ids) = TaskReportFixture.reportOf(facts, graph, stage, _ => 10L, task)
    val at         = ids.indexOf(scan.op)
    (ops.updated(at, ops(at).copy(terms = terms(ops(at).terms))), ids)

  private def teachingOf(keyed: Map[Int, TaskKeyed], ids: Vector[Int]): Set[Int] =
    keyed.collect { case (i, k) if k.teaches => ids(i) }.toSet

  "a scan whose filters differ from its get's" should "teach nothing below a join's range" in {
    // c JOIN d ON c.k = d.k: the task's statistics pushed c's key range into d's scan (rule F).
    val (facts, stage, gr, c, d, j, agg) = joinedOnKey("inner")
    val (ops, ids) = withTerms(facts, gr, stage, 0, d)(_ :+ bigint("k", "<=", 999L))
    teachingOf(ofTask(facts, gr, stage, 0, ops), ids) shouldBe Set(c.op, j.op, agg.op)
    // As the facts hold it, everything teaches.
    val (plain, _) = TaskReportFixture.reportOf(facts, gr, stage, _ => 10L)
    teachingOf(ofTask(facts, gr, stage, 0, plain), ids) shouldBe Set(c.op, d.op, j.op, agg.op)
  }

  it should "teach nothing up its chain for a range on a column no join pairs" in {
    val (facts, stage, gr, c, d, _, _) = joinedOnKey("inner")
    val (ops, ids) = withTerms(facts, gr, stage, 0, d)(_ :+ bigint("g", "<=", 999L))
    teachingOf(ofTask(facts, gr, stage, 0, ops), ids) shouldBe Set(c.op)
    // Nor for any term but a range: an equality on the key.
    val (eq, _) = withTerms(facts, gr, stage, 0, d)(_ :+ bigint("k", "=", 7L))
    teachingOf(ofTask(facts, gr, stage, 0, eq), ids) shouldBe Set(c.op)
  }

  it should "teach nothing up its chain when a facts term is missing from the task" in {
    val (facts, stage, gr, c, d, _, _) = joinedOnKey("inner", List(bigint("x", "=", 1L)))
    val (ops, ids)                     = withTerms(facts, gr, stage, 0, d)(_ => Nil)
    teachingOf(ofTask(facts, gr, stage, 0, ops), ids) shouldBe Set(c.op)
    // Even beside a key range the join explains.
    val (ranged, _) = withTerms(facts, gr, stage, 0, d)(_ => List(bigint("k", "<=", 999L)))
    teachingOf(ofTask(facts, gr, stage, 0, ranged), ids) shouldBe Set(c.op)
  }

  /** c cut on k into below 500 with the NULLs, and 500 on: the NULLs go to the first range, which
    * has no lower bound, as `StageGraph`'s `rangesOk` requires.
    */
  private val cutOnKey = CutSpec(
    "k",
    "BIGINT",
    Vector(
      RangeSpec(None, Some("500"), nulls = true),
      RangeSpec(Some("500"), None, nulls = false)
    )
  )

  it should "set aside its task's own cut bounds, and only those" in {
    val (facts, stage, gr, c, d, j, agg) = joinedOnKey("inner", tasks = 2, cut = Some(cutOnKey))
    val all                              = Set(c.op, d.op, j.op, agg.op)
    (0 until 2).foreach { t =>
      val (ops, ids) = TaskReportFixture.reportOf(facts, gr, stage, _ => 10L, t)
      withClue(s"task $t: ")(teachingOf(ofTask(facts, gr, stage, t, ops), ids) shouldBe all)
    }
    // Task 0's report read as task 1's: its range holds the NULLs, so its bound rides an OR on k,
    // which is no writer's in task 1, and no join explains it: nothing above c teaches.
    val (first, ids) = TaskReportFixture.reportOf(facts, gr, stage, _ => 10L, 0)
    teachingOf(ofTask(facts, gr, stage, 1, first), ids) shouldBe Set(d.op)
    // Bounds compared by value: integral text written otherwise is the same bound.
    val (signed, _) = withTerms(facts, gr, stage, 1, c)(_ =>
      List(bigint("k", ">=", 500L).copy(values = List("+0500")))
    )
    teachingOf(ofTask(facts, gr, stage, 1, signed), ids) shouldBe all
    // A facts term alike a bound of a range holding the NULLs is the get's own, never set aside.
    val (own, ownStage, ownGraph, oc, od, oj, oagg) =
      joinedOnKey(
        "inner",
        tasks = 2,
        cut = Some(cutOnKey),
        cFilters = List(bigint("k", "<", 500L))
      )
    val (held, heldIds) = TaskReportFixture.reportOf(own, ownGraph, ownStage, _ => 10L, 0)
    teachingOf(ofTask(own, ownGraph, ownStage, 0, held), heldIds) shouldBe Set(
      oc.op,
      od.op,
      oj.op,
      oagg.op
    )
  }

  it should "read a cut bound merged tighter as a range the join explains" in {
    val (facts, stage, gr, c, d, j, agg) = joinedOnKey("inner", tasks = 2, cut = Some(cutOnKey))
    // Task 1's k >= 500 merged with a key range k >= 600 into the tighter bound alone.
    val (ops, ids) = withTerms(facts, gr, stage, 1, c)(_ => List(bigint("k", ">=", 600L)))
    teachingOf(ofTask(facts, gr, stage, 1, ops), ids) shouldBe Set(d.op, j.op, agg.op)
  }

  it should "teach nothing up its chain for a range under a left join alone" in {
    // A left join derives no range from its sides' statistics: nothing explains one.
    val (facts, stage, gr, c, d, _, _) = joinedOnKey("left")
    val (ops, ids) = withTerms(facts, gr, stage, 0, d)(_ :+ bigint("k", "<=", 999L))
    teachingOf(ofTask(facts, gr, stage, 0, ops), ids) shouldBe Set(c.op)
  }

  it should "teach nothing below the topmost join whose statistics may have narrowed it" in {
    // (a JOIN b ON a.k = b.k) JOIN e ON a.k = e.k: e's range on a.k reaches a's scan and, through
    // the lower join's pair, b's: both lower the lower join's rows, which the planner never priced.
    val b           = new FactsBuilder
    val a           = b.get("a", BigCols, 100000L)
    val bb          = b.get("b", BigCols, 100000L)
    val low         = b.join("inner", a, bb, List(a.cols(0) -> bb.cols(0)), 100000L)
    val e           = b.get("e", BigCols, 1000L)
    val top         = b.join("inner", low, e, List(a.cols(0) -> e.cols(0)), 1000L)
    val agg         = b.aggregate(top, Nil, List(("count_star", None, false)), 1L)
    val facts       = b.build(agg)
    val (stage, gr) = oneStage(agg, List(a, bb, low, e, top, agg), List(a, bb, e))
    val (ops, ids)  = TaskReportFixture.reportOf(facts, gr, stage, _ => 10L)
    val ranged      = Set(a.op, bb.op).foldLeft(ops) { (acc, g) =>
      val at = ids.indexOf(g)
      acc.updated(at, acc(at).copy(terms = List(bigint("k", "<=", 999L))))
    }
    teachingOf(ofTask(facts, gr, stage, 0, ranged), ids) shouldBe Set(e.op, top.op, agg.op)
    // b's range alone: it came through the lower join's pair from the top join, or from the lower.
    val bOnly = ops.updated(
      ids.indexOf(bb.op),
      ops(ids.indexOf(bb.op)).copy(terms = List(bigint("k", "<=", 999L)))
    )
    teachingOf(ofTask(facts, gr, stage, 0, bOnly), ids) shouldBe Set(a.op, e.op, top.op, agg.op)
  }

  "a key's filter terms" should "silence a range kept in a filter over its scan" in {
    // Slip A (rule F4): d's scan holds its own terms, so DuckDB keeps the join's range in a FILTER
    // above it (pushdown_get.cpp 152-155), keyed as the scan is.
    val (facts, stage, gr, c, d, j, agg) = joinedOnKey("inner", List(bigint("x", "=", 1L)))
    val (ops, ids)                       = TaskReportFixture.reportOf(facts, gr, stage, _ => 10L)
    val at                               = ids.indexOf(d.op)
    val range  = ReportedOp("filter", "FILTER", 1, 9L, terms = List(bigint("k", "<=", 999L)))
    val ranged = ops.patch(at, List(range), 0)
    val keyed  = ofTask(facts, gr, stage, 0, ranged)
    keyed(at).key shouldBe Region(Map(Get(d.op) -> 1))
    keyed(at).target shouldBe true
    keyed(at).teaches shouldBe false
    keyed(at + 1).teaches shouldBe false
    teachingOf(keyed, ids.patch(at, List(-1), 0)) shouldBe Set(c.op, j.op, agg.op)
    // The same FILTER holding any other term: nothing up d's chain teaches.
    val other = ops.patch(at, List(range.copy(terms = List(bigint("g", "<=", 999L)))), 0)
    teachingOf(ofTask(facts, gr, stage, 0, other), ids.patch(at, List(-1), 0)) shouldBe Set(c.op)
  }

  it should "teach a facts filter's term the task holds alike, in its filter or its scan" in {
    val b           = new FactsBuilder
    val c           = b.get("c", BigCols, 100000L)
    val d           = b.get("d", BigCols, 1000L)
    val f           = b.filter(d, 100L, List(FilterTerm(d.cols(1), "=", "BIGINT", List("5"))))
    val j           = b.join("inner", c, f, List(c.cols(0) -> d.cols(0)), 100L)
    val agg         = b.aggregate(j, Nil, List(("count_star", None, false)), 1L)
    val facts       = b.build(agg)
    val (stage, gr) = oneStage(agg, List(c, d, f, j, agg), List(c, d))
    val (ops, ids)  = TaskReportFixture.reportOf(facts, gr, stage, _ => 10L)
    val (fi, di)    = (ids.indexOf(f.op), ids.indexOf(d.op))
    ops(fi).terms shouldBe List(bigint("g", "=", 5L))
    val all = Set(c.op, d.op, f.op, j.op, agg.op)
    teachingOf(ofTask(facts, gr, stage, 0, ops), ids) shouldBe all
    // DuckDB pushed the term into the scan: the key holds it all the same.
    val moved =
      ops.updated(fi, ops(fi).copy(terms = Nil)).updated(di, ops(di).copy(terms = ops(fi).terms))
    teachingOf(ofTask(facts, gr, stage, 0, moved), ids) shouldBe all
    // Another constant: nothing up d's chain teaches.
    val other = ops.updated(fi, ops(fi).copy(terms = List(bigint("g", "=", 6L))))
    teachingOf(ofTask(facts, gr, stage, 0, other), ids) shouldBe Set(c.op)
  }

  it should "silence the chain of a key over a join whose filter holds an extra term" in {
    // A filter over a semi join: its key is a region over the join's, no get's. A filter over an
    // inner join would keep the whole statement from teaching (E4).
    val b           = new FactsBuilder
    val c           = b.get("c", BigCols, 100000L)
    val d           = b.get("d", BigCols, 1000L)
    val sj          = b.join("semi", c, d, List(c.cols(0) -> d.cols(0)), 1000L)
    val f           = b.filter(sj, 500L)
    val agg         = b.aggregate(f, Nil, List(("count_star", None, false)), 1L)
    val facts       = b.build(agg)
    val (stage, gr) = oneStage(agg, List(c, d, sj, f, agg), List(c, d))
    val (ops, ids)  = TaskReportFixture.reportOf(facts, gr, stage, _ => 10L)
    val fi          = ids.indexOf(f.op)
    statisticsMayMove(facts, gr) shouldBe false
    teachingOf(ofTask(facts, gr, stage, 0, ops), ids) shouldBe Set(c.op, d.op, sj.op, f.op, agg.op)
    val extra = ops.updated(fi, ops(fi).copy(terms = List(bigint("g", "=", 5L))))
    val keyed = ofTask(facts, gr, stage, 0, extra)
    keyed(fi).key shouldBe Region(
      Map(ResultKey.Join("semi", Region(Map(Get(c.op) -> 1)), Region(Map(Get(d.op) -> 1))) -> 1)
    )
    teachingOf(keyed, ids) shouldBe Set(c.op, d.op, sj.op)
    // A key range there too: no get of the key, so no join explains it.
    val ranged = ops.updated(fi, ops(fi).copy(terms = List(bigint("k", "<=", 999L))))
    teachingOf(ofTask(facts, gr, stage, 0, ranged), ids) shouldBe Set(c.op, d.op, sj.op)
  }

  /** `facts` with operator `op` listing `entries` as the conjuncts it could not write as terms. */
  private def unwrittenAt(facts: PlanFacts, op: Int, entries: Unwritten*): PlanFacts =
    facts.copy(operators =
      facts.operators.updated(op, facts.op(op).copy(unwritten = entries.toList))
    )

  /** Report `ops` with a FILTER of `terms` and `unwritten` conjuncts inserted above operator `at`
    * (pre-order), and `ids` with -1 in its place.
    */
  private def filterAbove(
      ops: Vector[ReportedOp],
      ids: Vector[Int],
      at: Int,
      terms: List[GetFilter],
      unwritten: List[Unwritten]
  ): (Vector[ReportedOp], Vector[Int]) =
    val f = ReportedOp("filter", "FILTER", 1, 9L, terms = terms, unwritten = unwritten)
    (ops.patch(at, List(f), 0), ids.patch(at, List(-1), 0))

  /** An unwritten conjunct of `text`, as qod-node lists it. */
  private def entry(text: String, kind: String, columns: String*): Unwritten =
    TaskReportFixture.unwritten(text, kind, columns.toList)

  private val AbsG    = entry("(abs(g) < 1000)", "COMPARE_LESSTHAN", "g")
  private val Between = entry("((k + 1) BETWEEN 1000 AND 1999)", "COMPARE_BETWEEN", "k")
  private val PlusOne = entry("((k + 1) <= 999)", "COMPARE_LESSTHANOREQUALTO", "k")
  private val Unnamed = entry("(?g > 5)", "COMPARE_GREATERTHAN", "?g")

  /** `ops` with report operator `i` listing `entries` as its unwritten conjuncts. */
  private def listing(ops: Vector[ReportedOp], i: Int, entries: Unwritten*): Vector[ReportedOp] =
    ops.updated(i, ops(i).copy(unwritten = entries.toList))

  "a key's unwritten conjuncts" should "read one the facts do not hold as unexplained" in {
    // (a) An expression range, k + 1 <= 999, in d's table filters: no term names it.
    val (facts, stage, gr, c, d, _, _) = joinedOnKey("inner")
    val (ops, ids)                     = TaskReportFixture.reportOf(facts, gr, stage, _ => 10L)
    val di                             = ids.indexOf(d.op)
    teachingOf(ofTask(facts, gr, stage, 0, listing(ops, di, PlusOne)), ids) shouldBe Set(c.op)
    // The same in a FILTER over the scan, keyed as the scan is.
    val (blind, blindIds) = filterAbove(ops, ids, di, Nil, List(PlusOne))
    teachingOf(ofTask(facts, gr, stage, 0, blind), blindIds) shouldBe Set(c.op)
  }

  it should "not let a conjunct the task dropped cancel one it added" in {
    // The reviewer's repro: the task's statistics drop the user's abs(g) < 1000 as always true and
    // add the join's (k + 1) BETWEEN 1000 AND 1999. One against one, but not the same one.
    val (plain, stage, gr, c, d, _, _) = joinedOnKey("inner")
    val facts                          = unwrittenAt(plain, d.op, AbsG)
    val (ops, ids)                     = TaskReportFixture.reportOf(facts, gr, stage, _ => 10L)
    val di                             = ids.indexOf(d.op)
    ops(di).unwritten shouldBe List(AbsG)
    teachingOf(ofTask(facts, gr, stage, 0, listing(ops, di, Between)), ids) shouldBe Set(c.op)
  }

  it should "teach a conjunct both hold alike, or one only the facts hold" in {
    val (plain, stage, gr, c, d, j, agg) = joinedOnKey("inner")
    val facts                            = unwrittenAt(plain, d.op, AbsG)
    val (ops, ids)                       = TaskReportFixture.reportOf(facts, gr, stage, _ => 10L)
    val di                               = ids.indexOf(d.op)
    val all                              = Set(c.op, d.op, j.op, agg.op)
    teachingOf(ofTask(facts, gr, stage, 0, ops), ids) shouldBe all
    // Moved into a FILTER over the scan: the key holds it all the same.
    val (moved, movedIds) = filterAbove(listing(ops, di), ids, di, Nil, List(AbsG))
    teachingOf(ofTask(facts, gr, stage, 0, moved), movedIds) shouldBe all + -1
    // Gone from the task (the statistics pass proved it always true): no difference.
    teachingOf(ofTask(facts, gr, stage, 0, listing(ops, di)), ids) shouldBe all
    // Twice in the task, once in the facts: one the facts do not hold.
    teachingOf(ofTask(facts, gr, stage, 0, listing(ops, di, AbsG, AbsG)), ids) shouldBe Set(c.op)
  }

  it should "set aside the stage writer's own conjunct only where the task holds it" in {
    // Task 0's range holds the NULLs: k < 500 OR k IS NULL, an OR on the cut column.
    val (facts, stage, gr, c, d, j, agg) = joinedOnKey("inner", tasks = 2, cut = Some(cutOnKey))
    val all                              = Set(c.op, d.op, j.op, agg.op)
    val (ops, ids)                       = TaskReportFixture.reportOf(facts, gr, stage, _ => 10L, 0)
    val ci                               = ids.indexOf(c.op)
    val or                               = ops(ci).unwritten
    or.map(u => u.kind -> u.columns) shouldBe List("CONJUNCTION_OR" -> List("k"))
    teachingOf(ofTask(facts, gr, stage, 0, ops), ids) shouldBe all
    // The writer's OR gone (proven always true) and a blind conjunct there: nothing to set aside.
    teachingOf(ofTask(facts, gr, stage, 0, listing(ops, ci, PlusOne)), ids) shouldBe Set(d.op)
    // An OR on another column is not the writer's.
    val elsewhere = entry("((g < 5) OR (g IS NULL))", "CONJUNCTION_OR", "g")
    teachingOf(ofTask(facts, gr, stage, 0, listing(ops, ci, elsewhere)), ids) shouldBe Set(d.op)
    // Task 1's range holds no NULLs: the writer adds no OR there.
    val (last, _) = TaskReportFixture.reportOf(facts, gr, stage, _ => 10L, 1)
    last(ci).unwritten shouldBe Nil
    teachingOf(ofTask(facts, gr, stage, 1, last), ids) shouldBe all
    teachingOf(ofTask(facts, gr, stage, 1, listing(last, ci, or*)), ids) shouldBe Set(d.op)
  }

  it should "set aside a NULL range's bound DuckDB folded into a term" in {
    // On a column with no NULLs DuckDB folds k < 500 OR k IS NULL into the term k < 500 (I6.4).
    val (facts, stage, gr, c, d, j, agg) = joinedOnKey("inner", tasks = 2, cut = Some(cutOnKey))
    val (ops, ids) = TaskReportFixture.reportOf(facts, gr, stage, _ => 10L, 0, nullFree = true)
    val ci         = ids.indexOf(c.op)
    ops(ci).unwritten shouldBe Nil
    ops(ci).terms shouldBe List(bigint("k", "<", 500L))
    teachingOf(ofTask(facts, gr, stage, 0, ops), ids) shouldBe Set(c.op, d.op, j.op, agg.op)
    // Both forms at once: the OR is the writer's, so the term is not; k < 500 is no range a join
    // derives (its are >= and <=), so nothing above c teaches.
    val both = listing(ops, ci, TaskReportFixture.writerEntries(stage.reads.head, 0)*)
    both(ci).unwritten.map(_.kind) shouldBe List("CONJUNCTION_OR")
    teachingOf(ofTask(facts, gr, stage, 0, both), ids) shouldBe Set(d.op)
  }

  it should "silence a blind filter above a limit the facts do not hold" in {
    // (c) A FILTER over a limit: its column traces to no scan, so no writer names its conjunct.
    def shape(user: Boolean) =
      val b     = new FactsBuilder
      val c     = b.get("c", BigCols, 100000L)
      val d     = b.get("d", BigCols, 1000L)
      val lim   = b.limit(d, 100L)
      val above =
        if user then b.filter(lim, 50L, List(FilterTerm(d.cols(1), ">", "BIGINT", List("5"))))
        else lim
      val j     = b.join("inner", c, above, List(c.cols(0) -> d.cols(0)), 100L)
      val agg   = b.aggregate(j, Nil, List(("count_star", None, false)), 1L)
      val built = b.build(agg)
      // qod-node lists a facts filter's term whose column traces to no get as unwritten too.
      val facts       = if user then unwrittenAt(built, above.op, Unnamed) else built
      val all         = List(c, d, lim) ++ Option.when(user)(above) ++ List(j, agg)
      val (stage, gr) = oneStage(agg, all, List(c, d))
      (facts, stage, gr, c, lim, above, j, agg)
    val (facts, stage, gr, c, lim, _, j, agg) = shape(user = false)
    val (ops, ids) = TaskReportFixture.reportOf(facts, gr, stage, _ => 10L)
    val li         = ids.indexOf(lim.op)
    teachingOf(ofTask(facts, gr, stage, 0, ops), ids) shouldBe Set(c.op, lim.op, j.op, agg.op)
    val (blind, blindIds) = filterAbove(ops, ids, li, Nil, List(Unnamed))
    val keyed             = ofTask(facts, gr, stage, 0, blind)
    val limKey            = targets(facts).collectFirst { case (k, op) if op == lim.op => k }.get
    keyed(li).key shouldBe Region(Map(limKey -> 1))
    // The join and the aggregate above it silenced; the limit refused by its new parent (E2).
    teachingOf(keyed, blindIds) shouldBe Set(c.op)
    // A user's own filter there, a term in the facts that the task lists as unwritten alike.
    val (userFacts, userStage, userGr, uc, ulim, uf, uj, uagg) = shape(user = true)
    val (userOps, userIds) = TaskReportFixture.reportOf(userFacts, userGr, userStage, _ => 10L)
    val fi                 = userIds.indexOf(uf.op)
    userOps(fi).terms shouldBe Nil
    userOps(fi).unwritten shouldBe List(Unnamed)
    val taught = Set(uc.op, ulim.op, uf.op, uj.op, uagg.op)
    teachingOf(ofTask(userFacts, userGr, userStage, 0, userOps), userIds) shouldBe taught
    val (more, moreIds) = filterAbove(userOps, userIds, fi, Nil, List(Unnamed))
    teachingOf(ofTask(userFacts, userGr, userStage, 0, more), moreIds) shouldBe Set(uc.op, ulim.op)
  }

  it should "silence a cast range under an aggregate that no writer names" in {
    // (d) An aggregate over a join, joined on its group key: the top join's range on the group
    // lands as a FILTER over the lower join, under the aggregate, behind compressed
    // materialization's cast. Over a join the column traces to no scan, and the cast's reference
    // has no alias, so qod-node lists it as (CAST(? AS BIGINT) <= 999), opaque (rule I1).
    val b           = new FactsBuilder
    val a           = b.get("a", List("pk" -> "BIGINT", "v" -> "BIGINT"), 100000L)
    val bb          = b.get("b", List("pk" -> "BIGINT", "w" -> "BIGINT"), 100000L)
    val low         = b.join("inner", a, bb, List(a.cols(0) -> bb.cols(0)), 100000L)
    val grouped     = b.aggregate(low, List(a.cols(0)), List(("count_star", None, false)), 100000L)
    val e           = b.get("e", BigCols, 1000L)
    val top         = b.join("inner", grouped, e, List(grouped.cols(0) -> e.cols(0)), 1000L)
    val count       = b.aggregate(top, Nil, List(("count_star", None, false)), 1L)
    val facts       = b.build(count)
    val all         = List(a, bb, low, grouped, e, top, count)
    val (stage, gr) = oneStage(count, all, List(a, bb, e))
    statisticsMayMove(facts, gr) shouldBe false
    val (ops, ids) = TaskReportFixture.reportOf(facts, gr, stage, _ => 10L)
    val lowAt      = ids.indexOf(low.op)
    teachingOf(ofTask(facts, gr, stage, 0, ops), ids) shouldBe all.map(_.op).toSet
    val cast =
      entry("(CAST(? AS BIGINT) <= 999)", "COMPARE_LESSTHANOREQUALTO", "?").copy(opaque = true)
    val (blind, blindIds) = filterAbove(ops, ids, lowAt, Nil, List(cast))
    teachingOf(ofTask(facts, gr, stage, 0, blind), blindIds) shouldBe Set(a.op, bb.op, e.op)
  }

  "a range a join may explain" should "be unexplained when the topmost pushing join does not" in {
    // G4: c JOIN d ON c.k = d.k under a join on c.g = e.k, which as an inner join may push its
    // own range into c's side, and from there across the lower pair into d's.
    def ranged(topJoin: String) =
      val b           = new FactsBuilder
      val c           = b.get("c", BigCols, 100000L)
      val d           = b.get("d", BigCols, 1000L)
      val low         = b.join("inner", c, d, List(c.cols(0) -> d.cols(0)), 1000L)
      val e           = b.get("e", BigCols, 100L)
      val top         = b.join(topJoin, low, e, List(c.cols(1) -> e.cols(0)), 100L)
      val agg         = b.aggregate(top, Nil, List(("count_star", None, false)), 1L)
      val facts       = b.build(agg)
      val (stage, gr) = oneStage(agg, List(c, d, low, e, top, agg), List(c, d, e))
      val (ops, ids)  = TaskReportFixture.reportOf(facts, gr, stage, _ => 10L)
      val di          = ids.indexOf(d.op)
      ops(ids.indexOf(top.op)).join shouldBe Some(topJoin.toUpperCase)
      val keyed = ofTask(
        facts,
        gr,
        stage,
        0,
        ops.updated(di, ops(di).copy(terms = List(bigint("k", "<=", 999L))))
      )
      (teachingOf(keyed, ids), c.op, low.op, e.op, top.op, agg.op)
    // The topmost join that may push one is the inner top join, which does not explain d's
    // k <= 999 (its pair is c.g = e.k): unexplained, so nothing above d teaches.
    val (inner, c, _, e, _, _) = ranged("inner")
    inner shouldBe Set(c, e)
    // A left join pushes none: the lower join is the topmost that may, and it explains the range.
    val (left, lc, low, le, top, agg) = ranged("left")
    left shouldBe Set(lc, low, le, top, agg)
  }

  it should "be unexplained under a delim join" in {
    // M6.6: a delim join reports kind other; it may push a range and never explains one.
    val (facts, stage, gr, c, d, j, agg) = joinedOnKey("inner")
    val (ops, ids)                       = TaskReportFixture.reportOf(facts, gr, stage, _ => 10L)
    val di                               = ids.indexOf(d.op)
    val ranged = ops.updated(di, ops(di).copy(terms = List(bigint("k", "<=", 999L))))
    def under(physical: String) =
      val above = ReportedOp("other", physical, 1, 1L)
      teachingOf(ofTask(facts, gr, stage, 0, above +: ranged), -1 +: ids)
    // Under any other operator, the inner join explains d's range: the join still teaches.
    under("RESULT_COLLECTOR") should contain(j.op)
    under("LEFT_DELIM_JOIN") shouldBe Set(c.op)
    under("RIGHT_DELIM_JOIN") shouldBe Set(c.op)
  }

  /** The reviewer's shape (rule I): `count(*)` over c `joinType` join of a filter, holding `entry`
    * in the facts, over a limit over d, joined on c.k = d.k; the task's report as the facts hold
    * it, and what teaches when the filter's key differs: c and the limit (d never teaches, under a
    * limit).
    */
  private final case class LimitJoined(
      facts: PlanFacts,
      stage: Stage,
      graph: StageGraph,
      ops: Vector[ReportedOp],
      ids: Vector[Int],
      filterAt: Int,
      all: Set[Int],
      differs: Set[Int]
  ):
    def teaching(report: Vector[ReportedOp]): Set[Int] =
      teachingOf(ofTask(facts, graph, stage, 0, report), ids)

  private def limitJoined(joinType: String, entry: Unwritten): LimitJoined =
    val b           = new FactsBuilder
    val c           = b.get("c", BigCols, 100000L)
    val d           = b.get("d", BigCols, 1000L)
    val lim         = b.limit(d, 900L)
    val f           = b.filter(lim, 450L)
    val j           = b.join(joinType, c, f, List(c.cols(0) -> d.cols(0)), 450L)
    val agg         = b.aggregate(j, Nil, List(("count_star", None, false)), 1L)
    val facts       = unwrittenAt(b.build(agg), f.op, entry)
    val (stage, gr) = oneStage(agg, List(c, d, lim, f, j, agg), List(c, d))
    val (ops, ids)  = TaskReportFixture.reportOf(facts, gr, stage, _ => 10L)
    ops(ids.indexOf(f.op)).unwritten shouldBe List(entry)
    val all = Set(c.op, lim.op, f.op, j.op, agg.op)
    LimitJoined(facts, stage, gr, ops, ids, ids.indexOf(f.op), all, Set(c.op, lim.op))

  private val AtLeastM = entry("(?m >= 50000)", "COMPARE_GREATERTHANOREQUALTO", "?m")
  private val AtLeastK = entry("(?k >= 50000)", "COMPARE_GREATERTHANOREQUALTO", "?k")

  "an untraced range under a join that may push one" should "differ, its id held or not" in {
    // The reviewer's repro: the task's statistics dropped the user's m >= 50000 above the limit and
    // the join added k >= 50000; neither column traces to a scan.
    val repro = limitJoined("inner", AtLeastM)
    repro.teaching(listing(repro.ops, repro.filterAt, AtLeastK)) shouldBe repro.differs
    // The user's own m >= 50000 held alike reads so too: a join may have pushed it.
    repro.teaching(repro.ops) shouldBe repro.differs
    // Under a left join, the user's held alike teaches, and the swap differs by id alone (H2).
    val left = limitJoined("left", AtLeastM)
    left.teaching(left.ops) shouldBe left.all
    left.teaching(listing(left.ops, left.filterAt, AtLeastK)) shouldBe left.differs
    // The facts holding the same k >= 50000: an inner join may have pushed the task's, so it
    // differs all the same.
    val same = limitJoined("inner", AtLeastK)
    same.teaching(same.ops) shouldBe same.differs
    // The filter combiner writes a pushed range's pair as one BETWEEN, or as = when its bounds are
    // equal (filter_combiner.cpp 205-221): the reviewer's rename, both columns aliased m, and a
    // join on a key all 55000. A join's range takes <= too, its upper bound. Held alike, each
    // differs.
    val between = entry("(?m BETWEEN 50000 AND 59999)", "COMPARE_BETWEEN", "?m")
    val equal   = entry("(?k = 55000)", "COMPARE_EQUAL", "?k")
    val atMost  = entry("(?k <= 59999)", "COMPARE_LESSTHANOREQUALTO", "?k")
    List(between, equal, atMost).foreach { e =>
      val combined = limitJoined("inner", e)
      withClue(e.kind)(combined.teaching(combined.ops) shouldBe combined.differs)
    }
    // A kind no join's range takes, or a traced column, held alike, teaches.
    val above = limitJoined("inner", entry("(?k > 49999)", "COMPARE_GREATERTHAN", "?k"))
    above.teaching(above.ops) shouldBe above.all
    val traced = limitJoined("inner", PlusOne)
    traced.teaching(traced.ops) shouldBe traced.all
  }

  it should "teach when no join above it may push a range" in {
    val left = limitJoined("left", AtLeastK)
    left.teaching(left.ops) shouldBe left.all
  }

  "an opaque conjunct" should "differ in a task, and be no difference in the facts alone" in {
    // In a task, even under a join that pushes none, and even with an id the facts hold.
    val left = limitJoined("left", Unnamed)
    left.teaching(left.ops) shouldBe left.all
    left.teaching(listing(left.ops, left.filterAt, Unnamed.copy(opaque = true))) shouldBe
      left.differs
    // In the facts alone (a shared scan's compensation): the task lists none, no difference.
    val shared = limitJoined("inner", Unnamed.copy(opaque = true))
    shared.teaching(listing(shared.ops, shared.filterAt)) shouldBe shared.all
  }

  "a target whose parent DuckDB replaced" should "not teach, by its parent alone" in {
    // M6.4: TOP_N_WINDOW_ELIMINATION's move, the join under an arg_max aggregate where the facts
    // hold it under a window. The facts' filter on the row number is left out: a filter over a
    // window always reads as one statistics may move (E4), which would hide what E2 refuses.
    val b           = new FactsBuilder
    val o           = b.get("orders", SmallCols, 1000L)
    val cu          = b.get("customer", SmallCols, 100L)
    val j           = b.join("inner", o, cu, List(o.cols(0) -> cu.cols(0)), 1000L)
    val w           = b.window(j, List(List(cu.cols(0))))
    val ord         = b.order(w, List(cu.cols(0)))
    val facts       = b.build(ord)
    val (stage, gr) = oneStage(ord, List(o, cu, j, w, ord), List(o, cu))
    statisticsMayMove(facts, gr) shouldBe false
    val (planned, ids) = TaskReportFixture.reportOf(facts, gr, stage, _ => 10L)
    ofTask(facts, gr, stage, 0, planned)(ids.indexOf(j.op)).teaches shouldBe true
    val ops = Vector(
      ReportedOp("order", "ORDER_BY", 1, 300L),
      ReportedOp("other", "UNNEST", 1, 300L),
      ReportedOp("aggregate", "HASH_GROUP_BY", 1, 100L, groups = Some(1), sets = Some(1)),
      ReportedOp("join", "HASH_JOIN", 2, 1000L, join = Some("INNER")),
      scanOf("orders", 1000L),
      scanOf("customer", 100L)
    )
    val keyed = ofTask(facts, gr, stage, 0, ops)
    keyed(3).key shouldBe Region(Map(Get(o.op) -> 1, Get(cu.op) -> 1))
    keyed(3).target shouldBe true
    keyed(3).teaches shouldBe false
  }

  "every recorded TPC-DS facts tree" should "key its gets and give no key two targets" in {
    val described = TpcdsSf1000.Queries.flatMap(q =>
      PlanFacts
        .read(TpcdsKeyRangesSpec.facts(q))
        .toOption
        .collect { case FactsAnswer.Described(f) => q -> f }
    )
    val moving = described.collect {
      case (q, f) if statisticsMayMove(f, StageGraph(Nil, Nil, 0, Nil)) => q
    }
    info(
      s"${described.size} TPC-DS facts trees read; statistics may move a predicate in " +
        s"${moving.size}: ${moving.mkString(" ")}"
    )
    described.size should be > 0
    described.foreach { (q, facts) =>
      val keyed = ofFacts(facts)
      facts.gets.foreach(g =>
        withClue(s"$q get ${g.id}: ")(
          keyed.get(g.id).map(_.key) shouldBe Some(Region(Map(Get(g.id) -> 1)))
        )
      )
      keyed.values.filter(_.target).groupBy(_.key).values.foreach(_.size shouldBe 1)
      targets(facts).foreach((k, id) => keyed(id) shouldBe Keyed(k, target = true))
    }
  }

  /** The rows every key of every recorded plan spells out, its facts tree's and its stage graphs'
    * task trees', each built within the budgets and with none, the largest of each reported.
    */
  "every recorded plan" should "key every operator, its facts' and its tasks', within the budgets" in {
    def unbounded(facts: PlanFacts, graph: StageGraph): Context =
      Context.bounded(facts, graph, Int.MaxValue, Long.MaxValue, Int.MaxValue)
    val noGraph = StageGraph(Nil, Nil, 0, Nil)
    val read    = scala.util.Using.resource(Files.walk(Paths.get("src/test/resources/engine"))) {
      paths =>
        paths.iterator.asScala
          .filter(_.toString.endsWith(".facts"))
          .toList
          .sorted
          .flatMap(file =>
            PlanFacts
              .read(Files.readString(file))
              .toOption
              .collect { case FactsAnswer.Described(f) => f }
          )
    }
    var largestFacts = 0
    var deepestFacts = 0
    read.foreach { facts =>
      val context = Context(facts, noGraph)
      context.keyed shouldBe unbounded(facts, noGraph).keyed
      context.exceeded shouldBe false
      largestFacts = math.max(largestFacts, context.keyed.values.map(_.key.nodes).maxOption.get)
      deepestFacts = math.max(deepestFacts, context.keyed.values.map(_.key.depth).maxOption.get)
    }
    val tpch = (1 to 22)
      .map(i => f"q$i%02d")
      .flatMap(q =>
        Try(TpchStageGraphsSpec.planned(q)._2).toOption.map(g => TpchStageGraphsSpec.facts(q) -> g)
      )
    val tpcds = TpcdsSf1000.Queries.flatMap { q =>
      val facts = PlanFacts.read(TpcdsKeyRangesSpec.facts(q)).toOption.collect {
        case FactsAnswer.Described(f) => f
      }
      List("graphs", "graphs-ranges").flatMap { dir =>
        val file = TpcdsKeyRangesSpec.Dir.resolve(dir).resolve(s"$q.json")
        Option
          .when(Files.exists(file))(Files.readString(file))
          .flatMap(StageGraph.parse(_).toOption)
          .zip(facts)
          .map((g, f) => f -> g)
      }
    }
    var largestTask = 0
    var deepestTask = 0
    var mostWork    = 0L
    var tasks       = 0
    (tpch ++ tpcds).foreach { (facts, graph) =>
      val context = Context(facts, graph)
      val all     = unbounded(facts, graph)
      graph.stages.foreach { stage =>
        (0 until stage.tasks).foreach { t =>
          val (ops, _) = TaskReportFixture.reportOf(facts, graph, stage, _ => 10L, t)
          val keyed    = context.ofTask(stage, t, ops)
          keyed shouldBe all.ofTask(stage, t, ops)
          largestTask = math.max(largestTask, keyed.values.map(_.key.nodes).maxOption.getOrElse(0))
          deepestTask = math.max(deepestTask, keyed.values.map(_.key.depth).maxOption.getOrElse(0))
          tasks += 1
        }
      }
      context.exceeded shouldBe false
      mostWork = math.max(mostWork, context.work)
    }
    info(
      s"${read.size} facts trees, largest key $largestFacts nodes, deepest $deepestFacts levels; " +
        s"${tpch.size + tpcds.size} stage graphs, $tasks tasks, largest task key $largestTask " +
        s"nodes, deepest $deepestTask levels; most work in one measurement $mostWork"
    )
    read.size shouldBe 232
    tpch.size shouldBe 22
    tpcds.size should be > 100
    math.max(largestFacts, largestTask) * 8 should be <= MaxKeyNodes
    math.max(deepestFacts, deepestTask) * 8 should be <= MaxKeyDepth
  }

  "a chain of ctes each reading the one below twice" should "key each level as its expansion until the budget, and none above" in {
    import ResultKeySpec.*
    val leaf = (x: Node) => Region(Map(Get(x.op) -> 1))
    // Each level's key as written out in full, and its size, for each way a level reads the two.
    val kinds: List[(String, Option[String], Node => Int => ResultKey, Int => Long)] = List(
      (
        "union all",
        None,
        x => i => if i == 0 then leaf(x) else UnionAll(List.fill(1 << i)(leaf(x))),
        i => if i == 0 then 2L else 1L + 2L * (1L << i)
      ),
      ("left join", Some("left"), x => expanded(leaf(x), "left"), i => 3L * (1L << i) - 1L),
      ("full join", Some("full"), x => expanded(leaf(x), "full"), i => 3L * (1L << i) - 1L)
    )
    kinds.foreach { (name, join, expansion, size) =>
      val cut = Iterator.from(0).find(size(_) > MaxKeyNodes).get
      // Well past the cut, as deep as the facts may be (each level adds a reference and the level's
      // operators to the plan's depth).
      List(cut - 1, if join.isEmpty then 40 else 30).foreach { levels =>
        withClue(s"$name, $levels levels: ") {
          val b             = new FactsBuilder
          val x             = b.get("x", SmallCols, 100L)
          val defs          = cteLevels(b, x, levels, join.fold(unionLevel(b))(joinLevel(b, _)))
          val facts         = b.build(underCtes(b, defs.init, defs.last))
          val keyed         = ofFacts(facts)
          val (below, past) = defs.zipWithIndex.partition(_._2 < cut)
          below.foreach((d, i) => keyed.get(d.op).map(_.key) shouldBe Some(expansion(x)(i)))
          below.foreach((d, i) => keyed(d.op).key.nodes.toLong shouldBe size(i))
          past.foreach((d, _) => keyed.get(d.op) shouldBe None)
          // The first level past the budget and everything after it, the ctes over them included.
          past.headOption.foreach((d, _) => keyed.keySet.filter(_ >= d.op) shouldBe empty)
          keyed.values.foreach(_.key.nodes should be <= MaxKeyNodes)
          if levels < cut then keyed.get(facts.root).map(_.key) shouldBe Some(expansion(x)(levels))
          else keyed.get(facts.root) shouldBe None
        }
      }
    }
  }

  "a key holding one part on both sides, level over level" should "hash once per key object" in {
    var hashed  = 0
    val counted = new scala.collection.immutable.AbstractMap[ResultKey, Int]:
      private val own                                  = Map[ResultKey, Int](Get(0) -> 1)
      def get(key: ResultKey): Option[Int]             = own.get(key)
      def iterator: Iterator[(ResultKey, Int)]         = own.iterator
      def removed(key: ResultKey): Map[ResultKey, Int] = own.removed(key)
      def updated[V >: Int](key: ResultKey, v: V): Map[ResultKey, V] = own.updated(key, v)
      override def hashCode: Int                                     =
        hashed += 1
        own.hashCode
    val levels = (1 to 40).scanLeft(Region(counted): ResultKey)((k, _) => Join("left", k, k))
    val top    = levels.last
    (top.hashCode, top.##, top.hashCode) shouldBe (top.hashCode, top.hashCode, top.hashCode)
    hashed shouldBe 1
    levels.map(_.hashCode).distinct.size shouldBe levels.size
    // Its size written out saturates, and an equal key built apart compares equal.
    top.nodes shouldBe Int.MaxValue
    levels(8).nodes shouldBe 3 * 256 - 1
    ResultKeySpec.expanded(Region(Map(Get(0) -> 1)), "left")(8) shouldBe levels(8)
    ResultKeySpec.expanded(Region(Map(Get(1) -> 1)), "left")(8) should not be levels(8)
    hashed shouldBe 1
  }

  "every kind of key" should "take its hash from its parts' own, apart from a case class's" in {
    val g    = Region(Map(Get(3) -> 2))
    val keys = List(
      Get(1),
      g,
      Join("left", g, Get(2)),
      Aggregate(1, 1, g),
      Limit(5L, 0L, g),
      TopN(5L, 1L, g),
      UnionAll(List(g, g))
    )
    keys.foreach(k => withClue(s"$k: ")(k.hashCode shouldBe MurmurHash3.productHash(k, HashSeed)))
    keys.map(_.hashCode).distinct.size shouldBe keys.size
    keys.foreach(k => keys.filter(_ == k) shouldBe List(k))
    Join("left", Region(Map(Get(3) -> 2)), Get(2)) shouldBe Join("left", g, Get(2))
    keys.map(_.nodes) shouldBe List(1, 2, 4, 3, 3, 3, 5)
  }

  "a depth budget" should "drop every key past it, the facts tree's and the tasks', and keep the rest" in {
    val depth        = 8
    var droppedFacts = 0
    var droppedTasks = 0
    (1 to 22).map(i => f"q$i%02d").foreach { q =>
      val facts   = TpchStageGraphsSpec.facts(q)
      val graph   = TpchStageGraphsSpec.planned(q)._2
      val all     = Context.bounded(facts, graph, Int.MaxValue, Long.MaxValue, Int.MaxValue)
      val bounded = Context.bounded(facts, graph, Int.MaxValue, Long.MaxValue, depth)
      def within[K](keys: Map[Int, K])(key: K => ResultKey): Map[Int, ResultKey] =
        keys.view.mapValues(key).filter(_._2.depth <= depth).toMap
      withClue(s"$q: ") {
        bounded.keyed.view.mapValues(_.key).toMap shouldBe within(all.keyed)(_.key)
        droppedFacts += all.keyed.size - bounded.keyed.size
        graph.stages.foreach { stage =>
          (0 until stage.tasks).foreach { t =>
            val (ops, _) = TaskReportFixture.reportOf(facts, graph, stage, _ => 10L, t)
            val keyed    = bounded.ofTask(stage, t, ops)
            val wanted   = within(all.ofTask(stage, t, ops))(_.key)
            keyed.view.mapValues(_.key).toMap shouldBe wanted
            droppedTasks += all.ofTask(stage, t, ops).size - keyed.size
          }
        }
        bounded.exceeded shouldBe false
      }
    }
    info(s"past $depth levels: $droppedFacts facts keys and $droppedTasks task keys dropped")
    droppedFacts should be > 0
    droppedTasks should be > 0
  }

  "the deepest key the budgets allow" should "hash, compare and order a full join's sides on a 256 KiB stack" in {
    // A limit over a region over a limit ..., each region's leaf map adding a frame to its text,
    // `depth` levels deep, built within the default budgets.
    def deepest(b: Budget, depth: Int): ResultKey =
      Iterator
        .iterate(b.get(0).get) {
          case k @ Region(_) => b.limit(-1L, 0L, k).get
          case k             => b.region(List(Map(k -> 1))).get
        }
        .dropWhile(_.depth < depth)
        .next()
    // A filter over a window, repeated: each region a window bounds is one leaf of the region over
    // it (amendment E1), so the chain is a region over a region, `depth` levels deep, every level
    // of its text two frames.
    def regions(b: Budget, depth: Int): ResultKey =
      Iterator
        .iterate(b.get(0).get)(k => b.region(List(Map(k -> 1))).get)
        .dropWhile(_.depth < depth)
        .next()
    // `chain`'s deepest key the budgets allow and a copy built apart: hashed, compared, and each
    // the side of a full join, which writes both sides as text to order them.
    def checks(chain: (Budget, Int) => ResultKey, above: (Budget, ResultKey) => Option[ResultKey]) =
      val one   = Budget()
      val other = Budget()
      val side  = chain(one, MaxKeyDepth - 1)
      val copy  = chain(other, MaxKeyDepth - 1)
      // Each orders its sides by their text, written over the whole side.
      val full  = one.joined("FULL", side -> false, one.get(1).get -> false).get
      val again = other.joined("FULL", other.get(1).get -> false, copy -> false).get
      List(
        side.hashCode == copy.hashCode,
        side == copy,
        full.hashCode == again.hashCode,
        full == again,
        full.depth == MaxKeyDepth,
        full.nodes <= MaxKeyNodes,
        above(one, full).isEmpty
      )
    def onStack(bytes: Long)(body: => List[Boolean]): Either[String, List[Boolean]] =
      @volatile var outcome: Either[Throwable, List[Boolean]] =
        Left(new IllegalStateException("not run"))
      val thread = new Thread(
        null,
        () =>
          outcome =
            try Right(body)
            catch case e: Throwable => Left(e), "deepest-key",
        bytes
      )
      thread.start()
      thread.join(60000L)
      outcome.left.map(_.getClass.getName)
    onStack(256L * 1024)(checks(deepest, (b, k) => b.limit(-1L, 0L, k))) shouldBe
      Right(List.fill(7)(true))
    onStack(256L * 1024)(checks(regions, (b, k) => b.region(List(Map(k -> 1))))) shouldBe
      Right(List.fill(7)(true))
  }

  "a region counting one leaf past the budget" should "be over it, and so be every operator above it" in {
    import ResultKeySpec.*
    // Each level joins two references of the level below: x counted twice as often a level up.
    val b     = new FactsBuilder
    val x     = b.get("x", SmallCols, 100L)
    val defs  = cteLevels(b, x, 31, joinLevel(b, "inner"))
    val facts = b.build(underCtes(b, defs.init, defs.last))
    val keyed = ofFacts(facts)
    val cut   = Iterator.from(0).find(i => (1L << i) > MaxKeyNodes).get
    defs.zipWithIndex.foreach { (d, i) =>
      withClue(s"level $i: ") {
        if i < cut then keyed.get(d.op).map(_.key) shouldBe Some(Region(Map(Get(x.op) -> (1 << i))))
        else keyed.get(d.op) shouldBe None
      }
    }
    keyed.keySet.filter(_ >= defs(cut).op) shouldBe empty
    keyed.values.foreach {
      case Keyed(Region(ls), _) => ls.values.foreach(n => n should (be > 0 and be <= MaxKeyNodes))
      case _                    => ()
    }
  }

object ResultKeySpec:
  import ResultKey.*

  /** Ctes 0 to `levels` over `x`, in `b`: cte 0 reads x, and cte i is `level` over two references
    * of cte i - 1. Answers each cte's definition, by level.
    */
  def cteLevels(b: FactsBuilder, x: Node, levels: Int, level: (Node, Node) => Node): Vector[Node] =
    (1 to levels).foldLeft(Vector(x)) { (defs, i) =>
      defs :+ level(b.cteRef(i - 1, defs.last), b.cteRef(i - 1, defs.last))
    }

  /** `body` under the materialized ctes `defs` define, cte 0 outermost. */
  def underCtes(b: FactsBuilder, defs: Seq[Node], body: Node): Node =
    defs.indices.reverse.foldLeft(body)((inner, i) => b.materializedCte(i, defs(i), inner))

  /** `SELECT * FROM l UNION ALL SELECT * FROM r`. */
  def unionLevel(b: FactsBuilder)(l: Node, r: Node): Node =
    b.setOperation("union", all = true, List(l, r), 200L)

  /** l joined with r on their first columns, l's columns kept. */
  def joinLevel(b: FactsBuilder, kind: String)(l: Node, r: Node): Node =
    b.projection(b.join(kind, l, r, List(l.cols.head -> r.cols.head), 100L), l.cols)

  /** The key of level `i` of a chain of `kind` joins over `leaf`, every part built apart. */
  def expanded(leaf: => ResultKey, kind: String)(i: Int): ResultKey =
    if i == 0 then leaf else Join(kind, expanded(leaf, kind)(i - 1), expanded(leaf, kind)(i - 1))
