package ai.starlake.quack.split.engine

import ai.starlake.quack.split.ShapeStats
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** What the search charges a stage that feeds an exchange. A task whose rows go to every node, by
  * hash or by range, sends them while it works: the stage takes the longer of the two and its fixed
  * cost, never their sum. Nothing hides a gather's or a broadcast's sending, whose every byte one
  * node receives: there the two add up. On [[EnginePlannerSpec]]'s tables: `big` is 8 GiB in 32
  * files, read by eight tasks of 1 GiB each, and its 200 million rows are 32 bytes wide.
  */
class ExchangePriceSpec extends AnyFlatSpec with Matchers:
  import EnginePlannerSpec.*

  private val Nodes    = 8
  private val Overhead = CostModel.DefaultStageOverheadSec
  private val Reading  = Cost.secPerGib
  private val RowBytes = 32.0
  private val Bytes    = BigRows * RowBytes

  /** The search over `facts` with exchanges moving `bytesPerSec` a node, run. */
  private def searchAt(facts: PlanFacts, bytesPerSec: Double): Search =
    val p      = prepared(facts)
    val search =
      new Search(
        p.facts,
        p.leaves,
        p.settings,
        p.cost.copy(exchangeBytesPerSec = bytesPerSec),
        p.nodes,
        Set.empty
      )
    search.run().fold(r => fail(s"no plan: $r"), _ => search)

  /** The speed at which one node moves `bytes` in `sec` seconds. */
  private def speed(bytes: Double, sec: Double): Double = bytes / sec

  /** The seconds of the stages closed below operator `op`, which runs in `mode` (whole by default)
    * with its rows where `dist` says.
    */
  private def closed(search: Search, op: Int, mode: OpMode = OpMode.Whole)(
      dist: PartialFunction[Dist, Boolean]
  ): Double =
    search
      .alternativesOf(op)
      .filter(a => dist.applyOrElse(a.dist, (_: Dist) => false))
      .collect { case Alt(_, sec, _, _, PNode.Op(_, `mode`, _)) => sec }
      .minOption
      .getOrElse(fail(s"op $op has no such alternative"))

  /** `big`'s `v` by `g`, a median: one stage reads and hashes `big`, another groups it. */
  private def medianByKey: (PlanFacts, Int) =
    val b      = new FactsBuilder
    val big    = b.get("big", BigCols, BigRows)
    val median =
      b.aggregate(big, List(big.cols(1)), List(("median", Some(big.cols(2)), false)), BigRows / 10)
    b.build(b.projection(median, median.cols)) -> median.op

  private val hashedAlt: PartialFunction[Dist, Boolean] = {
    case Dist.Spread(_, Placement.Hash(_)) => true
  }

  "a stage that feeds a hash exchange" should "take its reading time when it sends faster than it reads" in:
    val (facts, median) = medianByKey
    val perNode         = Bytes / Nodes
    closed(searchAt(facts, speed(perNode, Reading / 2)), median)(hashedAlt) shouldBe
      (Reading + Overhead +- 1e-9)

  it should "take its sending time when it reads faster than it sends" in:
    val (facts, median) = medianByKey
    val perNode         = Bytes / Nodes
    closed(searchAt(facts, speed(perNode, Reading * 3)), median)(hashedAlt) shouldBe
      (Reading * 3 + Overhead +- 1e-9)

  "a stage that feeds a gather" should "take its reading and its sending, as one node receives every row" in:
    val (facts, median) = medianByKey
    closed(searchAt(facts, speed(Bytes, Reading / 2)), median) { case Dist.Single => true } shouldBe
      (Reading + Reading / 2 + Overhead +- 1e-9)

  "a stage that feeds a broadcast" should "take its reading and its sending, as every node receives every row" in:
    val b         = new FactsBuilder
    val big       = b.get("big", BigCols, BigRows)
    val kept      = b.filter(b.projection(big, big.cols.take(2)), 1000000)
    val big3      = b.get("big3", Big3Cols, BigRows)
    val joined    = b.join("inner", big3, kept, List(big3.cols(0) -> kept.cols(0)), BigRows)
    val search    = searchAt(b.build(joined), speed(1000000 * 16.0, Reading / 2))
    val broadcast = search.alternativesOf(joined.op).collect {
      case Alt(_, sec, _, _, PNode.Op(_, _, List(_: PNode.Read, m: PNode.Move)))
          if m.kind == ExchangeKind.Broadcast =>
        sec
    }
    broadcast should not be empty
    broadcast.min shouldBe (Reading + Reading / 2 + Overhead +- 1e-9)

  "raw rows whose groups DuckDB does not know" should "never look cheaper to hash than their partials" in:
    // Both are priced at one row per input row: the partials must not pay for a sending that the raw
    // rows hide, as they may be far fewer.
    val b     = new FactsBuilder
    val big   = b.get("big", BigCols, BigRows)
    val few   = b.filter(big, 400000)
    val sum   = b.aggregate(few, List(big.cols(1)), List(("sum", Some(big.cols(2)), false)), 400000)
    val facts = b.build(b.projection(sum, sum.cols))
    def hashed(mode: OpMode): Double =
      closed(searchAt(facts, CostModel.DefaultExchangeBytesPerSec), sum.op, mode)(hashedAlt)
    hashed(OpMode.Final) shouldBe (Reading + Overhead +- 1e-9)

  /** `refs` references to one materialized CTE over `big` (two columns, 16 bytes a row), each read
    * hashed on its second column by a median of its own, the medians joined in one task.
    */
  private def cteFacts(refs: Int): (PlanFacts, List[Int]) =
    val b          = new FactsBuilder
    val big        = b.get("big", BigCols, BigRows)
    val definition = b.projection(big, List(big.cols(0), big.cols(1)))
    val medians    = List.fill(refs) {
      val ref = b.cteRef(0, definition)
      b.aggregate(ref, List(ref.cols(1)), List(("median", Some(ref.cols(0)), false)), 1000)
    }
    val body =
      medians.reduceLeft((l, r) => b.join("inner", l, r, List(l.cols(0) -> r.cols(0)), 1000))
    val cte = b.materializedCte(0, definition, body)
    b.build(b.projection(cte, cte.cols)) -> medians.map(_.op)

  /** The seconds a CTE's readers add to its definition's, over exchanges of 16 bytes a row. */
  private def added(refs: Int, sendingSec: Double): List[Double] =
    val (facts, medians) = cteFacts(refs)
    val search           = searchAt(facts, speed(BigRows * 16.0 / Nodes, sendingSec))
    medians.map(closed(search, _)(hashedAlt))

  "a CTE's reader" should "add only what its exchange takes past the definition's reading" in:
    added(refs = 1, sendingSec = Reading / 2) shouldBe List(0.0)
    added(refs = 1, sendingSec = Reading * 3).head shouldBe (Reading * 2 +- 1e-9)

  it should "share the definition's reading with the other readers, so none of it hides two exchanges" in:
    // One node reads for 2.5 s and sends twice: two exchanges of 1.25 s fit the reading, two of
    // 2.5 s take 5 s, 2.5 s past it.
    added(refs = 2, sendingSec = Reading / 2).sum shouldBe (0.0 +- 1e-9)
    added(refs = 2, sendingSec = Reading).sum shouldBe (Reading +- 1e-9)

  it should "add its whole sending when one node receives every row" in:
    val (facts, medians) = cteFacts(1)
    val search           = searchAt(facts, speed(BigRows * 16.0, Reading / 2))
    closed(search, medians.head) { case Dist.Single => true } shouldBe (Reading / 2 +- 1e-9)

  "the seconds a node reads one GiB in" should "be the shape's rate" in:
    // The figures above rest on it: a task of `big` reads 4 of its 32 files, 1 GiB.
    val (facts, _) = medianByKey
    prepared(facts).leaves.cuts(0).head.rangeBytes.max shouldBe ShapeStats.Gib.toLong
