package ai.starlake.quack.split.engine

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class ExchangeGuardSpec extends AnyFlatSpec with Matchers:

  // q03: stage 0 -> broadcast e0 -> stage 1, whose root is its aggregate's partial -> gather e1 ->
  // the final stage, which runs that aggregate's final.
  private val Graph = ScheduleSpec.golden("q03")
  // q01: stage 0, whose root is its aggregate's partial -> hash e0 (8 partitions) -> stage 1, the
  // aggregate's final under a projection and an order, run whole -> gather e1 -> the final stage.
  private val Spread = ScheduleSpec.golden("q01")
  private val Gib    = 1L << 30
  private val Mib    = 1L << 20

  private def guard(
      graph: StageGraph,
      planned: Map[Int, Double],
      readBytes: Long,
      sent: Map[Int, Long],
      broadcastMaxBytes: Long = Gib
  ) = ExchangeGuard.overrun(graph, planned, readBytes, sent, broadcastMaxBytes)

  private def at(graph: StageGraph, e: Int): OpMode =
    val s = graph.stage(graph.exchange(e).from)
    s.ops.find(_.op == s.root).get.mode

  "the golden graphs" should "hold the producers these cases rely on" in {
    at(Graph, 1) shouldBe OpMode.Partial
    at(Spread, 0) shouldBe OpMode.Partial
    at(Spread, 1) shouldBe OpMode.Whole
  }

  "a gather's limit" should "be the most of 1 GiB, eight times its planned bytes and a quarter of the bytes the plan reads" in {
    ExchangeGuard.limit(1000.0, Gib) shouldBe Gib.toDouble
    ExchangeGuard.limit(Gib.toDouble, Gib) shouldBe 8.0 * Gib
    ExchangeGuard.limit(1000.0, 64 * Gib) shouldBe 16.0 * Gib
  }

  "a gather closing a partial aggregate" should "overrun once its producers sent past its limit, never at it" in {
    guard(Graph, Map(1 -> 1000.0), Gib, Map(1 -> Gib)) shouldBe None
    guard(Graph, Map(1 -> 1000.0), Gib, Map(1 -> (Gib + 1))) shouldBe
      Some(ExchangeGuard.Overrun(1, ExchangeKind.Gather, Gib + 1, Gib.toDouble))
    guard(Graph, Map(1 -> Gib.toDouble), Gib, Map(1 -> 8 * Gib)) shouldBe None
    guard(Graph, Map(1 -> Gib.toDouble), Gib, Map(1 -> (8 * Gib + 1))) shouldBe
      Some(ExchangeGuard.Overrun(1, ExchangeKind.Gather, 8 * Gib + 1, 8.0 * Gib))
  }

  it should "stay within a quarter of the bytes the plan reads, however far past its plan" in {
    // q97 at SF1000: two BIGINT keys that do not shrink, at most about 17 GiB against 237.5 GiB read.
    guard(Graph, Map(1 -> 1000.0), 237L * Gib, Map(1 -> 17 * Gib)) shouldBe None
    // q67: about 80 GiB against 135 GiB read.
    guard(Graph, Map(1 -> 1.28e8), 135L * Gib, Map(1 -> 34 * Gib))
      .map(_.exchange) shouldBe Some(1)
  }

  it should "never be judged without a planned figure or bytes sent" in {
    guard(Graph, Map.empty, Gib, Map(1 -> 100 * Gib)) shouldBe None
    guard(Graph, Map(1 -> 1000.0), Gib, Map.empty) shouldBe None
  }

  "a gather of a result its producer runs whole" should "never be judged, however far past its plan" in {
    guard(Spread, Map(1 -> 1000.0), Gib, Map(1 -> 100 * Gib)) shouldBe None
  }

  "a hash exchange" should "never be judged, even from a partial aggregate, however far past its plan" in {
    guard(Spread, Map(0 -> 1000.0), Gib, Map(0 -> 100 * Gib)) shouldBe None
  }

  "a broadcast" should "overrun once its producers sent past broadcastMaxBytes when planned small" in {
    // The default setting, 1 GiB, over eight times a plan of 1,000 bytes.
    guard(Graph, Map(0 -> 1000.0), Gib, Map(0 -> Gib)) shouldBe None
    guard(Graph, Map(0 -> 1000.0), Gib, Map(0 -> (Gib + 1))) shouldBe
      Some(ExchangeGuard.Overrun(0, ExchangeKind.Broadcast, Gib + 1, Gib.toDouble))
    // Not planned at all (a CTE's definition), the setting is its limit.
    guard(Graph, Map.empty, 64 * Gib, Map(0 -> (Gib + 1))).map(_.kind) shouldBe
      Some(ExchangeKind.Broadcast)
    // A setting of 64 MiB or more is the limit as it stands.
    guard(Graph, Map(0 -> 1000.0), Gib, Map(0 -> 128 * Mib), broadcastMaxBytes = 128 * Mib) shouldBe
      None
    guard(Graph, Map(0 -> 1000.0), Gib, Map(0 -> (128 * Mib + 1)), broadcastMaxBytes = 128 * Mib)
      .map(_.limit) shouldBe Some((128 * Mib).toDouble)
  }

  it should "run on past broadcastMaxBytes up to eight times its planned bytes" in {
    // Priced at 900 MiB, under the 1 GiB setting as the planner prices every broadcast it makes:
    // DuckDB holding a little more than that price is no misestimate worth a rerun, so its limit is
    // 7200 MiB, eight times its price.
    val planned = Map(0 -> (900 * Mib).toDouble)
    guard(Graph, planned, Gib, Map(0 -> (Gib + Gib / 4))) shouldBe None
    guard(Graph, planned, Gib, Map(0 -> 7200 * Mib)) shouldBe None
    guard(Graph, planned, Gib, Map(0 -> (7200 * Mib + 1))) shouldBe
      Some(ExchangeGuard.Overrun(0, ExchangeKind.Broadcast, 7200 * Mib + 1, (7200 * Mib).toDouble))
    ExchangeGuard.broadcastLimit(Some(900.0 * Mib), Gib) shouldBe (7200.0 * Mib)
    ExchangeGuard.broadcastLimit(Some(1000.0), Gib) shouldBe Gib.toDouble
    ExchangeGuard.broadcastLimit(None, 4096) shouldBe (64.0 * Mib)
  }

  it should "never overrun at 64 MiB or under, however small the setting" in {
    // DuckDB counts a chunk at its allocation: a few rows pass a 4 KiB setting.
    guard(Graph, Map(0 -> 1000.0), Gib, Map(0 -> Mib), broadcastMaxBytes = 4096) shouldBe None
    guard(Graph, Map(0 -> 1000.0), Gib, Map(0 -> 64 * Mib), broadcastMaxBytes = 4096) shouldBe None
    guard(Graph, Map(0 -> 1000.0), Gib, Map(0 -> (64 * Mib + 1)), broadcastMaxBytes = 4096) shouldBe
      Some(ExchangeGuard.Overrun(0, ExchangeKind.Broadcast, 64 * Mib + 1, (64 * Mib).toDouble))
  }

  /** `graph` with exchanges `a` and `b` numbered as each other. */
  private def swapped(graph: StageGraph, a: Int, b: Int): StageGraph =
    def id(e: Int): Int = if e == a then b else if e == b then a else e
    graph.copy(
      exchanges = graph.exchanges.map(e => e.copy(id = id(e.id))).sortBy(_.id),
      stages = graph.stages.map(s =>
        s.copy(
          inputs = s.inputs.map(i => i.copy(exchange = id(i.exchange))),
          outputs = s.outputs.map(id)
        )
      )
    )

  "the guard" should "answer the first exchange past its limit, in exchange order, whatever its kind" in {
    guard(Graph, Map(1 -> 1000.0), Gib, Map(0 -> 2 * Gib, 1 -> 2 * Gib)).map(_.exchange) shouldBe
      Some(0)
    // The gather closing a partial numbered below the broadcast: the gather is the first.
    val gatherFirst = swapped(Graph, 0, 1)
    gatherFirst.exchange(0).kind shouldBe ExchangeKind.Gather
    gatherFirst.exchange(1).kind shouldBe ExchangeKind.Broadcast
    guard(gatherFirst, Map(0 -> 1000.0), Gib, Map(0 -> 2 * Gib, 1 -> 2 * Gib)) shouldBe
      Some(ExchangeGuard.Overrun(0, ExchangeKind.Gather, 2 * Gib, Gib.toDouble))
  }
