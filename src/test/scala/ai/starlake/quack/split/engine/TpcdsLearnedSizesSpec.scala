package ai.starlake.quack.split.engine

import ai.starlake.quack.model.PoolKey
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Paths}
import scala.jdk.CollectionConverters.*

/** What the 2026-12-07 SF1000 run measured of q25, q35, q72 and q89 (`measured-2026-12-07.tsv`),
  * taught to their recorded facts and planned again as [[TpcdsKeyRangesSpec]] plans them (design:
  * Phase 5, D10): the defaults on the benchmark's eight nodes. That run's profiles predate the
  * count of chunk collections its producers opened, so they teach rows only, never a width
  * ([[Measured.RowsPerChunk]]; exact widths are covered by [[MeasuredSpec]] and the runner's
  * specs). With no key range, as that run read, every plan splits, every exchange fed by a root
  * measured whole or as a final is planned at the rows it carried (the exchanges so checked are
  * pinned, so the case cannot pass with none checked), and no broadcast is fed by a root measured
  * past `broadcastMaxBytes`. The plans with the key ranges of `key-ranges.tsv` are written beside
  * them, `target/learned-sizes/<query>.txt`, for review.
  *
  * And what in-stage figures teach beside the exchanges' ([[InStage]]): q14, q38 and q87 planned
  * with nothing learned, the reports their tasks would answer synthesized from what SF1000 runs of
  * those graphs measured (q87, which no run profiled, from q38's branches), each scan marked with
  * the topmost join whose dynamic filter reaches it, as qod-node marks it (`task_report.cpp`),
  * taught, and planned again. A figure below a join such a mark withholds, whose operator above is
  * taught, must not move that join: each query plans what its exchange figures alone give.
  */
class TpcdsLearnedSizesSpec extends AnyFlatSpec with Matchers:

  private val Fixture =
    Paths.get("src/test/resources/engine/tpcds-sf1000/by_key/measured-2026-12-07.tsv")

  /** One line of the fixture: the query, what its stage sent, and DuckDB's estimate of the root. */
  private final case class Measurement(query: String, observed: Observed, estimate: Long)

  /** The fixture's measurements, read when a case first needs them: a line that does not parse
    * fails that case, naming the line.
    */
  private lazy val measurements: List[Measurement] =
    Files
      .readAllLines(Fixture)
      .asScala
      .toList
      .zipWithIndex
      .filterNot((l, _) => l.isBlank || l.startsWith("#"))
      .map { (line, i) =>
        def bad(what: String): Nothing = fail(s"line ${i + 1} of $Fixture: $what: $line")
        line.split('\t').toList match
          case List(q, op, mode, tasks, estimate, rows, bytes) =>
            val m = OpMode.of(mode).getOrElse(bad("not a mode"))
            try
              Measurement(
                q,
                Observed(op.toInt, m, tasks.toInt, rows.toLong, bytes.toLong),
                estimate.toLong
              )
            catch case e: NumberFormatException => bad(s"not a number (${e.getMessage})")
          case _ => bad("not a fixture line")
      }

  private val (_, split, engine) = TpchLakePlans.Profiles.find(_._1 == "default").get
  private val settings           = EngineSettings.of(engine, split)
  private val catalog            = TpcdsKeyRangesSpec.catalog
  private val known = TpcdsKeyRangesSpec.rowsByHash(Files.readString(TpcdsKeyRangesSpec.File))

  private def factsOf(q: String): PlanFacts =
    PlanFacts.read(TpcdsKeyRangesSpec.facts(q)) match
      case Right(FactsAnswer.Described(f)) => f
      case other                           => fail(s"$q: $other")

  /** The planner's first step over `q`'s facts, with `corrections`, and the key ranges the decider
    * would read for it (none under the split's minimum seconds).
    */
  private def prepared(
      q: String,
      corrections: Map[Int, Correction]
  ): (Prepared, Map[Int, KeyRange]) =
    EnginePlanner.prepare(
      PlanFacts.read(TpcdsKeyRangesSpec.facts(q)),
      catalog,
      "lake",
      catalog.currentSnapshot().get,
      TpchLakePlans.BenchmarkNodes,
      settings,
      CostModel(split.defaultSecPerGib)
    ) match
      case EngineStep.Measured(p, Some(sql)) if EnginePlanner.oneNodeSec(p) >= split.minSeconds =>
        val rows = known.getOrElse(
          TpcdsKeyRangesSpec.sha256(sql),
          fail(s"$q's key range read is not in key-ranges.tsv")
        )
        (p.copy(corrections = corrections), KeyRangeSql.read(rows, p.asks))
      case EngineStep.Measured(p, _) => (p.copy(corrections = corrections), Map.empty)
      case other                     => fail(s"$q not measured: $other")

  /** The root feeding each exchange of `plan`, with its mode. */
  private def producers(plan: EnginePlan): List[(Exchange, Int, OpMode)] =
    plan.graph.exchanges.map { e =>
      val s = plan.graph.stage(e.from)
      (e, s.root, s.ops.find(_.op == s.root).fold(OpMode.Whole)(_.mode))
    }

  private def render(label: String, planning: EnginePlanning): String =
    planning.outcome.fold(
      r => s"$label: one_node $r\n",
      plan =>
        s"$label: split predicted_sec=${"%.3f".formatLocal(java.util.Locale.ROOT, plan.predictedSec)}" +
          s" stages=${plan.graph.stages.size}\n" +
          producers(plan).map { (e, root, mode) =>
            val planned = plan.plannedBytes.get(e.id).fold("-")(b => f"$b%.0f")
            s"  e${e.id} ${e.kind.wire} <- op $root ${mode.wire} planned_bytes=$planned\n"
          }.mkString
    )

  "the fixture" should "name operators whose estimates are those of the recorded facts" in {
    measurements.map(_.query).distinct shouldBe List("q25", "q35", "q72", "q89")
    measurements.foreach { m =>
      withClue(s"${m.query} op ${m.observed.op}: ")(
        factsOf(m.query).op(m.observed.op).estimate shouldBe m.estimate
      )
    }
  }

  "a plan taught what the run measured" should "split, learn no width from answers without a count, plan each exchange fed by a root measured whole at the rows it carried, and broadcast none measured past broadcastMaxBytes" in {
    val out     = Files.createDirectories(Paths.get("target", "learned-sizes"))
    val checked = scala.collection.mutable.Set[(String, Int, Int)]()
    measurements.groupBy(_.query).toList.sortBy(_._1).foreach { (q, ms) =>
      val facts       = factsOf(q)
      val observed    = ms.map(_.observed)
      val corrections = Measured.corrections(facts, Sizes(facts), observed)
      corrections should not be empty
      // The fixture's answers carry no count of the chunk collections their producers opened.
      withClue(s"$q: ")(corrections.values.flatMap(_.rowBytes) shouldBe empty)
      val (p, ranges) = prepared(q, corrections)
      val plain       = EnginePlanner.finish(p, Map.empty)
      val narrowed    = EnginePlanner.finish(p, ranges)
      val whole       = observed.filter(o => o.mode != OpMode.Partial && o.rows > 0)
      val plan  = plain.outcome.fold(r => fail(s"$q with no range plans one node: $r"), identity)
      val sizes = plan.sizes.getOrElse(fail(s"$q's plan carries no sizes"))
      // A root the run measured whole: the plan assumes the rows it carried.
      producers(plan).foreach { (e, root, mode) =>
        whole.find(o => o.op == root && o.mode == mode).foreach { o =>
          withClue(s"$q e${e.id} <- op $root: ")(
            sizes.rows(root) shouldBe (o.rows.toDouble +- o.rows * 1e-9)
          )
          checked += ((q, e.id, root))
        }
        if e.kind == ExchangeKind.Broadcast then
          withClue(s"$q e${e.id} broadcasts op $root: ")(
            whole.exists(o => o.op == root && o.bytes > settings.broadcastMaxBytes) shouldBe false
          )
      }
      Files.writeString(
        out.resolve(s"$q.txt"),
        render("unranged", plain) + render(s"ranged (${ranges.size} ranges)", narrowed)
      )
      info(s"$q: ${out.resolve(s"$q.txt")}")
    }
    // The exchanges planned at the rows they carried: q25's hash exchange of op 7, its range
    // exchange and its gather, q35's three range exchanges and q72's gather.
    checked.toSet shouldBe Set(
      ("q25", 1, 7),
      ("q25", 2, 8),
      ("q25", 3, 11),
      ("q35", 0, 6),
      ("q35", 1, 13),
      ("q35", 2, 18),
      ("q72", 0, 10)
    )
  }

  /** One query's warm-up as SF1000 runs of its plan with nothing learned measured it: each
    * operator's rows over the whole stage that runs it (`totals`, DuckDB's estimate for an operator
    * no run counted), the bytes per row of each root feeding an exchange (`width`, 40 when no run
    * sent its rows), the rows each partial aggregate's partials sent (`partials`), and how many
    * stages its plan with nothing learned and its plan taught the exchanges alone hold.
    */
  private final case class WarmUp(
      query: String,
      totals: Map[Int, Long],
      width: Map[Int, Double],
      partials: Map[Int, Long],
      warmStages: Int,
      taughtStages: Int
  )

  private val Ss14 = 1650236284L
  private val Cs14 = 856554809L
  private val Ws14 = 431889265L

  // q14: the three fact-to-date joins (ops 2, 8, 16) and the item joins above them (4, 10, 18),
  // each fed by a dimension scan read in the fact's stage (1, 7, 15: date_dim, 1096 rows; 3, 9,
  // 17: item, 300,000).
  private val Q14 = WarmUp(
    "q14",
    Map(
      0  -> Ss14,
      1  -> 1096L,
      2  -> Ss14,
      3  -> 300000L,
      4  -> Ss14,
      5  -> Ss14,
      6  -> Cs14,
      7  -> 1096L,
      8  -> Cs14,
      9  -> 300000L,
      10 -> Cs14,
      11 -> Cs14,
      12 -> Ss14,
      13 -> 21719L,
      14 -> Ws14,
      15 -> 1096L,
      16 -> Ws14,
      17 -> 300000L,
      18 -> Ws14,
      19 -> Ws14,
      20 -> 21719L,
      21 -> 21719L,
      22 -> 300000L,
      23 -> 276212L,
      24 -> 276212L,
      25 -> Ss14,
      26 -> 1096L,
      27 -> Ss14,
      28 -> Ss14,
      29 -> Cs14,
      30 -> 1096L,
      31 -> Cs14,
      32 -> Cs14,
      33 -> Ws14,
      34 -> 1096L,
      35 -> Ws14,
      36 -> Ws14,
      37 -> (Ss14 + Cs14 + Ws14),
      38 -> 1L,
      39 -> 1L,
      40 -> 1L,
      41 -> 276212L,
      42 -> 276212L,
      43 -> 69000000L,
      44 -> 30L,
      45 -> 69000000L,
      46 -> 63500000L,
      47 -> 300000L,
      48 -> 63500000L,
      49 -> 21000L,
      50 -> 1L,
      51 -> 1L,
      52 -> 1L,
      53 -> 1L,
      54 -> 10000L,
      55 -> 10000L,
      56 -> 276212L,
      57 -> 276212L,
      58 -> 34500000L,
      59 -> 30L,
      60 -> 34500000L,
      61 -> 31700000L,
      62 -> 300000L,
      63 -> 31700000L,
      64 -> 21000L,
      65 -> 1L,
      66 -> 1L,
      67 -> 1L,
      68 -> 1L,
      69 -> 10000L,
      70 -> 10000L,
      71 -> 276212L,
      72 -> 276212L,
      73 -> 17300000L,
      74 -> 30L,
      75 -> 17300000L,
      76 -> 15900000L,
      77 -> 300000L,
      78 -> 15900000L,
      79 -> 21000L,
      80 -> 1L,
      81 -> 1L,
      82 -> 1L,
      83 -> 1L,
      84 -> 10000L,
      85 -> 10000L,
      86 -> 30000L,
      87 -> 30000L,
      88 -> 30000L,
      89 -> 100L,
      90 -> 100L,
      91 -> 100L
    ),
    Map(
      5  -> 44197870080.0 / Ss14,
      11 -> 22936542720.0 / Cs14,
      19 -> 11180432640.0 / Ws14,
      13 -> 464455680.0 / 21719,
      24 -> 2778880.0 / 276212,
      38 -> 397312.0 / 8,
      40 -> 16640.0,
      49 -> 12746752.0 / 170104,
      64 -> 12746752.0 / 170024,
      79 -> 12746752.0 / 170104
    ),
    Map(38 -> 8L, 49 -> 170104L, 64 -> 170024L, 79 -> 170104L),
    warmStages = 14,
    taughtStages = 11
  )

  // q38: the three fact-to-date joins (ops 2, 9, 18) and the customer joins above them (4, 11,
  // 20), each fed by a dimension scan read in the fact's stage (1, 8, 17: date_dim, 365 rows; 3,
  // 10, 19: customer, 12,000,000).
  private val Q38 = WarmUp(
    "q38",
    Map(
      0  -> 553018161L,
      1  -> 365L,
      2  -> 553018161L,
      3  -> 12000000L,
      4  -> 539990893L,
      5  -> 539990893L,
      6  -> 45000000L,
      7  -> 286562330L,
      8  -> 365L,
      9  -> 286562330L,
      10 -> 12000000L,
      11 -> 285841773L,
      12 -> 285841773L,
      13 -> 26768946L,
      14 -> 2000000L,
      15 -> 2000000L,
      16 -> 144769368L,
      17 -> 365L,
      18 -> 144769368L,
      19 -> 12000000L,
      20 -> 144751347L,
      21 -> 144751347L,
      22 -> 10877576L,
      23 -> 500000L,
      24 -> 500000L,
      25 -> 1L,
      26 -> 1L,
      27 -> 1L
    ),
    Map(
      5  -> 22457129672.0 / 539990893L,
      12 -> 11719709144.0 / 285841773L,
      13 -> 1068041680.0 / 26768946,
      21 -> 5662264856.0 / 144751347L,
      22 -> 534014104.0 / 10877576,
      25 -> 532480.0 / 32
    ),
    Map(25 -> 32L),
    warmStages = 7,
    taughtStages = 8
  )

  // q87: q38's three branches as they are (the same operators, predicates and ids up to op 22),
  // combined by EXCEPT instead of INTERSECT. No run profile of q87 exists: each branch's rows are
  // q38's, and the two EXCEPTs and their distincts (ops 14, 15, 23, 24), which no run counted, are
  // assumed below the store branch's distinct rows they start from.
  private val Q87 = WarmUp(
    "q87",
    Q38.totals.filter((id, _) => id <= 22) ++ Map(
      14 -> 40000000L,
      15 -> 40000000L,
      23 -> 38000000L,
      24 -> 38000000L,
      25 -> 1L,
      26 -> 1L
    ),
    Q38.width,
    Map.empty,
    warmStages = 7,
    taughtStages = 7
  )

  /** The plan of `q` with `corrections` learned, as [[prepared]] plans it with the key ranges. */
  private def planned(q: String, corrections: Map[Int, Correction]): EnginePlan =
    val (p, ranges) = prepared(q, corrections)
    EnginePlanner.finish(p, ranges).outcome.fold(r => fail(s"$q plans one node: $r"), identity)

  /** By stage, task and facts operator, the rows a task of `graph` counts: the stage's total over
    * its tasks where the operator's subtree in that stage reads a cut or a hash or range input,
    * else the total, which every task then counts.
    */
  private def taskRows(facts: PlanFacts, graph: StageGraph, totals: Int => Long) =
    val splitOps: Map[Int, Set[Int]] = graph.stages.map { st =>
      val mine                      = st.ops.map(_.op).toSet
      val memo                      = scala.collection.mutable.Map[Int, Boolean]()
      def splitAt(id: Int): Boolean =
        memo.getOrElseUpdate(
          id, {
            val op       = facts.op(id)
            val cut      = st.reads.find(_.op == id).exists(_.cut.isDefined)
            val viaInput =
              st.inputs.exists(i => i.op == id && graph.exchange(i.exchange).kind.partitioned)
            val kids = op.body match
              case OpBody.MaterializedCte(_) => List(op.children(1))
              case _                         => op.children
            val below = kids.zipWithIndex.exists { (c, slot) =>
              !st.inputs.exists(i => i.op == id && i.slot == slot) && mine(c) && splitAt(c)
            }
            cut || viaInput || below
          }
        )
      st.id -> mine.filter(splitAt)
    }.toMap
    val inputs: Map[Int, Map[Int, Boolean]] = graph.stages.map { st =>
      def fed(i: StageInput): Int =
        facts.op(i.op).body match
          case OpBody.CteRef(cteId) => facts.cteDefinition(cteId).getOrElse(-1)
          case _                    => facts.op(i.op).children(i.slot)
      st.id -> st.inputs.map(i => fed(i) -> graph.exchange(i.exchange).kind.partitioned).toMap
    }.toMap
    (s: Int, _: Int, id: Int) =>
      if id < 0 then 1L
      else
        val st    = graph.stage(s)
        val split = splitOps(s)(id) ||
          (!st.ops.exists(_.op == id) && inputs(s).getOrElse(id, false))
        if split then math.max(1L, totals(id) / st.tasks) else totals(id)

  /** What each producing stage of `graph` sent: its root's rows (a partial's, its partials'), at
    * its root's bytes per row, with a chunk collection per task and partition.
    */
  private def sent(facts: PlanFacts, graph: StageGraph, w: WarmUp, totals: Int => Long) =
    graph.stages.filterNot(_.id == graph.finalStage).flatMap { st =>
      st.outputs.headOption.map { e =>
        val mode = st.ops.find(_.op == st.root).fold(OpMode.Whole)(_.mode)
        val rows =
          if mode == OpMode.Partial then w.partials.getOrElse(st.root, st.tasks.toLong)
          else totals(st.root)
        Observed(
          st.root,
          mode,
          st.tasks,
          rows,
          (rows * w.width.getOrElse(st.root, 40.0)).toLong,
          Some(st.tasks.toLong * graph.exchange(e).partitions)
        )
      }
    }

  /** `entries` with each table scan marked as qod-node marks it (`task_report.cpp` `MarkersOf`,
    * `ChosenMark`): DuckDB pushes an inner join's dynamic filter into every table scan its probe
    * side (child 0) reaches through projections, filters and the probe sides of the joins below it,
    * and a scan's mark is the topmost such join.
    */
  private def marked(entries: List[TaskEntry]): List[TaskEntry] =
    entries.map {
      case TaskEntry.Reported(r) =>
        val ops                           = r.ops
        val kids                          = TaskReports.tree(ops).get
        val mark                          = scala.collection.mutable.Map[Int, Int]()
        def probeScans(i: Int): List[Int] =
          ops(i).kind match
            case "get" if ops(i).exchange.isEmpty && kids(i).isEmpty => List(i)
            case "pass" | "filter" if kids(i).size == 1              => probeScans(kids(i).head)
            case "join" if kids(i).nonEmpty                          => probeScans(kids(i).head)
            case _                                                   => Nil
        ops.indices.foreach { i =>
          if ops(i).kind == "join" && kids(i).nonEmpty then
            probeScans(kids(i).head).foreach(s => mark(s) = math.min(mark.getOrElse(s, i), i))
        }
        TaskEntry.Reported(
          r.copy(ops = ops.zipWithIndex.map((o, i) => o.copy(filteredBy = mark.get(i))))
        )
      case other => other
    }

  private def learnedBack(facts: PlanFacts, c: Map[Int, Correction]): Map[Int, Correction] =
    val store = new LearnedSizes
    val pool  = PoolKey("t", "d", "p")
    store.learn(pool, "shape", facts, c)
    store.of(pool, "shape", facts)

  List(Q14, Q38, Q87).foreach { w =>
    val q = w.query
    s"$q's in-stage figures under a join a dynamic filter withholds" should "leave it on the plan its exchange figures alone give" in {
      val facts    = factsOf(q)
      val totals   = (id: Int) => w.totals.getOrElse(id, math.max(1L, facts.op(id).estimate))
      val warm     = planned(q, Map.empty)
      val sizes    = warm.sizes.getOrElse(fail(s"$q's plan carries no sizes"))
      val observed = sent(facts, warm.graph, w, totals)
      val reports  =
        marked(TaskReportFixture.entries(facts, warm.graph, taskRows(facts, warm.graph, totals)))
      val found = InStage.measure(facts, warm.graph, reports)
      val off   = Measured.corrections(facts, sizes, observed)
      val on    = Measured.corrections(facts, sizes, observed, found)
      // Some in-stage figure teaches: the case cannot pass with none taught.
      withClue(s"$q: ")((on.keySet -- off.keySet) should not be empty)
      val exchangesOnly = planned(q, learnedBack(facts, off))
      val withInStage   = planned(q, learnedBack(facts, on))
      // The stages of its plan with nothing learned, taught its exchanges, and taught its tasks too.
      withClue(s"$q: ")(
        List(warm, exchangesOnly, withInStage).map(_.graph.stages.size) shouldBe
          List(w.warmStages, w.taughtStages, w.taughtStages)
      )
      withClue(s"$q taught its exchanges and its tasks: ")(
        withInStage.graph shouldBe exchangesOnly.graph
      )
    }
  }
