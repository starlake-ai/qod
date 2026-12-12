package ai.starlake.quack.split.engine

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
            // The fixture names no exchange kind; none of its queries holds a grouping-sets
            // aggregate, the only one whose hashed partials teach otherwise than gathered ones.
            try
              Measurement(
                q,
                Observed(
                  op.toInt,
                  m,
                  tasks.toInt,
                  rows.toLong,
                  bytes.toLong,
                  partialsHashed = false
                ),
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
