package ai.starlake.quack.split.engine

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Paths}
import scala.jdk.CollectionConverters.*

/** What the 2026-12-07 SF1000 run measured of q25, q35, q72 and q89 (`measured-2026-12-07.tsv`),
  * taught to their recorded facts and planned again as [[TpcdsKeyRangesSpec]] plans them (design:
  * Phase 5, D10): the defaults on the benchmark's eight nodes. With no key range, as that run read,
  * every exchange fed by a root measured whole or as a final is priced at the bytes it carried, and
  * no broadcast is fed by a root measured past `broadcastMaxBytes`. The plans with the key ranges
  * of `key-ranges.tsv` are written beside them, `target/learned-sizes/<query>.txt`, for review.
  */
class TpcdsLearnedSizesSpec extends AnyFlatSpec with Matchers:

  private val Fixture =
    Paths.get("src/test/resources/engine/tpcds-sf1000/by_key/measured-2026-12-07.tsv")

  /** One line of the fixture: the query, what its stage sent, and DuckDB's estimate of the root. */
  private final case class Measurement(query: String, observed: Observed, estimate: Long)

  private val measurements: List[Measurement] =
    Files
      .readAllLines(Fixture)
      .asScala
      .toList
      .filterNot(l => l.isBlank || l.startsWith("#"))
      .map { line =>
        line.split('\t').toList match
          case List(q, op, mode, tasks, estimate, rows, bytes) =>
            val m = OpMode.of(mode).getOrElse(fail(s"not a mode: $line"))
            Measurement(
              q,
              Observed(op.toInt, m, tasks.toInt, rows.toLong, bytes.toLong),
              estimate.toLong
            )
          case _ => fail(s"not a fixture line: $line")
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

  "a plan taught what the run measured" should "price each exchange fed by a root measured whole at the bytes it carried, and broadcast none measured past broadcastMaxBytes" in {
    val out = Files.createDirectories(Paths.get("target", "learned-sizes"))
    measurements.groupBy(_.query).toList.sortBy(_._1).foreach { (q, ms) =>
      val facts       = factsOf(q)
      val observed    = ms.map(_.observed)
      val corrections = Measured.corrections(facts, Sizes(facts), observed)
      corrections should not be empty
      val (p, ranges) = prepared(q, corrections)
      val plain       = EnginePlanner.finish(p, Map.empty)
      val narrowed    = EnginePlanner.finish(p, ranges)
      val whole       = observed.filter(o => o.mode != OpMode.Partial && o.rows > 0)
      plain.outcome.foreach { plan =>
        producers(plan).foreach { (e, root, mode) =>
          whole.find(o => o.op == root && o.mode == mode).foreach { o =>
            withClue(s"$q e${e.id} <- op $root: ")(
              plan.plannedBytes.get(e.id).foreach(_ shouldBe (o.bytes.toDouble +- o.bytes * 0.01))
            )
          }
          if e.kind == ExchangeKind.Broadcast then
            withClue(s"$q e${e.id} broadcasts op $root: ")(
              whole.exists(o => o.op == root && o.bytes > settings.broadcastMaxBytes) shouldBe false
            )
        }
      }
      Files.writeString(
        out.resolve(s"$q.txt"),
        render("unranged", plain) + render(s"ranged (${ranges.size} ranges)", narrowed)
      )
      info(s"$q: ${out.resolve(s"$q.txt")}")
    }
  }
