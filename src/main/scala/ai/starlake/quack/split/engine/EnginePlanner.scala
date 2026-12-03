package ai.starlake.quack.split.engine

import ai.starlake.quack.split.{ShapeStats, SplitCatalogReads}

/** A distributed plan: its stage graph and the seconds the cost model predicts for it. */
final case class EnginePlan(graph: StageGraph, predictedSec: Double)

/** The planner's answer: the predicted seconds on one node (None when the statement's tables could
  * not be measured) and the plan, or why there is none: a refusal code of the facts,
  * `facts_unreadable` (an answer that could not be read, or facts that break the format's
  * invariants), `nodes_busy`, `unknown_size`, `multi_catalog`, `delim_join`, `no_plan`,
  * `too_many_stages`, `invalid_graph` or `one_node_cheaper`.
  */
final case class EnginePlanning(oneNodeSec: Option[Double], outcome: Either[String, EnginePlan])

/** The distributed SELECT engine's planner (design: distributed SELECT engine, "Planner"). */
object EnginePlanner:

  /** Plans `answer` (the facts call's answer, read by [[PlanFacts.read]]) on `nodes` idle nodes of
    * the pool, the gets measured in `catalog` at `snapshot`. Facts that break [[PlanFacts.check]]
    * are `facts_unreadable`, however they were built. A failure of the catalog is not an answer: it
    * throws out of [[Leaves.measure]], for the caller to map.
    */
  def plan(
      answer: Either[String, FactsAnswer],
      catalog: SplitCatalogReads,
      catalogAlias: String,
      snapshot: Long,
      nodes: Int,
      settings: EngineSettings,
      cost: CostModel
  ): EnginePlanning =
    answer match
      case Left(_)                          => EnginePlanning(None, Left("facts_unreadable"))
      case Right(FactsAnswer.Refused(code)) => EnginePlanning(None, Left(code))
      case Right(FactsAnswer.Described(facts)) if PlanFacts.check(facts).isDefined =>
        EnginePlanning(None, Left("facts_unreadable"))
      case Right(FactsAnswer.Described(facts)) =>
        val n = math.min(nodes, settings.maxWorkers)
        if n < 2 then EnginePlanning(None, Left("nodes_busy"))
        else
          Leaves.measure(facts, catalog, catalogAlias, snapshot, n, settings) match
            case Left(reason)  => EnginePlanning(None, Left(reason))
            case Right(leaves) =>
              val oneNode = leaves.bytesRead / ShapeStats.Gib * cost.secPerGib
              val search  = new Search(facts, leaves, settings, cost, n)
              val outcome = search.run().flatMap { (best, ctes) =>
                val graph     = Assembly.graph(best.plan, ctes)
                val predicted = search.total(best)
                if graph.stages.size > settings.maxStages then Left("too_many_stages")
                else if StageGraph.check(graph).isDefined then Left("invalid_graph")
                else if predicted >= oneNode then Left("one_node_cheaper")
                else Right(EnginePlan(graph, predicted))
              }
              EnginePlanning(Some(oneNode), outcome)
