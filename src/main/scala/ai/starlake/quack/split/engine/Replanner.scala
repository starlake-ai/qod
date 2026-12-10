package ai.starlake.quack.split.engine

import cats.effect.IO

/** A second plan for a run's statement, made with what the run measured (design: Phase 5, D8; after
  * Spark's adaptive query execution, Fan, van Hovell and Xue, Databricks 2020, and the re-planning
  * checks of Markl et al., SIGMOD 2004): the decision's own facts, snapshot, nodes and key ranges,
  * searched again with `measured` (by operator id, [[Measured.corrections]]) over the corrections
  * it planned with, then judged as the decision judges a plan, the cool-down and the quiet period
  * excepted. Never fails.
  */
trait Replanner:
  def replan(measured: Map[Int, Correction]): IO[Replanned]

/** A replanner's answer: a plan to run, or the reason the statement runs on one node. */
enum Replanned:
  case Planned(planned: EnginePlanned)
  case OneNode(reason: String)
