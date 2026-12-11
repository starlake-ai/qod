package ai.starlake.quack.split.engine

/** What a run's task reports teach, one figure per facts operator (design: in-stage learning,
  * section 6; D8): a stage teaches only when every task of it reported; a figure is kept for an
  * operator of the stage's own `ops` not run there as a partial, read at its key's target where
  * that target may teach ([[ResultKey.ofTask]]); summed over the tasks when its subtree reads a
  * split input, else taken once when every task reports the same rows. A figure of no row teaches
  * nothing.
  */
object InStage:

  /** The figures, and for the meters: targets matched and unmatched, and tasks that reported. */
  final case class Result(rows: Map[Int, Double], matched: Long, unmatched: Long, reported: Long)

  val Empty: Result = Result(Map.empty, 0, 0, 0)

  def measure(facts: PlanFacts, graph: StageGraph, entries: List[TaskEntry]): Result =
    val reports  = entries.collect { case TaskEntry.Reported(r) => r }
    val targets  = ResultKey.targets(facts)
    val perStage = graph.stages.map { stage =>
      val own     = reports.filter(_.stage == stage.id)
      val keyed   = own.map(r => r -> ResultKey.ofTask(facts, graph, stage, r.task, r.ops))
      val counted = keyed.foldLeft((0L, 0L)) { case ((m, u), (_, ks)) =>
        val ts = ks.values.filter(k => k.target && !k.input).toList
        (m + ts.count(k => targets.contains(k.key)), u + ts.count(k => !targets.contains(k.key)))
      }
      val complete = (0 until stage.tasks).forall(t => own.exists(_.task == t)) &&
        own.map(_.task).distinct.size == stage.tasks
      val partial = stage.ops.collect { case StageOp(op, OpMode.Partial) => op }.toSet
      val mine    = stage.ops.map(_.op).toSet
      val figures: Map[Int, Double] =
        if !complete then Map.empty
        else
          // Per task: facts id -> (rows, split), for teachable targets that match one facts target.
          val perTask = keyed.map { (r, ks) =>
            ks.toList.flatMap { (i, k) =>
              targets
                .get(k.key)
                .filter(id => k.target && k.teaches && mine(id) && !partial(id))
                .map(id => id -> (r.ops(i).rows, k.split))
            }.toMap
          }
          val ids = perTask.headOption.fold(Set.empty[Int])(_.keySet)
          ids
            .flatMap { id =>
              val all = perTask.flatMap(_.get(id))
              if all.size != stage.tasks then None
              else if all.exists(_._2) then Some(id -> all.map(_._1).sum.toDouble)
              else if all.map(_._1).distinct.size == 1 then Some(id -> all.head._1.toDouble)
              else None
            }
            .filter(_._2 > 0)
            .toMap
      (figures, counted, own.size.toLong)
    }
    Result(
      perStage.flatMap(_._1).toMap,
      perStage.map(_._2._1).sum,
      perStage.map(_._2._2).sum,
      perStage.map(_._3).sum
    )
