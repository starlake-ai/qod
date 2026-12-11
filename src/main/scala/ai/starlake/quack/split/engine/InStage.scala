package ai.starlake.quack.split.engine

/** What a run's task reports teach, one figure per facts operator (design: in-stage learning,
  * section 6; D8): a stage teaches only when every task of it reported; a figure is kept for an
  * operator of the stage's own `ops` not run there as a partial, read at its key's target where
  * that target may teach ([[ResultKey.ofTask]]); summed over the tasks when its subtree reads a
  * split input, else taken once when every task reports the same rows. A figure of no row teaches
  * nothing.
  *
  * A measurement keys the facts tree once, and every task's report against it, within the budgets
  * of one [[ResultKey.Context]]: with no report it keys nothing, and once the keys' work passes
  * [[ResultKey.MaxMeasureWork]] it keys no more and answers [[Empty]].
  */
object InStage:

  /** The figures, and for the meters: targets matched and unmatched, and tasks that reported.
    * `roots`: the operators among the figures that a producing stage (any but the final one)
    * measured as its root's counted operator ([[Measured.counted]]), the rows its exchange carries.
    */
  final case class Result(
      rows: Map[Int, Double],
      matched: Long,
      unmatched: Long,
      reported: Long,
      roots: Set[Int]
  )

  val Empty: Result = Result(Map.empty, 0, 0, 0, Set.empty)

  /** One stage's share of a [[Result]]. */
  private final case class StageFigures(
      rows: Map[Int, Double],
      matched: Long,
      unmatched: Long,
      reported: Long
  )

  /** The reports among `entries` of a stage of `graph`, as [[measure]] counts them: what the nodes
    * reported, whether or not measuring them is abandoned.
    */
  def reported(graph: StageGraph, entries: List[TaskEntry]): Long =
    val stages = graph.stages.map(_.id).toSet
    entries.count {
      case TaskEntry.Reported(r) => stages(r.stage)
      case _                     => false
    }.toLong

  def measure(facts: PlanFacts, graph: StageGraph, entries: List[TaskEntry]): Result =
    val reports = entries.collect { case TaskEntry.Reported(r) => r }
    if reports.isEmpty then Empty
    else
      val context = ResultKey.Context(facts, graph)
      if context.exceeded then Empty
      else
        val perStage = graph.stages.map(stage => figures(context, stage, reports))
        if context.exceeded then Empty
        else
          val roots = graph.stages.zip(perStage).flatMap { (stage, f) =>
            val root = Measured.counted(facts, stage.root)
            Option.when(stage.id != graph.finalStage && f.rows.contains(root))(root)
          }
          Result(
            perStage.flatMap(_.rows).toMap,
            perStage.map(_.matched).sum,
            perStage.map(_.unmatched).sum,
            perStage.map(_.reported).sum,
            roots.toSet
          )

  /** One stage's figures from its tasks' reports; nothing once the measurement's work is spent. */
  private def figures(
      context: ResultKey.Context,
      stage: Stage,
      reports: List[TaskReport]
  ): StageFigures =
    val targets = context.targets
    val own     = reports.filter(_.stage == stage.id)
    val keyed   = own.map(r =>
      r -> (if context.exceeded then Map.empty[Int, TaskKeyed]
            else context.ofTask(stage, r.task, r.ops))
    )
    val (matched, unmatched) = keyed.foldLeft((0L, 0L)) { case ((m, u), (_, ks)) =>
      val ts = ks.values.filter(k => k.target && !k.input).toList
      (m + ts.count(k => targets.contains(k.key)), u + ts.count(k => !targets.contains(k.key)))
    }
    // Every task index of the stage exactly once: a duplicate or a stray index teaches nothing.
    val complete               = own.map(_.task).sorted == (0 until stage.tasks).toList
    val partial                = stage.ops.collect { case StageOp(op, OpMode.Partial) => op }.toSet
    val mine                   = stage.ops.map(_.op).toSet
    val rows: Map[Int, Double] =
      if !complete || context.exceeded then Map.empty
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
    StageFigures(rows, matched, unmatched, own.size.toLong)
