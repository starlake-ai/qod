package ai.starlake.quack.split.engine

/** What one producing stage sent into an exchange (design: Phase 5, D6): its root `op` run in
  * `mode` in `tasks` tasks, and the `rows` rows and `bytes` bytes (as DuckDB held them) its tasks
  * sent.
  */
final case class Observed(op: Int, mode: OpMode, tasks: Int, rows: Long, bytes: Long)

/** What a run measured of its plan, and what that teaches (design: Phase 5, D3, D6, D8). */
object Measured:

  /** One [[Observed]] per stage of `graph` that `state` holds every answer of, read from its first
    * output exchange (a CTE definition sends each of its exchanges the same rows); and for the
    * exchange `overrun` names, when its stage has not finished, what its answered tasks sent times
    * the stage's tasks over the tasks that answered, never less than they sent. The final stage
    * feeds no exchange and is never observed.
    */
  def observed(graph: StageGraph, state: RunState, overrun: Option[Int]): List[Observed] =
    val rowsOf: Map[Int, Long] = state.sent.toList.groupMapReduce(_._1._1)(_._2)(_ + _)
    graph.stages.toList.flatMap { s =>
      overrun.filter(s.outputs.contains).orElse(s.outputs.headOption).flatMap { e =>
        val mode  = s.ops.find(_.op == s.root).fold(OpMode.Whole)(_.mode)
        val rows  = rowsOf.getOrElse(e, 0L)
        val bytes = state.exchangeBytes.getOrElse(e, 0L)
        if state.complete(s.id) then Some(Observed(s.root, mode, s.tasks, rows, bytes))
        else if overrun.contains(e) then
          val answered = (0 until s.tasks).count(t => state.done((s.id, t)))
          Option.when(answered > 0) {
            val scale = s.tasks.toDouble / answered
            Observed(
              s.root,
              mode,
              s.tasks,
              math.max(rows, (rows * scale).toLong),
              math.max(bytes, (bytes * scale).toLong)
            )
          }
        else None
      }
    }

  /** The corrections `observed` teaches over `sizes`, the sizes the run's plan assumed: for a root
    * run whole or as a final, its bytes per row when it measured any byte (a width of zero would
    * replace one learned before), and the rows of the operator they count ([[counted]]) over that
    * operator's [[Sizes.base]], with every such operator known at its observed rows; for an
    * aggregate run as a partial, its rows over what the sizes price them at before any learned
    * factor ([[Sizes.pricedPartials]], its groups and input as known). An observation of no row, or
    * of a partial that is not an aggregate's, teaches nothing.
    */
  def corrections(facts: PlanFacts, sizes: Sizes, observed: List[Observed]): Map[Int, Correction] =
    val seen  = observed.filter(o => o.rows > 0 && o.op >= 0 && o.op < facts.operators.size)
    val whole = seen.filter(_.mode != OpMode.Partial)
    val known = sizes.withKnown(whole.map(o => counted(facts, o.op) -> o.rows.toDouble).toMap)
    val rows  = whole.flatMap { o =>
      val c     = counted(facts, o.op)
      val width = Option.when(o.bytes > 0)(o.bytes.toDouble / o.rows)
      (c -> Correction(rows = Some(o.rows / known.base(c)))) ::
        width.map(w => o.op -> Correction(rowBytes = Some(w))).toList
    }
    val partials = seen.filter(_.mode == OpMode.Partial).flatMap { o =>
      val op = facts.op(o.op)
      (op.body, op.children.headOption) match
        case (_: OpBody.Aggregate, Some(child)) =>
          val priced = known.pricedPartials(o.op, child, o.tasks)
          Some(o.op -> Correction(partial = Some(o.rows / priced)))
        case _ => None
    }
    (rows ++ partials).foldLeft(Map.empty[Int, Correction]) { case (acc, (id, c)) =>
      Correction.merge(acc, Map(id -> c))
    }

  /** The operator whose rows are `op`'s (design: Phase 5, D6; owner decision 8): `op`, or, below a
    * projection, an order or a window (each keeps its input's rows), the first operator that is
    * none of them. A run measures the root it moved; the rows it counted are that operator's.
    */
  @scala.annotation.tailrec
  private[engine] def counted(facts: PlanFacts, op: Int): Int =
    val o = facts.op(op)
    o.body match
      case OpBody.Projection | _: OpBody.Order | _: OpBody.Window if o.children.size == 1 =>
        counted(facts, o.children.head)
      case _ => op

  /** Whether `next` moves the root that fed exchange `overrun` of `previous`, in the same mode, by
    * the same exchange kind: a second attempt on it would repeat the move the first ended on.
    */
  def sameMove(previous: StageGraph, next: StageGraph, overrun: Int): Boolean =
    val e                                = previous.exchange(overrun)
    val from                             = previous.stage(e.from)
    def modeOf(s: Stage): Option[OpMode] = s.ops.find(_.op == s.root).map(_.mode)
    next.exchanges.exists { x =>
      val s = next.stage(x.from)
      x.kind == e.kind && s.root == from.root && modeOf(s) == modeOf(from)
    }
