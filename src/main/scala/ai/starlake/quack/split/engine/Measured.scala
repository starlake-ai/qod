package ai.starlake.quack.split.engine

/** What one producing stage sent into an exchange (design: Phase 5, D6): its root `op` run in
  * `mode` in `tasks` tasks, the `rows` rows and `bytes` bytes (as DuckDB held them) its tasks sent,
  * and the chunk collections they opened for it, summed over the tasks (None when a task's node did
  * not say: an earlier qod-node). `extrapolated` when the stage had not finished: the figures are
  * what its answered tasks sent, scaled to its tasks, an estimate the unanswered tasks may not
  * follow (on skewed data the first tasks to answer can be the small ones), never a bound.
  */
final case class Observed(
    op: Int,
    mode: OpMode,
    tasks: Int,
    rows: Long,
    bytes: Long,
    collections: Option[Long] = None,
    extrapolated: Boolean = false
)

/** What a run measured of its plan, and what that teaches (design: Phase 5, D3, D6, D8). */
object Measured:

  /** One [[Observed]] per stage of `graph` that `state` holds every answer of, read from its first
    * output exchange (a CTE definition sends each of its exchanges the same rows); and for the
    * exchange `overrun` names, when its stage has not finished, what its answered tasks sent times
    * the stage's tasks over the tasks that answered, never less than they sent (the collections
    * rounded up, so a scaled exchange never teaches a width its answers would not), marked
    * `extrapolated`. The final stage feeds no exchange and is never observed.
    */
  def observed(graph: StageGraph, state: RunState, overrun: Option[Int]): List[Observed] =
    val rowsOf: Map[Int, Long] = state.sent.toList.groupMapReduce(_._1._1)(_._2)(_ + _)
    graph.stages.toList.flatMap { s =>
      overrun.filter(s.outputs.contains).orElse(s.outputs.headOption).flatMap { e =>
        val mode        = s.ops.find(_.op == s.root).fold(OpMode.Whole)(_.mode)
        val rows        = rowsOf.getOrElse(e, 0L)
        val bytes       = state.exchangeBytes.getOrElse(e, 0L)
        val collections = state.exchangeCollections.getOrElse(e, None)
        if state.complete(s.id) then Some(Observed(s.root, mode, s.tasks, rows, bytes, collections))
        else if overrun.contains(e) then
          val answered = (0 until s.tasks).count(t => state.done((s.id, t)))
          Option.when(answered > 0) {
            val scale = s.tasks.toDouble / answered
            Observed(
              s.root,
              mode,
              s.tasks,
              math.max(rows, (rows * scale).toLong),
              math.max(bytes, (bytes * scale).toLong),
              collections.map(c => math.max(c, math.ceil(c * scale).toLong)),
              extrapolated = true
            )
          }
        else None
      }
    }

  /** The rows of one DuckDB chunk (a vector), which an exchange must carry per chunk collection its
    * producers opened to teach their root's bytes per row (design: Phase 5, D3, the owner's final
    * width rule). What DuckDB holds counts a chunk per collection at its allocation, a whole vector
    * of rows on the collection's first row, whatever rows it then holds; qod-node opens one per
    * thread and partition a task sends to, and one more after each flush, and reports them. So an
    * exchange of fewer rows than its collections' chunks measures the allocation, not the rows'
    * width (TPC-DS q25 at SF1000: 166 rows from 8 tasks held 33 MB, about 200 KB a row); past them
    * a partly filled last chunk per collection at most doubles the width. Below it, with no count
    * or with a count of none, the plan keeps its type widths. Rows sent to another node much wider
    * than 2 KiB may teach no width: qod-node streams a collection once it holds 4 MiB, which can be
    * before it holds a chunk of such rows.
    */
  val RowsPerChunk: Int = 2048

  /** The corrections `observed` teaches over `sizes`, the sizes the run's plan assumed:
    *   - for an aggregate run as a partial, the rows its groups lie within ([[groupsWithin]]; from
    *     below only when its partials are extrapolated): where the sizes assume rows outside them
    *     and no root run whole measured the aggregate, a rows correction to the nearer end, over
    *     its base. The aggregates are bounded bottom-up, each over the sizes with the bounds below
    *     it in place;
    *   - for a root run whole or as a final, the rows of the operator they count ([[counted]]) over
    *     that operator's [[Sizes.base]] in those bounded sizes, with every such operator known at
    *     its observed rows; and its bytes per row, when its tasks said what chunk collections they
    *     opened and sent at least [[RowsPerChunk]] rows per collection, and any byte (a width of
    *     zero would replace one learned before);
    *   - for an aggregate run as a partial, its partials' rows over what the bounded sizes price
    *     them at before any learned factor ([[Sizes.pricedPartials]], counted once the aggregate's
    *     rows are corrected);
    *   - and every in-stage figure ([[InStage]]) not measured at an exchange, as rows over its base
    *     in those bounded sizes, when it teaches ([[teaching]]): its operator is measured whole at
    *     an exchange, or is a producing stage's root its tasks measured (`roots`, the figure the
    *     exchange would carry when the attempt observed none); or the operator its rows feed is
    *     measured at an exchange (in any mode: a partial's rows are bounded by what is measured
    *     below it) or as such a root, carries the facts' answer, or holds a figure that teaches,
    *     and so is the operator fed by every other operator of the facts with its signature, the
    *     figures settled at most [[MaxSettleRounds]] times. Else the figure is dropped, as if no
    *     task had reported it: the next plan would move that unmeasured operator by it, and an
    *     operator measured above would be taught over the move, the pair consistent at the top and
    *     wrong in between. An operator measured both in its tasks and at its exchange keeps the
    *     exchange's figure (D9), unless that figure is extrapolated from the tasks of an overrun
    *     that answered: its tasks' own count, which covers every task, is then the exact one, and
    *     the exchange teaches only its bytes per row. The in-stage figures are known like the
    *     exchanges', so each figure is taught relative to the measured rows below it (Markl et al.,
    *     VLDB 2005).
    *
    * Every figure is taught over the sizes the next plan of the shape reads back, so that plan
    * assumes what the run measured ([[Sizes]]).
    *
    * An observation or an in-stage figure of no row, or an observation of a partial that is not an
    * aggregate's, teaches nothing.
    */
  def corrections(facts: PlanFacts, sizes: Sizes, observed: List[Observed]): Map[Int, Correction] =
    corrections(facts, sizes, observed, Map.empty, Set.empty)

  /** [[corrections]] with `found`, what a run's tasks measured ([[InStage.measure]]): its figures,
    * and its producing stages' roots among them.
    */
  def corrections(
      facts: PlanFacts,
      sizes: Sizes,
      observed: List[Observed],
      found: InStage.Result
  ): Map[Int, Correction] =
    corrections(facts, sizes, observed, found.rows, found.roots)

  /** [[corrections]] with `inStage`, the rows a run's tasks measured, by facts operator, and no
    * producing stage's root among them.
    */
  def corrections(
      facts: PlanFacts,
      sizes: Sizes,
      observed: List[Observed],
      inStage: Map[Int, Double]
  ): Map[Int, Correction] =
    corrections(facts, sizes, observed, inStage, Set.empty)

  /** [[corrections]] with `inStage`, the rows a run's tasks measured, by facts operator, and
    * `roots`, the operators among them a producing stage's tasks measured as its root's counted
    * operator ([[InStage.Result.roots]]): each the figure its exchange would carry.
    */
  def corrections(
      facts: PlanFacts,
      sizes: Sizes,
      observed: List[Observed],
      inStage: Map[Int, Double],
      roots: Set[Int]
  ): Map[Int, Correction] =
    val seen   = observed.filter(o => o.rows > 0 && o.op >= 0 && o.op < facts.operators.size)
    val whole  = seen.filter(_.mode != OpMode.Partial)
    val valid  = inStage.filter((id, r) => r > 0 && id >= 0 && id < facts.operators.size)
    val taught = teaching(facts, valid.keySet, seen, roots)
    val kept   = valid.filter((id, _) => taught(id))
    // An exchange's figure extrapolated from an overrun's answered tasks yields its rows to the
    // exact count of the same operator's tasks.
    def yields(o: Observed) = o.extrapolated && kept.contains(counted(facts, o.op))
    val exchanged           =
      whole.filterNot(yields).map(o => counted(facts, o.op) -> o.rows.toDouble).toMap
    // An operator measured in a task and at its exchange keeps the exchange's figure (D9).
    val inside     = kept.filter((id, _) => !exchanged.contains(id))
    val measured   = inside ++ exchanged
    val known      = sizes.withKnown(measured)
    val aggregates = seen
      .filter(_.mode == OpMode.Partial)
      .flatMap { o =>
        val op = facts.op(o.op)
        (op.body, op.children.headOption) match
          case (a: OpBody.Aggregate, Some(child)) => Some((o, a, child))
          case _                                  => None
      }
      .sortBy(_._1.op)
    // Bottom-up (ids are post-order): each aggregate's bound over the sizes with the bounds below
    // it in place, as the next plan reads them.
    val (within, bounds) = aggregates.foldLeft((known, Map.empty[Int, Correction])) {
      case ((at, taught), (o, a, _)) =>
        val (lo, hi) = groupsWithin(a, o)
        val assumed  = at.rows(o.op)
        if measured.contains(o.op) || (assumed >= lo && assumed <= hi) then (at, taught)
        else
          val bound = Map(
            o.op -> Correction(rows = Some(math.min(math.max(assumed, lo), hi) / at.base(o.op)))
          )
          (at.copy(corrections = Correction.merge(at.corrections, bound)), taught ++ bound)
    }
    // Rows measured whole, over the sizes so bounded: the next plan bounds the aggregates below.
    val rows = whole.flatMap { o =>
      val c     = counted(facts, o.op)
      val chunk = o.collections.exists(n => n > 0 && o.rows >= n * RowsPerChunk)
      val width = Option.when(o.bytes > 0 && chunk)(o.bytes.toDouble / o.rows)
      Option.unless(yields(o))(c -> Correction(rows = Some(o.rows / within.base(c)))).toList ++
        width.map(w => o.op -> Correction(rowBytes = Some(w))).toList
    }
    val partials = aggregates.map { (o, _, child) =>
      o.op -> Correction(partial = Some(o.rows / within.pricedPartials(o.op, child, o.tasks)))
    }
    val insideRows =
      inside.toList.map((id, r) => id -> Correction(rows = Some(r / within.base(id))))
    (rows ++ insideRows ++ bounds ++ partials).foldLeft(Map.empty[Int, Correction]) {
      case (acc, (id, c)) => Correction.merge(acc, Map(id -> c))
    }

  /** The rows aggregate `a` outputs, as its partials `o` prove them: `o.rows` rows from `o.tasks`
    * tasks, each task sending one row per group it holds. Its partials group by every group, its
    * finest grouping (a grouping-sets aggregate's too: its final makes its sets). So the finest
    * groups number at least `o.rows / o.tasks` (no task holds more than every group) and at most
    * `o.rows` (each group is in some task's partials). A plain aggregate outputs its finest groups.
    * A grouping-sets aggregate outputs each set's groups, each set at most the finest: at most
    * `o.rows` times its sets; and at least the finest groups when one of its sets is the finest
    * grouping (a ROLLUP or a CUBE), else no fewer than one row, since sets that leave out different
    * groups can hold far fewer rows than the finest groups (100 values of g and 100 of x make up to
    * 10,000 groups of (g, x), and 200 rows for GROUPING SETS ((g), (x))).
    *
    * The partials of an aggregate holding a DISTINCT call deduplicate its column
    * ([[Search.dedupArgument]]): a task sends a row per group and value, so they bound its groups
    * from above only, the least being one row.
    *
    * Partials `extrapolated` from the tasks that answered bound the groups from below only: the
    * least, `o.rows / o.tasks`, is then at most the mean of the answered tasks' partials (`a` of
    * `t` tasks sent `r` rows, scaled to `r * t / a`, rounded down), so at most the largest of them,
    * groups that all exist; but the unanswered tasks may hold groups the answered ones did not, so
    * the scaled rows set no upper bound.
    */
  private def groupsWithin(a: OpBody.Aggregate, o: Observed): (Double, Double) =
    val sent     = o.rows.toDouble
    val least    = if a.aggregates.exists(_.distinct) then 1.0 else sent / math.max(o.tasks, 1)
    val (lo, hi) =
      if !a.rolled then (least, sent)
      else
        val finest = a.sets.exists(_.toSet == a.groups.indices.toSet)
        (if finest then least else 1.0, sent * a.sets.size)
    (lo, if o.extrapolated then Double.PositiveInfinity else hi)

  /** The most rounds [[teaching]] settles the figures in. Each round past the first drops only
    * figures whose twin's feeding went with a figure the round before dropped, one signature hop a
    * round, so real plans settle in two or three; the bound keeps a crafted cascade from costing a
    * pass over the facts per figure on the teaching and re-planning paths, which nothing else
    * bounds. A set that has not settled by then teaches only the figures that need no feeding.
    */
  val MaxSettleRounds: Int = 8

  /** The in-stage figures among `figures` that teach. One whose operator is measured whole at an
    * exchange, by an observation among `seen` or as a producing stage's root among `roots` (the
    * figure its exchange would carry), always does, as an exchange figure would; an operator
    * observed only as a partial is not, as its exchange carried partials, not its rows. Any other
    * teaches when the operator its rows feed is measured at an exchange (in any mode), carries the
    * answer, or holds a figure that teaches ([[Feeding]]), and when every operator of the facts
    * with its [[OperatorSignature]] is fed the same way, since what is learned of one is read back
    * by all ([[LearnedSizes.of]]): else the next plan would move that operator by this figure, and
    * an operator measured above it would be taught over the move. A figure dropped so feeds
    * nothing: the figures are settled again until none drops, the largest set that holds the rule,
    * so whatever order they come in; past [[MaxSettleRounds]] only those measured whole teach.
    */
  private def teaching(
      facts: PlanFacts,
      figures: Set[Int],
      seen: List[Observed],
      roots: Set[Int]
  ): Set[Int] =
    val standing = roots.filter(figures)
    val whole    =
      seen.filter(_.mode != OpMode.Partial).map(o => counted(facts, o.op)).toSet ++ standing
    val feeding = Feeding(facts, seen.map(o => counted(facts, o.op)).toSet ++ standing)
    val signs   = OperatorSignature.of(facts)
    val signed  = facts.operators.indices.groupBy(signs)
    @scala.annotation.tailrec
    def settle(teach: Set[Int], round: Int): Set[Int] =
      val fed  = feeding.fed(teach)
      val next = teach.filter(id => whole(id) || signed(signs(id)).forall(fed))
      if next == teach then teach
      else if round >= MaxSettleRounds then figures.filter(whole)
      else settle(next, round + 1)
    settle(figures, 1)

  /** Whether an in-stage figure of a facts operator is fed: whether the operator its rows feed is
    * in `measured` (counted at an exchange, in any mode), carries the facts' answer, or holds one
    * of the figures that teach and is fed by the same rule. The operator its rows feed is its
    * parent, past any that passes its input's rows on: a projection, an order or a window
    * ([[counted]]), or a materialized CTE above its body. A CTE's definition feeds every one of its
    * reads instead, and is fed only when each is measured or fed. The operator carrying the answer
    * is the root, or the one below it past operators that pass their rows on and none of them
    * measured. No operator of a share's compensation is fed: its root, which hangs from no parent,
    * feeds the part of the statement it replaces, and judging it there is left out, a conservative
    * choice that drops its figures whole. All but the figures is read once ([[fed]] alone depends
    * on them). Every dependency of an operator is an operator of a higher id (parents follow their
    * children, a CTE's reads its definition), so each answer is decided from the root down, once
    * per operator.
    */
  private final case class Feeding(facts: PlanFacts, measured: Set[Int]):
    private val ops    = facts.operators
    private val parent = ops.flatMap(o => o.children.map(_ -> o.id)).toMap
    private val reads  = ops
      .flatMap(o =>
        o.body match
          case OpBody.CteRef(cte) => Some(cte -> o.id)
          case _                  => None
      )
      .groupMap(_._1)(_._2)
    private val ctes = ops.flatMap(o =>
      o.body match
        case OpBody.MaterializedCte(cte) => Some(cte)
        case _                           => None
    ) ++ facts.shares.map(_.cteId)
    private val definitions =
      ctes.flatMap(c => facts.cteDefinition(c).map(_ -> reads.getOrElse(c, Vector.empty))).toMap
    // Every operator of a share's compensation: its root and what lies under it.
    private val compensated =
      val found = scala.collection.mutable.Set.empty[Int]
      @scala.annotation.tailrec
      def under(pending: List[Int]): Unit = pending match
        case Nil        => ()
        case id :: more =>
          under(if found.add(id) then facts.op(id).children ++ more else more)
      under(facts.shares.flatMap(_.consumers.map(_.replacement)))
      found.toSet

    // `p` passes on the rows of its child `child`.
    private def passes(p: Int, child: Int): Boolean =
      facts.op(p).body match
        case _: OpBody.MaterializedCte => facts.op(p).children.indexOf(child) == 1
        case _                         => counted(facts, p) != p

    // Whether each operator carries the answer, from the root down: a parent's comes first.
    private val answers: Vector[Boolean] =
      val carries = Array.fill(ops.size)(false)
      ops.indices.reverseIterator.foreach { id =>
        carries(id) = !definitions.contains(id) && (parent.get(id) match
          case None    => true
          case Some(p) => !measured(p) && passes(p, id) && carries(p))
      }
      carries.toVector

    /** Which operators are fed when `figures` teach. */
    def fed(figures: Set[Int]): Int => Boolean =
      val memo                  = scala.collection.mutable.HashMap.empty[Int, Boolean]
      def fed(id: Int): Boolean =
        memo.get(id) match
          case Some(f) => f
          case None    =>
            // A cycle, which checked facts cannot hold, feeds nothing.
            memo(id) = false
            val f = definitions.get(id) match
              case _ if compensated(id) => false
              case Some(rs)             => rs.nonEmpty && rs.forall(r => measured(r) || fed(r))
              case None                 =>
                parent.get(id) match
                  case None                     => true
                  case Some(p) if measured(p)   => true
                  case Some(p) if passes(p, id) => fed(p)
                  case Some(p)                  => answers(p) || (figures(p) && fed(p))
            memo(id) = f
            f
      ops.indices.reverseIterator.foreach(fed)
      fed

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
