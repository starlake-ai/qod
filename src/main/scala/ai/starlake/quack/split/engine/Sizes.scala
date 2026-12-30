package ai.starlake.quack.split.engine

/** What runs measured of one operator, as factors over what the plan assumed (design: Phase 5,
  * learned sizes, D3; the adjustments of LEO, Stillger, Lohman, Markl and Kandil, VLDB 2001).
  * `rows`: its output rows over the rows the plan assumed from its inputs ([[Sizes.base]]); for an
  * aggregate whose partials a run measured, and whose rows the plan assumed outside the groups they
  * prove, the factor that brings them to the nearer bound ([[Measured.corrections]]). `partial`: an
  * aggregate's partial rows over what the plan prices for them before any learned factor
  * ([[Sizes.pricedPartials]]), its rows so bounded. `rowBytes`: its bytes per row as DuckDB held
  * them in an exchange of at least a chunk per collection its producers opened
  * ([[Measured.RowsPerChunk]]). None: not measured.
  */
final case class Correction(
    rows: Option[Double] = None,
    partial: Option[Double] = None,
    rowBytes: Option[Double] = None
):

  /** This correction with each figure `later` holds in place of its own: the latest measurement of
    * each figure wins.
    */
  def updated(later: Correction): Correction =
    Correction(
      later.rows.orElse(rows),
      later.partial.orElse(partial),
      later.rowBytes.orElse(rowBytes)
    )

object Correction:

  /** `earlier` with each of `later`'s corrections over it, figure by figure
    * ([[Correction.updated]]).
    */
  def merge[K](earlier: Map[K, Correction], later: Map[K, Correction]): Map[K, Correction] =
    later.foldLeft(earlier) { case (acc, (k, c)) =>
      acc.updated(k, acc.get(k).fold(c)(_.updated(c)))
    }

/** The rows the planner assumes each operator of `facts` outputs (design: Phase 5, D1): DuckDB's
  * estimate scaled bottom-up by what is known below it, then by the operator's own correction.
  *   - `kept`: by get, the share of its files the plan's key ranges keep ([[Sizes.keptShares]]);
  *   - `corrections`: by operator, what runs of the statement's shape measured ([[Correction]]);
  *   - `known`: by operator, rows a run measured, taken as they are where they were measured
  *     ([[withKnown]]); rows measured over a narrowed read reach its key range's join as the factor
  *     they measured;
  *   - `keptUntil`: by get, the join its key range stops at ([[Sizes.keptUntil]]): there its share,
  *     and the rows measured over it, are read as if it kept every file.
  *
  * A get's kept share scales the get and the operators between it and its `keptUntil` join (all of
  * them above it when it has none), and stops there (owner decision 5, as amended): its range drops
  * only rows that join drops anyway, and DuckDB's estimate of the join counts them. At that join
  * both inputs are read from these sizes with the shares stopping there taken out, as if their gets
  * kept every file. A correction still reaches the join and above. Rows measured at such a get or
  * between it and its join stand where they were measured, and reach the join as the factor they
  * measured: their rows over their base with the share, times their base without it. So what a run
  * teaches ([[Measured.corrections]], over these sizes with its measured rows known) is what the
  * next plan with the same shares assumes back.
  *
  * With no kept share and no correction every operator's rows are DuckDB's estimate, counted as at
  * least one row and at most [[Sizes.MaxRows]]: each cap below is the larger of its bound and the
  * estimate, and a set operation scales its estimate by one exact ratio. Operator ids are
  * post-order and a CTE's definition comes before its references, so one pass in id order sees
  * every input first; an input not seen yet counts as its estimate.
  */
final case class Sizes(
    facts: PlanFacts,
    kept: Map[Int, Double] = Map.empty,
    corrections: Map[Int, Correction] = Map.empty,
    known: Map[Int, Double] = Map.empty,
    keptUntil: Map[Int, Int] = Map.empty
):
  import Sizes.bounded

  /** DuckDB's estimate of `id`'s rows, at least one and at most [[Sizes.MaxRows]]: an estimate past
    * it would make its operator's factor under one and move what is above it with nothing learned.
    */
  private def est(id: Int): Double =
    math.min(math.max(facts.op(id).estimate, 1L).toDouble, Sizes.MaxRows)

  /** Each operator's base (its rows before its own correction) and its rows, by id. Every pass a
    * join's stopped shares need ([[pass]]) runs here, so nothing is computed past this value.
    */
  private lazy val computed: (Array[Double], Array[Double]) =
    val passes = scala.collection.mutable.Map[Set[Int], (Array[Double], Array[Double])]()
    def memo(removed: Set[Int], factors: Map[Int, Double]): (Array[Double], Array[Double]) =
      passes.get(removed) match
        case Some(found) => found
        case None        =>
          val found = pass(removed, factors, memo)
          passes(removed) = found
          found
    memo(Set.empty, Map.empty)

  /** Each operator's base and rows, by id, with the shares of the gets in `removed` taken out:
    * these sizes as `copy(kept = kept -- removed, keptUntil = keptUntil -- removed)` gives them,
    * but that rows measured at a get of `removed`, or between it and its join, counted the narrowed
    * read: such an operator's rows are its base here times its figure in `factors`, the rows it
    * measured over its base with the share kept. A join where kept shares stop reads its inputs
    * from `others(removed ++ stopping, measured)`, `measured` holding each known operator of a
    * smaller id than the join's at its rows over its base in this pass, unless `factors` holds it
    * already (measured where a share this pass takes out was kept). Those below the join are the
    * figures the next pass needs; the others are harmless, since a pass reads a figure only for an
    * operator on a narrowed path, and such an operator lies below the join that takes its share
    * out: below this one, or below one before, whose figure `factors` keeps. An operator's figure
    * is so taken at the join that takes its share out, which every pass reaches after the operator,
    * and the pass memoized for a set of shares holds the same figures whichever join asked for it
    * first.
    */
  private def pass(
      removed: Set[Int],
      factors: Map[Int, Double],
      others: (Set[Int], Map[Int, Double]) => (Array[Double], Array[Double])
  ): (Array[Double], Array[Double]) =
    val n                       = facts.operators.size
    val base                    = new Array[Double](n)
    val out                     = new Array[Double](n)
    def rowsOf(id: Int): Double = if out(id) > 0 then out(id) else est(id)
    def factor(id: Int): Double = rowsOf(id) / est(id)
    // By operator, the gets of `removed` it reads whose join is above it: its measured rows, if
    // any, counted their narrowed reads, and it is read at the factor they measured.
    val narrowedBelow                       = Array.fill(n)(Set.empty[Int])
    def readsNarrowed(op: FactOp): Set[Int] =
      if removed.isEmpty then Set.empty
      else
        val inputs = op.body match
          case OpBody.CteRef(cteId) => facts.cteDefinition(cteId).toList
          case _                    => op.children
        (inputs.flatMap(narrowedBelow(_)).toSet ++ Option.when(removed(op.id))(op.id))
          .filterNot(get => keptUntil.get(get).contains(op.id))
    def joined(op: FactOp, joinType: String, e: Double): Double =
      // The gets whose kept share stops at this join: its inputs are read without their shares.
      val stopping = keptUntil.collect {
        case (get, join) if join == op.id && kept.contains(get) && !removed(get) => get
      }.toSet
      val full = Option.when(stopping.nonEmpty) {
        // Every known operator of a smaller id, at its rows over its base here, with the stopping
        // shares kept; one this pass reads narrowed keeps the factor it was given. Those below
        // this join are what the next pass reads; it never reads the others (see `pass`).
        val measured = known.keysIterator
          .filter(id => id >= 0 && id < op.id)
          .map(id => id -> out(id) / base(id))
          .toMap
        others(removed ++ stopping, measured ++ factors)._2
      }
      def in(id: Int): Double       = full.fold(rowsOf(id))(_(id))
      def inFactor(id: Int): Double = in(id) / est(id)
      val l                         = op.children(0)
      val r                         = op.children(1)
      val inner = math.min(e * inFactor(l) * inFactor(r), math.max(in(l) * in(r), e))
      joinType match
        case "semi" | "anti" | "mark" | "single" => math.min(e * inFactor(l), math.max(in(l), e))
        case "right_semi" | "right_anti"         => math.min(e * inFactor(r), math.max(in(r), e))
        case "left"  => math.max(inner, math.min(in(l), e * inFactor(l)))
        case "right" => math.max(inner, math.min(in(r), e * inFactor(r)))
        case "full"  =>
          math.max(
            inner,
            math.min(math.max(in(l), in(r)), e * math.max(inFactor(l), inFactor(r)))
          )
        case _ => inner
    def grouped(op: FactOp, e: Double): Double =
      op.children.headOption.fold(e) { c =>
        if CostModel.groupsUnknown(e, est(c)) then e * factor(c) else math.min(e, rowsOf(c))
      }
    // A limit or a top-n: its estimate scaled by its input's factor, at most the larger of its
    // count and its estimate; and never under the rows its input holds past its offset, up to its
    // estimate: an input that holds its count makes it output its count, however far the input's
    // factor falls. With nothing learned that floor is at most the estimate, which stands as it is.
    def capped(op: FactOp, e: Double, limit: Double, offset: Double): Double =
      op.children.headOption.fold(e) { c =>
        math.max(math.min(e * factor(c), math.max(limit, e)), math.min(e, rowsOf(c) - offset))
      }
    facts.operators.foreach { op =>
      val e = est(op.id)
      val b = op.body match
        case _: OpBody.Get => e * (if removed(op.id) then 1.0 else kept.getOrElse(op.id, 1.0))
        case OpBody.Join(t, _, _, _)                  => joined(op, t, e)
        case OpBody.DelimJoin(t, _, _, _, _)          => joined(op, t, e)
        case OpBody.AnyJoin(t, _)                     => joined(op, t, e)
        case OpBody.CrossProduct                      => joined(op, "inner", e)
        case _: OpBody.Aggregate | _: OpBody.Distinct => grouped(op, e)
        case OpBody.TopN(_, limit, offset) => capped(op, e, limit.toDouble, offset.toDouble)
        // A limit with no count (an OFFSET alone) caps nothing: it passes rows through.
        case OpBody.Limit(Some(limit), offset) =>
          capped(op, e, limit.toDouble, offset.getOrElse(0L).toDouble)
        case OpBody.SetOperation(_, _) if op.children.nonEmpty =>
          // The ratio first: e times the summed rows, then divided, can round off e.
          e * (op.children.map(rowsOf).sum / op.children.map(est).sum)
        case OpBody.CteRef(cteId) => facts.cteDefinition(cteId).fold(e)(d => e * factor(d))
        case OpBody.MaterializedCte(_) if op.children.size > 1 => e * factor(op.children(1))
        case _ => op.children.headOption.fold(e)(c => e * factor(c))
      base(op.id) = bounded(b)
      narrowedBelow(op.id) = readsNarrowed(op)
      // The correction is over the base as reported, which a run's measurement is taught against.
      val corrected = base(op.id) * corrections.get(op.id).flatMap(_.rows).getOrElse(1.0)
      // Measured over a narrowed read this pass reads whole: the factor it measured, over its base
      // here (both bases at least one row, so a share of zero needs no case of its own).
      out(op.id) = bounded(
        if narrowedBelow(op.id).isEmpty then known.getOrElse(op.id, corrected)
        else factors.get(op.id).fold(corrected)(base(op.id) * _)
      )
    }
    (base, out)

  /** The rows `op` outputs as assumed from its inputs, before its own correction. */
  def base(op: Int): Double = computed._1(op)

  /** The rows `op` outputs, as the plan assumes them. */
  def rows(op: Int): Double = computed._2(op)

  /** The bytes per row a run measured of `op`, which the search prices its bytes with in place of
    * its columns' type widths. None when no run measured it.
    */
  def rowBytes(op: Int): Option[Double] =
    corrections.get(op).flatMap(_.rowBytes).filter(b => b > 0 && !b.isInfinite)

  /** Whether a run measured the partials of aggregate `op` (a [[Correction.partial]] factor). */
  def partialLearned(op: Int): Boolean = corrections.get(op).exists(_.partial.isDefined)

  /** The rows the partials of aggregate `op` over its input `child` send from `tasks` tasks:
    * [[pricedPartials]] times the learned partial factor, never past the input's rows.
    */
  def partialRows(op: Int, child: Int, tasks: Int): Double =
    val factor = corrections.get(op).flatMap(_.partial).getOrElse(1.0)
    bounded(math.min(rows(child), pricedPartials(op, child, tasks) * factor))

  /** The rows the partials of aggregate `op` over its input `child` send from `tasks` tasks, as
    * priced before any learned partial factor. Its groups are counted when DuckDB's estimate counts
    * them ([[CostModel.groupsUnknown]] false on `op`'s and `child`'s estimates, never on sizes a
    * key range or a correction scaled) or when a run measured them (`op` known, or its rows
    * corrected): then each task sends at most its rows and at most the groups. Otherwise the groups
    * are DuckDB's guess and the partials are priced at their expected rows
    * ([[CostModel.expectedPartialRows]]) of the assumed groups and input, without deciding again on
    * those scaled sizes.
    *
    * A grouping-sets aggregate none of whose sets is its finest grouping (`holdsFinest`) is never
    * counted so: its rows count its sets' groups, never its finest grouping's, the only grouping
    * its gathered partials send (100 values of g and 100 of x make 200 rows for GROUPING SETS ((g),
    * (x)), and up to 10,000 finest groups per task). Its partials are priced as groups nothing
    * counts, the input as the most; hashed partials are priced from these
    * ([[CostModel.setPartialRows]]).
    */
  def pricedPartials(op: Int, child: Int, tasks: Int): Double =
    val finestUncounted = facts.op(op).body match
      case a: OpBody.Aggregate => a.rolled && !a.holdsFinest
      case _                   => false
    val counted = !CostModel.groupsUnknown(est(op), est(child)) || known.contains(op) ||
      corrections.get(op).exists(_.rows.isDefined)
    bounded(
      if finestUncounted then CostModel.expectedPartialRows(rows(child), rows(child), tasks)
      else if counted then math.min(rows(child), rows(op) * tasks)
      else CostModel.expectedPartialRows(rows(op), rows(child), tasks)
    )

  /** These sizes with `measured` rows taken as they are where they were measured; over a narrowed
    * read, its key range's join reads them as the factor they measured.
    */
  def withKnown(measured: Map[Int, Double]): Sizes = copy(known = known ++ measured)

object Sizes:

  /** The most rows any operator is assumed to output: keeps every product finite. */
  val MaxRows: Double = 1e18

  private def bounded(x: Double): Double =
    if x.isNaN || x < 1 then 1.0 else math.min(x, MaxRows)

  /** By get, the join its key range stops at ([[KeyAsk.join]]): of the asks `ranges` answers (by
    * position in `asks`, as [[KeyRangeSql.read]] answers), each get's lowest join, the smallest id
    * (ids are post-order, and every join of a get's asks lies on its way to the root). There the
    * get's share stops, and rows measured over its narrowed read reach it as the factor they
    * measured ([[Sizes]]).
    */
  def keptUntil(asks: List[KeyAsk], ranges: Map[Int, KeyRange]): Map[Int, Int] =
    asks.zipWithIndex
      .collect { case (ask, i) if ranges.contains(i) => ask.fact -> ask.join }
      .groupMapReduce(_._1)(_._2)(math.min)

  /** By get, the share of its files `narrowed` keeps of what `measured` keeps (the bytes of its
    * narrowed files over those of its measured files, [[Leaf.fileBytes]]), for each get the key
    * ranges narrowed; none for a get they did not, nor for one measured at no byte.
    */
  def keptShares(measured: Leaves, narrowed: Leaves): Map[Int, Double] =
    narrowed.byOp.collect {
      case (op, leaf)
          if measured.byOp.get(op).exists(m => m.fileBytes > 0 && leaf.fileBytes < m.fileBytes) =>
        op -> leaf.fileBytes.toDouble / measured.byOp(op).fileBytes
    }
