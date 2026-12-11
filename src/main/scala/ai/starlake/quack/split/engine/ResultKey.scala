package ai.starlake.quack.split.engine

import ai.starlake.sql.IdentifierFold
import java.util.Locale

/** What an operator computes, keyed alike over the planner's tree and a stage task's reported tree
  * (design: in-stage learning, section 5; D6). Regions of inner joins, cross products and filters
  * key by the multiset of their leaves, so a join order DuckDB chose differently in a task keys the
  * same (the leaf-set view of join enumeration, Selinger et al., SIGMOD 1979; matching measured
  * subexpressions to the optimizer's, as LEO does, Stillger et al., VLDB 2001). This holds as long
  * as both optimizers place a predicate at the lowest operator holding every leaf it reads, which
  * filter pushdown does in the facts' optimizers and the task's alike. Keys hold the statement's
  * constants only through its facts ids: both trees come from one statement.
  *
  * The rules, one function each way ([[ofFacts]], [[ofTask]]):
  *   - A get is the region of itself (`Get(id)`, its facts id). A filter, an inner join and a cross
  *     product are the region of their children's leaves: a region child's own, any other child's
  *     key as one leaf (a filter over an aggregate is the region of that aggregate, apart from it).
  *   - A join other than inner is `Join(kind, left, right)`, its kind and sides normalized by
  *     [[joinKind]] and a full join's sides in a canonical order; any other type has no key.
  *   - An aggregate and a distinct are `Aggregate(groups, max(1, sets), child)`, a distinct
  *     counting its `on` keys, or its output columns when it has none.
  *   - A limit and a top-n are `Limit(limit, offset, child)` and `TopN(limit, offset, child)` (an
  *     unset limit -1, an unset offset 0).
  *   - A union all is `UnionAll(children)`, a child that is itself a union all flattened into it
  *     (DuckDB plans an n-ary union as nested binary ones); any other set operation has no key.
  *   - A projection, an order and a window keep their input's rows, and a materialized CTE answers
  *     its body: each takes its child's key and is never a target. So does a CTE reference, which
  *     takes its definition's key: it answers its definition's rows, so the definition's own
  *     operator is the key's target.
  *   - An operator with no key makes every operator above it keyless.
  *
  * The target of a key is its topmost operator that is not pass-through, when every such operator
  * of the key lies on one chain; else the key has none (D6). Only targets are matched and taught.
  */
enum ResultKey:
  case Get(op: Int)
  case Region(leaves: Map[ResultKey, Int])
  case Join(kind: String, left: ResultKey, right: ResultKey)
  case Aggregate(groups: Int, sets: Int, child: ResultKey)
  case Limit(limit: Long, offset: Long, child: ResultKey)
  case TopN(limit: Long, offset: Long, child: ResultKey)
  case UnionAll(children: List[ResultKey])

/** A keyed facts operator: its key, and whether its figure is read there (its key's target, D6). */
final case class Keyed(key: ResultKey, target: Boolean)

/** A task's keyed operator: its key; whether it is the key's target (an exchange input never is);
  * whether its subtree reads a split input (a get read by a cut, or the input of a hash or range
  * exchange), so the stage's figure is the sum of its tasks'; whether its rows may teach (not an
  * exchange input, no dynamic filter from outside its subtree on any operator of it, no early limit
  * above it, not on the probe side of a join whose empty build side ended it, not streamed in the
  * final stage); and whether it is an exchange input.
  */
final case class TaskKeyed(
    key: ResultKey,
    target: Boolean,
    split: Boolean,
    teaches: Boolean,
    input: Boolean
)

object ResultKey:

  /** A join type, as DuckDB names it in a task's report (`EnumUtil`, upper case) or as the facts
    * name it (lower case, `full` for DuckDB's `OUTER`), normalized once for both trees: its kind
    * and whether its sides read swapped. A type with no key (single, any other) is None.
    */
  def joinKind(joinType: String): Option[(String, Boolean)] =
    joinType.toUpperCase(Locale.ROOT) match
      case "INNER"          => Some("inner" -> false)
      case "LEFT"           => Some("left" -> false)
      case "RIGHT"          => Some("left" -> true)
      case "OUTER" | "FULL" => Some("full" -> false)
      case "SEMI"           => Some("semi" -> false)
      case "RIGHT_SEMI"     => Some("semi" -> true)
      case "ANTI"           => Some("anti" -> false)
      case "RIGHT_ANTI"     => Some("anti" -> true)
      case "MARK"           => Some("mark" -> false)
      case _                => None

  /** The join types DuckDB 2.0.1 ends on an empty build side (`PhysicalJoin::
    * EmptyResultIfRHSIsEmpty`): their probe side stops at its first chunk, or never runs.
    */
  private val EmptiedByEmptyBuild = Set("INNER", "RIGHT", "SEMI", "RIGHT_SEMI", "RIGHT_ANTI")

  /** A child's leaves within a region: a region child's own, else its key as one leaf. */
  private def leavesOf(k: ResultKey): Map[ResultKey, Int] = k match
    case Region(ls) => ls
    case other      => Map(other -> 1)

  private def region(children: List[ResultKey]): ResultKey =
    Region(children.flatMap(leavesOf).groupMapReduce(_._1)(_._2)(_ + _))

  private def unionAll(children: List[ResultKey]): ResultKey =
    UnionAll(children.flatMap {
      case UnionAll(cs) => cs
      case k            => List(k)
    })

  /** A key as text whatever the order its regions were built in: a full join's sides are ordered by
    * it.
    */
  private def canonical(k: ResultKey): String = k match
    case Get(op)    => s"g$op"
    case Region(ls) =>
      ls.toList.map((l, n) => s"${canonical(l)}*$n").sorted.mkString("r(", ",", ")")
    case Join(kind, l, r)   => s"j:$kind(${canonical(l)},${canonical(r)})"
    case Aggregate(g, s, c) => s"a:$g:$s(${canonical(c)})"
    case Limit(l, o, c)     => s"l:$l:$o(${canonical(c)})"
    case TopN(l, o, c)      => s"t:$l:$o(${canonical(c)})"
    case UnionAll(cs)       => cs.map(canonical).mkString("u(", ",", ")")

  /** A join's key from its type and its two children's keys, in the tree's order. */
  private def joined(joinType: String, a: ResultKey, b: ResultKey): Option[ResultKey] =
    joinKind(joinType).map {
      case ("inner", _)    => region(List(a, b))
      case (kind, swapped) =>
        val (l, r) = if swapped then (b, a) else (a, b)
        if kind == "full" && canonical(l) > canonical(r) then Join(kind, r, l) else Join(kind, l, r)
    }

  /** A key per facts operator that has one, and whether it is its key's target (D6). Ids are
    * post-order and a CTE's definition comes before its references ([[PlanFacts.check]]), so one
    * pass in id order sees every child first.
    */
  def ofFacts(facts: PlanFacts): Map[Int, Keyed] =
    val n                                  = facts.operators.size
    val keys                               = Array.fill[Option[ResultKey]](n)(None)
    val pass                               = new Array[Boolean](n)
    def keyOf(id: Int): Option[ResultKey]  = if id >= 0 && id < n then keys(id) else None
    def one(op: FactOp): Option[ResultKey] = op.children match
      case List(c) => keyOf(c)
      case _       => None
    def all(op: FactOp): Option[List[ResultKey]] =
      val ks = op.children.map(keyOf)
      Option.when(ks.nonEmpty && ks.forall(_.isDefined))(ks.flatten)
    (0 until n).foreach { i =>
      val op = facts.op(i)
      keys(i) = op.body match
        case _: OpBody.Get           => Some(Region(Map(Get(i) -> 1)))
        case _: OpBody.Filter        => one(op).map(k => region(List(k)))
        case OpBody.CrossProduct     => all(op).map(region)
        case OpBody.Join(t, _, _, _) =>
          op.children match
            case List(a, b) => keyOf(a).zip(keyOf(b)).flatMap((ka, kb) => joined(t, ka, kb))
            case _          => None
        case OpBody.Projection | _: OpBody.Order | _: OpBody.Window =>
          pass(i) = true
          one(op)
        case _: OpBody.MaterializedCte =>
          pass(i) = true
          op.children match
            case List(_, body) => keyOf(body)
            case _             => None
        case OpBody.CteRef(cte) =>
          pass(i) = true
          facts.cteDefinition(cte).filter(_ < i).flatMap(keyOf)
        case a: OpBody.Aggregate =>
          one(op).map(Aggregate(a.groups.size, math.max(1, a.sets.size), _))
        case d: OpBody.Distinct =>
          one(op).map(Aggregate(if d.on.nonEmpty then d.on.size else op.output.size, 1, _))
        case OpBody.Limit(limit, offset) =>
          one(op).map(Limit(limit.getOrElse(-1L), offset.getOrElse(0L), _))
        case OpBody.TopN(_, limit, offset) => one(op).map(TopN(limit, offset, _))
        case OpBody.SetOperation(setOp, true) if setOp.equalsIgnoreCase("union") =>
          all(op).map(unionAll)
        case _ => None
    }
    val parent = parents(n, i => facts.op(i).children)
    val target = targetsOf(keys, i => keys(i).isDefined && !pass(i), parent)
    (0 until n).flatMap(i => keys(i).map(k => i -> Keyed(k, target(i)))).toMap

  /** The facts operator each key's target is (one per key, by construction). */
  def targets(facts: PlanFacts): Map[ResultKey, Int] =
    ofFacts(facts).collect { case (id, Keyed(k, true)) => k -> id }

  /** Each operator's parent, -1 for a root (a share's cover or compensation is one in the facts).
    */
  private def parents(n: Int, children: Int => List[Int]): Array[Int] =
    val parent = Array.fill(n)(-1)
    (0 until n).foreach(i => children(i).foreach(c => if c >= 0 && c < n then parent(c) = i))
    parent

  /** The targets among `candidate` operators: per key, its topmost candidate when every candidate
    * of the key lies on one chain, each an ancestor of the next deeper one; else none.
    */
  private def targetsOf(
      keys: Array[Option[ResultKey]],
      candidate: Int => Boolean,
      parent: Array[Int]
  ): Set[Int] =
    val n                    = keys.length
    val depth                = Array.fill(n)(-1)
    def depthOf(i: Int): Int =
      var path = List.empty[Int]
      var at   = i
      while at >= 0 && depth(at) < 0 do
        path = at :: path
        at = parent(at)
      var d = if at < 0 then -1 else depth(at)
      path.foreach { p =>
        d += 1
        depth(p) = d
      }
      depth(i)
    def ancestor(hi: Int, lo: Int): Boolean =
      var at = parent(lo)
      while at >= 0 && at != hi do at = parent(at)
      at == hi
    (0 until n)
      .filter(candidate)
      .groupBy(i => keys(i).get)
      .values
      .flatMap { ids =>
        val chain = ids.sortBy(depthOf)
        Option.when(chain.zip(chain.tail).forall((hi, lo) => ancestor(hi, lo)))(chain.head)
      }
      .toSet

  /** A key per operator of one task's report (D6, D7), with whether it may teach. Only a table scan
    * of a table and a qod_input scan are leaves: any other operator without children (a CTE scan, a
    * column data scan, a delim scan, a dummy scan, a table function's scan) has no key, nor does a
    * materialized CTE DuckDB made in the task, nor any operator above one of them (an operator
    * above a CTE scan does not hold in its subtree what a runtime filter of the CTE cut short). The
    * report is in pre-order, so one pass from its end sees every child first. A report whose child
    * counts make no tree keys nothing.
    */
  def ofTask(
      facts: PlanFacts,
      graph: StageGraph,
      stage: Stage,
      ops: Vector[ReportedOp]
  ): Map[Int, TaskKeyed] =
    TaskReports.tree(ops).fold(Map.empty[Int, TaskKeyed]) { kids =>
      val factsKeys                      = ofFacts(facts)
      val leaves                         = scanLeaves(facts, stage, ops)
      val n                              = ops.size
      val keys                           = Array.fill[Option[ResultKey]](n)(None)
      val pass                           = new Array[Boolean](n)
      val split                          = new Array[Boolean](n)
      val input                          = new Array[Boolean](n)
      val end                            = new Array[Int](n)
      def one(i: Int): Option[ResultKey] = kids(i) match
        case List(c) => keys(c)
        case _       => None
      def all(i: Int): Option[List[ResultKey]] =
        val ks = kids(i).map(keys(_))
        Option.when(ks.nonEmpty && ks.forall(_.isDefined))(ks.flatten)
      (n - 1 to 0 by -1).foreach { i =>
        val op = ops(i)
        end(i) = kids(i).lastOption.fold(i + 1)(end(_))
        split(i) = kids(i).exists(split(_))
        keys(i) = op.kind match
          case "get" if kids(i).isEmpty =>
            op.exchange match
              case Some(e) =>
                input(i) = true
                split(i) = graph.exchanges
                  .find(_.id == e)
                  .exists(x => x.kind == ExchangeKind.Hash || x.kind == ExchangeKind.Range)
                inputKey(facts, factsKeys, stage, e)
              case None =>
                leaves.get(i).map { g =>
                  split(i) = stage.reads.exists(r => r.op == g && r.cut.isDefined)
                  Region(Map(Get(g) -> 1))
                }
          case "filter"                    => one(i).map(k => region(List(k)))
          case "pass" | "order" | "window" =>
            pass(i) = true
            one(i)
          case "cross" => all(i).map(region)
          case "join"  =>
            kids(i) match
              case List(a, b) =>
                op.join.flatMap(t => keys(a).zip(keys(b)).flatMap((ka, kb) => joined(t, ka, kb)))
              case _ => None
          case "aggregate" =>
            op.groups.zip(one(i)).map((g, c) => Aggregate(g, math.max(1, op.sets.getOrElse(1)), c))
          case "limit" => one(i).map(Limit(op.limit.getOrElse(-1L), op.offset.getOrElse(0L), _))
          case "topn"  => one(i).map(TopN(op.limit.getOrElse(-1L), op.offset.getOrElse(0L), _))
          case "union" => all(i).map(unionAll)
          case _       => None
      }
      val parent = parents(n, kids(_))
      val target = targetsOf(keys, i => keys(i).isDefined && !pass(i) && !input(i), parent)
      // Rows cut short from above: an early limit's input, or the probe side of a join (or a
      // cross product) whose build side reported no rows and that ends on an empty build.
      // Pre-order, so a parent is seen before its children.
      val cutShort = new Array[Boolean](n)
      (0 until n).foreach { i =>
        val p = parent(i)
        cutShort(i) = p >= 0 && (cutShort(p) || ops(p).early || probeOfEmptyBuild(ops, kids, p, i))
      }
      // Rows a dynamic filter cut: from each marked operator up to, not including, the first
      // operator whose subtree holds its marker.
      val filtered = new Array[Boolean](n)
      (0 until n).foreach { s =>
        ops(s).filteredBy.foreach { m =>
          var at = s
          while at >= 0 && !(m >= at && m < end(at)) do
            filtered(at) = true
            at = parent(at)
        }
      }
      val finalStage = stage.id == graph.finalStage
      (0 until n).flatMap { i =>
        keys(i).map { k =>
          val teaches =
            !input(i) && !filtered(i) && !cutShort(i) && !(finalStage && ops(i).streamed)
          i -> TaskKeyed(k, target(i), split(i), teaches, input(i))
        }
      }.toMap
    }

  /** Whether `child` is the probe side (child 0) of `p`, a join that ends on an empty build side
    * (amendment D; whatever its physical type, conservatively) or a cross product (which finishes
    * at its first probe chunk on an empty right side), whose build side (child 1) reported no rows.
    */
  private def probeOfEmptyBuild(
      ops: Vector[ReportedOp],
      kids: Vector[List[Int]],
      p: Int,
      child: Int
  ): Boolean =
    val op   = ops(p)
    val ends = op.kind == "cross" ||
      (op.kind == "join" && op.join.exists(t => EmptiedByEmptyBuild(t.toUpperCase(Locale.ROOT))))
    ends && (kids(p) match
      case List(probe, build) => probe == child && ops(build).rows == 0
      case _                  => false)

  /** The key a qod_input of exchange `exchange` stands for (D7): the facts operator feeding the
    * stage's input of that exchange (a CTE reference's own, which is its definition's; else the
    * child the input replaces), when every input of the exchange in the stage stands for one key.
    */
  private def inputKey(
      facts: PlanFacts,
      factsKeys: Map[Int, Keyed],
      stage: Stage,
      exchange: Int
  ): Option[ResultKey] =
    val fed = stage.inputs.filter(_.exchange == exchange).map { in =>
      facts.operators
        .lift(in.op)
        .flatMap(owner =>
          owner.body match
            case _: OpBody.CteRef => Some(in.op)
            case _                => owner.children.lift(in.slot)
        )
        .flatMap(factsKeys.get)
        .map(_.key)
    }
    fed.distinct match
      case List(Some(k)) => Some(k)
      case _             => None

  /** The facts get each table scan of a task stands for (D7), by its index; a get two scans claim
    * (DuckDB scanned one table twice, or the rules below could not tell two reads apart) is
    * neither's.
    */
  private def scanLeaves(facts: PlanFacts, stage: Stage, ops: Vector[ReportedOp]): Map[Int, Int] =
    val claims = ops.indices.flatMap { i =>
      val op = ops(i)
      if op.kind == "get" && op.children == 0 && op.exchange.isEmpty then
        leafOf(facts, stage, op).map(i -> _)
      else None
    }
    val twice = claims.groupBy(_._2).collect { case (g, cs) if cs.size > 1 => g }.toSet
    claims.filterNot((_, g) => twice(g)).toMap

  /** The facts get a table scan of `stage` reads (D7): one of the stage's reads of the same table,
    * then, when several remain, the one reading the same columns, then the one whose pushed filters
    * name the same columns, the read's cut and keep columns set aside on both sides; else None.
    *
    * The scan names its table as `catalog.schema.table` from its table entry (qod-node's
    * `task_report.cpp`), and a facts get names the same entry's catalog, schema and name
    * (`plan_facts.cpp` `Get`): both the catalog as the pool attached it, so the two compare
    * directly under [[IdentifierFold]]; reads whose names join to the same text but differ as names
    * are not told apart. A scan's columns are every column it reads (DuckDB's `column_ids`, those
    * only its filters read included), so a get's are its output columns' names, virtual ones aside,
    * and the columns its pushed filters name.
    */
  private def leafOf(facts: PlanFacts, stage: Stage, op: ReportedOp): Option[Int] =
    def fold(s: String): String = IdentifierFold.fold(s)
    op.table.flatMap { table =>
      val candidates = stage.reads.flatMap { r =>
        facts.operators.lift(r.op).map(_.body).collect {
          case g: OpBody.Get if fold(s"${g.catalog}.${g.schema}.${g.table}") == fold(table) =>
            r -> g
        }
      }
      val oneTable =
        candidates
          .map((_, g) => (fold(g.catalog), fold(g.schema), fold(g.table)))
          .distinct
          .size <= 1
      def aside(r: StageRead): Set[String] =
        (r.cut.map(_.column).toList ++ r.keep.map(_.column)).map(fold).toSet
      def read(r: StageRead, g: OpBody.Get): Set[String] =
        val output = facts
          .op(r.op)
          .output
          .flatMap(facts.columns.lift)
          .filterNot(_.virtual)
          .flatMap(_.name)
        (output ++ g.filters.map(_.column)).map(fold).toSet -- aside(r)
      def filters(r: StageRead, g: OpBody.Get): Set[String] =
        g.filters.map(f => fold(f.column)).toSet -- aside(r)
      val byColumns =
        if candidates.size <= 1 then candidates
        else candidates.filter((r, g) => read(r, g) == op.columns.map(fold).toSet -- aside(r))
      val byFilters =
        if byColumns.size <= 1 then byColumns
        else byColumns.filter((r, g) => filters(r, g) == op.filtered.map(fold).toSet -- aside(r))
      byFilters match
        case List((r, _)) if oneTable => Some(r.op)
        case _                        => None
    }
