package ai.starlake.quack.split.engine

import ai.starlake.sql.IdentifierFold
import java.util.Locale

/** What an operator computes, keyed alike over the planner's tree and a stage task's reported tree
  * (design: in-stage learning, section 5; D6). Regions of inner joins, cross products and filters
  * key by the multiset of their leaves, so a join order DuckDB chose differently in a task keys the
  * same (the leaf-set view of join enumeration, Selinger et al., SIGMOD 1979; matching measured
  * subexpressions to the optimizer's, as LEO does, Stillger et al., VLDB 2001). Keys hold the
  * statement's constants only through its facts ids: both trees come from one statement.
  *
  * The two trees may differ beyond join order: the facts call runs an allowlist of DuckDB's
  * optimizers (qod-node's `facts_plan.cpp` `FactsOptimizerHandling`) while a task runs all of them
  * but `remote_pushdown`, so a task can hold a predicate, an operator or a whole subtree the facts
  * do not (a long IN list as a mark join over a chunk scan, a filter over a row number as an
  * aggregate). What guards a task's figure (amendment E): a window bounds a region, so a filter
  * above it keys apart from its input; a task's target teaches only where its parent's key is the
  * facts target's parent's ([[ofTask]]); a rewrite that scans a table twice leaves neither scan a
  * leaf; and nothing of a statement teaches when a task's filter statistics may move one of its
  * predicates ([[statisticsMayMove]]). The excluded optimizers were audited against DuckDB 2.0.1
  * for a rewrite that changes a target's rows and leaves its parent's key alone (the in-stage
  * learning task 6 report).
  *
  * The rules, one function each way ([[ofFacts]], [[ofTask]]):
  *   - A get is the region of itself (`Get(id)`, its facts id). A filter, an inner join and a cross
  *     product are the region of their children's leaves: a region child's own, any other child's
  *     key as one leaf (a filter over an aggregate is the region of that aggregate, apart from it).
  *     A child that is a window, or passes one's rows on, is one leaf too, so a filter over a
  *     window keys apart from the window's input (amendment E1).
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
  *     operator is the key's target. An order bounds no region, unlike a window: filter pushdown
  *     moves every filter below an order (`filter_pushdown.cpp`, `LOGICAL_ORDER_BY`) in both trees,
  *     and no optimizer the facts leave out rewrites a filter over an order.
  *   - An operator with no key makes every operator above it keyless.
  *
  * The target of a key is its topmost operator that is not pass-through, when every such operator
  * of the key lies on one chain; else the key has none (D6). Only targets are matched and taught.
  *
  * A key holds its parts by reference, so a plan that reads one CTE from both sides of a union all
  * or a join, level over level, makes keys whose parts are shared and whose written-out size
  * ([[nodes]]) doubles per level. Every key is built within [[ResultKey.MaxKeyNodes]] and
  * [[ResultKey.MaxKeyDepth]], and an operator whose key would pass either has none, like every
  * operator above it: a lost figure, never a wrong one. A key reads its size, depth and hash once,
  * from its parts' own, when it is built, and compares its hash before its parts, so its equality
  * walks at most its written-out size. Only its text (`canonical`, written to order a full join's
  * sides) recurses to its depth, about two frames a region level; its equality works from a list of
  * pairs left to compare and recurses only through the leaves of a region that share a hash.
  */
enum ResultKey:
  case Get(op: Int)
  case Region(leaves: Map[ResultKey, Int])
  case Join(kind: String, left: ResultKey, right: ResultKey)
  case Aggregate(groups: Int, sets: Int, child: ResultKey)
  case Limit(limit: Long, offset: Long, child: ResultKey)
  case TopN(limit: Long, offset: Long, child: ResultKey)
  case UnionAll(children: List[ResultKey])

  /** The operators the key spells out once each part is written where it stands, saturating at
    * `Int.MaxValue`: a get 1; a region 1 and each distinct leaf's size, its multiplicity being a
    * count; a join 1 and both sides'; an aggregate, a limit and a top-n 1 and their child's; a
    * union all 1 and each child's. Read once, from the parts' own.
    */
  lazy val nodes: Int = ResultKey.sizeOf(this)

  /** The levels of parts down to its deepest get: a get 1, any other key 1 and its deepest part's.
    * Its text (`canonical`) recurses this deep, about two frames a region level. Read once, from
    * the parts' own.
    */
  lazy val depth: Int = ResultKey.depthOf(this)

  /** The key's hash, read once from its parts' own hashes. */
  private lazy val hash: Int = scala.util.hashing.MurmurHash3.productHash(this, ResultKey.HashSeed)

  override def hashCode: Int = hash

  /** The key with its size, depth and hash read: a key built over parts that hold theirs reads them
    * without recursing, so no later read does.
    */
  private[engine] def settled: ResultKey =
    val _ = (nodes, depth, hash)
    this

  /** Alike when they are one key, or their hashes agree and so do their parts: a key held twice in
    * a plan is compared once per place it stands, so equality walks at most [[nodes]] parts.
    */
  override def equals(that: Any): Boolean = that match
    case k: ResultKey => (this eq k) || (hash == k.hash && ResultKey.sameParts(this, k))
    case _            => false

/** A keyed facts operator: its key, and whether its figure is read there (its key's target, D6). */
final case class Keyed(key: ResultKey, target: Boolean)

/** A task's keyed operator: its key; whether it is the key's target (an exchange input never is);
  * whether its subtree reads a split input (a get read by a cut, or the input of a hash or range
  * exchange), so the stage's figure is the sum of its tasks'; whether its rows may teach (not an
  * exchange input, no dynamic filter from outside its subtree on any operator of it, no early limit
  * above it, not on the probe side of a join that ends on an empty build side when that side or the
  * join reported no rows, not streamed in the final stage, for a target, its parent's key the facts
  * target's parent's, no predicate of the statement a task's filter statistics may move, and no key
  * at or below it whose scans' and filters' terms differ from the facts', unless only by a key
  * range a join above that key, and below it or itself, may have pushed in, nor that holds a
  * conjunct no term carries that the facts do not, an opaque one, or an untraced range under a join
  * that may push one, rules F3 to I2); and whether it is an exchange input.
  */
final case class TaskKeyed(
    key: ResultKey,
    target: Boolean,
    split: Boolean,
    teaches: Boolean,
    input: Boolean
)

object ResultKey:

  /** The most operators one key may spell out ([[ResultKey.nodes]]): a key that would pass it is
    * not built, and its operator has no key. A power of two, at least eight times the largest key
    * of every recorded TPC-H and TPC-DS plan and of the task trees their stage graphs make, which
    * `ResultKeySpec` builds whole. It bounds the work each key takes to build, hash, compare and
    * write as text.
    */
  val MaxKeyNodes: Int = 1024

  /** The most levels one key may hold ([[ResultKey.depth]]): a key that would pass it is not built,
    * and its operator has no key. Only a key's text (`canonical`, written to order a full join's
    * sides) recurses to its depth, about two frames a region level, and its equality recurses only
    * through the leaves of a region that share a hash. So this bounds the stack a key takes, well
    * within the threads the manager measures on, which keep the JVM's default stack, 1 MB or more
    * on every platform it ships for; should a walk overflow anyway, `TooDeep` around the
    * measurement (`EngineRunner`'s `closedFigures`) ends it as one that teaches nothing. A power of
    * two, at least eight times the deepest key of every recorded TPC-H and TPC-DS plan and of the
    * task trees their stage graphs make, which `ResultKeySpec` builds whole.
    */
  val MaxKeyDepth: Int = 128

  /** The most work one measurement ([[Context]]) may spend building keys, over its facts tree and
    * every task's: past it, it builds no more and answers nothing ([[InStage.measure]]). A key's
    * work is the size of the collection it reads or holds (a region's leaves read from its
    * children, a union all's children and, flattened, what it holds; 1 for any other key) and, for
    * a full join, every character written to order its sides. Every entry a key holds was counted,
    * so the keys of one measurement hold at most this many entries.
    *
    * Within the per-key budget one key costs at most about twice [[MaxKeyNodes]] (a region of two
    * children), or for a full join a few dozen characters per node of each side, once more per
    * region around it. The plans the engine meets cost a few units per operator: their keys hold a
    * few dozen nodes, the facts are at most [[PlanFacts.MaxDepth]] deep, and each node's close
    * answers at most 1024 task reports of at most [[TaskReports.MaxOps]] operators each, so a run
    * of a few hundred tasks of a few hundred operators spends well under a million. The budget, as
    * much as [[TaskReports.MaxOps]] keys each at the per-key budget, admits every such run and
    * keeps one measurement's keys to a few million entries. The work spent can pass it by one
    * key's: up to twice [[MaxKeyNodes]] entries read by a region (whose merge holds at most
    * [[MaxKeyNodes]] of them, then dropped), or one full join's text; that key is not built.
    */
  val MaxMeasureWork: Long = MaxKeyNodes.toLong * TaskReports.MaxOps

  /** The seed of every key's hash, apart from a case class's own. */
  private[engine] val HashSeed: Int = 0x52654b79

  private def saturated(n: Long): Int = if n >= Int.MaxValue then Int.MaxValue else n.toInt

  /** [[ResultKey.nodes]], from each part's own. */
  /** [[ResultKey.depth]], from each part's own. */
  private def depthOf(k: ResultKey): Int = k match
    case Get(_)             => 1
    case Region(ls)         => 1 + ls.keysIterator.map(_.depth).maxOption.getOrElse(0)
    case Join(_, l, r)      => 1 + math.max(l.depth, r.depth)
    case Aggregate(_, _, c) => 1 + c.depth
    case Limit(_, _, c)     => 1 + c.depth
    case TopN(_, _, c)      => 1 + c.depth
    case UnionAll(cs)       => 1 + cs.iterator.map(_.depth).maxOption.getOrElse(0)

  private def sizeOf(k: ResultKey): Int = k match
    case Get(_)             => 1
    case Region(ls)         => saturated(ls.keysIterator.foldLeft(1L)(_ + _.nodes))
    case Join(_, l, r)      => saturated(1L + l.nodes + r.nodes)
    case Aggregate(_, _, c) => saturated(1L + c.nodes)
    case Limit(_, _, c)     => saturated(1L + c.nodes)
    case TopN(_, _, c)      => saturated(1L + c.nodes)
    case UnionAll(cs)       => saturated(cs.foldLeft(1L)(_ + _.nodes))

  /** Whether two keys of one hash have the same parts, scalars first, compared level by level from
    * a list of the pairs of parts left to compare, never by recursion: two equal keys built apart
    * share no part, so their comparison reaches their depth, and a frame per level would take a
    * small thread's stack. Each pair is compared by its hashes before its parts. A region's leaves
    * are paired by their hashes; leaves of one region sharing a hash, which the hash makes rare,
    * are compared by equality.
    */
  private def sameParts(a: ResultKey, b: ResultKey): Boolean =
    val pending = scala.collection.mutable.Stack((a, b))
    var same    = true
    while same && pending.nonEmpty do
      val (x, y) = pending.pop()
      same = (x eq y) || x.hashCode == y.hashCode && ((x, y) match
        case (Get(p), Get(q))         => p == q
        case (Region(xs), Region(ys)) =>
          xs.size == ys.size && {
            val byHash = ys.groupBy(_._1.hashCode)
            xs.forall { (leaf, n) =>
              byHash.get(leaf.hashCode) match
                case Some(alike) if alike.size == 1 =>
                  val (other, m) = alike.head
                  pending.push((leaf, other))
                  n == m
                case Some(alike) => alike.get(leaf).contains(n)
                case None        => false
            }
          }
        case (Join(k1, l1, r1), Join(k2, l2, r2)) =>
          pending.push((l1, l2), (r1, r2))
          k1 == k2
        case (Aggregate(g1, s1, c1), Aggregate(g2, s2, c2)) =>
          pending.push((c1, c2))
          g1 == g2 && s1 == s2
        case (Limit(l1, o1, c1), Limit(l2, o2, c2)) =>
          pending.push((c1, c2))
          l1 == l2 && o1 == o2
        case (TopN(l1, o1, c1), TopN(l2, o2, c2)) =>
          pending.push((c1, c2))
          l1 == l2 && o1 == o2
        case (UnionAll(xs), UnionAll(ys)) =>
          pending.pushAll(xs.zip(ys))
          xs.size == ys.size
        case _ => false)
    same

  /** Builds the keys of one measurement, the facts tree's and every task's, by the one set of rules
    * both trees follow: a key that would spell out more than `maxNodes` operators, hold more than
    * `maxDepth` levels or count a leaf more than `maxNodes` times is not built, and once the work
    * spent passes `maxWork` no key is ([[MaxMeasureWork]] says what counts). A key's size and depth
    * are read from its parts' own before any union is flattened or any text written; a region,
    * whose size depends on which of its children's leaves are alike, merges them one by one and
    * stops once it passes a budget. So nothing larger than the budgets is ever held. A key built is
    * settled at once ([[ResultKey.settled]]): its parts were, so nothing recurses.
    */
  private[engine] final class Budget(
      maxNodes: Int = MaxKeyNodes,
      maxWork: Long = MaxMeasureWork,
      maxDepth: Int = MaxKeyDepth
  ):
    private var spent = 0L

    /** The work spent so far. */
    def work: Long = spent

    /** Whether the work spent passed its budget. */
    def exceeded: Boolean = spent > maxWork

    /** Whether a key of `size` operators and `depth` levels keeps to the per-key budgets. */
    private def fits(size: Long, depth: Long): Boolean = size <= maxNodes && depth <= maxDepth

    /** The key `make` builds, settled, `cost` spent: None when it does not `fit` or the work spent
      * passes its budget.
      */
    private def within(cost: Long, fit: Boolean)(make: => ResultKey): Option[ResultKey] =
      if exceeded then None
      else
        spent += cost
        Option.when(!exceeded && fit)(make.settled)

    /** A get: the region of itself. */
    def get(op: Int): Option[ResultKey] = within(1L, fits(2L, 2L))(Region(Map(Get(op) -> 1)))

    /** The region of `children`'s leaves, merged leaf by leaf while it keeps to the budgets: its
      * size, its depth and each leaf's count.
      */
    def region(children: List[Map[ResultKey, Int]]): Option[ResultKey] =
      if exceeded then None
      else
        val merged  = scala.collection.mutable.HashMap.empty[ResultKey, Int]
        var size    = 1L
        var deepest = 0
        var read    = 0L
        var over    = false
        val leaves  = children.iterator.flatMap(_.iterator)
        while !over && leaves.hasNext do
          val (leaf, n) = leaves.next()
          read += 1
          val count = merged.get(leaf) match
            case Some(m) => m.toLong + n
            case None    =>
              size += leaf.nodes
              deepest = math.max(deepest, leaf.depth)
              n.toLong
          over = count > maxNodes || !fits(size, deepest + 1L)
          if !over then merged.update(leaf, count.toInt)
        within(read, !over)(Region(merged.toMap))

    /** The union all of `children`, a child that is itself one flattened into it. */
    def unionAll(children: List[ResultKey]): Option[ResultKey] =
      // A child union all's own children stand in its place, a level up.
      val (size, depth, count) = children.foldLeft((1L, 1L, 0L)) { case ((s, d, c), k) =>
        val (own, below) = k match
          case UnionAll(_) => (k.nodes - 1L, k.depth.toLong)
          case _           => (k.nodes.toLong, k.depth + 1L)
        (s + own, math.max(d, below), c + 1L)
      }
      val fit = fits(size, depth)
      // The flattened children number less than its size.
      within(count + (if fit then size else 0L), fit)(
        UnionAll(children.flatMap {
          case UnionAll(cs) => cs
          case k            => List(k)
        })
      )

    /** A join's key from its type and its two children's keys with whether each is windowed, in the
      * tree's order: an inner join's region, else a join of its normalized kind and sides, a full
      * join's in the order of their text, written only for a join within the budgets.
      */
    def joined(
        joinType: String,
        a: (ResultKey, Boolean),
        b: (ResultKey, Boolean)
    ): Option[ResultKey] =
      joinKind(joinType).flatMap {
        case ("inner", _)    => region(List(leavesOf.tupled(a), leavesOf.tupled(b)))
        case (kind, swapped) =>
          val (l, r) = if swapped then (b._1, a._1) else (a._1, b._1)
          val fit    = fits(1L + l.nodes + r.nodes, 1L + math.max(l.depth, r.depth))
          if kind != "full" then within(1L, fit)(Join(kind, l, r))
          else if exceeded || !fit then None
          else
            val ((cl, wl), (cr, wr)) = (canonical(l), canonical(r))
            within(1L + wl + wr, fit)(if cl > cr then Join(kind, r, l) else Join(kind, l, r))
      }

    def aggregate(groups: Int, sets: Int, child: ResultKey): Option[ResultKey] =
      within(1L, fits(1L + child.nodes, 1L + child.depth))(Aggregate(groups, sets, child))

    def limit(limit: Long, offset: Long, child: ResultKey): Option[ResultKey] =
      within(1L, fits(1L + child.nodes, 1L + child.depth))(Limit(limit, offset, child))

    def topN(limit: Long, offset: Long, child: ResultKey): Option[ResultKey] =
      within(1L, fits(1L + child.nodes, 1L + child.depth))(TopN(limit, offset, child))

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

  /** A child's leaves within a region: a region child's own, else its key as one leaf; a windowed
    * child's key is one leaf whatever it is (amendment E1).
    */
  private def leavesOf(k: ResultKey, windowed: Boolean): Map[ResultKey, Int] = k match
    case Region(ls) if !windowed => ls
    case other                   => Map(other -> 1)

  /** A key as text whatever the order its regions were built in: a full join's sides are ordered by
    * it. Answers the text and the characters written to make it: a region's leaves are each written
    * apart to be sorted, then copied into it, so a character is written once and once more per
    * region around it. It recurses to the key's depth, a frame or two a level, in plain loops.
    */
  private def canonical(k: ResultKey): (String, Long) =
    var written                                = 0L
    def text(k: ResultKey, times: Int): String =
      val out = new java.lang.StringBuilder
      write(k, out)
      if times > 0 then out.append('*').append(times)
      written += out.length
      out.toString
    def write(k: ResultKey, out: java.lang.StringBuilder): Unit = k match
      case Get(op)    => out.append('g').append(op): Unit
      case Region(ls) =>
        val leaves = new Array[String](ls.size)
        val each   = ls.iterator
        var i      = 0
        while each.hasNext do
          val (l, n) = each.next()
          leaves(i) = text(l, n)
          i += 1
        java.util.Arrays.sort(leaves, java.util.Comparator.naturalOrder[String]())
        out.append("r(").append(leaves.mkString(",")).append(')'): Unit
      case Join(kind, l, r) =>
        out.append("j:").append(kind).append('(')
        write(l, out)
        out.append(',')
        write(r, out)
        out.append(')'): Unit
      case Aggregate(g, s, c) =>
        out.append("a:").append(g).append(':').append(s).append('(')
        write(c, out)
        out.append(')'): Unit
      case Limit(l, o, c) =>
        out.append("l:").append(l).append(':').append(o).append('(')
        write(c, out)
        out.append(')'): Unit
      case TopN(l, o, c) =>
        out.append("t:").append(l).append(':').append(o).append('(')
        write(c, out)
        out.append(')'): Unit
      case UnionAll(cs) =>
        out.append("u(")
        var first = true
        val each  = cs.iterator
        while each.hasNext do
          if !first then out.append(',')
          first = false
          write(each.next(), out)
        out.append(')'): Unit
    val whole = text(k, 0)
    (whole, written)

  /** Where a target's rows go, as amendment E2 compares it: the top of its stage, or under an
    * operator of that key (None: an operator with no key, which matches nothing).
    */
  private enum Above:
    case Top
    case Under(key: Option[ResultKey])

  /** Whether two targets' parents agree (E2): both at their stage's top, or both under operators of
    * one key; a keyless parent agrees with nothing.
    */
  private def agree(a: Above, b: Above): Boolean = (a, b) match
    case (Above.Top, Above.Top)                       => true
    case (Above.Under(Some(x)), Above.Under(Some(y))) => x == y
    case _                                            => false

  /** The facts tree as the keys read it, by operator id: each key, whether the operator passes its
    * input's rows on (never a target), whether its rows are a window's (one leaf in a region, E1),
    * and its parent.
    */
  private final case class FactsTree(
      keys: Array[Option[ResultKey]],
      pass: Array[Boolean],
      windowed: Array[Boolean],
      parent: Array[Int]
  )

  /** Ids are post-order and a CTE's definition comes before its references ([[PlanFacts.check]]),
    * so one pass in id order sees every child first. Every key is built within `budget`.
    */
  private def factsTree(facts: PlanFacts, budget: Budget): FactsTree =
    val n                                  = facts.operators.size
    val keys                               = Array.fill[Option[ResultKey]](n)(None)
    val pass                               = new Array[Boolean](n)
    val windowed                           = new Array[Boolean](n)
    def valid(id: Int): Boolean            = id >= 0 && id < n
    def keyOf(id: Int): Option[ResultKey]  = if valid(id) then keys(id) else None
    def one(op: FactOp): Option[ResultKey] = op.children match
      case List(c) => keyOf(c)
      case _       => None
    def all(op: FactOp): Option[List[ResultKey]] =
      val ks = op.children.map(keyOf)
      Option.when(ks.nonEmpty && ks.forall(_.isDefined))(ks.flatten)
    def leaves(op: FactOp): Option[List[Map[ResultKey, Int]]] =
      val ls = op.children.map(c => keyOf(c).map(leavesOf(_, windowed(c))))
      Option.when(ls.nonEmpty && ls.forall(_.isDefined))(ls.flatten)
    def onlyChild(op: FactOp): Int = op.children match
      case List(c) => c
      case _       => -1
    def passing(i: Int, from: Int): Option[ResultKey] =
      pass(i) = true
      windowed(i) = valid(from) && windowed(from)
      keyOf(from)
    (0 until n).foreach { i =>
      val op = facts.op(i)
      keys(i) = op.body match
        case _: OpBody.Get                             => budget.get(i)
        case _: OpBody.Filter if op.children.size == 1 => leaves(op).flatMap(budget.region)
        case OpBody.CrossProduct                       => leaves(op).flatMap(budget.region)
        case OpBody.Join(t, _, _, _)                   =>
          op.children match
            case List(a, b) =>
              keyOf(a)
                .zip(keyOf(b))
                .flatMap((ka, kb) => budget.joined(t, ka -> windowed(a), kb -> windowed(b)))
            case _ => None
        case _: OpBody.Window =>
          val k = passing(i, onlyChild(op))
          windowed(i) = true
          k
        case OpBody.Projection | _: OpBody.Order => passing(i, onlyChild(op))
        case _: OpBody.MaterializedCte           =>
          op.children match
            case List(_, body) => passing(i, body)
            case _             => passing(i, -1)
        case OpBody.CteRef(cte) =>
          passing(i, facts.cteDefinition(cte).filter(_ < i).getOrElse(-1))
        case a: OpBody.Aggregate =>
          one(op).flatMap(budget.aggregate(a.groups.size, math.max(1, a.sets.size), _))
        case d: OpBody.Distinct =>
          one(op).flatMap(
            budget.aggregate(if d.on.nonEmpty then d.on.size else op.output.size, 1, _)
          )
        case OpBody.Limit(limit, offset) =>
          one(op).flatMap(budget.limit(limit.getOrElse(-1L), offset.getOrElse(0L), _))
        case OpBody.TopN(_, limit, offset) => one(op).flatMap(budget.topN(limit, offset, _))
        case OpBody.SetOperation(setOp, true) if setOp.equalsIgnoreCase("union") =>
          all(op).flatMap(budget.unionAll)
        case _ => None
    }
    FactsTree(keys, pass, windowed, parents(n, i => facts.op(i).children))

  /** Each facts operator's targethood, from its tree. */
  private def targetsIn(tree: FactsTree): Set[Int] =
    targetsOf(tree.keys, i => tree.keys(i).isDefined && !tree.pass(i), tree.parent)

  /** A key per facts operator that has one, and whether it is its key's target (D6); none at all
    * when keying the facts passes the work budget.
    */
  private[engine] def ofFacts(facts: PlanFacts): Map[Int, Keyed] =
    Context(facts, StageGraph(Nil, Nil, 0, Nil)).keyed

  private def keyedIn(tree: FactsTree): Map[Int, Keyed] =
    val target = targetsIn(tree)
    tree.keys.indices.flatMap(i => tree.keys(i).map(k => i -> Keyed(k, target(i)))).toMap

  /** The facts operator each key's target is (one per key, by construction); none when keying the
    * facts passes the work budget.
    */
  private[engine] def targets(facts: PlanFacts): Map[ResultKey, Int] =
    ofFacts(facts).collect { case (id, Keyed(k, true)) => k -> id }

  /** What keying a run's tasks reads of its plan, built once per measurement so that no task builds
    * it again: the facts tree and its targets, and what the rules read of the plan and its stage
    * graph (the shares it runs, the facts joins by key, each stage's filter terms by key, the
    * statistics rule). Every key of the measurement, the facts tree's and each task's, is built
    * within its [[Budget]]; once the work spent passes it, the context answers no key at all, so no
    * caller reads a tree keyed in part.
    */
  final class Context private[ResultKey] (
      val facts: PlanFacts,
      val graph: StageGraph,
      private[ResultKey] val budget: Budget
  ):
    private[ResultKey] val tree: FactsTree = factsTree(facts, budget)

    /** The facts operator each key's target is (one per key, by construction). */
    val targets: Map[ResultKey, Int] =
      if budget.exceeded then Map.empty
      else targetsIn(tree).iterator.map(t => tree.keys(t).get -> t).toMap

    /** A key per facts operator that has one, and whether it is its key's target ([[ofFacts]]). */
    def keyed: Map[Int, Keyed] = if exceeded then Map.empty else keyedIn(tree)

    /** Whether the work spent building keys passed its budget: the measurement answers nothing. */
    def exceeded: Boolean = budget.exceeded

    /** The work spent building keys so far ([[MaxMeasureWork]]). */
    def work: Long = budget.work

    /** A key per operator of one task's report, with whether it may teach ([[ResultKey.ofTask]]).
      */
    def ofTask(stage: Stage, task: Int, ops: Vector[ReportedOp]): Map[Int, TaskKeyed] =
      if exceeded then Map.empty
      else
        val keyed = ResultKey.taskKeys(this, stage, task, ops)
        if exceeded then Map.empty else keyed

    private[ResultKey] lazy val moves: Boolean   = statisticsMayMove(facts, graph)
    private[ResultKey] lazy val reaches: Reaches = Reaches(facts, graph)
    private[ResultKey] lazy val staged: Set[Int] = graph.stages.flatMap(_.ops.map(_.op)).toSet
    private[ResultKey] lazy val consumerOf: Map[Int, Int] =
      graph.shared
        .flatMap(facts.share(_).toList)
        .flatMap(_.consumers.map(c => c.replacement -> c.op))
        .toMap

    /** The facts joins of each key, by ascending id. */
    private[ResultKey] lazy val joinsByKey: Map[ResultKey, List[Int]] =
      tree.keys.indices.toList
        .filter(j => facts.op(j).body.isInstanceOf[OpBody.Join])
        .flatMap(j => tree.keys(j).map(_ -> j))
        .groupMap(_._1)(_._2)

    private val heldByStage = scala.collection.mutable.HashMap.empty[Int, Map[ResultKey, Held]]

    /** The filter conjuncts the facts hold per key among `stage`'s operators ([[termsByKey]]), by
      * its id.
      */
    private[ResultKey] def held(stage: Stage): Map[ResultKey, Held] =
      heldByStage.getOrElseUpdate(stage.id, termsByKey(facts, graph, stage, tree))

  object Context:

    /** The context of one measurement of `facts` run as `graph`, its facts tree built at once. */
    def apply(facts: PlanFacts, graph: StageGraph): Context = new Context(facts, graph, Budget())

    /** [[apply]] within other budgets: for a test comparing keys built with none. */
    private[engine] def bounded(
        facts: PlanFacts,
        graph: StageGraph,
        maxNodes: Int,
        maxWork: Long,
        maxDepth: Int
    ): Context =
      new Context(facts, graph, Budget(maxNodes, maxWork, maxDepth))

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
    *
    * A target teaches only where its parent agrees with the facts target's (amendment E2): the
    * nearest operator above each that passes rows on (a projection, an order, a window; a chain of
    * unions read as its top one, since DuckDB nests an n-ary union as binary ones) has one key in
    * both trees, or both are at the top of `stage`. In a task the top is the root of a final stage
    * and the body under a producer's send; in the facts it is an operator with nothing above it
    * among the stage's own operators but operators passing rows on, a share's replacement read
    * where its consumer stands and a materialized CTE in no stage passed through from its body. Any
    * optimizer the facts call leaves out that moves a predicate or an operator around a target
    * changes that parent, or makes it keyless. Nothing of a statement teaches when a task's filter
    * statistics may move a predicate the facts do not show moved ([[statisticsMayMove]], amendment
    * E4).
    *
    * Rules F3 to F6: the full statistics pass a task runs and the facts call does not pushes into
    * each side of an inner, semi or right semi join on two bare integral columns the other side's
    * key range (`propagate_join.cpp` 210-232, 429-476): into the scan's static filters when the
    * scan holds none, else into a FILTER operator above it (`pushdown_get.cpp` 152-155), which keys
    * as the scan does. So the terms are compared per key (F4), as multisets: those of every task
    * operator holding the key (a table scan's static filter terms and every filter's terms) against
    * those of the facts operators of `stage` holding it (a get's pushed `filters` and every
    * filter's `terms`, a filter's column named as its get names it when it traces there through
    * filters and projections, as qod-node names a task filter's, the term left out otherwise), once
    * the stage writer's bounds for task `task` (its index in `stage`: its range of the cut, each
    * keep) are set aside from a get's key, compared by value. A key with no get (a region over a
    * join, a HAVING filter's key) is compared by the same rule over its filters' terms alone: a
    * HAVING term names an aggregate's result, which traces to no scan, so it is left out on both
    * sides. Alike, nothing changes. Extra `>=` or `<=` terms on one integral column alone, every
    * facts term held, leave every operator holding the key, and those above them up to, not
    * including, the topmost ancestor join that may have derived them, unable to teach: one the task
    * reports inner, semi or right semi whose facts join of the same key compares two bare columns,
    * one of which may stand for that column of a get of the key through copies and join pairs. The
    * topmost, not the nearest (F5): a join's range is pushed into its whole child subtree, where
    * the filter combiner carries it across a lower join's pair on the same key to that join's other
    * side, so a lower join of the same key may have lost rows too. And the topmost join that may
    * push a range at all (reported inner, semi or right semi, whatever its keys) must be that one
    * (G4): a higher one may have pushed a range that the filter combiner carried down, so when it
    * does not explain the terms, nothing does. Any other difference leaves every operator holding
    * the key and every operator above them unable to teach. A facts term the task lacks reads as
    * such a difference (F6), though DuckDB's filter combiner can keep a cut's tighter bound alone
    * and the statistics pass can drop a filter the table's statistics prove always true
    * (`filter_combiner.cpp`, `propagate_get.cpp` 198-242): strict, which only loses figures; to
    * relax once the live match rate is measured.
    *
    * Rules H2 and H3: a conjunct neither writer can name (a side that is not a bare column, a
    * column that traces to no scan) is no term, so terms alone read such ranges as alike. Both list
    * them per operator by identity (`unwritten`, rule H1: a digest of DuckDB's text of the
    * conjunct, its columns named as the terms name them or `?`), a facts filter's term whose column
    * traces to no get among them. A key whose task operators hold an identity the facts operators
    * of `stage` holding it do not, counting each as often as it is held, differs from the facts
    * beyond what any join explains; a count would let a conjunct the task dropped cancel one it
    * added. The stage writer's own (a NULL range's OR, `IS NOT NULL`, `false`) are first set aside
    * from a get's key where the task holds one of that shape ([[withoutWriters]]). One only the
    * facts hold is no difference: the statistics pass may drop one proven always true.
    *
    * Rule I2: an untraced column prints as `?` and its alias, so two untraced columns of one alias
    * still print alike, and a join's statistics range copies the join condition's alias: a task
    * conjunct of a form that range takes (`>=`, `<=`, or, merged by the filter combiner, `BETWEEN`
    * or `=`) on an untraced column, under an ancestor join that may push a range, differs whatever
    * the facts hold. An opaque task conjunct (a reference with no alias, rule I1) differs too. So a
    * task filter over a shared scan's compensation, whose references carry no alias, never teaches
    * when it lists one.
    */
  private[engine] def ofTask(
      facts: PlanFacts,
      graph: StageGraph,
      stage: Stage,
      task: Int,
      ops: Vector[ReportedOp]
  ): Map[Int, TaskKeyed] =
    Context(facts, graph).ofTask(stage, task, ops)

  /** [[ofTask]] over a measurement's context, every key built within its budget. */
  private def taskKeys(
      context: Context,
      stage: Stage,
      task: Int,
      ops: Vector[ReportedOp]
  ): Map[Int, TaskKeyed] =
    val facts  = context.facts
    val graph  = context.graph
    val tree   = context.tree
    val budget = context.budget
    TaskReports.tree(ops).fold(Map.empty[Int, TaskKeyed]) { kids =>
      val leaves                         = scanLeaves(facts, stage, ops)
      val n                              = ops.size
      val keys                           = Array.fill[Option[ResultKey]](n)(None)
      val pass                           = new Array[Boolean](n)
      val windowed                       = new Array[Boolean](n)
      val split                          = new Array[Boolean](n)
      val input                          = new Array[Boolean](n)
      val end                            = new Array[Int](n)
      def one(i: Int): Option[ResultKey] = kids(i) match
        case List(c) => keys(c)
        case _       => None
      def all(i: Int): Option[List[ResultKey]] =
        val ks = kids(i).map(keys(_))
        Option.when(ks.nonEmpty && ks.forall(_.isDefined))(ks.flatten)
      def leavesAt(i: Int): Option[List[Map[ResultKey, Int]]] =
        val ls = kids(i).map(c => keys(c).map(leavesOf(_, windowed(c))))
        Option.when(ls.nonEmpty && ls.forall(_.isDefined))(ls.flatten)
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
                inputKey(facts, tree, stage, e).map { (k, w) =>
                  windowed(i) = w
                  k
                }
              case None =>
                leaves.get(i).flatMap { g =>
                  split(i) = stage.reads.exists(r => r.op == g && r.cut.isDefined)
                  budget.get(g)
                }
          case "filter" if kids(i).size == 1 => leavesAt(i).flatMap(budget.region)
          case "pass" | "order" | "window"   =>
            pass(i) = true
            windowed(i) = op.kind == "window" || kids(i).headOption.exists(windowed(_))
            one(i)
          case "cross" => leavesAt(i).flatMap(budget.region)
          case "join"  =>
            kids(i) match
              case List(a, b) =>
                op.join.flatMap(t =>
                  keys(a)
                    .zip(keys(b))
                    .flatMap((ka, kb) => budget.joined(t, ka -> windowed(a), kb -> windowed(b)))
                )
              case _ => None
          case "aggregate" =>
            op.groups
              .zip(one(i))
              .flatMap((g, c) => budget.aggregate(g, math.max(1, op.sets.getOrElse(1)), c))
          case "limit" =>
            one(i).flatMap(budget.limit(op.limit.getOrElse(-1L), op.offset.getOrElse(0L), _))
          case "topn" =>
            one(i).flatMap(budget.topN(op.limit.getOrElse(-1L), op.offset.getOrElse(0L), _))
          case "union" => all(i).flatMap(budget.unionAll)
          case _       => None
      }
      val parent = parents(n, kids(_))
      val target = targetsOf(keys, i => keys(i).isDefined && !pass(i) && !input(i), parent)
      // Rows cut short from above: an early limit's input, or the probe side of a join (or a
      // cross product) that ends on an empty build and whose build side, or itself, reported no
      // rows. Pre-order, so a parent is seen before its children.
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
      // E2: the facts target of each key, and where each tree's target sits.
      val factsTarget              = context.targets
      val inStage                  = stage.ops.map(_.op).toSet
      val consumerOf               = context.consumerOf
      def factsParent(i: Int): Int = tree.parent(consumerOf.getOrElse(i, i))
      def isUnion(i: Int): Boolean = facts.op(i).body match
        case OpBody.SetOperation(s, true) => s.equalsIgnoreCase("union")
        case _                            => false
      @annotation.tailrec
      def factsUnionTop(u: Int): Int =
        val p = factsParent(u)
        if p >= 0 && inStage(p) && isUnion(p) then factsUnionTop(p) else u
      val staged = context.staged
      @annotation.tailrec
      def factsAbove(from: Int): Above =
        val at = factsParent(from)
        if at < 0 then Above.Top
        else if !inStage(at) then
          facts.op(at).body match
            // A materialized CTE in no stage: the stage writer renders its body in its place.
            case _: OpBody.MaterializedCte
                if !staged(at) && facts.op(at).children.lift(1).contains(from) =>
              factsAbove(at)
            case _ => Above.Top
        else
          facts.op(at).body match
            // A materialized CTE stands over its definition without reading its rows.
            case _: OpBody.MaterializedCte if facts.op(at).children.headOption.contains(from) =>
              Above.Under(None)
            case _ if tree.pass(at) => factsAbove(at)
            case _ if isUnion(at)   => Above.Under(tree.keys(factsUnionTop(at)))
            case _                  => Above.Under(tree.keys(at))
      @annotation.tailrec
      def taskUnionTop(u: Int): Int =
        val p = parent(u)
        if p >= 0 && ops(p).kind == "union" then taskUnionTop(p) else u
      @annotation.tailrec
      def taskAbove(from: Int): Above =
        val at = parent(from)
        if at < 0 then Above.Top
        else
          ops(at).kind match
            case "send"                      => Above.Top
            case "pass" | "order" | "window" => taskAbove(at)
            case "union"                     => Above.Under(keys(taskUnionTop(at)))
            case _                           => Above.Under(keys(at))
      def agrees(i: Int): Boolean =
        keys(i)
          .flatMap(factsTarget.get)
          .exists(t => inStage(t) && agree(taskAbove(i), factsAbove(t)))
      val finalStage = stage.id == graph.finalStage
      val moves      = context.moves
      // Rules F3 and F4: per key, the terms of the task's scans and filters holding it against the
      // facts' gets and filters of this stage holding it, the stage writer's own bounds for this
      // task set aside. A key range on one integral column that a join of the task may have derived
      // from its other side's statistics (propagate_join.cpp, CreateFilterFromJoinStats) leaves
      // that join and what lies above it as planned: nothing teaches from the key's operators up to
      // the topmost such join. Anything else leaves the rows of every operator above them unknown.
      val unlike    = new Array[Boolean](n)
      val factsHeld = context.held(stage)
      (0 until n).groupBy(keys(_)).foreach {
        case (Some(k), held) =>
          val filtering = held.filter(i => ops(i).kind == "get" || ops(i).kind == "filter")
          val own       = filtering.toList.flatMap(ops(_).terms)
          val read      = k match
            case Region(m) if m.size == 1 =>
              m.head match
                case (Get(g), 1) => stage.reads.find(_.op == g)
                case _           => None
            case _ => None
          val listed           = filtering.toList.flatMap(ops(_).unwritten)
          val (blind, orsHeld) = read.fold((listed, false))(withoutWriters(_, task, listed))
          val writer           = read.toList.flatMap(writerTerms(_, task, folded = !orsHeld))
          val factsKey         = factsHeld.getOrElse(k, Held.None)
          val pushable         = held.exists(i => ancestors(i, parent).exists(p => mayPush(ops(p))))
          val verdict          =
            if blind.exists(distrusted(_, pushable)) ||
              blind.map(_.id).diff(factsKey.ids).nonEmpty
            then Terms.Other
            else termsAgainst(factsKey.terms, own, writer)
          verdict match
            case Terms.Same      => ()
            case Terms.Other     => held.foreach(upFrom(_, -1, parent, unlike))
            case Terms.Ranged(c) =>
              val gets = k match
                case Region(m) => m.keys.collect { case Get(g) => g }.toList
                case _         => Nil
              held.foreach { i =>
                val explained = ancestors(i, parent)
                  .filter(p => mayPush(ops(p)))
                  .lastOption
                  .filter(p => gets.exists(g => narrowsBy(context, ops(p), keys(p), g, c)))
                upFrom(i, explained.getOrElse(-1), parent, unlike)
              }
        case _ => ()
      }
      (0 until n).flatMap { i =>
        keys(i).map { k =>
          val teaches =
            !moves && !unlike(i) && !input(i) && !filtered(i) && !cutShort(i) &&
              !(finalStage && ops(i).streamed) && (!target(i) || agrees(i))
          i -> TaskKeyed(k, target(i), split(i), teaches, input(i))
        }
      }.toMap
    }

  /** A key's filter conjuncts in the facts: its terms, and the identities of those no term carries.
    */
  private final case class Held(terms: List[GetFilter], ids: List[String]):
    def ++(other: Held): Held = Held(terms ++ other.terms, ids ++ other.ids)

  private object Held:
    val None: Held = Held(Nil, Nil)

  /** The filter conjuncts the facts hold per key among `stage`'s operators (rules F4 and H2): each
    * get's pushed `filters` and each filter operator's `terms`, a filter's column named as its get
    * names it when it traces to one ([[tracedName]]), the term left out otherwise (qod-node lists
    * such a term among the filter's `unwritten` too, as a task names its column nowhere); and the
    * identities of every get's and filter's `unwritten`.
    */
  private def termsByKey(
      facts: PlanFacts,
      graph: StageGraph,
      stage: Stage,
      tree: FactsTree
  ): Map[ResultKey, Held] =
    val inStage  = stage.ops.map(_.op).toSet
    val replaced = graph.shared
      .flatMap(facts.share(_).toList)
      .flatMap(_.consumers.map(c => c.op -> c.replacement))
      .toMap
    facts.operators.indices
      .filter(inStage)
      .flatMap { j =>
        tree.keys(j).map { k =>
          val op   = facts.op(j)
          val held = op.body match
            case g: OpBody.Get    => Held(g.filters, op.unwritten.map(_.id))
            case f: OpBody.Filter =>
              val named = f.terms.flatMap(t =>
                tracedName(facts, stage, replaced, j, t.column, 0)
                  .map(GetFilter(_, t.op, t.typeName, t.values))
              )
              Held(named, op.unwritten.map(_.id))
            case _ => Held.None
          k -> held
        }
      }
      .groupMapReduce(_._1)(_._2)(_ ++ _)

  /** The name the get under facts operator `above` gives column `col` of `above`'s input, as
    * qod-node's `TracedColumnName` reads a task filter's input: down through filters (which answer
    * their input's columns) and projections passing the column on as a bare reference (`from`) to
    * the get that reads it, never through any other operator, a stage input (a task reads an
    * exchange there) or a share's consumer's compensation past its own operators; none when the
    * column traces to no get's own column.
    */
  @annotation.tailrec
  private def tracedName(
      facts: PlanFacts,
      stage: Stage,
      replaced: Map[Int, Int],
      above: Int,
      col: Int,
      hops: Int
  ): Option[String] =
    val below = facts.op(above).children match
      case List(c) if !stage.inputs.exists(i => i.op == above && i.slot == 0) =>
        Some(replaced.getOrElse(c, c))
      case _ => None
    below match
      case Some(b) if hops <= facts.operators.size =>
        val op     = facts.op(b)
        val column = facts.columns.lift(col).filter(_ => op.output.contains(col))
        op.body match
          case _: OpBody.Get =>
            column
              .filterNot(_.virtual)
              .flatMap(_.source)
              .filter(s => s.op == b && s.column.nonEmpty)
              .map(_.column)
          case _: OpBody.Filter  => tracedName(facts, stage, replaced, b, col, hops + 1)
          case OpBody.Projection =>
            column.flatMap(_.from) match
              case Some(from) => tracedName(facts, stage, replaced, b, from, hops + 1)
              case None       => None
          case _ => None
      case _ => None

  /** How a key's task terms compare with the facts' (rules F3 and F4). */
  private enum Terms:
    case Same
    case Ranged(column: String)
    case Other

  /** The integral types DuckDB names (`LogicalType::ToString`): bounds compared as integers. */
  private val Integral =
    Set("TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT") ++
      Set("UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT", "UHUGEINT")

  /** A constant of type `typeName` as compared: an integer for an integral type when it reads as
    * one, else its text.
    */
  private def valueOf(typeName: String, text: String): Either[String, BigInt] =
    if Integral(typeName.toUpperCase(Locale.ROOT)) then
      scala.util.Try(BigInt(text.trim)).toOption.toRight(text)
    else Left(text)

  private def sameColumn(a: String, b: String): Boolean =
    IdentifierFold.fold(a) == IdentifierFold.fold(b)

  /** Two terms alike: one column, one operator, one type and the same constants by value. */
  private def sameTerm(a: GetFilter, b: GetFilter): Boolean =
    sameColumn(a.column, b.column) && a.op == b.op && a.typeName == b.typeName &&
      a.values.size == b.values.size &&
      a.values.zip(b.values).forall((x, y) => valueOf(a.typeName, x) == valueOf(b.typeName, y))

  /** Whether task term `t` is the stage writer's bound `w`: its column, its operator and its
    * constant by value (an integral one as an integer), whatever type each was written with.
    */
  private def isBound(t: GetFilter, w: GetFilter): Boolean =
    sameColumn(t.column, w.column) && t.op == w.op && t.values.size == 1 && w.values.size == 1 &&
      valueOf(t.typeName, t.values.head) == valueOf(t.typeName, w.values.head)

  /** The terms the stage writer adds to `read` in task `task` (`stage_sql.cpp`): each keep's
    * `column >= lo` and `column <= hi`, and the task's range of the cut, `column >= lo` and
    * `column < hi`, an absent bound adding none. A range holding the NULLs is written as an OR, no
    * term, unless DuckDB `folded` it into its bounds on a column holding no NULLs (I6.4): its
    * bounds count only when the task holds no OR of the writer's ([[withoutWriters]]).
    */
  private def writerTerms(read: StageRead, task: Int, folded: Boolean): List[GetFilter] =
    val keeps = read.keep.flatMap(k =>
      k.lo.zip(k.hi).toList.flatMap { (lo, hi) =>
        List(
          GetFilter(k.column, ">=", k.typeName, List(lo)),
          GetFilter(k.column, "<=", k.typeName, List(hi))
        )
      }
    )
    val cut = read.cut.toList.flatMap(c =>
      c.ranges
        .lift(task)
        .filter(r => !r.nulls || folded)
        .toList
        .flatMap(r =>
          r.lo.map(lo => GetFilter(c.column, ">=", c.typeName, List(lo))).toList ++
            r.hi.map(hi => GetFilter(c.column, "<", c.typeName, List(hi)))
        )
    )
    keeps ++ cut

  /** `listed`, a key's task conjuncts no term carries, less those the stage writer adds to `read`
    * in task `task` that the task holds (rule H3), matched by shape, never by count: a keep with no
    * bound (`false`: a constant, no column), and the task's range of the cut holding the NULLs and
    * a bound (`x < b OR x IS NULL`: an OR on the cut column) or neither (`IS NOT NULL` on it).
    * Answers what is left and whether an OR of the writer's was among them: when none was, a NULL
    * range's bounds may have been folded into terms (DuckDB folds the OR on a column holding no
    * NULLs). Residual (M6.10): a shape matches whoever wrote it, so beside the user's own conjunct
    * of a writer's shape on the cut column (an OR, `IS NOT NULL`), the user's may be the one set
    * aside and the writer's, which no facts hold, left to differ: an over-refusal only.
    */
  private def withoutWriters(
      read: StageRead,
      task: Int,
      listed: List[Unwritten]
  ): (List[Unwritten], Boolean) =
    val keeps = read.keep.filter(_.lo.isEmpty).map(_ => "VALUE_CONSTANT" -> Option.empty[String])
    val cut   = read.cut.toList.flatMap(c =>
      c.ranges.lift(task).toList.flatMap { r =>
        val bounded = r.lo.nonEmpty || r.hi.nonEmpty
        if bounded && r.nulls then List("CONJUNCTION_OR" -> Some(c.column))
        else if !bounded && !r.nulls then List("OPERATOR_IS_NOT_NULL" -> Some(c.column))
        else Nil
      }
    )
    def shaped(u: Unwritten, kind: String, column: Option[String]): Boolean =
      u.kind == kind && (column match
        case Some(name) => u.columns.size == 1 && sameColumn(u.columns.head, name)
        case None       => u.columns.isEmpty)
    (keeps ++ cut).foldLeft((listed, false)) { case ((left, ors), (kind, column)) =>
      left.indexWhere(shaped(_, kind, column)) match
        case -1 => (left, ors)
        case at => (left.patch(at, Nil, 1), ors || kind == "CONJUNCTION_OR")
    }

  /** Whether task conjunct `u` reads as a difference whatever the facts hold (rule I2): `opaque`
    * (its text tells nothing), or, when `pushable` (an ancestor of the key's operators may push a
    * range, [[mayPush]]), a conjunct of a form a join's range takes ([[JoinRangeKinds]]) on a
    * column that traces to no scan (`?`-prefixed): its column, carrying the join condition's alias,
    * can print as a dropped user conjunct did.
    */
  private def distrusted(u: Unwritten, pushable: Boolean): Boolean =
    u.opaque || pushable && JoinRangeKinds(u.kind) && u.columns.exists(_.startsWith("?"))

  /** The forms a join's statistics range takes in a task: `CreateFilterFromJoinStats` writes a `>=`
    * and a `<=` (`propagate_join.cpp` 452, 457) and pushes them through `FilterPushdown`, whose
    * filter combiner may write the pair as one `BETWEEN`, or as `=` when the bounds are equal
    * (`filter_combiner.cpp` 205-221).
    */
  private val JoinRangeKinds = Set(
    "COMPARE_GREATERTHANOREQUALTO",
    "COMPARE_LESSTHANOREQUALTO",
    "COMPARE_BETWEEN",
    "COMPARE_EQUAL"
  )

  /** Whether task operator `op` may push a key range into a scan below it from its other side's
    * statistics: a join that may ([[joinPushes]]), or a delim join (reported `other`), which holds
    * a join and never explains a range (M6.6).
    */
  private def mayPush(op: ReportedOp): Boolean =
    joinPushes(op) || op.kind == "other" && op.physical.endsWith("_DELIM_JOIN")

  /** Whether task operator `op` is a join that may push a key range into a scan below it from its
    * other side's statistics (`propagate_join.cpp` 210-232): an inner, semi or right semi join as
    * the task reports it, whatever its keys.
    */
  private def joinPushes(op: ReportedOp): Boolean =
    op.kind == "join" &&
      op.join.exists(t => Set("INNER", "SEMI", "RIGHT_SEMI")(t.toUpperCase(Locale.ROOT)))

  /** Removes the first of `ts` that `p` holds for, when one does. */
  private def withoutFirst(ts: List[GetFilter], p: GetFilter => Boolean): List[GetFilter] =
    ts.indexWhere(p) match
      case -1 => ts
      case at => ts.patch(at, Nil, 1)

  /** A key's task terms against its facts terms as multisets (rules F3 and F4), once the writer's
    * bounds for the task that the task terms hold are set aside (a bound DuckDB merged into a
    * tighter one is not the writer's, so it stays): alike; a difference that is only extra `>=` or
    * `<=` terms on one integral column, with every facts term held, which a join's statistics may
    * have added (`Ranged`); anything else.
    */
  private def termsAgainst(
      filters: List[GetFilter],
      terms: List[GetFilter],
      writer: List[GetFilter]
  ): Terms =
    val own              = writer.foldLeft(terms)((left, w) => withoutFirst(left, isBound(_, w)))
    val (extra, missing) =
      filters.foldLeft((own, List.empty[GetFilter])) { case ((left, gone), f) =>
        if left.exists(sameTerm(_, f)) then (withoutFirst(left, sameTerm(_, f)), gone)
        else (left, f :: gone)
      }
    def ranged(t: GetFilter): Boolean =
      (t.op == ">=" || t.op == "<=") && t.values.size == 1 &&
        valueOf(t.typeName, t.values.head).isRight
    if extra.isEmpty && missing.isEmpty then Terms.Same
    else if missing.isEmpty && extra.forall(ranged) &&
      extra.map(t => IdentifierFold.fold(t.column)).distinct.size == 1
    then Terms.Ranged(extra.head.column)
    else Terms.Other

  /** Report operator `i`'s ancestors, nearest first. */
  private def ancestors(i: Int, parent: Array[Int]): List[Int] =
    Iterator.iterate(parent(i))(p => if p < 0 then -1 else parent(p)).takeWhile(_ >= 0).toList

  /** Marks `i` and its ancestors up to, not including, `stop` (-1: every one). */
  private def upFrom(i: Int, stop: Int, parent: Array[Int], marks: Array[Boolean]): Unit =
    var at = i
    while at >= 0 && at != stop do
      marks(at) = true
      at = parent(at)

  /** Which get columns a facts column may stand for, as a range DuckDB pushes down on it reaches
    * them: back through `from` (a projection's copy), a compensation's copies of the shares the
    * graph runs, and across every column pair of a join (DuckDB's filter combiner carries a
    * constant bound across a join's equality to its other side, `filter_combiner.cpp`; any pair is
    * taken, more than the combiner follows, so a join is read as a scan's at least as often as it
    * may be one). A column comes from a get column when its `source` names it.
    */
  private final class Reaches(facts: PlanFacts, graph: StageGraph):
    private val copies: Map[Int, List[Int]] =
      graph.shared
        .flatMap(facts.share(_).toList)
        .flatMap(_.consumers.flatMap { c =>
          facts.op(c.replacement).output.zip(c.from).collect { case (o, Some(from)) => o -> from }
        })
        .groupMap(_._1)(_._2)
    private val partners: Map[Int, List[Int]] =
      facts.operators.toList
        .flatMap { o =>
          val conditions = o.body match
            case j: OpBody.Join      => j.conditions
            case d: OpBody.DelimJoin => d.conditions
            case _                   => Nil
          conditions.flatMap(c =>
            (c.left, c.right) match
              case (Some(FactKey.Col(l, _)), Some(FactKey.Col(r, _))) => List(l -> r, r -> l)
              case _                                                  => Nil
          )
        }
        .groupMap(_._1)(_._2)

    /** Whether facts column `col` may stand for column `column` of get `get`. */
    def apply(col: Int, get: Int, column: String): Boolean =
      val seen    = scala.collection.mutable.Set.empty[Int]
      var pending = List(col)
      var found   = false
      while !found && pending.nonEmpty do
        val c = pending.head
        pending = pending.tail
        if c >= 0 && c < facts.columns.size && seen.add(c) then
          val fc = facts.columns(c)
          found = fc.source.exists(s => s.op == get && sameColumn(s.column, column))
          pending = fc.from.toList ++ copies.getOrElse(c, Nil) ++ partners.getOrElse(c, Nil) ++
            pending
      found

  /** Whether task join `op`, keyed `key`, may have pushed a key range on column `column` into get
    * `get`'s scan from its other side's statistics (`propagate_join.cpp` 210-232): an inner, semi
    * or right semi join as the task reports it, whose facts join of the same key (exactly one) has
    * a condition comparing two bare columns, neither `IS [NOT] DISTINCT FROM`, one of which may
    * stand for that column ([[Reaches]]).
    */
  private def narrowsBy(
      context: Context,
      op: ReportedOp,
      key: Option[ResultKey],
      get: Int,
      column: String
  ): Boolean =
    joinPushes(op) &&
      key.exists { k =>
        context.joinsByKey.getOrElse(k, Nil) match
          case List(only) =>
            context.facts.op(only).body match
              case j: OpBody.Join =>
                j.conditions.exists(c =>
                  c.op != "distinct" && c.op != "not_distinct" && c.op != "expr" &&
                    ((c.left, c.right) match
                      case (Some(FactKey.Col(l, None)), Some(FactKey.Col(r, None))) =>
                        context.reaches(l, get, column) || context.reaches(r, get, column)
                      case _ => false)
                )
              case _ => false
          case _ => false
      }

  /** Whether a task of `graph` may have DuckDB's filter statistics pass move a predicate the facts
    * do not show moved, so that no in-stage figure of the statement teaches (amendment E4). The
    * pass runs in every task and never in the facts call (`facts_plan.cpp` leaves out statistics
    * propagation): `FilterStatisticsOptimizer` (`filter_statistics.cpp`) starts only on a plan that
    * holds, after the filter pushdown, a filter over more than one table binding; it simplifies
    * every expression of the plan against the tables' statistics (a disjunct proven false, a
    * COALESCE child proven NULL), and once a filter's bindings shrank it runs the filter pushdown
    * again, and the join order later places a join condition left with one side's columns in that
    * side: what is left of a predicate lands in a lower operator, a scan included, and a target
    * below reads fewer rows under the parent it had.
    *
    * A task's statement is the facts' plan rendered again, so what starts the pass is in the facts.
    * They list a filter's column-against-constant conjuncts and drop any other (`plan_facts.cpp`,
    * `ConjunctFacts`), so they cannot tell a filter of terms alone from one holding a predicate
    * over several tables: every filter that may hold a predicate over several bindings counts, one
    * over a single table's rows never ([[manyBindings]]). A join condition that is a comparison, of
    * columns or of expressions, stays a join condition when the task's pushdown takes the join
    * apart again (`LogicalComparisonJoin::ExtractJoinConditions`), so it starts nothing, and the
    * pass simplifies it only once a filter that counts started it. An expression condition and an
    * any join's condition may come back as a filter over the join (an IN the pushdown defers,
    * `pushdown_cross_product.cpp`), and count. The statement's own operators count, and those of
    * the shares the graph runs, which the stage writer renders in its tasks.
    */
  def statisticsMayMove(facts: PlanFacts, graph: StageGraph): Boolean =
    val shared = graph.shared.flatMap(facts.share(_).toList)
    val roots  = facts.root :: shared.flatMap(s => s.cover :: s.consumers.map(_.replacement))
    val seen   = scala.collection.mutable.Set.empty[Int]
    def visit(id: Int): Unit = if seen.add(id) then facts.op(id).children.foreach(visit)
    roots.foreach(visit)
    def mayFilter(c: Condition): Boolean = c.op == "expr" || c.left.isEmpty || c.right.isEmpty
    seen.exists { id =>
      val op = facts.op(id)
      op.body match
        case _: OpBody.Filter    => op.children.headOption.forall(manyBindings(facts, _))
        case j: OpBody.Join      => j.conditions.exists(mayFilter)
        case d: OpBody.DelimJoin => d.conditions.exists(mayFilter)
        case _: OpBody.AnyJoin   => true
        case _                   => false
    }

  /** Whether a filter over facts operator `id` may hold a predicate over more than one table
    * binding (`filter_statistics.cpp` `HasMultipleBindings`), in the task too: its statement is the
    * facts' plan rendered again, whose filter pushdown carries a filter through what passes column
    * references on. A get, a dummy scan and a delim get answer one binding; a projection, a filter,
    * an order, a top-n, a limit and a distinct may hand on their child's (pushdown goes through a
    * projection's expressions), a set operation any of its children's, a materialized CTE its
    * body's, a CTE reference its definition's, a semi or anti join its kept side's; an aggregate
    * answers one binding each for its groups, its calls and its `GROUPING()` calls, and pushdown
    * carries a predicate on its groups, if it has any, into its child; any other operator (a join
    * of another type, a cross product, a window, an empty result) may answer several.
    */
  private def manyBindings(facts: PlanFacts, id: Int, seen: Set[Int] = Set.empty): Boolean =
    val op                        = facts.op(id)
    def at(i: Int): Boolean       = seen(i) || manyBindings(facts, i, seen + id)
    def child(slot: Int): Boolean = op.children.lift(slot).forall(at)
    op.body match
      case _: OpBody.Get | OpBody.DummyScan | _: OpBody.DelimGet => false
      case OpBody.Projection | _: OpBody.Filter | _: OpBody.Order | _: OpBody.TopN |
          _: OpBody.Limit | _: OpBody.Distinct =>
        child(0)
      case _: OpBody.SetOperation    => op.children.isEmpty || op.children.exists(at)
      case _: OpBody.MaterializedCte => child(1)
      case OpBody.CteRef(cteId)      => facts.cteDefinition(cteId).forall(at)
      case a: OpBody.Aggregate       =>
        List(a.groups, a.aggregates, a.groupingCalls).count(_.nonEmpty) > 1 ||
        a.groups.nonEmpty && child(0)
      case j: OpBody.Join =>
        j.joinType match
          case "semi" | "anti"             => child(0)
          case "right_semi" | "right_anti" => child(1)
          case _                           => true
      case _ => true

  /** Whether `child` is the probe side (child 0) of `p`, a join that ends on an empty build side
    * (amendment D; whatever its physical type, conservatively) or a cross product (which finishes
    * at its first probe chunk on an empty right side), when its build side (child 1) reported no
    * rows or `p` itself reported none: an inner or a semi join drops a build row whose key is NULL
    * before its hash table (`join_hashtable.cpp` `PrepareKeys`), so a build side that reported rows
    * can leave the table empty and the probe skipped (amendment D2).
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
      case List(probe, build) => probe == child && (ops(build).rows == 0 || op.rows == 0)
      case _                  => false)

  /** The key a qod_input of exchange `exchange` stands for (D7), and whether its rows are a
    * window's: the facts operator feeding the stage's input of that exchange (a CTE reference's
    * own, which is its definition's; else the child the input replaces), when every input of the
    * exchange in the stage stands for one key.
    */
  private def inputKey(
      facts: PlanFacts,
      tree: FactsTree,
      stage: Stage,
      exchange: Int
  ): Option[(ResultKey, Boolean)] =
    val fed = stage.inputs.filter(_.exchange == exchange).map { in =>
      facts.operators
        .lift(in.op)
        .flatMap(owner =>
          owner.body match
            case _: OpBody.CteRef => Some(in.op)
            case _                => owner.children.lift(in.slot)
        )
        .filter(tree.keys.indices.contains)
        .flatMap(id => tree.keys(id).map(_ -> tree.windowed(id)))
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
      // One candidate needs no column check: a get two scans claim is dropped (scanLeaves).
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
