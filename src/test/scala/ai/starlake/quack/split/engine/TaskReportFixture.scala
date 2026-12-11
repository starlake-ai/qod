package ai.starlake.quack.split.engine

import io.circe.Json

/** A task's report as qod-node would answer it (`task_report.cpp`) if DuckDB kept the planner's
  * order: the facts subtree of the stage's root in pre-order (a producer stage's under the wrapper
  * the stage writer gives it: an order over the counts' aggregate over the send over a projection),
  * as the stage writer renders it (a materialized CTE in no stage, so its body; a consumer of a
  * share the graph runs replaced by its compensation), each stage input read as a qod_input scan,
  * each facts get as a table scan of its table reading its output columns, the columns its pushed
  * filters name and its read's cut and keep columns (a scan's columns read hold its filter-only
  * ones), its terms the get's pushed filters and the bounds the stage writer adds for task `task`
  * (its read's keep bounds and its range of the cut), each filter's terms the facts filter's whose
  * column traces to a scan through filters and projections, each scan's and filter's unwritten
  * conjuncts the facts operator's plus, on a scan, the stage writer's own (`writerEntries`), an
  * n-ary union all as DuckDB's nested binary unions, the rows from `rows`. With `nullFree`, the cut
  * columns hold no NULLs: DuckDB folds a range holding the NULLs, `x < b OR x IS NULL`, into its
  * bounds as terms, and drops an `IS NOT NULL` as always true. Answers the report and, per reported
  * operator, the facts id it stands for (-1 for the producer's wrapper, an input scan or a union
  * DuckDB adds).
  */
object TaskReportFixture:

  /** A join type as qod-node writes it: DuckDB's `JoinType` name (`EnumUtil`). */
  def joinName(joinType: String): String =
    joinType match
      case "full" => "OUTER"
      case other  => other.toUpperCase(java.util.Locale.ROOT)

  def reportOf(
      facts: PlanFacts,
      graph: StageGraph,
      stage: Stage,
      rows: Int => Long,
      task: Int = 0,
      nullFree: Boolean = false
  ): (Vector[ReportedOp], Vector[Int]) =
    val replaced: Map[Int, Int] =
      graph.shared
        .flatMap(facts.share(_).toList)
        .flatMap(_.consumers.map(c => c.op -> c.replacement))
        .toMap
    def input(in: StageInput, fed: Int): (ReportedOp, Int) =
      ReportedOp("get", "TABLE_SCAN", 0, rows(fed), exchange = Some(in.exchange)) -> -1
    def scan(id: Int, g: OpBody.Get): ReportedOp =
      val read   = stage.reads.find(_.op == id)
      val aside  = read.toList.flatMap(r => r.cut.map(_.column).toList ++ r.keep.map(_.column))
      val output =
        facts.op(id).output.flatMap(facts.columns.lift).filterNot(_.virtual).flatMap(_.name)
      val filtered = (g.filters.map(_.column) ++ aside).distinct
      ReportedOp(
        "get",
        "TABLE_SCAN",
        0,
        rows(id),
        table = Some(s"${g.catalog}.${g.schema}.${g.table}"),
        columns = (output ++ filtered).distinct,
        filtered = filtered,
        terms = g.filters ++ read.toList.flatMap(writerTerms(_, task, nullFree)),
        unwritten = facts.op(id).unwritten ++ read.toList.flatMap(writerEntries(_, task, nullFree))
      )
    // A filter's terms as qod-node reports them (task_report.cpp FilterTerms): each facts term
    // whose column traces, as the task renders the plan, down through filters and projections
    // copying it to a get's own column, named as that get names it; any other left out.
    def traced(above: Int, col: Int, hops: Int): Option[String] =
      val input = stage.inputs.exists(i => i.op == above && i.slot == 0)
      facts.op(above).children match
        case List(c) if !input && hops <= facts.operators.size =>
          val b      = replaced.getOrElse(c, c)
          val below  = facts.op(b)
          val column = facts.columns.lift(col).filter(_ => below.output.contains(col))
          below.body match
            case _: OpBody.Get =>
              column.filterNot(_.virtual).flatMap(_.source).filter(_.op == b).map(_.column)
            case _: OpBody.Filter  => traced(b, col, hops + 1)
            case OpBody.Projection => column.flatMap(_.from).flatMap(traced(b, _, hops + 1))
            case _                 => None
        case _ => None
    def filterTerms(id: Int, f: OpBody.Filter): List[GetFilter] =
      f.terms.flatMap(t => traced(id, t.column, 0).map(GetFilter(_, t.op, t.typeName, t.values)))
    def visit(at: Int): Vector[(ReportedOp, Int)] =
      val id = replaced.getOrElse(at, at)
      val op = facts.op(id)
      op.body match
        case _: OpBody.MaterializedCte                           => visit(op.children(1))
        case _: OpBody.CteRef if stage.inputs.exists(_.op == id) =>
          Vector(input(stage.inputs.find(_.op == id).get, id))
        case _ =>
          val kids = op.children.toVector.zipWithIndex.map { (c, slot) =>
            stage.inputs.find(i => i.op == id && i.slot == slot) match
              case Some(in) => Vector(input(in, c))
              case None     => visit(c)
          }
          val n = kids.size
          op.body match
            case OpBody.SetOperation(s, true) if s.equalsIgnoreCase("union") && n > 2 =>
              // DuckDB's PhysicalUnion is binary: ((a, b), c), the outer one the facts operator.
              val nested = kids.tail.init.foldLeft(kids.head) { (acc, k) =>
                ((ReportedOp("union", "UNION", 2, rows(id)) -> -1) +: acc) ++ k
              }
              ((ReportedOp("union", "UNION", 2, rows(id)) -> id) +: nested) ++ kids.last
            case _ =>
              val self = op.body match
                case g: OpBody.Get    => scan(id, g)
                case f: OpBody.Filter =>
                  ReportedOp(
                    "filter",
                    "FILTER",
                    n,
                    rows(id),
                    terms = filterTerms(id, f),
                    unwritten = op.unwritten
                  )
                case OpBody.Projection   => ReportedOp("pass", "PROJECTION", n, rows(id))
                case OpBody.CrossProduct => ReportedOp("cross", "CROSS_PRODUCT", n, rows(id))
                case j: OpBody.Join      =>
                  ReportedOp("join", "HASH_JOIN", n, rows(id), join = Some(joinName(j.joinType)))
                case a: OpBody.Aggregate =>
                  ReportedOp(
                    "aggregate",
                    if a.groups.isEmpty then "UNGROUPED_AGGREGATE" else "HASH_GROUP_BY",
                    n,
                    rows(id),
                    groups = Some(a.groups.size),
                    sets = Some(math.max(1, a.sets.size))
                  )
                case d: OpBody.Distinct =>
                  ReportedOp(
                    "aggregate",
                    "HASH_GROUP_BY",
                    n,
                    rows(id),
                    groups = Some(if d.on.nonEmpty then d.on.size else op.output.size),
                    sets = Some(1)
                  )
                case OpBody.TopN(_, l, o) =>
                  ReportedOp("topn", "TOP_N", n, rows(id), limit = Some(l), offset = Some(o))
                case OpBody.Limit(l, o) =>
                  ReportedOp(
                    "limit",
                    "LIMIT",
                    n,
                    rows(id),
                    limit = Some(l.getOrElse(-1L)),
                    offset = Some(o.getOrElse(0L)),
                    early = true
                  )
                case _: OpBody.Order  => ReportedOp("order", "ORDER_BY", n, rows(id))
                case _: OpBody.Window => ReportedOp("window", "WINDOW", n, rows(id))
                case OpBody.SetOperation(s, true) if s.equalsIgnoreCase("union") =>
                  ReportedOp("union", "UNION", n, rows(id))
                case _: OpBody.CteRef    => ReportedOp("other", "CTE_SCAN", n, rows(id))
                case _: OpBody.DelimJoin => ReportedOp("other", "LEFT_DELIM_JOIN", n, rows(id))
                case _: OpBody.DelimGet  => ReportedOp("other", "DELIM_SCAN", n, rows(id))
                case OpBody.EmptyResult  => ReportedOp("other", "EMPTY_RESULT", n, rows(id))
                case OpBody.DummyScan    => ReportedOp("other", "DUMMY_SCAN", n, rows(id))
                case _                   => ReportedOp("other", "OTHER", n, rows(id))
              (self -> id) +: kids.flatten.toVector
    val body = visit(stage.root)
    // A producer's statement (stage_sql.cpp): the counts per exchange and partition, grouped and
    // ordered, over the send, over the body's columns and its partitions.
    val all =
      if stage.id == graph.finalStage then body
      else
        Vector(
          ReportedOp("order", "ORDER_BY", 1, 1L)                                            -> -1,
          ReportedOp("aggregate", "HASH_GROUP_BY", 1, 1L, groups = Some(2), sets = Some(1)) -> -1,
          ReportedOp("send", "INOUT_FUNCTION", 1, 1L)                                       -> -1,
          ReportedOp("pass", "PROJECTION", 1, rows(stage.root))                             -> -1
        ) ++ body
    (all.map(_._1), all.map(_._2))

  /** Every task of every stage of `graph` reported, the rows of facts operator `id` in task `t` of
    * stage `s` being `rows(s, t, id)`.
    */
  def entries(facts: PlanFacts, graph: StageGraph, rows: (Int, Int, Int) => Long): List[TaskEntry] =
    for
      stage <- graph.stages
      t     <- (0 until stage.tasks).toList
    yield TaskEntry.Reported(
      TaskReport(stage.id, t, reportOf(facts, graph, stage, rows(stage.id, t, _), t)._1)
    )

  /** The terms the stage writer adds to `read` in task `task` (`stage_sql.cpp`): each keep's
    * `column >= lo` and `column <= hi`, and the task's range of the cut, `column >= lo` and
    * `column < hi`, an absent bound adding none and a range holding the NULLs none (its predicate
    * is an OR, which no term is written for).
    */
  def writerTerms(read: StageRead, task: Int, nullFree: Boolean = false): List[GetFilter] =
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
        .filterNot(_.nulls && !nullFree)
        .toList
        .flatMap(r =>
          r.lo.map(lo => GetFilter(c.column, ">=", c.typeName, List(lo))).toList ++
            r.hi.map(hi => GetFilter(c.column, "<", c.typeName, List(hi)))
        )
    )
    keeps ++ cut

  /** The conjuncts the stage writer adds to `read` in task `task` that no term carries, as qod-node
    * lists them: a keep with no bound (`false`), the task's range of the cut when it holds the
    * NULLs and a bound (an OR) or neither (`IS NOT NULL`); with `nullFree`, neither of the last two
    * (folded into terms, or dropped).
    */
  def writerEntries(read: StageRead, task: Int, nullFree: Boolean = false): List[Unwritten] =
    val keeps = read.keep.filter(_.lo.isEmpty).map(_ => unwritten("false", "VALUE_CONSTANT", Nil))
    val cut   = read.cut.toList.flatMap { c =>
      c.ranges.lift(task).filterNot(_ => nullFree).toList.flatMap { r =>
        val bounds = r.lo.map(lo => s"(${c.column} >= $lo)").toList ++
          r.hi.map(hi => s"(${c.column} < $hi)")
        if bounds.nonEmpty && r.nulls then
          val text = s"(${bounds.mkString("(", " AND ", ")")} OR (${c.column} IS NULL))"
          List(unwritten(text, "CONJUNCTION_OR", List(c.column)))
        else if bounds.isEmpty && !r.nulls then
          List(unwritten(s"(${c.column} IS NOT NULL)", "OPERATOR_IS_NOT_NULL", List(c.column)))
        else Nil
      }
    }
    keeps ++ cut

  /** An unwritten conjunct as qod-node lists it (`plan_facts.cpp` `UnwrittenEntry`): `text` the
    * conjunct as DuckDB prints it with its columns named, `kind` its root's `ExpressionType` name,
    * `columns` the names it prints.
    */
  def unwritten(text: String, kind: String, columns: List[String]): Unwritten =
    val digest = java.security.MessageDigest
      .getInstance("SHA-256")
      .digest(text.getBytes(java.nio.charset.StandardCharsets.UTF_8))
    Unwritten(digest.take(16).map(b => f"${b & 0xff}%02x").mkString, kind, columns.distinct.sorted)

  /** An unwritten conjunct as qod-node writes it. */
  def unwrittenJson(u: Unwritten): Json =
    Json.obj(
      List(
        "columns" -> Json.arr(u.columns.map(Json.fromString)*),
        "id"      -> Json.fromString(u.id),
        "kind"    -> Json.fromString(u.kind)
      ) ++ Option.when(u.opaque)("opaque" -> Json.True).toList*
    )

  /** A term as qod-node writes it (`plan_facts.cpp` `Comparison`, or an `in` list). */
  def termJson(t: GetFilter): Json =
    val value =
      if t.op == "in" then "values" -> Json.arr(t.values.map(Json.fromString)*)
      else "value"                  -> Json.fromString(t.values.headOption.getOrElse(""))
    Json.obj(
      "column" -> Json.fromString(t.column),
      "op"     -> Json.fromString(t.op),
      "type"   -> Json.fromString(t.typeName),
      value
    )

  /** A close answer's `reports` text holding `entries`, as qod-node writes it. */
  def json(entries: List[TaskEntry]): String =
    def op(o: ReportedOp): Json =
      Json.fromFields(
        List(
          "kind"     -> Json.fromString(o.kind),
          "physical" -> Json.fromString(o.physical),
          "children" -> Json.fromInt(o.children),
          "rows"     -> Json.fromLong(o.rows)
        ) ++ o.join.map(v => "join" -> Json.fromString(v)) ++
          o.table.map(v => "table" -> Json.fromString(v)) ++
          Option.when(o.columns.nonEmpty)("columns" -> Json.arr(o.columns.map(Json.fromString)*)) ++
          Option.when(o.filtered.nonEmpty)(
            "filtered" -> Json.arr(o.filtered.map(Json.fromString)*)
          ) ++
          o.exchange.map(v => "exchange" -> Json.fromInt(v)) ++
          o.groups.map(v => "groups" -> Json.fromInt(v)) ++
          o.sets.map(v => "sets" -> Json.fromInt(v)) ++
          o.limit.map(v => "limit" -> Json.fromLong(v)) ++
          o.offset.map(v => "offset" -> Json.fromLong(v)) ++
          Option.when(o.early)("early" -> Json.True) ++
          o.filteredBy.map(v => "filteredBy" -> Json.fromInt(v)) ++
          Option.when(o.streamed)("streamed" -> Json.True) ++
          Option.when(o.terms.nonEmpty)("terms" -> Json.arr(o.terms.map(termJson)*)) ++
          Option.when(o.unwritten.nonEmpty)(
            "unwritten" -> Json.arr(o.unwritten.map(unwrittenJson)*)
          )
      )
    Json
      .arr(entries.map {
        case TaskEntry.Reported(r) =>
          Json.obj(
            "stage"  -> Json.fromInt(r.stage),
            "task"   -> Json.fromInt(r.task),
            "report" -> Json.obj("ops" -> Json.arr(r.ops.map(op)*))
          )
        case TaskEntry.Unreported(s, t, reason) =>
          Json.obj(
            "stage"      -> Json.fromInt(s),
            "task"       -> Json.fromInt(t),
            "unreported" -> Json.fromString(reason)
          )
      }*)
      .noSpaces
