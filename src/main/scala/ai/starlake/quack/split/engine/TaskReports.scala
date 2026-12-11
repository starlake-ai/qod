package ai.starlake.quack.split.engine

import ai.starlake.sql.TooDeep
import io.circe.{Decoder, DecodingFailure, HCursor}
import io.circe.parser

/** One operator of a stage task's plan as qod-node reports it (node protocol 15,
  * `task_report.hpp`), in the profiler's pre-order: its normalized kind, DuckDB's operator type,
  * its child count and the rows it produced, what keys it (`ResultKey`), and, on a table scan, the
  * column-against-constant conjuncts of its static table filters (`terms`, written as the facts
  * write a get's pushed filters, dynamic filters left out: rule F1), on a scan or a filter how many
  * of its conjuncts no term carries (`unwritten`, optional and dynamic filters left out, 0 when
  * absent: rule G1).
  */
final case class ReportedOp(
    kind: String,
    physical: String,
    children: Int,
    rows: Long,
    join: Option[String] = None,
    table: Option[String] = None,
    columns: List[String] = Nil,
    filtered: List[String] = Nil,
    exchange: Option[Int] = None,
    groups: Option[Int] = None,
    sets: Option[Int] = None,
    limit: Option[Long] = None,
    offset: Option[Long] = None,
    early: Boolean = false,
    filteredBy: Option[Int] = None,
    streamed: Boolean = false,
    terms: List[GetFilter] = Nil,
    unwritten: Int = 0
)

/** What one task of a run reported: its stage, its index in the stage and its operators. */
final case class TaskReport(stage: Int, task: Int, ops: Vector[ReportedOp])

/** One entry of a close answer's `reports`: a task's report, or why it has none. */
enum TaskEntry:
  case Reported(report: TaskReport)
  case Unreported(stage: Int, task: Int, reason: String)

object TaskReports:

  /** The most UTF-8 bytes one close answer's reports may take (the facts' own bound). */
  val MaxTextBytes: Int = 16 * 1024 * 1024

  /** The most operators one report may hold (qod-node `kMaxReportOps`). */
  val MaxOps: Int = 4096

  /** The most levels a report's tree may have, its root counting as one. */
  val MaxDepth: Int = 256

  /** Why reports cannot be read: text past [[MaxTextBytes]]. */
  private val TooLarge = "too_large"

  /** Why reports cannot be read: anything else. */
  private val Unreadable = "unreadable"

  /** The member `name` when `ok` holds for it: a value qod-node never writes is refused (its
    * `ReportJson` writes counts and indexes from 0, and -1 only for a limit or an offset that is
    * not constant), and the failure names the member, never its value.
    */
  private def checked[A: Decoder](c: HCursor, name: String)(ok: A => Boolean): Decoder.Result[A] =
    c.get[A](name)
      .flatMap(value =>
        if ok(value) then Right(value)
        else Left(DecodingFailure(s"$name out of range", c.downField(name).history))
      )

  /** The operators a term is written with (`plan_facts.cpp` `ConjunctFacts`). */
  private val TermOps = Set("=", "<", "<=", ">", ">=", "in")

  /** A table scan's terms, read as the facts read a get's pushed filters: a term whose operator
    * `ConjunctFacts` never writes, or an `in` with no value, is refused like any value qod-node
    * never writes.
    */
  private def termsOf(c: HCursor): Decoder.Result[List[GetFilter]] =
    import PlanFacts.given
    checked[Option[List[GetFilter]]](c, "terms")(
      _.forall(_.forall(t => TermOps(t.op) && t.values.nonEmpty))
    ).map(_.getOrElse(Nil))

  /** An operator's `unwritten`: 0 when absent, else a count. */
  private def unwrittenOf(c: HCursor): Decoder.Result[Int] =
    if c.downField("unwritten").focus.isEmpty then Right(0)
    else checked[Int](c, "unwritten")(_ >= 0)

  private given Decoder[ReportedOp] = (c: HCursor) =>
    for
      kind       <- c.get[String]("kind")
      physical   <- c.get[String]("physical")
      children   <- checked[Int](c, "children")(_ >= 0)
      rows       <- checked[Long](c, "rows")(_ >= 0)
      join       <- c.get[Option[String]]("join")
      table      <- c.get[Option[String]]("table")
      columns    <- c.getOrElse[List[String]]("columns")(Nil)
      filtered   <- c.getOrElse[List[String]]("filtered")(Nil)
      exchange   <- checked[Option[Int]](c, "exchange")(_.forall(_ >= 0))
      groups     <- checked[Option[Int]](c, "groups")(_.forall(_ >= 0))
      sets       <- checked[Option[Int]](c, "sets")(_.forall(_ >= 0))
      limit      <- checked[Option[Long]](c, "limit")(_.forall(_ >= -1))
      offset     <- checked[Option[Long]](c, "offset")(_.forall(_ >= -1))
      early      <- c.getOrElse[Boolean]("early")(false)
      filteredBy <- checked[Option[Int]](c, "filteredBy")(_.forall(_ >= -1))
      streamed   <- c.getOrElse[Boolean]("streamed")(false)
      terms      <- termsOf(c)
      unwritten  <- unwrittenOf(c)
    yield ReportedOp(
      kind,
      physical,
      children,
      rows,
      join,
      table,
      columns,
      filtered,
      exchange,
      groups,
      sets,
      limit,
      offset,
      early,
      filteredBy.filter(_ >= 0),
      streamed,
      terms,
      unwritten
    )

  private given Decoder[TaskEntry] = (c: HCursor) =>
    for
      stage  <- c.get[Int]("stage")
      task   <- c.get[Int]("task")
      reason <- c.get[Option[String]]("unreported")
      entry  <- reason match
        case Some(r) => Right(TaskEntry.Unreported(stage, task, r))
        case None    =>
          c.downField("report")
            .get[Vector[ReportedOp]]("ops")
            .map(ops => TaskEntry.Reported(TaskReport(stage, task, ops)))
    yield entry

  /** The entries of a close answer's `reports`, or why they cannot be read: `too_large` for text
    * past [[MaxTextBytes]], else `unreadable`, never quoting the text. Text that nests past
    * [[PlanFacts.MaxNesting]] is not parsed, as the facts' is not (the reports nest eight levels at
    * most: entries, entry, report, operators, operator, terms, term, values); a report past
    * [[MaxOps]] or whose child counts make no tree of at most [[MaxDepth]] levels makes the whole
    * text unreadable, and so does an operator holding a value qod-node never writes: `children`,
    * `rows`, `exchange`, `groups` or `sets` below 0, `limit`, `offset` or `filteredBy` below -1 (a
    * `filteredBy` of -1 reads as none), a malformed term or one of an operator no conjunct is
    * written with.
    */
  def parse(text: String): Either[String, List[TaskEntry]] =
    if PlanFacts.utf8Exceeds(text, MaxTextBytes) then Left(TooLarge)
    else if PlanFacts.nestsTooDeep(text) then Left(Unreadable)
    else
      TooDeep.orElse[Either[String, List[TaskEntry]]](Left(Unreadable)) {
        parser
          .parse(text)
          .left
          .map(_ => Unreadable)
          .flatMap(_.as[List[TaskEntry]].left.map(_ => Unreadable))
          .flatMap(entries =>
            if entries.exists {
                case TaskEntry.Reported(r) => r.ops.sizeCompare(MaxOps) > 0 || tree(r.ops).isEmpty
                case _                     => false
              }
            then Left(Unreadable)
            else Right(entries)
          )
      }

  /** Each operator's children, by index, from the pre-order list and its child counts; None when
    * the counts do not make exactly one tree of at most [[MaxDepth]] levels.
    */
  def tree(ops: Vector[ReportedOp]): Option[Vector[List[Int]]] =
    // The subtree at `at`, `depth` levels below the root: the index after it, and every operator's
    // children so far. A count past the operators left cannot be met, so it is refused at once.
    // The children of `at` are prepended as they are read and reversed once, so a wide fan-out
    // costs time linear in its children.
    def read(at: Int, depth: Int, kids: Map[Int, List[Int]]): Option[(Int, Map[Int, List[Int]])] =
      if at >= ops.size || depth >= MaxDepth then None
      else
        val count = ops(at).children
        if count < 0 || count > ops.size - at - 1 then None
        else
          (0 until count)
            .foldLeft(Option((at + 1, kids, List.empty[Int]))) {
              case (Some((next, acc, mine)), _) =>
                read(next, depth + 1, acc).map((after, more) => (after, more, next :: mine))
              case (None, _) => None
            }
            .map((after, acc, mine) => (after, acc.updated(at, mine.reverse)))
    read(0, 0, Map.empty).collect {
      case (end, kids) if end == ops.size => Vector.tabulate(ops.size)(kids.getOrElse(_, Nil))
    }
