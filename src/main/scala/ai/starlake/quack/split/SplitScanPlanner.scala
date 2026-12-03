package ai.starlake.quack.split

import ai.starlake.sql.IdentifierFold

/** The planner's tuning: the spec's QOD_SPLIT_* values it reads (plan A loads them). */
final case class PlannerSettings(
    smallTableBytes: Long = 1L << 30,
    maxSmallTables: Int = 6,
    bytesPerFragment: Long = 1L << 30,
    maxFragments: Int = 8,
    maxOverlap: Double = 1.5
)

object PlannerSettings:

  /** The planner's five values of the manager's `QOD_SPLIT_*` tuning: the one place the decision
    * builds them from. The case class's own defaults are the same numbers (a spec pins it).
    */
  def of(cfg: ai.starlake.quack.SplitConfig): PlannerSettings =
    PlannerSettings(
      smallTableBytes = cfg.smallTableBytes,
      maxSmallTables = cfg.maxSmallTables,
      bytesPerFragment = cfg.bytesPerFragment,
      maxFragments = cfg.maxFragments,
      maxOverlap = cfg.maxOverlap
    )

/** A table reference of the statement measured at the snapshot: the files its filters leave, the
  * bytes of its rows inlined in the catalog (every fragment of a cut reads them all) and the bytes
  * the query reads of it, the files left and the inlined rows.
  */
final case class MeasuredTable(
    facts: TableFacts,
    tableId: Long,
    columns: List[CatalogColumn],
    kept: List[DataFileInfo],
    inlinedBytes: Long,
    bytes: Long
)

/** A split scan: the writer's spec, the table it cuts, the cut, the bytes each fragment reads (the
  * cut table's files its range opens, its inlined rows, and every other table whole), and the bytes
  * of the small tables every fragment reads whole (spec: `qod_split_small_table_bytes`).
  */
final case class ScanPlan(
    spec: WriterSpec,
    cutTable: TableFacts,
    cut: CutChoice,
    fragmentBytes: Vector[Long],
    smallTableBytes: Long
)

/** The planner's answer: the bytes the statement reads after its filters (0 when a table could not
  * be measured), the tables as measured, and the split scan or the reason it runs on one node.
  */
final case class SplitPlanning(
    bytesRead: Long,
    tables: List[MeasuredTable],
    outcome: Either[String, ScanPlan]
)

object SplitScanPlanner:

  /** Plans `sql` from its planning call's `analysis`. `catalog` reads one DuckLake catalog,
    * `catalogAlias` is that catalog's attach name (the pool's session catalog) and `snapshot` is
    * that catalog's snapshot the plan pins. A table of the analysis in another catalog is not one
    * `catalog` can measure: `unknown_size`.
    */
  def plan(
      sql: String,
      analysis: SplitAnalysis,
      catalog: SplitCatalogReads,
      catalogAlias: String,
      snapshot: Long,
      idleNodes: Int,
      settings: PlannerSettings
  ): SplitPlanning =
    if analysis.refused then SplitPlanning(0L, Nil, Left(analysis.refusal))
    else
      measure(analysis, catalog, catalogAlias, snapshot) match
        case Left(reason)  => SplitPlanning(0L, Nil, Left(reason))
        case Right(tables) =>
          SplitPlanning(
            tables.map(_.bytes).sum,
            tables,
            scan(sql, analysis, catalog, snapshot, idleNodes, settings, tables)
          )

  private def measure(
      analysis: SplitAnalysis,
      catalog: SplitCatalogReads,
      catalogAlias: String,
      snapshot: Long
  ): Either[String, List[MeasuredTable]] =
    if analysis.tables.isEmpty || analysis.tables.exists(_.kind != "ducklake") then
      Left("unknown_size")
    else if analysis.tables.map(t => IdentifierFold.fold(t.catalog)).distinct.size > 1 then
      Left("multi_catalog")
    else if analysis.tables.exists(t => !IdentifierFold.same(t.catalog, catalogAlias)) then
      Left("unknown_size")
    else
      // Either's flatMap stops at the first table not found: nothing after it is read.
      analysis.tables
        .foldLeft(Right(Nil): Either[String, List[MeasuredTable]]) { (measured, t) =>
          measured.flatMap { done =>
            catalog
              .tableId(t.schema, t.table, snapshot)
              .map(measureOne(t, _, catalog, snapshot))
              .toRight("unknown_size")
              .map(_ :: done)
          }
        }
        .map(_.reverse)

  private def measureOne(
      facts: TableFacts,
      tableId: Long,
      catalog: SplitCatalogReads,
      snapshot: Long
  ): MeasuredTable =
    val columns = catalog.columns(tableId, snapshot)
    val files   = catalog.files(tableId, snapshot)
    val keyed   = facts.filters.flatMap { filter =>
      for
        column    <- columns.find(c => IdentifierFold.same(c.name, filter.column))
        splitType <- SplitType.of(column.ducklakeType)
        key       <- Pruning.keyed(filter, splitType)
      yield (column, splitType, key)
    }
    // Every filter column's statistics in one read.
    val stats   = catalog.columnStats(tableId, keyed.map(_._1.id), files)
    val filters = keyed.map { (column, splitType, key) =>
      val spans = FileSpan.of(files, stats.getOrElse(column.id, Nil), splitType)
      (spans.map(s => s.fileId -> s).toMap, key)
    }
    val kept    = Pruning.prune(files, filters)
    val inlined = Pruning.inlinedBytes(files, catalog.tableStats(tableId), columns.size)
    MeasuredTable(facts, tableId, columns, kept, inlined, kept.map(_.sizeBytes).sum + inlined)

  private def scan(
      sql: String,
      analysis: SplitAnalysis,
      catalog: SplitCatalogReads,
      snapshot: Long,
      idleNodes: Int,
      settings: PlannerSettings,
      tables: List[MeasuredTable]
  ): Either[String, ScanPlan] =
    val (big, small) = tables.partition(_.bytes >= settings.smallTableBytes)
    if big.isEmpty then Left("no_big_table")
    else if big.size > 1 then
      // Two big tables need co-partitioning (plan F) or the shuffle; the same table twice, neither.
      Left(
        if big.exists(b => big.count(_.tableId == b.tableId) > 1) then "table_repeated"
        else "shuffle_unavailable"
      )
    else if small.size > settings.maxSmallTables then Left("too_many_small_tables")
    else if idleNodes < 2 then Left("nodes_busy")
    else
      val table = big.head
      // A fragment per idle node and per bytesPerFragment, at most maxFragments, and at most one
      // per file left after pruning: fewer than 2 files cannot be cut in two.
      val n = List(
        idleNodes.toLong,
        ceilDiv(table.bytes, settings.bytesPerFragment),
        settings.maxFragments.toLong,
        table.kept.size.toLong
      ).min.toInt
      if n < 2 then Left("one_fragment")
      else
        combineNeeds(analysis, table.facts.ref)
          .flatMap(needed => joinRefusal(analysis.joins, table.facts.ref).toLeft(needed))
          .flatMap { needed =>
            val chosen = ColumnChoice.choose(
              candidates(table, analysis, catalog, snapshot, needed),
              n,
              settings.maxOverlap
            )
            chosen match
              case None      => Left("no_split_column")
              case Some(cut) =>
                val ranges   = Cutting.ranges(cut.bounds)
                val groupKey = analysis.groups.exists(g =>
                  g.ref == table.facts.ref && IdentifierFold.same(g.column, cut.column.name)
                )
                val combine =
                  if needed.isDefined || analysis.aggregate == "none" || groupKey then
                    WriterSpec.Concatenate
                  else WriterSpec.Reaggregate
                val others = tables.filterNot(_ eq table).map(_.bytes).sum
                // The writer refuses a spec whose fragments differ from its cuts' ranges, so the
                // count is the cut's (bounds + 1), never N: a column whose values run out, or that
                // cuts well only into fewer (ColumnChoice tries N - 1 down to 2), cuts into fewer.
                val spec = WriterSpec(
                  sql,
                  Some(snapshot),
                  cut.fragments,
                  combine,
                  analysis.schema,
                  List(
                    WriterCut(
                      table.facts.ref,
                      cut.column.name,
                      cut.splitType.duckdb,
                      table.facts.columns,
                      ranges
                    )
                  )
                )
                Right(
                  ScanPlan(
                    spec,
                    table.facts,
                    cut,
                    ranges.map(r => Cutting.bytesIn(cut.files, r) + table.inlinedBytes + others),
                    others
                  )
                )
          }

  /** What the combine needs of the cut column: Right(None) any column (plain rows or a
    * re-aggregate), Right(Some(columns)) one of these (groups or window partitions that must stay
    * disjoint), Left(reason) when no split scan can combine the statement. Any `windows` but "none"
    * reads as windows, so a value this manager does not know refuses unless every PARTITION BY
    * holds the cut column, as an unknown aggregate cuts only on a group key.
    */
  private def combineNeeds(
      analysis: SplitAnalysis,
      ref: Int
  ): Either[String, Option[List[String]]] =
    val groups = analysis.groups.filter(_.ref == ref).map(_.column)
    if analysis.countDistinct then Left("shuffle_unavailable")
    else if analysis.windows != "none" then
      val lists  = analysis.windowPartitions.map(_.filter(_.ref == ref).map(_.column))
      val common =
        lists
          .reduceOption((a, b) => a.filter(c => b.exists(IdentifierFold.same(c, _))))
          .getOrElse(Nil)
      val usable =
        if analysis.aggregate == "none" then common
        else common.filter(c => groups.exists(IdentifierFold.same(c, _)))
      if usable.isEmpty then Left("shuffle_unavailable") else Right(Some(usable))
    else
      analysis.aggregate match
        case "none" | "decomposable" => Right(None)
        case _                       =>
          if analysis.groups.isEmpty then Left("not_combinable")
          else if groups.isEmpty then Left("shuffle_unavailable")
          else Right(Some(groups))

  /** `shuffle_unavailable` when a join holds the cut reference where a slice of it would add or
    * lose rows (spec, "Shapes allowed with only the big table cut"): on the optional side of an
    * outer join, whose other side would gain NULL-extended rows in every fragment, or inside the
    * IN, EXISTS or scalar subquery a semi, anti, mark or single join tests, which would see one
    * slice. Each join lists every reference under each side, so judging each join on its own covers
    * nesting; a join the cut reference is not under holds small tables only, which every fragment
    * reads whole. The types are those qod-node writes (split_plan.cpp, `JoinTypeText` and the cross
    * product): "inner", "cross", "left", "right", "full", "semi", "anti", "mark", "single",
    * "right_semi", "right_anti", and "other" for any other join. Anything but inner and cross
    * refuses when the cut reference sits on a side it can lose rows from (the right of left, semi,
    * anti, mark and single, the left of right, right_semi and right_anti, either side of full);
    * "other" and a type not named here refuse on either side.
    */
  private def joinRefusal(joins: List[JoinFacts], ref: Int): Option[String] =
    val unsafe = joins.exists { join =>
      val onLeft  = join.left.contains(ref)
      val onRight = join.right.contains(ref)
      join.joinType match
        case "inner" | "cross"                            => false
        case "left" | "semi" | "anti" | "mark" | "single" => onRight
        case "right" | "right_semi" | "right_anti"        => onLeft
        case _                                            => onLeft || onRight
    }
    Option.when(unsafe)("shuffle_unavailable")

  /** The big table's candidates, in the spec's order: partition columns, sort keys, then the
    * columns the statement's conditions use; never a column the caller's policies cover, only
    * candidate types, at most ColumnChoice.MaxCandidates.
    */
  private def candidates(
      table: MeasuredTable,
      analysis: SplitAnalysis,
      catalog: SplitCatalogReads,
      snapshot: Long,
      needed: Option[List[String]]
  ): List[Candidate] =
    val facts      = table.facts
    val partitions = catalog.partitionColumns(table.tableId, snapshot).toSet
    val sortNames  = catalog.sortExpressions(table.tableId, snapshot).map(unquote)
    val groupNames = analysis.groups.filter(_.ref == facts.ref).map(_.column)
    def named(names: List[String]): List[CatalogColumn] =
      names.flatMap(n => table.columns.find(c => IdentifierFold.same(c.name, n)))
    val chosen =
      (table.columns.filter(c => partitions(c.id)) ++ named(sortNames) ++ named(facts.keys))
        .distinctBy(_.id)
        .filterNot(c => facts.masked.exists(IdentifierFold.same(_, c.name)))
        .filter(c => needed.forall(_.exists(IdentifierFold.same(_, c.name))))
        .flatMap(c => SplitType.of(c.ducklakeType).map(c -> _))
        .take(ColumnChoice.MaxCandidates)
    // Every candidate's statistics of the files left, in one read.
    val stats = catalog.columnStats(table.tableId, chosen.map(_._1.id), table.kept)
    chosen.map { (column, splitType) =>
      Candidate(
        column,
        splitType,
        FileSpan.of(table.kept, stats.getOrElse(column.id, Nil), splitType),
        partition = partitions(column.id),
        sortKey = sortNames.exists(IdentifierFold.same(_, column.name)),
        groupKey = groupNames.exists(IdentifierFold.same(_, column.name))
      )
    }

  /** A sort expression as a column name: `"d"` reads as d; anything else as written. */
  private def unquote(expression: String): String =
    val e = expression.trim
    if e.length >= 2 && e.startsWith("\"") && e.endsWith("\"") then
      e.substring(1, e.length - 1).replace("\"\"", "\"")
    else e

  private def ceilDiv(a: Long, b: Long): Long = if b <= 0 then a else (a + b - 1) / b
