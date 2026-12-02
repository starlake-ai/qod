package ai.starlake.quack.split

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class SplitScanPlannerSpec extends AnyFlatSpec with Matchers:

  private final case class Table(
      id: Long,
      columns: List[CatalogColumn],
      files: List[DataFileInfo],
      stats: Map[Long, List[FileStat]],
      rows: Long,
      partitions: List[Long] = Nil,
      sort: List[String] = Nil
  )

  /** The tables by (schema, table); `measured` lists the tables whose columns were read. */
  private final class Fake(tables: Map[(String, String), Table]) extends SplitCatalogReads:
    var measured: List[Long]                                   = Nil
    private def byId(id: Long)                                 = tables.values.find(_.id == id).get
    def tableId(schema: String, table: String, snapshot: Long) =
      tables.get((schema, table)).map(_.id)
    def tableStats(tableId: Long)              = Some(TableStats(byId(tableId).rows, 0))
    def columns(tableId: Long, snapshot: Long) =
      measured = measured :+ tableId
      byId(tableId).columns
    def files(tableId: Long, snapshot: Long) = byId(tableId).files
    def columnStats(tableId: Long, columnIds: List[Long], files: List[DataFileInfo]) =
      columnIds
        .map(c =>
          c -> byId(tableId).stats.getOrElse(c, Nil).filter(s => files.exists(_.id == s.fileId))
        )
        .toMap
    def partitionColumns(tableId: Long, snapshot: Long) = byId(tableId).partitions
    def sortExpressions(tableId: Long, snapshot: Long)  = byId(tableId).sort

  private val K = CatalogColumn(1, "k", "int64")
  private val R = CatalogColumn(2, "r", "int32")
  private val V = CatalogColumn(3, "v", "float64")

  /** `count` files of 1000 bytes and 100 rows: k disjoint (file i holds [100 i, 100 i + 99]), r in
    * [0, 999] in every file, and no NULL in either.
    */
  private def facts(
      id: Long,
      count: Int,
      rows: Long = -1,
      partitions: List[Long] = Nil,
      sort: List[String] = Nil
  ): Table =
    ranged(id, (0 until count).toList.map(i => (i * 100L, i * 100L + 99)), rows, partitions, sort)

  /** One file of 1000 bytes and 100 rows per k range, k in that range, r in [0, 999], no NULL in
    * either; `rows` past the files' rows are inlined.
    */
  private def ranged(
      id: Long,
      ks: List[(Long, Long)],
      rows: Long = -1,
      partitions: List[Long] = Nil,
      sort: List[String] = Nil
  ): Table =
    val files = ks.indices.toList.map(i => file(id * 100 + i, 1000, 100))
    Table(
      id,
      List(K, R, V),
      files,
      Map(
        K.id -> files.zip(ks).map { case (f, (lo, hi)) =>
          FileStat(f.id, Some(lo.toString), Some(hi.toString), exact = true, nullCount = Some(0))
        },
        R.id -> files.map(f => FileStat(f.id, Some("0"), Some("999"), exact = true, Some(0)))
      ),
      if rows < 0 then ks.size * 100L else rows,
      partitions,
      sort
    )

  /** One file of 100 bytes: a small table. */
  private def dims(id: Long): Table =
    Table(id, List(K), List(file(id * 100, 100, 10)), Map.empty, 10)

  /** A file whose path hash is not its id; the fake catalog caches nothing, so any other works. */
  private def file(id: Long, bytes: Long, rows: Long) =
    DataFileInfo(id, bytes, rows, pathHash = 1000000L + id)

  private def ref(
      i: Int,
      table: String,
      keys: List[String] = List("k", "r"),
      filters: List[TableFilter] = Nil,
      masked: List[String] = Nil,
      kind: String = "ducklake",
      catalog: String = "lake"
  ) = TableFacts(i, catalog, "main", table, kind, masked, filters, keys, List("k", "v"))

  private def analysis(
      tables: List[TableFacts],
      aggregate: String = "decomposable",
      groups: List[RefColumn] = Nil,
      countDistinct: Boolean = false,
      windowPartitions: List[List[RefColumn]] = Nil,
      joins: List[JoinFacts] = Nil
  ) = SplitAnalysis(
    "",
    List(ResultColumn("s", "DOUBLE")),
    tables,
    joins,
    aggregate,
    groups,
    countDistinct,
    if windowPartitions.isEmpty then "none" else "partitioned",
    windowPartitions,
    orderBy = false,
    limit = false
  )

  private val Settings = PlannerSettings(
    smallTableBytes = 1000,
    maxSmallTables = 6,
    bytesPerFragment = 1000,
    maxFragments = 8,
    maxOverlap = 1.5
  )

  private val Sql = "SELECT sum(v) AS s FROM facts"

  private def plan(
      a: SplitAnalysis,
      catalog: Fake,
      idle: Int = 4,
      settings: PlannerSettings = Settings,
      alias: String = "lake"
  ) =
    SplitScanPlanner.plan(Sql, a, catalog, alias, snapshot = 7, idleNodes = idle, settings)

  private val Four = new Fake(Map(("main", "facts") -> facts(1, 4)))

  "SplitScanPlanner.plan" should "cut one big table on its best column into one range per idle node" in {
    val out = plan(analysis(List(ref(0, "facts"))), Four)
    out.bytesRead shouldBe 4000L
    val scan = out.outcome.fold(r => fail(r), identity)
    scan.cut.column.name shouldBe "k"
    scan.cut.reason shouldBe "best"
    scan.spec.fragments shouldBe 4
    scan.spec.snapshot shouldBe Some(7L)
    scan.spec.combine shouldBe "reaggregate"
    scan.spec.sql shouldBe Sql
    scan.spec.cuts.map(c => (c.ref, c.column, c.typeName, c.columns)) shouldBe
      List((0, "k", "BIGINT", List("k", "v")))
    scan.spec.cuts.head.ranges.map(r => (r.lo.map(_.text), r.hi.map(_.text), r.nulls)) shouldBe
      Vector(
        (None, Some("100"), true),
        (Some("100"), Some("200"), false),
        (Some("200"), Some("300"), false),
        (Some("300"), None, false)
      )
    scan.fragmentBytes shouldBe Vector(1000L, 1000L, 1000L, 1000L)
    scan.smallTableBytes shouldBe 0L
  }

  it should "concatenate when the cut column is a group key" in {
    val scan =
      plan(
        analysis(List(ref(0, "facts")), groups = List(RefColumn(0, "k"))),
        Four
      ).outcome.toOption.get
    scan.cut.reason shouldBe "group_key"
    scan.spec.combine shouldBe "concatenate"
  }

  it should "concatenate plain rows" in {
    plan(
      analysis(List(ref(0, "facts")), aggregate = "none"),
      Four
    ).outcome.toOption.get.spec.combine shouldBe
      "concatenate"
  }

  it should "prefer a partition column and a sort key to a better score" in {
    val parted = new Fake(Map(("main", "facts") -> facts(1, 4, partitions = List(K.id))))
    plan(
      analysis(List(ref(0, "facts"))),
      parted
    ).outcome.toOption.get.cut.reason shouldBe "partition"
    val sorted = new Fake(Map(("main", "facts") -> facts(1, 4, sort = List("\"k\""))))
    plan(
      analysis(List(ref(0, "facts"))),
      sorted
    ).outcome.toOption.get.cut.reason shouldBe "sort_key"
  }

  it should "add the inlined rows to the bytes read and to every fragment" in {
    // 100 inlined rows at the files' 10 bytes a row: 1000 bytes, which every fragment reads.
    val inlined = new Fake(Map(("main", "facts") -> facts(1, 4, rows = 500)))
    val out     = plan(analysis(List(ref(0, "facts"))), inlined)
    out.bytesRead shouldBe 5000L
    out.tables.map(t => (t.bytes, t.inlinedBytes)) shouldBe List((5000L, 1000L))
    out.outcome.map(_.fragmentBytes) shouldBe Right(Vector(2000L, 2000L, 2000L, 2000L))
  }

  it should "measure a table after its filters" in {
    val filtered = ref(0, "facts", filters = List(TableFilter("k", "<", "BIGINT", List("100"))))
    val out = plan(analysis(List(filtered)), Four, settings = Settings.copy(smallTableBytes = 1500))
    out.bytesRead shouldBe 1000L
    out.outcome shouldBe Left("no_big_table")
  }

  it should "cut into fewer fragments when the bytes call for fewer" in {
    plan(
      analysis(List(ref(0, "facts"))),
      Four,
      settings = Settings.copy(bytesPerFragment = 2000)
    ).outcome.toOption.get.spec.fragments shouldBe 2
    plan(
      analysis(List(ref(0, "facts"))),
      Four,
      idle = 3
    ).outcome.toOption.get.spec.fragments shouldBe 3
  }

  it should "read every small table in every fragment" in {
    val catalog = new Fake(Map(("main", "facts") -> facts(1, 4), ("main", "dims") -> dims(2)))
    val tables  = List(ref(0, "facts"), ref(1, "dims", keys = List("k")))
    val scan    = plan(analysis(tables), catalog).outcome.toOption.get
    scan.fragmentBytes shouldBe Vector(1100L, 1100L, 1100L, 1100L)
    scan.smallTableBytes shouldBe 100L
    plan(analysis(tables), catalog, settings = Settings.copy(maxSmallTables = 0)).outcome shouldBe
      Left("too_many_small_tables")
  }

  it should "never cut on a column the caller's policies cover" in {
    plan(analysis(List(ref(0, "facts", masked = List("K")))), Four).outcome shouldBe
      Left("no_split_column")
  }

  it should "say why a statement runs on one node" in {
    plan(analysis(List(ref(0, "facts"))), Four, idle = 1).outcome shouldBe Left("nodes_busy")
    plan(analysis(List(ref(0, "facts", keys = List("r")))), Four).outcome shouldBe
      Left("no_split_column")
    plan(analysis(List(ref(0, "facts", kind = "postgres"))), Four).outcome shouldBe
      Left("unknown_size")
    plan(analysis(List(ref(0, "nope"))), Four).outcome shouldBe Left("unknown_size")
    val two = new Fake(Map(("main", "facts") -> facts(1, 4), ("main", "other") -> facts(2, 4)))
    plan(analysis(List(ref(0, "facts"), ref(1, "other", catalog = "sales"))), two).outcome shouldBe
      Left("multi_catalog")
    plan(analysis(List(ref(0, "facts"), ref(1, "other"))), two).outcome shouldBe
      Left("shuffle_unavailable")
    plan(analysis(List(ref(0, "facts"), ref(1, "facts"))), Four).outcome shouldBe
      Left("table_repeated")
    val refused = analysis(Nil).copy(refusal = "table_in_view")
    plan(refused, Four) shouldBe SplitPlanning(0L, Nil, Left("table_in_view"))
  }

  it should "stop measuring at the first table it cannot find" in {
    val first = new Fake(Map(("main", "facts") -> facts(1, 4)))
    plan(analysis(List(ref(0, "nope"), ref(1, "facts"))), first) shouldBe
      SplitPlanning(0L, Nil, Left("unknown_size"))
    first.measured shouldBe Nil
    val last = new Fake(Map(("main", "facts") -> facts(1, 4)))
    plan(analysis(List(ref(0, "facts"), ref(1, "nope"), ref(2, "facts"))), last).outcome shouldBe
      Left("unknown_size")
    last.measured shouldBe List(1L)
  }

  it should "split an aggregate that does not decompose only on a group key" in {
    plan(analysis(List(ref(0, "facts")), countDistinct = true), Four).outcome shouldBe
      Left("shuffle_unavailable")
    plan(analysis(List(ref(0, "facts")), aggregate = "other"), Four).outcome shouldBe
      Left("not_combinable")
    plan(
      analysis(List(ref(0, "facts")), aggregate = "other", groups = List(RefColumn(0, "r"))),
      Four
    ).outcome shouldBe Left("no_split_column")
    val byK = plan(
      analysis(List(ref(0, "facts")), aggregate = "other", groups = List(RefColumn(0, "k"))),
      Four
    )
    byK.outcome.toOption.get.spec.combine shouldBe "concatenate"
  }

  it should "split windows only on a column every PARTITION BY holds" in {
    val onK = analysis(
      List(ref(0, "facts")),
      aggregate = "none",
      windowPartitions = List(List(RefColumn(0, "k")))
    )
    plan(onK, Four).outcome.toOption.get.spec.combine shouldBe "concatenate"
    val elsewhere = analysis(
      List(ref(0, "facts")),
      aggregate = "none",
      windowPartitions = List(List(RefColumn(-1, "")))
    )
    plan(elsewhere, Four).outcome shouldBe Left("shuffle_unavailable")
    // A window with no PARTITION BY: qod-node reports it as an empty list.
    val unpartitioned =
      analysis(List(ref(0, "facts")), aggregate = "none", windowPartitions = List(Nil))
    plan(unpartitioned, Four).outcome shouldBe Left("shuffle_unavailable")
    // A value this manager does not know reads as windows, never as none.
    for aggregate <- List("none", "decomposable") do
      withClue(aggregate) {
        val unknown =
          analysis(List(ref(0, "facts")), aggregate = aggregate).copy(windows = "framed")
        plan(unknown, Four).outcome shouldBe Left("shuffle_unavailable")
      }
  }

  private val WithDims =
    new Fake(Map(("main", "facts") -> facts(1, 4), ("main", "dims") -> dims(2)))

  /** facts (ref 0, big) and dims (ref 1, small) under one join of `joinType`, facts on the left
    * side or the right one: the combine mode of the split scan, or the reason there is none.
    */
  private def joined(joinType: String, factsLeft: Boolean): Either[String, String] =
    val (left, right) = if factsLeft then (List(0), List(1)) else (List(1), List(0))
    val tables        = List(ref(0, "facts"), ref(1, "dims", keys = List("k")))
    val join          = JoinFacts(joinType, left, right, Nil)
    plan(analysis(tables, joins = List(join)), WithDims).outcome.map(_.spec.combine)

  it should "send a big table to the shuffle on a join side where a slice adds or loses rows" in {
    // dims LEFT JOIN facts: each fragment would add the dims rows its slice does not match.
    joined("left", factsLeft = false) shouldBe Left("shuffle_unavailable")
    // facts LEFT JOIN dims: each unmatched fact keeps its NULLs once, on its own node.
    joined("left", factsLeft = true) shouldBe Right("reaggregate")
    for joinType <- List("semi", "anti", "mark", "single") do
      withClue(joinType) {
        joined(joinType, factsLeft = false) shouldBe Left("shuffle_unavailable")
        joined(joinType, factsLeft = true) shouldBe Right("reaggregate")
      }
    for joinType <- List("right", "right_semi", "right_anti") do
      withClue(joinType) {
        joined(joinType, factsLeft = true) shouldBe Left("shuffle_unavailable")
        joined(joinType, factsLeft = false) shouldBe Right("reaggregate")
      }
    joined("full", factsLeft = true) shouldBe Left("shuffle_unavailable")
    joined("full", factsLeft = false) shouldBe Left("shuffle_unavailable")
    for joinType <- List("inner", "cross"); factsLeft <- List(true, false) do
      withClue(s"$joinType $factsLeft") {
        joined(joinType, factsLeft) shouldBe Right("reaggregate")
      }
    // A type the planner does not name: qod-node's "other" for a join type it does not know, or a
    // type a later qod-node adds.
    joined("other", factsLeft = true) shouldBe Left("shuffle_unavailable")
    joined("asof", factsLeft = false) shouldBe Left("shuffle_unavailable")
  }

  it should "judge every join the big table is under, whatever its depth" in {
    val catalog = new Fake(
      Map(
        ("main", "facts") -> facts(1, 4),
        ("main", "dims")  -> dims(2),
        ("main", "more")  -> dims(3)
      )
    )
    val tables =
      List(ref(0, "facts"), ref(1, "dims", keys = List("k")), ref(2, "more", keys = List("k")))
    // more LEFT JOIN (facts JOIN dims): facts is on the optional side of the outer join.
    val outer =
      List(JoinFacts("inner", List(0), List(1), Nil), JoinFacts("left", List(2), List(0, 1), Nil))
    plan(analysis(tables, joins = outer), catalog).outcome shouldBe Left("shuffle_unavailable")
    // facts JOIN (dims FULL JOIN more): the outer join holds small tables only, read whole by every
    // fragment.
    val inner =
      List(JoinFacts("full", List(1), List(2), Nil), JoinFacts("inner", List(0), List(1, 2), Nil))
    val scan = plan(analysis(tables, joins = inner), catalog).outcome.fold(r => fail(r), identity)
    scan.spec.combine shouldBe "reaggregate"
    scan.fragmentBytes shouldBe Vector(1200L, 1200L, 1200L, 1200L)
  }

  it should "measure only the tables of the catalog it reads" in {
    // The fake catalog answers whatever the catalog name: only the alias says the analysis's
    // catalog is the one measured.
    val elsewhere = plan(analysis(List(ref(0, "facts", catalog = "other"))), Four)
    elsewhere shouldBe SplitPlanning(0L, Nil, Left("unknown_size"))
    // Names compare as DuckDB binds them: ASCII case folds.
    def fragments(catalog: String, alias: String) =
      val tables = List(ref(0, "facts", catalog = catalog))
      plan(analysis(tables), Four, alias = alias).outcome.map(_.spec.fragments)
    fragments("LAKE", "lake") shouldBe Right(4)
    fragments("lake", "Lake") shouldBe Right(4)
    // Several catalogs, none of them the alias, answer as several catalogs.
    val two   = new Fake(Map(("main", "facts") -> facts(1, 4), ("main", "dims") -> dims(2)))
    val split = List(ref(0, "facts", catalog = "other"), ref(1, "dims", catalog = "sales"))
    plan(analysis(split), two).outcome shouldBe Left("multi_catalog")
  }

  it should "answer one_fragment when the bytes or the files left are too few to cut in two" in {
    // 4000 bytes at 4000 a fragment: one fragment.
    val bytes = Settings.copy(bytesPerFragment = 4000)
    plan(analysis(List(ref(0, "facts"))), Four, settings = bytes).outcome shouldBe
      Left("one_fragment")
    // k < 100 leaves the first file only: 1000 bytes, big, and 10 fragments' worth at 100 bytes
    // each, but one file cannot be cut in two.
    val pruned = ref(0, "facts", filters = List(TableFilter("k", "<", "BIGINT", List("100"))))
    val out = plan(analysis(List(pruned)), Four, settings = Settings.copy(bytesPerFragment = 100))
    out.bytesRead shouldBe 1000L
    out.outcome shouldBe Left("one_fragment")
    // One file and 900 inlined rows: 10000 bytes, still one file.
    val inlined = new Fake(Map(("main", "facts") -> facts(1, 1, rows = 1000)))
    val one     = plan(analysis(List(ref(0, "facts"))), inlined)
    one.bytesRead shouldBe 10000L
    one.outcome shouldBe Left("one_fragment")
  }

  it should "cut into fewer fragments than N when the column's values run out" in {
    // N = 4, but k starts at 100 in three of the four files: one bound, two fragments.
    val bunched = new Fake(
      Map(("main", "facts") -> ranged(1, List((0L, 99L), (100L, 199L), (100L, 199L), (100L, 199L))))
    )
    val scan = plan(analysis(List(ref(0, "facts"))), bunched).outcome.fold(r => fail(r), identity)
    scan.cut.column.name shouldBe "k"
    scan.spec.fragments shouldBe 2
    scan.spec.fragments shouldBe scan.cut.fragments
    scan.spec.cuts.head.ranges.map(r => (r.lo.map(_.text), r.hi.map(_.text), r.nulls)) shouldBe
      Vector((None, Some("100"), true), (Some("100"), None, false))
    scan.fragmentBytes shouldBe Vector(1000L, 3000L)
  }

  it should "cut a column whose every file may hold a NULL into fewer fragments than idle nodes" in {
    // Twelve files, k possibly NULL in each: the range holding the NULLs opens all twelve, so k
    // cuts well at N = 2 only (score 0.75; 0.4375 at 4, 0.5556 at 3); r cuts at no N.
    val base     = ranged(1, (0 until 12).toList.map(i => (i * 100L, i * 100L + 99)))
    val nullable =
      base.copy(stats =
        base.stats.updated(K.id, base.stats(K.id).map(_.copy(nullCount = Some(10))))
      )
    val scan =
      plan(analysis(List(ref(0, "facts"))), new Fake(Map(("main", "facts") -> nullable))).outcome
        .fold(r => fail(r), identity)
    (scan.cut.column.name, scan.cut.reason, scan.cut.score) shouldBe (("k", "best", 0.75))
    scan.spec.fragments shouldBe 2
    scan.spec.fragments shouldBe scan.cut.fragments
    scan.spec.cuts.head.ranges.map(r => (r.lo.map(_.text), r.hi.map(_.text), r.nulls)) shouldBe
      Vector((None, Some("600"), true), (Some("600"), None, false))
    scan.fragmentBytes shouldBe Vector(12000L, 6000L)
  }

  it should "split windows over groups only on a group key every PARTITION BY holds" in {
    val grouped = analysis(
      List(ref(0, "facts")),
      groups = List(RefColumn(0, "k"), RefColumn(0, "r")),
      windowPartitions = List(List(RefColumn(0, "k")))
    )
    val scan = plan(grouped, Four).outcome.fold(r => fail(r), identity)
    scan.cut.reason shouldBe "group_key"
    scan.spec.combine shouldBe "concatenate"
    val notGrouped = analysis(
      List(ref(0, "facts")),
      groups = List(RefColumn(0, "r")),
      windowPartitions = List(List(RefColumn(0, "k")))
    )
    plan(notGrouped, Four).outcome shouldBe Left("shuffle_unavailable")
  }

  it should "match group and window columns as DuckDB binds names" in {
    val grouped = plan(analysis(List(ref(0, "facts")), groups = List(RefColumn(0, "K"))), Four)
    grouped.outcome.map(s => (s.cut.reason, s.spec.combine)) shouldBe
      Right(("group_key", "concatenate"))
    val other =
      plan(
        analysis(List(ref(0, "facts")), aggregate = "other", groups = List(RefColumn(0, "K"))),
        Four
      )
    other.outcome.map(s => (s.cut.column.name, s.spec.combine)) shouldBe Right(("k", "concatenate"))
    val windows = analysis(
      List(ref(0, "facts")),
      aggregate = "none",
      windowPartitions = List(List(RefColumn(0, "K")), List(RefColumn(0, "k")))
    )
    plan(windows, Four).outcome.map(s => (s.cut.column.name, s.spec.combine)) shouldBe
      Right(("k", "concatenate"))
  }
