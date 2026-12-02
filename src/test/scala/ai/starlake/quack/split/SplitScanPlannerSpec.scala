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

  private final class Fake(tables: Map[(String, String), Table]) extends SplitCatalogReads:
    private def byId(id: Long)                                 = tables.values.find(_.id == id).get
    def tableId(schema: String, table: String, snapshot: Long) =
      tables.get((schema, table)).map(_.id)
    def tableStats(tableId: Long)              = Some(TableStats(byId(tableId).rows, 0))
    def columns(tableId: Long, snapshot: Long) = byId(tableId).columns
    def files(tableId: Long, snapshot: Long)   = byId(tableId).files
    def columnStats(tableId: Long, columnId: Long, snapshot: Long) =
      byId(tableId).stats.getOrElse(columnId, Nil)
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
    val files = (0 until count).toList.map(i => DataFileInfo(id * 100 + i, 1000, 100))
    Table(
      id,
      List(K, R, V),
      files,
      Map(
        K.id -> files.zipWithIndex.map((f, i) =>
          FileStat(
            f.id,
            Some((i * 100).toString),
            Some((i * 100 + 99).toString),
            exact = true,
            nullCount = Some(0)
          )
        ),
        R.id -> files.map(f => FileStat(f.id, Some("0"), Some("999"), exact = true, Some(0)))
      ),
      if rows < 0 then count * 100L else rows,
      partitions,
      sort
    )

  /** One file of 100 bytes: a small table. */
  private def dims(id: Long): Table =
    Table(id, List(K), List(DataFileInfo(id * 100, 100, 10)), Map.empty, 10)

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
      windowPartitions: List[List[RefColumn]] = Nil
  ) = SplitAnalysis(
    "",
    List(ResultColumn("s", "DOUBLE")),
    tables,
    Nil,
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
      settings: PlannerSettings = Settings
  ) =
    SplitScanPlanner.plan(Sql, a, catalog, snapshot = 7, idleNodes = idle, settings)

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

  it should "add the inlined rows to the bytes read" in {
    val inlined = new Fake(Map(("main", "facts") -> facts(1, 4, rows = 500)))
    plan(analysis(List(ref(0, "facts"))), inlined).bytesRead shouldBe 5000L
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
  }
