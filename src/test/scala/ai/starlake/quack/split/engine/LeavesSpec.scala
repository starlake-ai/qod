package ai.starlake.quack.split.engine

import ai.starlake.quack.split.*
import ai.starlake.sql.IdentifierFold
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** Every get measured at the snapshot and the cuts it may be read by: one set of bounds shared by
  * the gets an equality join pairs, and each get's own best cut.
  */
class LeavesSpec extends AnyFlatSpec with Matchers:

  private def measure(
      facts: PlanFacts,
      catalog: FakeCatalog = FakeCatalog.TpchSf100
  ): Either[String, Leaves] =
    Leaves.measure(facts, catalog, "memory", 1L, 8, EngineSettings.Default)

  "Leaves.measure" should "cut Q4's orders and lineitem on the order key with one set of bounds" in:
    val facts          = TpchFacts.load("q04", 10000L)
    val leaves         = measure(facts).toOption.get
    def table(op: Int) = facts.op(op).body.asInstanceOf[OpBody.Get].table
    val families       =
      leaves.cuts.toList.flatMap((op, cuts) => cuts.map(c => (table(op), c))).groupBy(_._2.family)
    val shared = families.values.find(_.map(_._1).toSet == Set("orders", "lineitem")).get
    shared.map(_._2.column.name).toSet shouldBe Set("o_orderkey", "l_orderkey")
    shared.map(_._2.bounds).distinct.size shouldBe 1
    shared.head._2.tasks shouldBe 8

  it should "measure each get's bytes from the files it reads" in:
    val facts  = TpchFacts.load("q06", 10000L)
    val leaves = measure(facts).toOption.get
    leaves.statementBytes(facts) shouldBe 96L * 256 * 1024 * 1024

  it should "give a cut the bytes of each of its ranges and the column holding its value" in:
    val facts = TpchFacts.load("q06", 10000L)
    val cut   = measure(facts).toOption.get.cuts(0).head
    cut.rangeBytes.size shouldBe cut.tasks
    cut.rangeBytes.sum shouldBe 96L * 256 * 1024 * 1024
    cut.spec.ranges.size shouldBe cut.tasks
    cut.spec.ranges.head shouldBe RangeSpec(None, Some(cut.bounds.head.text), true)

  it should "count the statement's own gets as its bytes, never a share's cover" in:
    val b     = new FactsBuilder
    val cols  = List("l_orderkey" -> "BIGINT")
    val own   = b.get("lineitem", cols, 10)
    val count = b.aggregate(own, Nil, List(("count_star", None, false)), 1)
    val root  = b.projection(count, count.cols)
    val cover = b.aggregate(b.get("lineitem", cols, 10), Nil, List(("count_star", None, false)), 1)
    val ref   = b.cteRef(0, cover)
    val (replacement, from) = b.compensation(ref, count, List(Some(ref.cols(0))))
    val facts               = b.buildShared(
      root,
      List(Share(0, 0, cover.op, List(ShareConsumer(count.op, replacement.op, from))))
    )
    val coverGet                   = facts.op(cover.op).children.head
    def leaf(op: Int, bytes: Long) = Leaf(op, 1L, Nil, Nil, Map.empty, 0L, bytes, bytes, Nil, Nil)
    val leaves                     =
      Leaves(Map(own.op -> leaf(own.op, 100L), coverGet -> leaf(coverGet, 1000L)), Map.empty)
    leaves.statementBytes(facts) shouldBe 100L
    // A plan running the share reads the cover's get in place of the statement's own.
    EnginePlanner.readBytes(facts, leaves, Set(0)) shouldBe 1000L
    EnginePlanner.readBytes(facts, leaves, Set.empty) shouldBe 100L

  it should "refuse a get that is not a DuckLake table of the pool's catalog" in:
    val b = new FactsBuilder
    val t = b.get("lineitem", List("l_orderkey" -> "BIGINT"), 10, kind = "duckdb")
    measure(b.build(b.projection(t, t.cols))) shouldBe Left("unknown_size")

  private def cutsByFamily(facts: PlanFacts, leaves: Leaves): Map[Int, List[(Int, LeafCut)]] =
    leaves.cuts.toList.flatMap((op, cuts) => cuts.map(c => (op, c))).groupBy(_._2.family)

  private def orderKeyJoin(
      ordersColumn: (String, String) = "o_orderkey" -> "BIGINT"
  ): PlanFacts =
    val b = new FactsBuilder
    val l = b.get("lineitem", List("l_orderkey" -> "BIGINT"), 600000000L)
    val o = b.get("orders", List(ordersColumn), 150000000L)
    val j = b.join("inner", l, o, List(l.cols.head -> o.cols.head), 600000000L)
    b.build(b.projection(j, j.cols))

  it should "never cut a masked column, nor pair it with another get's" in:
    val golden = TpchFacts.load("q04", 10000L)
    val get    = golden.op(0).body.asInstanceOf[OpBody.Get]
    get.table shouldBe "lineitem"
    val facts =
      golden.copy(operators =
        golden.operators.updated(0, golden.op(0).copy(body = get.copy(masked = List("L_ORDERKEY"))))
      )
    val leaves = measure(facts).toOption.get
    leaves.cuts.getOrElse(0, Nil).map(_.column.name) should not contain "l_orderkey"
    cutsByFamily(facts, leaves).values.foreach(_.map(_._1).distinct.size shouldBe 1)

  it should "give a lone get whose only cuttable column is masked no cut" in:
    def lone(masked: List[String]): Leaves =
      val b = new FactsBuilder
      val t = b.get("lineitem", List("l_orderkey" -> "BIGINT"), 600000000L, masked = masked)
      measure(b.build(b.projection(t, t.cols))).toOption.get
    lone(Nil).cuts.contains(0) shouldBe true
    lone(List("l_orderkey")).cuts.contains(0) shouldBe false

  it should "name, for each shared cut, the output column holding the cut value" in:
    val facts  = TpchFacts.load("q04", 10000L)
    val leaves = measure(facts).toOption.get
    val shared = cutsByFamily(facts, leaves).values.filter(_.size > 1).flatten.toList
    shared.map(_._1).toSet shouldBe Set(0, 3)
    shared.foreach { (op, cut) =>
      val out = cut.outputColumn.get
      facts.op(op).output should contain(out)
      IdentifierFold.same(facts.column(out).name.get, cut.column.name) shouldBe true
    }

  it should "name no output column for a cut on a column the get does not output" in:
    val facts = TpchFacts.load("q06", 10000L)
    facts.op(0).output.flatMap(c => facts.column(c).name) shouldBe List(
      "l_discount",
      "l_extendedprice"
    )
    val cut = measure(facts).toOption.get.cuts(0).head
    cut.column.name shouldBe "l_orderkey"
    cut.outputColumn shouldBe None

  it should "not take a virtual or partial column for the output holding the cut value" in:
    val golden                                                   = TpchFacts.load("q04", 10000L)
    def withFirst(virtual: Boolean, partial: Boolean): PlanFacts =
      val id    = golden.columns.size
      val extra = FactColumn(id, "BIGINT", Some("l_orderkey"), virtual, partial, None, None)
      golden.copy(
        columns = golden.columns :+ extra,
        operators =
          golden.operators.updated(0, golden.op(0).copy(output = id :: golden.op(0).output))
      )
    List(withFirst(virtual = true, partial = false), withFirst(virtual = false, partial = true))
      .foreach { facts =>
        val cut = measure(facts).toOption.get.cuts(0).find(_.column.name == "l_orderkey").get
        cut.outputColumn shouldBe Some(0)
      }

  it should "refuse a get of another catalog than the pool's, and gets of two" in:
    val one = new FactsBuilder
    val a   = one.get("lineitem", List("l_orderkey" -> "BIGINT"), 10, catalog = "other")
    measure(one.build(one.projection(a, a.cols))) shouldBe Left("unknown_size")
    val two = new FactsBuilder
    val l   = two.get("lineitem", List("l_orderkey" -> "BIGINT"), 10)
    val o   = two.get("orders", List("o_orderkey" -> "BIGINT"), 10, catalog = "other")
    val j   = two.join("inner", l, o, List(l.cols.head -> o.cols.head), 10)
    measure(two.build(two.projection(j, j.cols))) shouldBe Left("multi_catalog")

  it should "read only the bytes of the files a filter on a sorted key leaves" in:
    val b = new FactsBuilder
    val t = b.get(
      "lineitem",
      List("l_orderkey" -> "BIGINT"),
      600000000L,
      filters = List(GetFilter("l_orderkey", "<=", "BIGINT", List("3125000")))
    )
    val leaf = measure(b.build(b.projection(t, t.cols))).toOption.get.byOp(0)
    leaf.kept.size shouldBe 2
    leaf.columnBytes shouldBe 2L * 256 * 1024 * 1024

  it should "form no family between join columns of different types" in:
    // facts types differ, the catalog's agree. qod-node casts the INTEGER side to the comparison's
    // type; an uncast key of another type than the comparison's is no facts at all.
    val b                        = new FactsBuilder
    val l                        = b.get("lineitem", List("l_orderkey" -> "BIGINT"), 600000000L)
    val o                        = b.get("orders", List("o_orderkey" -> "INTEGER"), 150000000L)
    def on(cast: Option[String]) = Condition(
      "=",
      Some(FactKey.Col(l.cols.head, None)),
      Some(FactKey.Col(o.cols.head, cast)),
      Some("BIGINT"),
      Nil
    )
    val uncast = b.joinOn("inner", l, o, List(on(None)), 600000000L)
    PlanFacts.check(b.unchecked(b.projection(uncast, uncast.cols))) shouldBe
      Some("operator 2 has a key whose type is not its condition's hash type")
    val c    = new FactsBuilder
    val l1   = c.get("lineitem", List("l_orderkey" -> "BIGINT"), 600000000L)
    val o1   = c.get("orders", List("o_orderkey" -> "INTEGER"), 150000000L)
    val cast = Condition(
      "=",
      Some(FactKey.Col(l1.cols.head, None)),
      Some(FactKey.Col(o1.cols.head, Some("BIGINT"))),
      Some("BIGINT"),
      Nil
    )
    val joined = c.joinOn("inner", l1, o1, List(cast), 600000000L)
    val facts  = c.build(c.projection(joined, joined.cols))
    cutsByFamily(facts, measure(facts).toOption.get).values.foreach(_.size shouldBe 1)
    // facts types agree, the catalog's differ: both columns are sorted, one int64, one int32
    val mib                           = 1024L * 1024
    def twoTables(ordersType: String) = new FakeCatalog(
      List(
        FakeCatalog.Table(
          "lineitem",
          600000000L,
          96,
          256 * mib,
          List("l_orderkey" -> "int64"),
          Some("l_orderkey"),
          150000000L
        ),
        FakeCatalog.Table(
          "orders",
          150000000L,
          24,
          256 * mib,
          List("o_small" -> ordersType),
          Some("o_small"),
          150000000L
        )
      )
    )
    val other = orderKeyJoin(ordersColumn = "o_small" -> "BIGINT")
    cutsByFamily(other, measure(other, twoTables("int32")).toOption.get).values
      .foreach(_.size shouldBe 1)
    // the same two tables with both columns int64 do pair
    cutsByFamily(other, measure(other, twoTables("int64")).toOption.get).values
      .exists(_.size == 2) shouldBe true
    // the same join with agreeing types does pair them
    val same = orderKeyJoin()
    cutsByFamily(same, measure(same).toOption.get).values.exists(_.size == 2) shouldBe true

  it should "merge families across joins into one set of bounds" in:
    val b       = new FactsBuilder
    val l1      = b.get("lineitem", List("l_orderkey" -> "BIGINT"), 600000000L)
    val o       = b.get("orders", List("o_orderkey" -> "BIGINT"), 150000000L)
    val l2      = b.get("lineitem", List("l_orderkey" -> "BIGINT"), 600000000L)
    val j1      = b.join("inner", l1, o, List(l1.cols.head -> o.cols.head), 600000000L)
    val j2      = b.join("inner", j1, l2, List(o.cols.head -> l2.cols.head), 600000000L)
    val facts   = b.build(b.projection(j2, j2.cols))
    val leaves  = measure(facts).toOption.get
    val chained = cutsByFamily(facts, leaves).values.filter(_.size > 1).toList
    chained.size shouldBe 1
    chained.head.map(_._1).toSet shouldBe Set(0, 1, 2)
    chained.head.map(_._2.bounds).distinct.size shouldBe 1

  /** A table of 4 files of 1000 bytes and 250 rows each, sorted on k, whose files store k in 100
    * bytes, a in 50, b in 300, c in 400 and d in 5000 (past the file's own size), and no size for
    * e, each file's footer taking 20 bytes (`footer`).
    */
  private def priced(footer: Long = 20L): FakeCatalog = new FakeCatalog(
    List(
      FakeCatalog.Table(
        "t",
        1000L,
        4,
        1000L,
        List(
          "k" -> "int64",
          "a" -> "int64",
          "b" -> "varchar",
          "c" -> "varchar",
          "d" -> "varchar",
          "e" -> "varchar"
        ),
        Some("k"),
        1000L,
        columnBytes = Map("k" -> 100L, "a" -> 50L, "b" -> 300L, "c" -> 400L, "d" -> 5000L),
        footerBytes = footer
      )
    )
  )

  /** The leaf of a get of t outputting `columns` (all BIGINT) under `estimate` rows. */
  private def pricedLeaf(
      columns: List[String],
      estimate: Long = 1000L,
      filters: List[GetFilter] = Nil,
      masked: List[String] = Nil,
      rowFiltered: Boolean = false,
      catalog: FakeCatalog = priced()
  ): Leaf =
    val b = new FactsBuilder
    val t = b.get(
      "t",
      columns.map(_ -> "BIGINT"),
      estimate,
      masked = masked,
      filters = filters,
      rowFiltered = rowFiltered
    )
    measure(b.build(b.projection(t, t.cols)), catalog).toOption.get.byOp(0)

  "A get" should "be priced at the bytes of the columns it outputs, and its footer, in each file" in:
    val leaf = pricedLeaf(List("k", "a"))
    leaf.columnBytes shouldBe 4L * (20 + 100 + 50)
    leaf.fileBytes shouldBe 4L * 1000
    leaf.reads.values.toSet shouldBe Set(170L)

  it should "add the columns it filters on, which it need not output" in:
    val leaf =
      pricedLeaf(List("a"), filters = List(GetFilter("b", "=", "VARCHAR", List("'x'"))))
    leaf.kept should have size 4
    leaf.columnBytes shouldBe 4L * (20 + 50 + 300)

  it should "count a file whole when it stored no size for a column read" in:
    pricedLeaf(List("a", "e")).columnBytes shouldBe 4L * 1000

  it should "never price a file above its size, nor under one byte" in:
    pricedLeaf(List("d")).columnBytes shouldBe 4L * 1000
    // Nothing read but the footer, here of no byte.
    pricedLeaf(Nil, catalog = priced(footer = 0L)).columnBytes shouldBe 4L
    pricedLeaf(Nil).columnBytes shouldBe 4L * 20

  it should "count its files whole when a row policy or a mask covers it" in:
    pricedLeaf(List("a"), rowFiltered = true).columnBytes shouldBe 4L * 1000
    pricedLeaf(List("a"), masked = List("a")).columnBytes shouldBe 4L * 1000
    pricedLeaf(List("a"), masked = List("c")).columnBytes shouldBe 4L * 1000

  it should "count its files whole when its estimate shows a filter the facts do not report" in:
    pricedLeaf(List("a"), estimate = 200L).columnBytes shouldBe 4L * 1000
    // A reported filter explains a lower estimate.
    pricedLeaf(
      List("a"),
      estimate = 200L,
      filters = List(GetFilter("b", "=", "VARCHAR", List("'x'")))
    ).columnBytes shouldBe 4L * (20 + 50 + 300)

  it should "cut its ranges on the bytes it reads of each file" in:
    val b      = new FactsBuilder
    val t      = b.get("t", List("k" -> "BIGINT", "a" -> "BIGINT"), 1000L)
    val facts  = b.build(b.projection(t, t.cols))
    val leaves = measure(facts, priced()).toOption.get
    val cut    = leaves.cuts(0).find(_.column.name == "k").get
    cut.tasks shouldBe 4
    cut.rangeBytes shouldBe Vector.fill(4)(170L)
    leaves.statementBytes(facts) shouldBe 4L * 170
    leaves.statementFileBytes(facts) shouldBe 4L * 1000

  it should "keep its price per file when a key range narrows it" in:
    val b      = new FactsBuilder
    val t      = b.get("t", List("k" -> "BIGINT", "a" -> "BIGINT"), 1000L)
    val facts  = b.build(b.projection(t, t.cols))
    val leaves = measure(facts, priced()).toOption.get
    val k      = CatalogColumn(100, "k", "int64")
    // The fake's files hold k from 1 to 250, 251 to 500, ...: this range keeps two.
    val range    = KeyRange.Within(Bound(BigDecimal(300), "300"), Bound(BigDecimal(600), "600"))
    val narrowed = Leaves.narrowed(
      facts,
      leaves,
      Map(0 -> List(ColumnRange(k, SplitType.of("int64").get, range))),
      priced(),
      8,
      EngineSettings.Default
    )
    narrowed.byOp(0).kept should have size 2
    narrowed.byOp(0).columnBytes shouldBe 2L * 170
    narrowed.byOp(0).fileBytes shouldBe 2L * 1000

  "FactsBuilder" should "give a projection's and a group key's column copy the source of the original" in:
    val b = new FactsBuilder
    val t = b.get("lineitem", List("l_orderkey" -> "BIGINT", "l_quantity" -> "DECIMAL(15,2)"), 10)
    val p = b.projection(t, t.cols)
    val a = b.aggregate(p, List(p.cols.head), Nil, 10)
    val facts = b.build(a)
    facts.column(p.cols.head).source shouldBe facts.column(t.cols.head).source
    facts.column(a.cols.head).source shouldBe Some(ColumnSource(0, "l_orderkey"))

  it should "cut every member of a family on the anchor's bounds, not on its own" in:
    val mib       = 1024L * 1024
    val unaligned = new FakeCatalog(
      List(
        FakeCatalog.Table(
          "lineitem",
          600000000L,
          96,
          256 * mib,
          List("l_orderkey" -> "int64"),
          Some("l_orderkey"),
          150000000L
        ),
        FakeCatalog.Table(
          "orders",
          150000000L,
          20,
          256 * mib,
          List("o_orderkey" -> "int64"),
          Some("o_orderkey"),
          150000000L
        )
      )
    )
    val facts  = orderKeyJoin()
    val family = cutsByFamily(facts, measure(facts, unaligned).toOption.get).values.find(_.size > 1)
    family.map(_.map(_._1).toSet) shouldBe Some(Set(0, 1))
    val byOp = family.get.toMap
    byOp(1).bounds shouldBe byOp(0).bounds
    val b   = new FactsBuilder
    val o   = b.get("orders", List("o_orderkey" -> "BIGINT"), 150000000L)
    val own = measure(b.build(b.projection(o, o.cols)), unaligned).toOption.get.cuts(0).head
    own.bounds should not be byOp(1).bounds

  "Leaves.narrowed" should "keep the files a key range may hold, and cut the fact again over them" in:
    import KeyRangeFixture.*
    val facts  = joined()
    val leaves = KeyRangeFixture.measure(facts)
    leaves.byOp(0).kept.size shouldBe 64
    val sDay     = CatalogColumn(100, "s_day", "int64")
    val int64    = SplitType.of("int64").get
    val range    = KeyRange.Within(Bound(BigDecimal(1001), "1001"), Bound(BigDecimal(1365), "1365"))
    val narrowed = Leaves.narrowed(
      facts,
      leaves,
      Map(0 -> List(ColumnRange(sDay, int64, range))),
      Catalog,
      8,
      Settings
    )
    narrowed.byOp(0).kept.map(_.id) shouldBe List(10010L, 10011L, 10012L, 10013L)
    narrowed.byOp(0).columnBytes shouldBe 4L * 256 * 1024 * 1024
    narrowed.byOp(1) shouldBe leaves.byOp(1)
    val cut = narrowed.cuts(0).find(_.column.name == "s_day").get
    cut.tasks shouldBe 4
    cut.bounds.forall(b => b.key > 1000 && b.key <= 1400) shouldBe true
    cut.rangeBytes.sum shouldBe 4L * 256 * 1024 * 1024

  it should "keep no file of a fact whose range holds no key" in:
    import KeyRangeFixture.*
    val facts    = joined()
    val leaves   = KeyRangeFixture.measure(facts)
    val narrowed = Leaves.narrowed(
      facts,
      leaves,
      Map(
        0 -> List(
          ColumnRange(
            CatalogColumn(100, "s_day", "int64"),
            SplitType.of("int64").get,
            KeyRange.NoKeys
          )
        )
      ),
      Catalog,
      8,
      Settings
    )
    narrowed.byOp(0).kept shouldBe Nil
    narrowed.byOp(0).columnBytes shouldBe 0L
    narrowed.cuts.get(0).toList.flatten.exists(_.column.name == "s_day") shouldBe false

  it should "answer the very same leaves when no fact has a range" in:
    import KeyRangeFixture.*
    val facts  = joined()
    val leaves = KeyRangeFixture.measure(facts)
    (Leaves.narrowed(facts, leaves, Map.empty, Catalog, 8, Settings) eq leaves) shouldBe true

  it should "read no partition column nor sort expression of the catalog again, as measure read them" in:
    import KeyRangeFixture.*
    // The fixture's catalog, counting the two reads measure makes of each get and narrowing used to
    // repeat for every get, narrowed or not: two catalog round trips per get, after the key range
    // read and within the same planning deadline.
    final class Counting(c: SplitCatalogReads) extends SplitCatalogReads:
      val partitions = new java.util.concurrent.atomic.AtomicInteger()
      val sorts      = new java.util.concurrent.atomic.AtomicInteger()
      def tableId(schema: String, table: String, snapshot: Long): Option[Long] =
        c.tableId(schema, table, snapshot)
      def tableStats(tableId: Long): Option[TableStats]               = c.tableStats(tableId)
      def columns(tableId: Long, snapshot: Long): List[CatalogColumn] = c.columns(tableId, snapshot)
      def files(tableId: Long, snapshot: Long): List[DataFileInfo]    = c.files(tableId, snapshot)
      def columnStats(
          tableId: Long,
          columnIds: List[Long],
          files: List[DataFileInfo]
      ): Map[Long, List[FileStat]] = c.columnStats(tableId, columnIds, files)
      def readBytes(
          tableId: Long,
          columnIds: List[Long],
          files: List[DataFileInfo],
          snapshot: Long
      ): Map[Long, FileRead] = c.readBytes(tableId, columnIds, files, snapshot)
      def partitionColumns(tableId: Long, snapshot: Long): List[Long] =
        partitions.incrementAndGet()
        c.partitionColumns(tableId, snapshot)
      def sortExpressions(tableId: Long, snapshot: Long): List[String] =
        sorts.incrementAndGet()
        c.sortExpressions(tableId, snapshot)
    val counting = new Counting(Catalog)
    val facts    = joined()
    val leaves   = Leaves.measure(facts, counting, "memory", 1L, 8, Settings).toOption.get
    (counting.partitions.get(), counting.sorts.get()) shouldBe (2, 2)
    val range    = KeyRange.Within(Bound(BigDecimal(1001), "1001"), Bound(BigDecimal(1365), "1365"))
    val narrowed = Leaves.narrowed(
      facts,
      leaves,
      Map(
        0 -> List(
          ColumnRange(CatalogColumn(100, "s_day", "int64"), SplitType.of("int64").get, range)
        )
      ),
      counting,
      8,
      Settings
    )
    (counting.partitions.get(), counting.sorts.get()) shouldBe (2, 2)
    // The same leaves and cuts as over the plain catalog.
    narrowed shouldBe Leaves.narrowed(
      facts,
      KeyRangeFixture.measure(facts),
      Map(
        0 -> List(
          ColumnRange(CatalogColumn(100, "s_day", "int64"), SplitType.of("int64").get, range)
        )
      ),
      Catalog,
      8,
      Settings
    )
