package ai.starlake.quack.split

import ai.starlake.quack.ondemand.state.testkit.PostgresFixture
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** The planner on a real Postgres-backed DuckLake catalog: three data files with disjoint dates and
  * one inlined row; the analysis is what the planning call answers for the statement below.
  */
class SplitScanPlannerCatalogSpec extends AnyFlatSpec with Matchers with PostgresFixture:

  private val Seed =
    """CREATE TABLE lake.tpch1.facts (k BIGINT, d DATE, v DOUBLE);
      |INSERT INTO lake.tpch1.facts SELECT i, DATE '2020-01-01' + (i // 10)::INTEGER, i * 0.5 FROM range(0, 200) r(i);
      |INSERT INTO lake.tpch1.facts SELECT i, DATE '2020-01-01' + (i // 10)::INTEGER, i * 0.5 FROM range(200, 400) r(i);
      |INSERT INTO lake.tpch1.facts SELECT i, DATE '2020-01-01' + (i // 10)::INTEGER, i * 0.5 FROM range(400, 600) r(i);
      |INSERT INTO lake.tpch1.facts VALUES (NULL, NULL, NULL);
      |""".stripMargin

  private val Sql = "SELECT d, sum(v) AS s FROM facts GROUP BY d"

  private val Analysis = SplitAnalysis(
    "",
    List(ResultColumn("d", "DATE"), ResultColumn("s", "DOUBLE")),
    List(
      TableFacts(0, "lake", "tpch1", "facts", "ducklake", Nil, Nil, List("d"), List("d", "v"))
    ),
    Nil,
    "decomposable",
    List(RefColumn(0, "d")),
    countDistinct = false,
    "none",
    Nil,
    orderBy = false,
    limit = false
  )

  // Two fragments: the walk reaches half the bytes only after the first two files (three files of
  // nearly equal size), so the bound is the third file's least date, whatever the exact sizes.
  "SplitScanPlanner on a catalog" should "cut on the group key at a file's least date" in
    withCatalog("splitplan", Seed) { (reader, _) =>
      val catalog  = new SplitCatalog(reader.dataSource, currentDbName.get)
      val snapshot = catalog.currentSnapshot().get
      val out      = SplitScanPlanner.plan(
        Sql,
        Analysis,
        catalog,
        "lake",
        snapshot,
        idleNodes = 2,
        PlannerSettings(smallTableBytes = 1, bytesPerFragment = 1)
      )
      val files = catalog.files(catalog.tableId("tpch1", "facts", snapshot).get, snapshot)
      out.bytesRead should be >= files.map(_.sizeBytes).sum
      val scan = out.outcome.fold(r => fail(r), identity)
      scan.cut.reason shouldBe "group_key"
      scan.spec.combine shouldBe "concatenate"
      scan.spec.snapshot shouldBe Some(snapshot)
      scan.spec.cuts.map(c => (c.column, c.typeName, c.columns)) shouldBe
        List(("d", "DATE", List("d", "v")))
      scan.spec.cuts.head.ranges.map(r => (r.lo.map(_.text), r.hi.map(_.text), r.nulls)) shouldBe
        Vector(
          (None, Some("2020-02-10"), true),
          (Some("2020-02-10"), None, false)
        )
    }
