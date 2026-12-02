package ai.starlake.quack.split

import ai.starlake.quack.ondemand.state.testkit.PostgresFixture
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** The catalog reads on a real Postgres-backed DuckLake catalog (PostgresFixture seeds it with the
  * `duckdb` CLI on PATH; cancelled when Postgres is unreachable).
  */
class SplitCatalogSpec extends AnyFlatSpec with Matchers with PostgresFixture:

  // Three inserts of 200 rows write three data files with disjoint k and d; the one-row insert is
  // inlined in the catalog.
  private val Seed =
    """CREATE TABLE lake.tpch1.facts (k BIGINT, d DATE, r INTEGER, v DOUBLE);
      |INSERT INTO lake.tpch1.facts SELECT i, DATE '2020-01-01' + (i // 10)::INTEGER, (hash(i) % 1000)::INTEGER, i * 0.5 FROM range(0, 200) r(i);
      |INSERT INTO lake.tpch1.facts SELECT i, DATE '2020-01-01' + (i // 10)::INTEGER, (hash(i) % 1000)::INTEGER, i * 0.5 FROM range(200, 400) r(i);
      |INSERT INTO lake.tpch1.facts SELECT i, DATE '2020-01-01' + (i // 10)::INTEGER, (hash(i) % 1000)::INTEGER, i * 0.5 FROM range(400, 600) r(i);
      |INSERT INTO lake.tpch1.facts VALUES (NULL, NULL, NULL, NULL);
      |CREATE TABLE lake.tpch1.parts (region INTEGER, v INTEGER);
      |ALTER TABLE lake.tpch1.parts SET PARTITIONED BY (region);
      |INSERT INTO lake.tpch1.parts SELECT i % 4, i FROM range(400) r(i);
      |CREATE TABLE lake.tpch1.sorted (d DATE, v INTEGER);
      |ALTER TABLE lake.tpch1.sorted SET SORTED BY (d);
      |""".stripMargin

  "SplitCatalog" should "find a table and read its columns, files and statistics" in
    withCatalog("split", Seed) { (reader, _) =>
      val catalog  = new SplitCatalog(reader.dataSource)
      val snapshot = catalog.currentSnapshot().get
      val facts    = catalog.tableId("tpch1", "facts", snapshot).get
      catalog.tableId("tpch1", "nope", snapshot) shouldBe None
      catalog.columns(facts, snapshot).map(c => (c.name, c.ducklakeType)) shouldBe
        List(("k", "int64"), ("d", "date"), ("r", "int32"), ("v", "float64"))
      val files = catalog.files(facts, snapshot)
      files should have size 3
      files.map(_.recordCount).sum shouldBe 600L
      catalog.tableStats(facts).map(_.recordCount) shouldBe Some(601L)
      val k = catalog.columns(facts, snapshot).find(_.name == "k").get
      catalog
        .columnStats(facts, k.id, snapshot)
        .map(s => (s.min, s.max, s.exact))
        .sortBy(_._1.map(_.toLong)) shouldBe List(
        (Some("0"), Some("199"), true),
        (Some("200"), Some("399"), true),
        (Some("400"), Some("599"), true)
      )
    }

  it should "read a table's partition columns and sort keys" in
    withCatalog("split", Seed) { (reader, _) =>
      val catalog  = new SplitCatalog(reader.dataSource)
      val snapshot = catalog.currentSnapshot().get
      val parts    = catalog.tableId("tpch1", "parts", snapshot).get
      val region   = catalog.columns(parts, snapshot).find(_.name == "region").get
      catalog.partitionColumns(parts, snapshot) shouldBe List(region.id)
      val sorted = catalog.tableId("tpch1", "sorted", snapshot).get
      catalog.sortExpressions(sorted, snapshot) shouldBe List("d")
      catalog.partitionColumns(sorted, snapshot) shouldBe Nil
      catalog.sortExpressions(parts, snapshot) shouldBe Nil
    }

  it should "see a table as it was at an earlier snapshot" in
    withCatalog("split", Seed) { (reader, _) =>
      val catalog = new SplitCatalog(reader.dataSource)
      val before  = catalog.currentSnapshot().get
      val facts   = catalog.tableId("tpch1", "facts", before).get
      catalog.files(facts, before) should have size 3
      runSqlOnCatalog(
        "INSERT INTO lake.tpch1.facts SELECT i, DATE '2020-03-01', 0, 0 FROM range(600, 800) r(i);"
      )
      val after = catalog.currentSnapshot().get
      after should be > before
      catalog.files(facts, after) should have size 4
      catalog.files(facts, before) should have size 3
    }
