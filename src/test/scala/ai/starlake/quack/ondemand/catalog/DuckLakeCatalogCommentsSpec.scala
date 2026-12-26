package ai.starlake.quack.ondemand.catalog

import ai.starlake.quack.ondemand.state.testkit.PostgresFixture
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** #494: the DuckLake reader carries COMMENT ON text, as of the snapshot it reads. */
class DuckLakeCatalogCommentsSpec extends AnyFlatSpec with Matchers with PostgresFixture:

  // Each statement is a snapshot of its own: the old table comment, the old column comments, then
  // the new ones.
  private val comments =
    s"""COMMENT ON TABLE lake.tpch1.region IS 'old table';
       |COMMENT ON COLUMN lake.tpch1.region.r_name IS 'old name';
       |COMMENT ON COLUMN lake.tpch1.region.r_comment IS '${"x" * 5000}';
       |COMMENT ON TABLE lake.tpch1.region IS 'new table';
       |COMMENT ON COLUMN lake.tpch1.region.r_name IS 'new name';
       |""".stripMargin

  "listTables" should "carry each table's current comment" in
    withCatalog("cm", extraSql = comments) { (reader, _) =>
      val region = reader.listTables("tpch1").find(_.name == "region").get
      (region.comment, region.commentTruncated) shouldBe (Some("new table"), false)
    }

  "getTable" should "carry each column's current comment, cut past 4096 characters" in
    withCatalog("cm", extraSql = comments) { (reader, _) =>
      val d = reader.getTable("tpch1", "region").get
      d.table.comment shouldBe Some("new table")
      d.columns.map(c => (c.name, c.comment.map(_.take(10)), c.commentTruncated)) shouldBe List(
        ("r_regionkey", None, false),
        ("r_name", Some("new name"), false),
        ("r_comment", Some("x" * 10), true)
      )
      d.columns.find(_.name == "r_comment").flatMap(_.comment) shouldBe Some("x" * 4096)
    }

  it should "read the comments as of an earlier snapshot" in
    withCatalog("cm", extraSql = comments) { (reader, _) =>
      val snaps = reader.listSnapshots(limit = 100).map(_.snapshotId).sorted
      def tableCommentAt(n: Long): Option[String] =
        reader.getTable("tpch1", "region", Some(n)).flatMap(_.table.comment)
      // None until the first comment, then the old one, then the new one.
      snaps.map(tableCommentAt).distinct shouldBe List(None, Some("old table"), Some("new table"))
      // The last snapshot of the old table comment already holds both old column comments.
      val lastOld = snaps.filter(n => tableCommentAt(n).contains("old table")).max
      val cols    = reader.getTable("tpch1", "region", Some(lastOld)).get.columns
      cols.find(_.name == "r_name").flatMap(_.comment) shouldBe Some("old name")
      cols.find(_.name == "r_comment").map(_.commentTruncated) shouldBe Some(true)
    }
