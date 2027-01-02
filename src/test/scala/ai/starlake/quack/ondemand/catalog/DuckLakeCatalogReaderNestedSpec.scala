package ai.starlake.quack.ondemand.catalog

import ai.starlake.quack.ondemand.api.CatalogTableRef
import ai.starlake.quack.ondemand.branch.BranchChanges
import ai.starlake.quack.ondemand.state.testkit.PostgresFixture
import org.scalatest.OptionValues.*
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** DuckLake 1.1 nested schemas in the catalog browser (#363): schemas sharing a leaf name, and a
  * flat schema whose own name holds a dot, stay apart in every read, while the reads behind
  * statements and recovery see top-level schemas only.
  */
class DuckLakeCatalogReaderNestedSpec extends AnyFlatSpec with Matchers with PostgresFixture:

  // The comments are written as DuckLake stores them: DuckDB 2.0 parses no COMMENT ON a table of a
  // nested schema. Each `t` has its own column name and row count, so an answer from the wrong one shows.
  private val nested =
    """CREATE SCHEMA lake.a;
      |CREATE SCHEMA lake.a.main;
      |CREATE SCHEMA lake.b;
      |CREATE SCHEMA lake.b.main;
      |CREATE SCHEMA lake."a.main";
      |CREATE SCHEMA lake.x;
      |CREATE SCHEMA lake.x."y.z";
      |CREATE SCHEMA lake.x.y;
      |CREATE SCHEMA lake.x.y.z;
      |CREATE TABLE lake.main.t (top INTEGER);
      |CREATE TABLE lake.a.main.t (in_a INTEGER);
      |CREATE TABLE lake.b.main.t (in_b INTEGER);
      |CREATE TABLE lake."a.main".t (dotted INTEGER);
      |CREATE TABLE lake.x."y.z".t (two INTEGER);
      |CREATE TABLE lake.x.y.z.t (three INTEGER);
      |INSERT INTO __ducklake_metadata_lake.ducklake_tag
      |  SELECT table_id, begin_snapshot, NULL, 'comment', 'the one in a'
      |    FROM __ducklake_metadata_lake.ducklake_column WHERE column_name = 'in_a';
      |INSERT INTO __ducklake_metadata_lake.ducklake_column_tag
      |  SELECT table_id, column_id, begin_snapshot, NULL, 'comment', 'col in a'
      |    FROM __ducklake_metadata_lake.ducklake_column WHERE column_name = 'in_a';
      |INSERT INTO lake.main.t VALUES (1);
      |INSERT INTO lake.a.main.t VALUES (1), (2);
      |INSERT INTO lake.b.main.t VALUES (1), (2), (3);
      |INSERT INTO lake."a.main".t VALUES (1), (2), (3), (4);
      |CALL ducklake_flush_inlined_data('lake');
      |""".stripMargin

  private val columnOf = Map(
    "main"       -> "top",
    "a.main"     -> "in_a",
    "b.main"     -> "in_b",
    "\"a.main\"" -> "dotted",
    "x.\"y.z\""  -> "two",
    "x.y.z"      -> "three"
  )

  "the browser" should "list every schema once, under its whole path" in
    withCatalog("nested", nested) { (reader, _) =>
      val schemas = reader.listSchemas()
      schemas.map(_.name) should contain theSameElementsAs
        List("main", "tpch1", "a", "b", "x", "x.y") ++ columnOf.keys.filterNot(_ == "main")
      schemas.filter(s => columnOf.contains(s.name)).map(_.tableCount).toSet shouldBe Set(1)
    }

  it should "answer every read of a table from its own schema" in
    withCatalog("nested", nested) { (reader, dataPath) =>
      val head = reader.maxSnapshotId().value
      columnOf.foreach { (path, column) =>
        withClue(s"$path: ") {
          reader.listTables(path).map(t => (t.schema, t.name)) shouldBe List(path -> "t")
          List(None, Some(head)).foreach { asOf =>
            val d = reader.getTable(path, "t", asOf).value
            d.table.schema shouldBe path
            d.columns.map(_.name) shouldBe List(column)
          }
          reader.tableExistsAt(path, "t", head) shouldBe true
          // From the first snapshot, before any of them: clamped to the table's own creation.
          reader.schemaDiff(path, "t", 0L, head).added shouldBe Nil
          val touching = reader.listSnapshots(table = Some(path -> "t"))
          touching should not be empty
          touching.flatMap(_.affectedTables).toSet should contain(CatalogTableRef(path, "t"))
          val history = reader.listTableHistory(path, "t").value
          history.commits.last.operation shouldBe "create"
        }
      }
      reader.getTable("a.main", "t").value.dataFiles.map(_.rowCount).sum shouldBe 2L
      reader.getTable("b.main", "t").value.table.rowCount shouldBe 3L
      reader.getTable("b.main", "t", Some(head)).value.table.rowCount shouldBe 3L
      reader.getTable("\"a.main\"", "t").value.table.rowCount shouldBe 4L
      // A nested schema's folder is relative to the data path, not to its parent's.
      val folder = reader.getTable("a.main", "t").value.table.folder.value
      folder should startWith(dataPath.toString)
      java.nio.file.Files.isDirectory(java.nio.file.Path.of(folder)) shouldBe true
    }

  it should "read the comments of a nested table and of its columns" in
    withCatalog("nested", nested) { (reader, _) =>
      val d = reader.getTable("a.main", "t").value
      d.table.comment shouldBe Some("the one in a")
      d.columns.flatMap(_.comment) shouldBe List("col in a")
      reader.getTable("b.main", "t").value.table.comment shouldBe None
    }

  it should "name nothing by a leaf or a path that does not exist" in
    withCatalog("nested", nested) { (reader, _) =>
      List("y", "z", "y.z", "b.main.t", "a.b").foreach { p =>
        withClue(s"$p: ") {
          reader.listTables(p) shouldBe Nil
          reader.getTable(p, "t") shouldBe None
          reader.listTableHistory(p, "t") shouldBe None
        }
      }
    }

  it should "count the files a compaction removed, for the table it compacted, renamed or not" in {
    val compacted = nested +
      """INSERT INTO lake.a.main.t VALUES (3);
        |CALL ducklake_flush_inlined_data('lake');
        |CALL ducklake_merge_adjacent_files('lake');
        |ALTER TABLE lake.a.main.t RENAME TO t2;
        |""".stripMargin
    withCatalog("nested", compacted) { (reader, _) =>
      val commits = reader.listTableHistory("a.main", "t2").value.commits
      commits.find(_.operation == "maintenance").value.filesRemoved shouldBe 2
      reader
        .listTableHistory("\"a.main\"", "t")
        .value
        .commits
        .map(_.filesRemoved)
        .sum shouldBe 0
    }
  }

  it should "keep a path apart from the dropped schema that had it" in {
    val again = nested +
      """DROP SCHEMA lake.a CASCADE;
        |CREATE SCHEMA lake.a;
        |CREATE SCHEMA lake.a.main;
        |CREATE TABLE lake.a.main.t (reborn INTEGER);
        |""".stripMargin
    withCatalog("nested", again) { (reader, _) =>
      reader.listSchemas().map(_.name).count(_ == "a.main") shouldBe 1
      reader.getTable("a.main", "t").value.columns.map(_.name) shouldBe List("reborn")
      // Before the drop, the two schemas and the table.
      val before = reader.maxSnapshotId().value - 4
      reader.getTable("a.main", "t", Some(before)).value.columns.map(_.name) shouldBe List("in_a")
    }
  }

  "the reads behind statements and recovery" should "see top-level schemas only" in {
    val dropped = nested +
      """CREATE TABLE lake.a.main.gone (i INTEGER);
        |DROP TABLE lake.a.main.gone;
        |CREATE TABLE lake."a.main".gone2 (i INTEGER);
        |DROP TABLE lake."a.main".gone2;
        |CREATE VIEW lake.b.main.v AS SELECT 1 AS i;
        |""".stripMargin
    withCatalog("nested", dropped) { (reader, _) =>
      // A nested `main.gone` is never the flat `main.gone`, which an undrop would recreate.
      reader.listDroppedTables().map(d => (d.schema, d.table)) shouldBe List("a.main" -> "gone2")
      reader.findDroppedTable("main", "gone") shouldBe None
      reader.viewEverNamed("main", "v") shouldBe false
      reader.nameHeldAt("main", "v", reader.maxSnapshotId().value) shouldBe false
      // One flat `main.t`, whatever else has that leaf.
      reader.nameHistoryStable("main", "t") shouldBe true
      reader.columnNames("main", "t") shouldBe List("top")
      reader.columnNames("a.main", "t") shouldBe List("dotted")
      reader.topLevelColumns("a.main", "t").map(_.name) shouldBe List("dotted")
      reader.smallFileCounts(1L << 30).keySet shouldBe
        Set("tpch1" -> "region", "main" -> "t", "a.main" -> "t")
      reader.tableVersions().map(v => (v.schema, v.name)).toSet shouldBe
        Set("tpch1" -> "region", "main" -> "t", "a.main" -> "t", "a.main" -> "gone2")
    }
  }

  "DuckLake's change functions" should "read the flat schema by its path text, its nested namesake by the raw name" in
    withCatalog("nested", nested) { (reader, _) =>
      val head = reader.maxSnapshotId().value
      // 4 rows in the flat table, 2 in the nested one.
      runSqlOnCatalog(
        List("flat" -> SchemaPath.top("a.main"), "nested" -> "a.main")
          .map((t, s) =>
            s"CREATE TABLE lake.main.$t AS SELECT rowid AS r FROM " +
              s"ducklake_table_insertions('lake', '$s', 't', 1, $head);"
          )
          .mkString("\n")
      )
      reader.getTable("main", "flat").value.table.rowCount shouldBe 4L
      reader.getTable("main", "nested").value.table.rowCount shouldBe 2L
    }

  "a branch's change set" should "report a nested change as unsupported, never as the flat table's" in
    withCatalog("nested", nested) { (reader, _) =>
      val fork = reader.maxSnapshotId().value
      runSqlOnCatalog("""INSERT INTO lake.a.main.t VALUES (9);
                        |DROP TABLE lake.b.main.t;""".stripMargin)
      val (tables, unsupported) =
        BranchChanges.classify(reader, fork, reader.maxSnapshotId().value)
      tables shouldBe Nil
      unsupported.map(_.takeWhile(_ != ':')) should contain theSameElementsAs
        List("inlined_insert", "dropped_table")
    }

  "a DuckLake 1.0 catalog" should "browse as before, having no parent_schema_id column" in
    withCatalog("flat10", duckLakeVersion = Some("1.0")) { (reader, _) =>
      reader.listSchemas().map(_.name) should contain("tpch1")
      reader.listTables("tpch1").map(_.name) shouldBe List("region")
      reader.getTable("tpch1", "region").value.columns should have size 3
      reader.listTableHistory("tpch1", "region").value.commits should not be empty
      reader.nameHistoryStable("tpch1", "region") shouldBe true
    }
