package ai.starlake.quack.split.engine

import ai.starlake.quack.split.{CatalogColumn, DataFileInfo, FileRead, FileStat, TableStats}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class RecordedCatalogSpec extends AnyFlatSpec with Matchers:
  import RecordedCatalog.*

  private val Record = RecordedCatalog.Record(
    7L,
    List(
      RecordedTable(
        "main",
        "Lineitem",
        3L,
        TableStats(100L, 4000L),
        List(CatalogColumn(1L, "l_orderkey", "int64"), CatalogColumn(2L, "l_comment", "varchar")),
        List(DataFileInfo(10L, 2500L, 60L, -5L), DataFileInfo(11L, 1500L, 40L, 9L)),
        Map(
          1L -> List(
            FileStat(10L, Some("1"), Some("60"), exact = true, nullCount = Some(0L)),
            FileStat(11L, Some("61"), Some("100"), exact = true, nullCount = Some(2L))
          ),
          2L -> List(FileStat(11L, None, None, exact = false, nullCount = None))
        ),
        List(
          RecordedRead(10L, 100L, List(Some(400L), Some(1900L))),
          RecordedRead(11L, 80L, List(Some(300L), None))
        ),
        Nil,
        List("l_orderkey")
      )
    )
  )

  "a recorded catalog" should "read back what it wrote" in {
    RecordedCatalog.read(RecordedCatalog.write(Record)) shouldBe Record
  }

  it should "answer its one snapshot and fold names as DuckDB does" in {
    val c = new RecordedCatalog(Record)
    c.currentSnapshot() shouldBe Some(7L)
    c.tableId("MAIN", "lineitem", 99L) shouldBe Some(3L)
    c.tableId("main", "orders", 7L) shouldBe None
    c.currentSizes(Set(("main", "LINEITEM"), ("main", "orders"))) shouldBe
      Map(("main", "lineitem") -> 4000L)
    c.cachedSizes(Set(("main", "lineitem"))) shouldBe Some(Map(("main", "lineitem") -> 4000L))
    c.sortExpressions(3L, 7L) shouldBe List("l_orderkey")
  }

  it should "answer a read of several columns from each column's recorded bytes" in {
    val c     = new RecordedCatalog(Record)
    val files = c.files(3L, 7L)
    c.readBytes(3L, List(1L), files, 7L) shouldBe
      Map(10L -> FileRead(100L, Some(400L)), 11L -> FileRead(80L, Some(300L)))
    c.readBytes(3L, List(1L, 2L), files, 7L) shouldBe
      Map(10L -> FileRead(100L, Some(2300L)), 11L -> FileRead(80L, None))
    c.readBytes(3L, Nil, files, 7L) shouldBe
      Map(10L -> FileRead(100L, Some(0L)), 11L -> FileRead(80L, Some(0L)))
    c.readBytes(3L, List(1L, 9L), files, 7L) shouldBe Map.empty
  }
