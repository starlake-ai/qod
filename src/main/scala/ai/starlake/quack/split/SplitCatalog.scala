package ai.starlake.quack.split

import ai.starlake.quack.ondemand.catalog.DuckLakeCatalogReader
import com.github.benmanes.caffeine.cache.{Cache, Caffeine}

import java.sql.ResultSet
import java.util.concurrent.TimeUnit
import javax.sql.DataSource
import scala.jdk.CollectionConverters.*

/** A column of a table at a snapshot (top-level columns only). */
final case class CatalogColumn(id: Long, name: String, ducklakeType: String)

/** A data file of a table visible at a snapshot. Compaction replaces files with one backdated to
  * the earliest of their begin snapshots, so at a snapshot older than the compaction a merged file
  * may also hold rows committed later: its counts are upper bounds.
  */
final case class DataFileInfo(id: Long, sizeBytes: Long, recordCount: Long)

/** One file's statistics of one column, as DuckLake wrote them; `exact` when both bounds are, and
  * `nullCount` the NULLs it counted (None when it stored none). A merged file's statistics cover
  * every row it holds, so at a snapshot older than its compaction they may include later rows: they
  * bound the visible rows, loosely.
  */
final case class FileStat(
    fileId: Long,
    min: Option[String],
    max: Option[String],
    exact: Boolean,
    nullCount: Option[Long]
)

/** A table's row count (its files' rows and its inlined rows) and its files' bytes, as DuckLake
  * keeps them current (not per snapshot).
  */
final case class TableStats(recordCount: Long, fileSizeBytes: Long)

/** What the split planner reads of a DuckLake catalog at one snapshot: metadata only, never data.
  */
trait SplitCatalogReads:
  def tableId(schema: String, table: String, snapshot: Long): Option[Long]
  def tableStats(tableId: Long): Option[TableStats]
  def columns(tableId: Long, snapshot: Long): List[CatalogColumn]
  def files(tableId: Long, snapshot: Long): List[DataFileInfo]

  /** Each column's statistics of `files` (a list [[files]] answered), in the files' order: a file
    * without a statistics row for the column (or deleted since its listing) has none. Every column
    * asked for is a key.
    */
  def columnStats(
      tableId: Long,
      columnIds: List[Long],
      files: List[DataFileInfo]
  ): Map[Long, List[FileStat]]
  def partitionColumns(tableId: Long, snapshot: Long): List[Long]
  def sortExpressions(tableId: Long, snapshot: Long): List[String]

/** The catalog's metadata tables over JDBC (the tenant-db's Postgres database).
  *
  * File lists are read at every call, never cached: compaction (`merge_adjacent_files`,
  * `flush_inlined_data`, `rewrite_data_files`, which QoD's maintenance runs on a schedule)
  * hard-deletes data-file rows and adds a merged file backdated to the earliest begin snapshot, so
  * the files visible at a fixed snapshot change. Column statistics are cached by catalog, data file
  * id and column id: DuckLake writes a file's statistics rows once, with the file, and never reuses
  * a file id within a catalog, so a file without a row for a column (one added after the file was
  * written) never gains one and its absence is cached too. [[columnStats]] takes the file list its
  * caller read, answers from the cache and reads every missing pair of one table in one statement,
  * so its answer belongs to that list. The catalog's statistics table has no index on the table or
  * the column, so each such read scans it whole: the planner reads a table's filter columns in one,
  * and the big table's candidates in one more, on the files its filters leave. An entry lives
  * [[SplitCatalog.CacheMinutes]] from its read, a backstop for a later in-place rewrite of
  * statistics: nothing is cached from a catalog before its v1.1 migration (the one in-place change
  * DuckLake has made, clearing the bounds of retyped columns), since the statistics read selects
  * `min_is_exact`, which that migration adds, so a catalog awaiting it fails every statistics read.
  *
  * The cache is one for the whole process, shared by every SplitCatalog and bounded by an estimate
  * of its heap bytes, [[SplitCatalog.MaxCacheBytes]] for the whole manager, however many catalogs
  * it plans on. Its keys carry `catalogKey`, which names the catalog database, as file ids are
  * unique only within one: a branch's catalog copies its parent's `ducklake_*` tables,
  * `next_file_id` included, so parent and branch allocate the same new ids for different files, and
  * a database recreated under the same name starts its ids over. The caller builds it from the
  * catalog's server and database name, and something that changes when the database is recreated
  * (the tenant-db row's id: a recreated tenant-db gets a new one). The entries of a catalog no
  * longer read leave by expiry or by the bound.
  *
  * An instance holds nothing but `ds` and `catalogKey`: drop it with the reader whose data source
  * it reads through. `CatalogReaders` closes a reader's Hikari pool on idle eviction and on a
  * tenant-db change or delete, and an instance kept longer reads a closed pool. [[tableId]] takes
  * catalog-entry names (the planning call's `schema` and `table`, as DuckDB resolved them), never
  * names from the statement's text: it compares them exactly.
  *
  * Every read goes through [[DuckLakeCatalogReader.boundedQuery]], as the catalog reader's
  * statement-path reads do: [[SplitCatalog.QueryTimeoutSec]] for the server to cancel the query,
  * and a network timeout 2 s longer for a server that stops answering. `ds` must restore a
  * connection's network timeout when it is handed back, as the reader's Hikari pool does (the
  * planner passes `DuckLakeCatalogReader.dataSource`); taking a connection is bounded by the pool
  * (5 s for the reader's). No read runs inside a cache computation.
  */
final class SplitCatalog(ds: DataSource, catalogKey: String) extends SplitCatalogReads:
  import SplitCatalog.*

  def currentSnapshot(): Option[Long] =
    DuckLakeCatalogReader.maxSnapshotIdBounded(ds, QueryTimeoutSec)

  def tableId(schema: String, table: String, snapshot: Long): Option[Long] =
    read(
      s"""SELECT t.table_id FROM ducklake_table t
         |JOIN ducklake_schema s ON s.schema_id = t.schema_id
         |WHERE s.schema_name = ? AND t.table_name = ? AND s.parent_schema_id IS NULL
         |  AND ${visible("s")} AND ${visible("t")}""".stripMargin,
      schema,
      table,
      snapshot,
      snapshot,
      snapshot,
      snapshot
    )(_.getLong(1)).headOption

  def tableStats(tableId: Long): Option[TableStats] =
    read(
      "SELECT record_count, file_size_bytes FROM ducklake_table_stats WHERE table_id = ?",
      tableId
    )(rs => TableStats(rs.getLong(1), rs.getLong(2))).headOption

  def columns(tableId: Long, snapshot: Long): List[CatalogColumn] =
    read(
      s"""SELECT c.column_id, c.column_name, c.column_type FROM ducklake_column c
         |WHERE c.table_id = ? AND c.parent_column IS NULL AND ${visible("c")}
         |ORDER BY c.column_order""".stripMargin,
      tableId,
      snapshot,
      snapshot
    )(rs => CatalogColumn(rs.getLong(1), rs.getString(2), rs.getString(3)))

  def files(tableId: Long, snapshot: Long): List[DataFileInfo] =
    read(
      s"""SELECT f.data_file_id, f.file_size_bytes, f.record_count FROM ducklake_data_file f
         |WHERE f.table_id = ? AND ${visible("f")}""".stripMargin,
      tableId,
      snapshot,
      snapshot
    )(rs => DataFileInfo(rs.getLong(1), rs.getLong(2), rs.getLong(3)))

  def columnStats(
      tableId: Long,
      columnIds: List[Long],
      files: List[DataFileInfo]
  ): Map[Long, List[FileStat]] =
    val columns = columnIds.distinct
    val keys    = for column <- columns; file <- files yield StatKey(catalogKey, file.id, column)
    val cached  = stats.getAllPresent(keys.asJava).asScala.toMap
    val missing = keys.filterNot(cached.contains)
    val fresh   =
      if missing.isEmpty then Map.empty[StatKey, Option[FileStat]]
      else
        val found =
          readStats(tableId, missing.map(_.columnId).distinct, missing.map(_.fileId).distinct)
            .map((column, stat) => StatKey(catalogKey, stat.fileId, column) -> stat)
            .toMap
        missing.map(key => key -> found.get(key)).toMap
    fresh.foreach((key, stat) => stats.put(key, stat))
    val known = cached ++ fresh
    columns
      .map(column =>
        column -> files.flatMap(f => known.get(StatKey(catalogKey, f.id, column)).flatten)
      )
      .toMap

  def partitionColumns(tableId: Long, snapshot: Long): List[Long] =
    read(
      s"""SELECT pc.column_id FROM ducklake_partition_info p
         |JOIN ducklake_partition_column pc
         |  ON pc.partition_id = p.partition_id AND pc.table_id = p.table_id
         |WHERE p.table_id = ? AND ${visible("p")}
         |ORDER BY pc.partition_key_index""".stripMargin,
      tableId,
      snapshot,
      snapshot
    )(_.getLong(1))

  def sortExpressions(tableId: Long, snapshot: Long): List[String] =
    read(
      s"""SELECT se.expression FROM ducklake_sort_info si
         |JOIN ducklake_sort_expression se ON se.sort_id = si.sort_id AND se.table_id = si.table_id
         |WHERE si.table_id = ? AND ${visible("si")}
         |ORDER BY se.sort_key_index""".stripMargin,
      tableId,
      snapshot,
      snapshot
    )(_.getString(1))

  // NULL flags: rows from before the catalog's v1.1 migration (which cleared the candidate types'
  // inexact bounds) or Parquet added without them; Parquet truncates only string and binary bounds.
  // One array parameter per list, so the number of files does not meet the JDBC limit on bind
  // parameters.
  private def readStats(
      tableId: Long,
      columnIds: List[Long],
      fileIds: List[Long]
  ): List[(Long, FileStat)] =
    read(
      """SELECT st.column_id, st.data_file_id, st.min_value, st.max_value,
         |       coalesce(st.min_is_exact, true) AND coalesce(st.max_is_exact, true), st.null_count
         |FROM ducklake_file_column_stats st
         |WHERE st.table_id = ? AND st.column_id = ANY(?) AND st.data_file_id = ANY(?)""".stripMargin,
      tableId,
      columnIds.toArray,
      fileIds.toArray
    )(rs =>
      rs.getLong(1) -> FileStat(
        rs.getLong(2),
        Option(rs.getString(3)),
        Option(rs.getString(4)),
        rs.getBoolean(5),
        Option(rs.getObject(6)).map(_ => rs.getLong(6))
      )
    )

  /** Visible at the snapshot bound by the next two parameters. */
  private def visible(alias: String): String =
    s"$alias.begin_snapshot <= ? AND ($alias.end_snapshot IS NULL OR $alias.end_snapshot > ?)"

  private def read[A](sql: String, params: Any*)(row: ResultSet => A): List[A] =
    DuckLakeCatalogReader.boundedQuery(ds, QueryTimeoutSec, sql, params*)(row)

object SplitCatalog:

  /** Bound on each metadata read, in seconds: the planning runs on a statement's path. */
  val QueryTimeoutSec: Int = 3

  /** Heap bytes the cached statistics of every SplitCatalog of the process may take together, by
    * [[entryBytes]] (plan A may make it a setting).
    */
  val MaxCacheBytes: Long = 64L * 1024 * 1024

  /** Heap bytes of a cached statistic besides its bounds' text: the cache's entry and its map node,
    * the key (two longs and the catalog key's reference, the key's text being shared) and the
    * statistic with its options; also what a cached absence weighs.
    */
  val EntryBytes: Int = 256

  /** Heap bytes of a bound besides its characters: its option, the String and its array. */
  val TextBytes: Int = 56

  val CacheMinutes: Long = 10L

  /** Estimated heap bytes of one cached statistic: two bytes a character, as a String stores two
    * when its text is not Latin-1.
    */
  def entryBytes(stat: FileStat): Int =
    EntryBytes + stat.min.fold(0)(textBytes) + stat.max.fold(0)(textBytes)

  private def textBytes(text: String): Int = TextBytes + 2 * text.length

  /** A cached statistic's key: the catalog database, the data file and the column. */
  private final case class StatKey(catalog: String, fileId: Long, columnId: Long)

  // The process's one statistics cache, after the bounds it reads. None: the file holds no
  // statistics row for the column.
  private val stats: Cache[StatKey, Option[FileStat]] = Caffeine
    .newBuilder()
    .maximumWeight(MaxCacheBytes)
    .weigher((_: StatKey, v: Option[FileStat]) => v.fold(EntryBytes)(entryBytes))
    .expireAfterWrite(CacheMinutes, TimeUnit.MINUTES)
    .build[StatKey, Option[FileStat]]()
