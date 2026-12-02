package ai.starlake.quack.split

import com.github.benmanes.caffeine.cache.Caffeine

import java.sql.ResultSet
import java.util.concurrent.TimeUnit
import javax.sql.DataSource

/** A column of a table at a snapshot (top-level columns only). */
final case class CatalogColumn(id: Long, name: String, ducklakeType: String)

/** A data file of a table at a snapshot. */
final case class DataFileInfo(id: Long, sizeBytes: Long, recordCount: Long)

/** One file's statistics of one column, as DuckLake wrote them; `exact` when both bounds are. */
final case class FileStat(fileId: Long, min: Option[String], max: Option[String], exact: Boolean)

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
  def columnStats(tableId: Long, columnId: Long, snapshot: Long): List[FileStat]
  def partitionColumns(tableId: Long, snapshot: Long): List[Long]
  def sortExpressions(tableId: Long, snapshot: Long): List[String]

/** The catalog's metadata tables over JDBC (the tenant-db's Postgres database). A snapshot's files
  * and statistics never change, so they are cached by table, column and snapshot; each read is
  * bounded by [[SplitCatalog.QueryTimeoutSec]].
  */
final class SplitCatalog(ds: DataSource) extends SplitCatalogReads:
  import SplitCatalog.*

  private val fileCache = Caffeine
    .newBuilder()
    .maximumWeight(MaxCachedRows)
    .weigher((_: (Long, Long), v: List[DataFileInfo]) => v.size + 1)
    .expireAfterAccess(CacheMinutes, TimeUnit.MINUTES)
    .build[(Long, Long), List[DataFileInfo]]()

  private val statCache = Caffeine
    .newBuilder()
    .maximumWeight(MaxCachedRows)
    .weigher((_: (Long, Long, Long), v: List[FileStat]) => v.size + 1)
    .expireAfterAccess(CacheMinutes, TimeUnit.MINUTES)
    .build[(Long, Long, Long), List[FileStat]]()

  def currentSnapshot(): Option[Long] =
    query("SELECT max(snapshot_id) FROM ducklake_snapshot")(rs =>
      Option(rs.getObject(1)).map(_.asInstanceOf[Number].longValue)
    ).headOption.flatten

  def tableId(schema: String, table: String, snapshot: Long): Option[Long] =
    query(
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
    query(
      "SELECT record_count, file_size_bytes FROM ducklake_table_stats WHERE table_id = ?",
      tableId
    )(rs => TableStats(rs.getLong(1), rs.getLong(2))).headOption

  def columns(tableId: Long, snapshot: Long): List[CatalogColumn] =
    query(
      s"""SELECT c.column_id, c.column_name, c.column_type FROM ducklake_column c
         |WHERE c.table_id = ? AND c.parent_column IS NULL AND ${visible("c")}
         |ORDER BY c.column_order""".stripMargin,
      tableId,
      snapshot,
      snapshot
    )(rs => CatalogColumn(rs.getLong(1), rs.getString(2), rs.getString(3)))

  def files(tableId: Long, snapshot: Long): List[DataFileInfo] =
    fileCache.get(
      (tableId, snapshot),
      _ =>
        query(
          s"""SELECT f.data_file_id, f.file_size_bytes, f.record_count FROM ducklake_data_file f
             |WHERE f.table_id = ? AND ${visible("f")}""".stripMargin,
          tableId,
          snapshot,
          snapshot
        )(rs => DataFileInfo(rs.getLong(1), rs.getLong(2), rs.getLong(3)))
    )

  def columnStats(tableId: Long, columnId: Long, snapshot: Long): List[FileStat] =
    statCache.get(
      (tableId, columnId, snapshot),
      _ =>
        query(
          s"""SELECT st.data_file_id, st.min_value, st.max_value,
             |       coalesce(st.min_is_exact, true) AND coalesce(st.max_is_exact, true)
             |FROM ducklake_file_column_stats st
             |JOIN ducklake_data_file f ON f.data_file_id = st.data_file_id
             |WHERE st.table_id = ? AND st.column_id = ? AND ${visible("f")}""".stripMargin,
          tableId,
          columnId,
          snapshot,
          snapshot
        )(rs =>
          FileStat(
            rs.getLong(1),
            Option(rs.getString(2)),
            Option(rs.getString(3)),
            rs.getBoolean(4)
          )
        )
    )

  def partitionColumns(tableId: Long, snapshot: Long): List[Long] =
    query(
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
    query(
      s"""SELECT se.expression FROM ducklake_sort_info si
         |JOIN ducklake_sort_expression se ON se.sort_id = si.sort_id AND se.table_id = si.table_id
         |WHERE si.table_id = ? AND ${visible("si")}
         |ORDER BY se.sort_key_index""".stripMargin,
      tableId,
      snapshot,
      snapshot
    )(_.getString(1))

  /** Visible at the snapshot bound by the next two parameters. */
  private def visible(alias: String): String =
    s"$alias.begin_snapshot <= ? AND ($alias.end_snapshot IS NULL OR $alias.end_snapshot > ?)"

  private def query[A](sql: String, params: Any*)(row: ResultSet => A): List[A] =
    val c = ds.getConnection()
    try
      val ps = c.prepareStatement(sql)
      try
        params.zipWithIndex.foreach { (p, i) =>
          p match
            case l: Long   => ps.setLong(i + 1, l)
            case s: String => ps.setString(i + 1, s)
            case other     => ps.setObject(i + 1, other)
        }
        ps.setQueryTimeout(QueryTimeoutSec)
        val rs = ps.executeQuery()
        try Iterator.continually(rs).takeWhile(_.next()).map(row).toList
        finally rs.close()
      finally ps.close()
    finally c.close()

object SplitCatalog:

  /** Bound on each metadata read, in seconds: the planning runs on a statement's path. */
  val QueryTimeoutSec: Int = 3

  /** Files and statistics rows kept across every cached table, column and snapshot. */
  val MaxCachedRows: Long = 2000000L

  val CacheMinutes: Long = 10L
