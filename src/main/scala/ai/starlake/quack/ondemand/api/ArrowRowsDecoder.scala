package ai.starlake.quack.ondemand.api

import ai.starlake.quack.edge.rest.RestResultEncoder
import io.circe.Json
import org.apache.arrow.vector.ipc.ArrowReader
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.{DecimalVector, FieldVector, FloatingPointVector}

import scala.jdk.CollectionConverters._

/** Bounded Arrow-to-JSON row decoder for MCP's `run_sql`, the catalog previews
  * ([[CatalogPreviewHandlers]]) and the manager's own reads. `decode` drains an `ArrowReader` one
  * `loadNextBatch()` at a time and stops as soon as `maxRows` rows have been collected, so a query
  * that would return millions of rows never fully buffers in the manager process -- once the cap is
  * hit, no further batch is pulled from the reader.
  *
  * Value rendering is the REST data edge's ([[RestResultEncoder]]), with three differences: a
  * column of HUGEINT or DECIMAL(38,0) holds numbers, a column of DOUBLE or FLOAT writes 12345678.9
  * and not 1.23456789E7, and a list, a struct or a map is a text of its compact JSON, as the edge
  * writes it. Null cells render as `Json.Null`.
  */
object ArrowRowsDecoder:

  /** Decodes at most `maxRows` rows from `reader`. Returns the column list (name + Arrow type
    * name), the decoded rows, and whether more rows existed beyond the cap (`truncated`).
    *
    * `reader.getVectorSchemaRoot` is stable across `loadNextBatch()` calls (Arrow re-populates the
    * same root's vectors per batch), so the schema is read once before the loop.
    */
  def decode(reader: ArrowReader, maxRows: Int): (List[PreviewColumn], List[List[Json]], Boolean) =
    val all = page(reader, maxRows, Long.MaxValue)
    (all.columns, all.rows, all.truncated)

  /** At most `maxRows` rows. `cut`: the size limit, not the row limit, ended them. */
  final case class Page(
      columns: List[PreviewColumn],
      rows: List[List[Json]],
      truncated: Boolean,
      cut: Boolean
  ):
    /** The first row alone is past the size limit, so there is none to show. */
    def rowTooLarge: Boolean = cut && rows.isEmpty

  /** [[decode]], holding at most about `maxBytes` of rendered values too: what the rows of a user's
    * statement are read with. A row that cannot fit is left out before any value of it is decoded
    * ([[RestResultEncoder.leastOf]]), so the answer ends at a row, with `truncated` set.
    */
  def page(reader: ArrowReader, maxRows: Int, maxBytes: Long): Page =
    val root    = reader.getVectorSchemaRoot
    val columns = root.getSchema.getFields.asScala.toList.map { f =>
      // An ENUM's vector holds indexes, and its cells are the labels.
      val tpe = if f.getDictionary == null then f.getType else ArrowType.Utf8.INSTANCE
      PreviewColumn(f.getName, tpe.toString)
    }

    val rows      = List.newBuilder[List[Json]]
    var collected = 0
    var truncated = false
    var used      = 0L
    var cut       = false
    val bounded   = maxBytes < Long.MaxValue
    var hasMore   = reader.loadNextBatch()

    while hasMore && collected < maxRows do
      val vecs     = root.getFieldVectors.asScala.toList
      val cells    = vecs.zip(RestResultEncoder.batchCells(reader)).map(cellOf)
      val least    = if bounded then vecs.map(RestResultEncoder.leastOf(_, reader)) else Nil
      val rowCount = root.getRowCount
      var i        = 0
      while !cut && i < rowCount && collected < maxRows do
        val floor = least.foldLeft(0L)((acc, bytes) => acc + bytes(i))
        if used + floor > maxBytes then cut = true
        else
          val row = cells.map(_(i))
          if bounded then used += math.max(floor, row.foldLeft(0L)((acc, c) => acc + sizeOf(c)))
          if used > maxBytes then cut = true
          else
            rows += row
            collected += 1
            i += 1
      if cut then
        truncated = true
        hasMore = false
      else if collected >= maxRows then
        // Either this batch had more rows left (i < rowCount), or a further batch is
        // still pending: either way the cap -- not exhaustion of the reader -- stopped us.
        truncated = i < rowCount || reader.loadNextBatch()
        hasMore = false
      else hasMore = reader.loadNextBatch()

    Page(columns, rows.result(), truncated, cut)

  /** What a rendered cell takes in the answer, a text without its escapes. */
  private def sizeOf(cell: Json): Long =
    cell.asString.fold(cell.noSpaces.length.toLong)(_.length + 2L)

  /** The cells of one column, from the data edge's `edge`. */
  private def cellOf(vector: FieldVector, edge: Int => Json): Int => Json = vector match
    // The edge writes a HUGEINT, which DuckDB exports as a DECIMAL(38,0), as a text.
    case d: DecimalVector =>
      i => if d.isNull(i) then Json.Null else Json.fromBigDecimal(d.getObject(i))
    // The edge writes 12345678.9 as 1.23456789E7, which a reader can take for another number.
    case _: FloatingPointVector =>
      i =>
        val cell = edge(i)
        cell.asNumber.fold(cell)(n => Json.fromBigDecimal(new java.math.BigDecimal(n.toString)))
    case _ =>
      i =>
        val cell = edge(i)
        if cell.isArray || cell.isObject then Json.fromString(cell.noSpaces) else cell
