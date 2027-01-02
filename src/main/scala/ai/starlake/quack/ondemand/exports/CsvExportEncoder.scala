package ai.starlake.quack.ondemand.exports

import ai.starlake.quack.edge.rest.RestResultEncoder
import io.circe.Json
import org.apache.arrow.vector.complex.{
  DenseUnionVector,
  FixedSizeListVector,
  LargeListVector,
  ListVector,
  StructVector,
  UnionVector
}
import org.apache.arrow.vector.dictionary.DictionaryProvider
import org.apache.arrow.vector.ipc.ArrowReader
import org.apache.arrow.vector.{
  BaseIntVector,
  Decimal256Vector,
  DecimalVector,
  FieldVector,
  ValueVector
}

import java.nio.charset.StandardCharsets.UTF_8
import scala.jdk.CollectionConverters.*

/** The export's CSV (issue 495, decision 13): the data edge's form (RFC 4180 with CRLF, a header
  * row, UTF-8, nested values as JSON text, NULL an empty field, an empty string `""`), written row
  * by row into a sink, never a whole result in memory. With `spreadsheet`, a header name or a text
  * cell starting with `=`, `+`, `-`, `@`, the full-width form of one of them, a tab, a line feed or
  * a carriage return (OWASP's list for CSV injection) is prefixed with `'` and the file starts with
  * a UTF-8 byte order mark, so a spreadsheet opens it as text and runs no formula. A number keeps
  * its sign (decision 1): a cell the data edge writes as a JSON number, and every cell of a DECIMAL
  * column, which is how DuckDB exports HUGEINT and UHUGEINT (as DECIMAL(38,0), which the data edge
  * writes as a JSON string; `sum()` of an integer column is one), is never prefixed. A floating
  * column's NaN and infinities are text, so `-Infinity` is. Past `maxRows` rows it throws
  * [[ExportLimitExceeded]] (decision 15) before writing the batch that passes them.
  *
  * Two measures of a row are judged before any of its cells is decoded: how many nested values it
  * holds, against [[MaxNestedValues]], then the bytes it takes at least, against the file's size
  * limit and against [[MaxRowMiB]], whatever that limit. Those are what its text and binary values
  * take (`RestResultEncoder.floorOf`) and what it repeats: a struct's member names, a map's `key`
  * and `value`, an ENUM's labels. What escaping and punctuation add is not counted.
  */
final class CsvExportEncoder(spreadsheet: Boolean, maxRows: Option[Long]):
  import CsvExportEncoder.*

  /** Writes the header and every row of `reader` to `sink`; the rows written. The header is written
    * first, so an answer with no rows still makes a file.
    */
  def write(reader: ArrowReader, sink: ExportSink): Long =
    if spreadsheet then sink.write(Bom)
    sink.write(
      line(RestResultEncoder.fieldNames(reader).map(n => RestResultEncoder.csvField(guard(n))))
    )
    val root = reader.getVectorSchemaRoot
    var rows = 0L
    while reader.loadNextBatch() do
      val vectors = root.getFieldVectors.asScala.toVector
      val columns = RestResultEncoder.batchCells(reader).zip(vectors.map(numeric))
      val nested  = vectors.flatMap(NestedValues.of)
      val bytes   = vectors.map(RestResultEncoder.floorOf) ++ vectors.flatMap(repeated(reader).of)
      val n       = root.getRowCount
      maxRows.foreach(m => if rows + n > m then throw ExportLimitExceeded.tooManyRows(m))
      var i = 0
      while i < n do
        // Ahead of the bytes, whose count can walk every nested value.
        if sum(nested, i) > MaxNestedValues then
          throw ExportLimitExceeded.tooManyNested(MaxNestedValues)
        val least = sum(bytes, i)
        sink.admit(least)
        if least > MaxRowBytes then throw ExportLimitExceeded.rowTooLarge(MaxRowMiB)
        sink.write(line(columns.map((encode, number) => cell(encode(i), number(i)))))
        i += 1
      rows += n
    rows

  /** `s` as a spreadsheet should read it: with `spreadsheet`, prefixed with `'` when it starts with
    * a formula character; as it is otherwise.
    */
  private def guard(s: String): String =
    if spreadsheet && s.nonEmpty && Formula(s.charAt(0)) then "'" + s else s

  /** A `number` cell is never guarded, whatever JSON shape the data edge gives it. */
  private def cell(j: Json, number: Boolean): String =
    j.asString match
      case Some(s) if spreadsheet && !number && s.nonEmpty =>
        RestResultEncoder.csvField(guard(s))
      case _ => RestResultEncoder.csvCell(j)

object CsvExportEncoder:

  /** The largest row a CSV export takes, in MiB of its values: Parquet has no such limit. */
  private val MaxRowMiB: Long   = 16
  private val MaxRowBytes: Long = MaxRowMiB << 20

  /** The most values the lists, structs and maps of a CSV export's row hold together, at any depth.
    */
  private val MaxNestedValues: Int = 500000

  private val Bom: Array[Byte] = Array(0xef.toByte, 0xbb.toByte, 0xbf.toByte)
  // The last four are the full-width = + - @, which some locales read as the ASCII ones.
  private val Formula: Set[Char] =
    Set('=', '+', '-', '@', '\t', '\n', '\r', '\uff1d', '\uff0b', '\uff0d', '\uff20')

  /** A DECIMAL column holding its values (no dictionary): the data edge writes DECIMAL(38,0), how
    * DuckDB exports HUGEINT and UHUGEINT, as a JSON string, yet each cell is a number. A dictionary
    * column (an ENUM) holds indexes into text values, so it is never one. In a UNION column, a cell
    * is a number when the member it holds is one.
    */
  private def numeric(v: ValueVector): Int => Boolean = v match
    case _ if v.getField.getDictionary != null  => _ => false
    case _: DecimalVector | _: Decimal256Vector => _ => true
    case x: UnionVector                         => RestResultEncoder.byMember(x)(numeric)
    case _                                      => _ => false

  /** A count over the values a row holds, from the vectors' offsets and types, before any value is
    * decoded: `element` for each element of a list, `struct` of its members for each struct,
    * `label` for each value of a dictionary column, which is how an ENUM arrives. A union counts
    * what the member it holds does, as it is written as that member, and a NULL nothing. A list
    * past `most` is counted no further.
    */
  private final class Count(
      most: Long,
      element: Long,
      struct: Vector[FieldVector] => Long,
      label: ValueVector => Option[Int => Long]
  ):
    /** The count of each row of `v`; None when it is always 0. */
    def of(v: ValueVector): Option[Int => Long] =
      val count: Option[Int => Long] =
        if v.getField.getDictionary != null then label(v)
        else
          v match
            // MapVector is a ListVector of structs, whose members DuckDB names `key` and `value`.
            case x: ListVector =>
              elements(x.getDataVector).map(in =>
                i => in(x.getElementStartIndex(i).toLong, x.getElementEndIndex(i).toLong)
              )
            case x: LargeListVector =>
              elements(x.getDataVector).map(in =>
                i => in(x.getElementStartIndex(i), x.getElementEndIndex(i))
              )
            case x: FixedSizeListVector =>
              val size = x.getListSize.toLong
              elements(x.getDataVector).map(in => i => in(i * size, (i + 1) * size))
            case x: StructVector =>
              val members = x.getChildrenFromFields.asScala.toVector
              val own     = struct(members)
              val theirs  = members.flatMap(of)
              Some(i => own + sum(theirs, i))
            case x: UnionVector =>
              Some(RestResultEncoder.byMember(x)(m => of(m).getOrElse(_ => 0L)))
            case x: DenseUnionVector =>
              Some(i => of(x.getVectorByType(x.getTypeId(i))).fold(0L)(_(x.getOffset(i))))
            case _ => None
      count.map(f => i => if v.isNull(i) then 0L else f(i))

    /** The count of the elements of `child` from one index until another: one multiplication when
      * they hold nothing that counts.
      */
    private def elements(child: ValueVector): Option[(Long, Long) => Long] =
      of(child) match
        case None         => Option.when(element > 0)((from, until) => (until - from) * element)
        case Some(theirs) =>
          Some { (from, until) =>
            var n = (until - from) * element
            var j = from
            while j < until && n <= most do
              n += theirs(j.toInt)
              j += 1
            n
          }

  /** How many values a row's lists, structs and maps hold. */
  private val NestedValues =
    new Count(MaxNestedValues, element = 1, struct = _.size.toLong, label = _ => None)

  /** The bytes of what a row writes again for each value: member names and ENUM labels. */
  private def repeated(dictionaries: DictionaryProvider) =
    new Count(
      MaxRowBytes,
      element = 0,
      struct = _.map(_.getField.getName.getBytes(UTF_8).length.toLong).sum,
      label = {
        case v: BaseIntVector =>
          val length = RestResultEncoder.floorOf(
            dictionaries.lookup(v.getField.getDictionary.getId).getVector
          )
          Some(i => length(v.getValueAsLong(i).toInt))
        case _ => None
      }
    )

  private def sum(counts: Vector[Int => Long], i: Int): Long =
    counts.foldLeft(0L)((acc, f) => acc + f(i))

  private def line(cells: Seq[String]): Array[Byte] =
    cells.mkString("", ",", "\r\n").getBytes(UTF_8)
