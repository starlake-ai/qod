package ai.starlake.quack.ondemand.exports

import ai.starlake.quack.edge.adapter.TestArrow
import ai.starlake.quack.edge.rest.RestResultEncoder
import org.apache.arrow.vector.complex.ListVector
import org.apache.arrow.vector.dictionary.{Dictionary, DictionaryProvider}
import org.apache.arrow.vector.dictionary.DictionaryProvider.MapDictionaryProvider
import org.apache.arrow.vector.ipc.ArrowReader
import org.apache.arrow.vector.types.pojo.{ArrowType, FieldType, Schema}
import org.apache.arrow.vector.{FieldVector, TimeMicroVector, VectorSchemaRoot}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets.UTF_8
import java.time.DateTimeException
import scala.jdk.CollectionConverters.*
import scala.util.Using

class CsvExportEncoderSpec extends AnyFlatSpec with Matchers:

  private final class Collect extends ExportSink:
    val out                                                       = new ByteArrayOutputStream()
    def write(bytes: Array[Byte], offset: Int, length: Int): Unit = out.write(bytes, offset, length)
    def admit(length: Long): Unit                                 = ()
    def text: String = new String(out.toByteArray, UTF_8)

  private def into(
      sink: ExportSink,
      sql: String,
      spreadsheet: Boolean = false,
      maxRows: Option[Long] = None
  ): Long =
    Using.resource(TestArrow.readerFor(sql)) { reader =>
      new CsvExportEncoder(spreadsheet, maxRows).write(reader, sink)
    }

  private def csv(sql: String, spreadsheet: Boolean = false, maxRows: Option[Long] = None) =
    val sink = new Collect
    val rows = into(sink, sql, spreadsheet, maxRows)
    (rows, sink)

  "CsvExportEncoder" should "write the data edge's form, header first" in {
    val (rows, sink) = csv(
      "SELECT 1 AS id, 'a,b' AS s, NULL::VARCHAR AS n, '' AS e, [1, 2] AS xs, " +
        "'say \"hi\"' AS q UNION ALL SELECT 2, 'plain', 'x', 'y', [], 'z' ORDER BY id"
    )
    rows shouldBe 2
    sink.text shouldBe
      "id,s,n,e,xs,q\r\n" +
      "1,\"a,b\",,\"\",\"[1,2]\",\"say \"\"hi\"\"\"\r\n" +
      "2,plain,x,y,[],z\r\n"
  }

  it should "write the header row for an answer with no rows" in {
    val (rows, sink) = csv("SELECT 1 AS a, 2 AS b WHERE false")
    rows shouldBe 0
    sink.text shouldBe "a,b\r\n"
    val (_, sheet) = csv("SELECT 1 AS a, 2 AS b WHERE false", spreadsheet = true)
    sheet.out.toByteArray.toList shouldBe
      List(0xef.toByte, 0xbb.toByte, 0xbf.toByte) ++ "a,b\r\n".getBytes(UTF_8).toList
  }

  it should "write every batch of a large result" in {
    val (rows, sink) = csv("SELECT i FROM range(0, 5000) t(i)")
    rows shouldBe 5000
    sink.text.split("\r\n").length shouldBe 5001
  }

  it should "keep formula-looking cells as stored unless spreadsheet is asked" in {
    csv("SELECT '=1+1' AS f")._2.text shouldBe "f\r\n=1+1\r\n"
  }

  it should "with spreadsheet, start with a byte order mark and defuse text cells only" in {
    val (_, sink) = csv(
      "SELECT '=1+1' AS a, '+x' AS b, '-y' AS c, '@z' AS d, -5 AS n, 'ok' AS e, '=a,b' AS g",
      spreadsheet = true
    )
    val bytes = sink.out.toByteArray
    bytes.take(3).toList shouldBe List(0xef.toByte, 0xbb.toByte, 0xbf.toByte)
    new String(bytes.drop(3), UTF_8) shouldBe
      "a,b,c,d,n,e,g\r\n'=1+1,'+x,'-y,'@z,-5,ok,\"'=a,b\"\r\n"
  }

  it should "with spreadsheet, keep a number's sign, a HUGEINT's and an integer sum's too" in {
    val sum = "(SELECT sum(x) FROM (VALUES (-40), (-2)) v(x))"
    // The data edge writes the sum, a HUGEINT, as a JSON string: the guard must not go by that.
    val edge =
      Using.resource(TestArrow.readerFor(s"SELECT $sum AS s"))(RestResultEncoder.json(_, 10))
    edge.body shouldBe "[{\"s\":\"-42\"}]"
    val (_, sink) = csv(
      s"SELECT -1::HUGEINT AS h, $sum AS s, -1.50::DECIMAL(4,2) AS d, -5::BIGINT AS b, " +
        "-1.5::DOUBLE AS f, '-infinity'::DOUBLE AS ni, 'infinity'::DOUBLE AS pi, " +
        "'nan'::DOUBLE AS nan",
      spreadsheet = true
    )
    sink.text.drop(1) shouldBe
      "h,s,d,b,f,ni,pi,nan\r\n-1,-42,-1.50,-5,-1.5,'-Infinity,Infinity,NaN\r\n"
  }

  it should "with spreadsheet, keep the sign of a HUGEINT a UNION holds, and defuse its text" in {
    val u = "UNION(h HUGEINT, s VARCHAR)"
    csv(
      s"SELECT union_value(h := (-5)::HUGEINT)::$u AS a UNION ALL SELECT union_value(s := '-5')::$u",
      spreadsheet = true
    )._2.text.drop(1) shouldBe "a\r\n-5\r\n'-5\r\n"
    csv("SELECT union_value(u := union_value(h := (-5)::HUGEINT)) AS a", spreadsheet = true)._2.text
      .drop(1) shouldBe "a\r\n-5\r\n"
  }

  it should "with spreadsheet, defuse an ENUM's text, whose vector holds integer indexes" in {
    csv(
      "SELECT '-x'::ENUM('-x', 'y') AS en, ['=a'::ENUM('=a', 'b')] AS le",
      spreadsheet = true
    )._2.text.drop(1) shouldBe "en,le\r\n'-x,\"[\"\"=a\"\"]\"\r\n"
  }

  it should "with spreadsheet, defuse a header name as a text cell, and only then" in {
    val sql = "SELECT 1 AS \"=x\", 2 AS \"=a,b\", 3 AS ok"
    csv(sql)._2.text shouldBe "=x,\"=a,b\",ok\r\n1,2,3\r\n"
    csv(sql, spreadsheet = true)._2.text.drop(1) shouldBe "'=x,\"'=a,b\",ok\r\n1,2,3\r\n"
  }

  it should "with spreadsheet, defuse a leading tab or carriage return, quoting a CR's field" in {
    // OWASP lists both: a spreadsheet can drop a leading tab or CR and read a formula after it.
    val sql =
      "SELECT chr(9) || '=1+1' AS \"\tt\", chr(13) || '=2' AS \"\rr\", " +
        "chr(9) || 'a,b' AS c, 'x' || chr(9) AS mid"
    csv(sql)._2.text shouldBe
      "\tt,\"\rr\",c,mid\r\n" +
      "\t=1+1,\"\r=2\",\"\ta,b\",x\t\r\n"
    csv(sql, spreadsheet = true)._2.text.drop(1) shouldBe
      "'\tt,\"'\rr\",c,mid\r\n" +
      "'\t=1+1,\"'\r=2\",\"'\ta,b\",x\t\r\n"
  }

  it should "with spreadsheet, defuse a leading line feed, quoting its field" in {
    val sql = "SELECT chr(10) || '=1+1' AS \"\nn\", 'x' || chr(10) || '=2' AS mid"
    csv(sql)._2.text shouldBe "\"\nn\",mid\r\n\"\n=1+1\",\"x\n=2\"\r\n"
    csv(sql, spreadsheet = true)._2.text.drop(1) shouldBe
      "\"'\nn\",mid\r\n\"'\n=1+1\",\"x\n=2\"\r\n"
  }

  it should "with spreadsheet, defuse the full-width forms of = + - @" in {
    for c <- List('\uff1d', '\uff0b', '\uff0d', '\uff20') do
      val sql =
        s"SELECT '${c}1' AS \"${c}h\", '${c}a,b' AS q, '$c' AS one, " +
          s"'${c}x'::ENUM('${c}x') AS en, 'x${c}1' AS mid"
      withClue(f"U+${c.toInt}%04X: ") {
        csv(sql)._2.text shouldBe
          s"${c}h,q,one,en,mid\r\n${c}1,\"${c}a,b\",$c,${c}x,x${c}1\r\n"
        csv(sql, spreadsheet = true)._2.text.drop(1) shouldBe
          s"'${c}h,q,one,en,mid\r\n'${c}1,\"'${c}a,b\",'$c,'${c}x,x${c}1\r\n"
      }
  }

  it should "with spreadsheet, leave empty, NULL and ordinary cells as they are" in {
    csv(
      "SELECT '' AS e, NULL::VARCHAR AS n, ' =1' AS sp, 'a' AS a, '\u00e9' AS u, " +
        "'\uff11' AS wide, -5 AS i",
      spreadsheet = true
    )._2.text.drop(1) shouldBe "e,n,sp,a,u,wide,i\r\n\"\",, =1,a,\u00e9,\uff11,-5\r\n"
  }

  it should "refuse a result past the row limit" in {
    intercept[ExportLimitExceeded](
      csv("SELECT i FROM range(0, 10) t(i)", maxRows = Some(9))
    ).code shouldBe "too_many_rows"
    csv("SELECT i FROM range(0, 10) t(i)", maxRows = Some(10))._1 shouldBe 10
  }

  it should "check the row limit before a batch is written, across batches" in {
    val sql = "SELECT i FROM range(0, 2048) t(i)"
    // The limits below sit at and around a batch boundary only while a batch holds 1024 rows.
    Using.resource(TestArrow.readerFor(sql)) { reader =>
      reader.loadNextBatch() shouldBe true
      reader.getVectorSchemaRoot.getRowCount
    } shouldBe 1024
    csv(sql, maxRows = Some(2048))._1 shouldBe 2048
    for limit <- List(2047L, 1024L, 1023L) do
      val sink = new Collect
      intercept[ExportLimitExceeded](into(sink, sql, maxRows = Some(limit))).code shouldBe
        "too_many_rows"
      val lines = sink.text.split("\r\n").toVector
      lines.head shouldBe "i"
      withClue(s"limit $limit: ")((lines.size - 1).toLong should be <= limit)
    val first = new Collect
    intercept[ExportLimitExceeded](into(first, sql, maxRows = Some(1023L)))
    first.text shouldBe "i\r\n"
  }

  /** `root` as a reader's one batch, its ENUM labels in `dictionaries`. */
  private final class OneBatch(root: VectorSchemaRoot, dictionaries: DictionaryProvider)
      extends ArrowReader(TestArrow.sharedAllocator):
    private var loaded                                 = false
    override def getVectorSchemaRoot: VectorSchemaRoot = root
    override def lookup(id: Long): Dictionary          = dictionaries.lookup(id)
    override def loadNextBatch(): Boolean              =
      val first = !loaded
      loaded = true
      first
    override def bytesRead(): Long                 = 0L
    override protected def closeReadSource(): Unit = ()
    override protected def readSchema(): Schema    = root.getSchema

  /** What writing one row ends with, and the bytes the sink held by then: a TIME no clock has,
    * which throws once it is decoded, then `cells`.
    */
  private def ending(
      cells: Seq[FieldVector],
      maxBytes: Long,
      dictionaries: DictionaryProvider = new MapDictionaryProvider()
  ): (Throwable, Long) =
    val at = new TimeMicroVector("at", TestArrow.sharedAllocator)
    at.setSafe(0, -1L)
    at.setValueCount(1)
    val store = new FakeExportObjectStore
    val id    = store.start("k").getOrElse(fail("no upload"))
    val sink  = new MultipartSink(store, "k", id, maxBytes)
    // One row, as `at` says: a root told its row count would fill a cell up to it.
    Using.resource(new VectorSchemaRoot((at +: cells).asJava)) { root =>
      val t = intercept[RuntimeException](
        new CsvExportEncoder(false, None).write(new OneBatch(root, dictionaries), sink)
      )
      (t, sink.bytes)
    }

  /** [[ending]] of the one row `sql` answers. */
  private def ending(sql: String, maxBytes: Long): (Throwable, Long) =
    Using.resource(TestArrow.readerFor(sql)) { reader =>
      reader.loadNextBatch() shouldBe true
      ending(reader.getVectorSchemaRoot.getFieldVectors.asScala.toSeq, maxBytes, reader)
    }

  private def ending(length: Int, maxBytes: Long): (Throwable, Long) =
    ending(s"SELECT repeat('x', $length) AS s", maxBytes)

  private val Header = "at,s\r\n".length.toLong

  private val TooManyBytes =
    "one row holds more than 16 MiB, the most a CSV export takes; export it as Parquet"

  it should "refuse a row past the file's size limit before it decodes a cell of it" in {
    // The control: a row within the limit is decoded, and its first cell throws.
    ending(94, maxBytes = 100)._1 shouldBe a[DateTimeException]
    val (t, held) = ending(95, maxBytes = 100)
    t should matchPattern { case e: ExportLimitExceeded if e.code == "too_large" => }
    t.getMessage shouldBe ExportLimitExceeded.tooLarge(100).getMessage
    held shouldBe Header
  }

  it should "refuse a row of more than 16 MiB before it decodes a cell of it" in {
    val most = 16 << 20
    ending(most, maxBytes = 1L << 30)._1 shouldBe a[DateTimeException]
    val (t, held) = ending(most + 1, maxBytes = 1L << 30)
    t should matchPattern { case e: ExportLimitExceeded if e.code == "too_large" => }
    t.getMessage shouldBe TooManyBytes
    held shouldBe Header
    // The file's own limit says so first when the row passes both.
    ending(most + 1, maxBytes = 100)._1.getMessage shouldBe
      ExportLimitExceeded.tooLarge(100).getMessage
  }

  /** A column of one list, of `length` integers by its offsets, whose first `held` alone exist, all
    * NULL: reading one past them fails.
    */
  private def integers(length: Int, held: Int): ListVector =
    val list = ListVector.empty("s", TestArrow.sharedAllocator)
    list.addOrGetVector[FieldVector](FieldType.nullable(new ArrowType.Int(32, true)))
    list.startNewValue(0)
    list.endValue(0, length)
    list.getDataVector.setValueCount(held)
    list

  private val TooManyNested =
    "one row holds more than 500,000 nested values, the most a CSV export takes; export it as " +
      "Parquet"

  it should "refuse a row of more than 500,000 nested values, counted from the lists' offsets" in {
    List(500001, Int.MaxValue).foreach { length =>
      val (t, held) = ending(Seq(integers(length, held = 0)), maxBytes = 1L << 30)
      t should matchPattern { case e: ExportLimitExceeded if e.code == "too_large" => }
      t.getMessage shouldBe TooManyNested
      held shouldBe Header
    }
    // The control: a row at the limit is decoded, and its first cell throws.
    ending(Seq(integers(500000, held = 500000)), maxBytes = 1L << 30)._1 shouldBe
      a[DateTimeException]
  }

  it should "count what every nested type holds, at any depth" in {
    // Each row holds what its comment says, and one value more is refused. A column that is not
    // nested counts nothing.
    val rows = List[Int => String](
      // A list its elements, NULLs among them.
      n => s"SELECT range($n)::INTEGER[] AS a",
      n => s"SELECT list(NULL::BOOLEAN) AS a, 1 AS b, 'x' AS c FROM range($n)",
      // A thousand lists, and all theirs.
      n => s"SELECT [range(if(i = 0, $n - 499501, 499)) FOR i IN range(1000)] AS a",
      // A struct its two members, and the list one of them is.
      n => s"SELECT {'a': range($n - 2), 'b': 'x'} AS a",
      // A map its entries, and the key and the value of each.
      n => s"SELECT map(range(166666), range(166666)) AS a, range($n - 499998) AS b",
      // An array its elements, and theirs.
      n =>
        s"SELECT [range(49999)::INTEGER[49999] FOR i IN range(10)]::INTEGER[49999][10] AS a, " +
          s"range($n - 500000) AS b",
      // A union nothing of its own: it is written as the member it holds.
      n => s"SELECT [union_value(n := i::INTEGER) FOR i IN range($n)] AS a",
      // And what that member holds.
      n => s"SELECT union_value(l := range($n)) AS a",
      // Every column of the row.
      n => s"SELECT range(200000) AS a, range($n - 200000) AS b, NULL::INTEGER[] AS c"
    )
    rows.zipWithIndex.foreach { (sql, k) =>
      withClue(s"row $k: ") {
        csv(sql(500000))._1 shouldBe 1
        ending(sql(500001), maxBytes = 1L << 30)._1.getMessage shouldBe TooManyNested
      }
    }
  }

  it should "count in a row's 16 MiB what the row repeats" in {
    val most = 16 << 20
    val long = "n" * 1024
    // Each row holds `n` bytes, and one more is refused before a cell of it is decoded.
    val rows = List[(Int, Int => String)](
      // A struct's member names, for each struct.
      1024 -> (n => s"SELECT list({'$long': i}) AS a FROM range(${n / 1024}) t(i)"),
      // An ENUM's label, for each value that shows it.
      1024 -> (n => s"SELECT list('$long'::ENUM('$long')) AS a FROM range(${n / 1024})"),
      1    -> (n => s"SELECT '$long'::ENUM('$long') AS a, repeat('x', ${n - 1024}) AS b"),
      // A map's key and value, for each entry.
      1 -> (n => s"SELECT map(range(1000), range(1000)) AS a, repeat('x', ${n - 8000}) AS b"),
      // Names at any depth, in UTF-8. A NULL struct writes none.
      1 -> (n =>
        s"SELECT [{'ab': {'cd\u00e9': 1}}, {'ab': NULL}, NULL] AS a, repeat('x', ${n - 8}) AS b"
      )
    )
    rows.zipWithIndex.foreach { case ((step, sql), k) =>
      withClue(s"row $k: ") {
        csv(sql(most))._1 shouldBe 1
        ending(sql(most), maxBytes = 1L << 30)._1 shouldBe a[DateTimeException]
        val t = ending(sql(most + step), maxBytes = 1L << 30)._1
        t should matchPattern { case e: ExportLimitExceeded if e.code == "too_large" => }
        t.getMessage shouldBe TooManyBytes
        // The file's own limit counts them too.
        ending(sql(most), maxBytes = most)._1.getMessage shouldBe
          ExportLimitExceeded.tooLarge(most).getMessage
      }
    }
  }

  it should "hold each row to the nested values of its own" in {
    csv("SELECT range(200000) AS a FROM range(3)")._1 shouldBe 3
  }

  it should "write exactly the data edge's CSV" in {
    val sql =
      "SELECT range AS i, 'b'::ENUM('a', 'b') AS en, " +
        "['a'::ENUM('a', 'b'), NULL, 'b'::ENUM('a', 'b')] AS le, " +
        "(-170141183460469231731687303715884105727 + range)::HUGEINT AS h, " +
        "'\\x00\\xFF,'::BLOB AS bl, '2024-01-01 12:00:00+02'::TIMESTAMPTZ AS tz, " +
        "MAP {'k': range, 'z': NULL} AS m, " +
        "CASE WHEN range % 2 = 0 THEN union_value(n := range::INTEGER) " +
        "ELSE union_value(s := 'v,' || range) END::UNION(n INTEGER, s VARCHAR) AS u, " +
        "union_value(l := [1.50::DECIMAL(10,2), NULL]) AS ul, " +
        "{'a': [1, NULL], 'b': 'x,y'} AS st, 'say \"hi\"' AS q, NULL::VARCHAR AS nul, " +
        "'' AS e, '=1+1' AS f FROM range(0, 3000)"
    val edge = Using.resource(TestArrow.readerFor(sql))(RestResultEncoder.csv(_, Int.MaxValue))
    edge.rows shouldBe 3000
    edge.more shouldBe false
    val (rows, sink) = csv(sql)
    rows shouldBe 3000
    sink.text shouldBe edge.body
  }
