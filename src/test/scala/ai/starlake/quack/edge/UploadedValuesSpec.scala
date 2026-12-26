package ai.starlake.quack.edge

import ai.starlake.quack.edge.BindMessages.*
import ai.starlake.quack.edge.BoundStatement.Value
import com.google.protobuf.ByteString
import org.apache.arrow.flatbuf
import org.apache.arrow.flight.impl.Flight.FlightData
import org.apache.arrow.memory.{ArrowBuf, RootAllocator}
import org.apache.arrow.vector.*
import org.apache.arrow.vector.complex.{FixedSizeListVector, LargeListVector, ListVector}
import org.apache.arrow.vector.types.pojo.{ArrowType, DictionaryEncoding, Field, FieldType}
import org.apache.arrow.vector.types.{DateUnit, FloatingPointPrecision, TimeUnit}
import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.io.ByteArrayInputStream
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.util.UUID
import scala.jdk.CollectionConverters.*
import scala.util.Random

/** The values of a bind, read from messages that say what they like of their sizes. */
class UploadedValuesSpec extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private type Read = Either[String, Vector[Value]]

  private var allocator: RootAllocator = null
  override def beforeEach(): Unit      = allocator = new RootAllocator()
  // Throws when a buffer was not given back.
  override def afterEach(): Unit = allocator.close()

  /** What the producer is given of a message, as it comes off the stream. */
  private def withMessage[A](header: Array[Byte], body: Array[Byte])(use: ArrowBuf => A): A =
    val message = FlightData
      .newBuilder()
      .setFlightDescriptor(bindDescriptor(ByteString.copyFromUtf8("handle")))
      .setDataHeader(ByteString.copyFrom(header))
      .setDataBody(ByteString.copyFrom(body))
      .build()
      .toByteArray
    val kept = FlightData
      .parseFrom(new PutMessages.Put().read(new ByteArrayInputStream(message)))
      .getAppMetadata
    val metadata = allocator.buffer(kept.size)
    metadata.writeBytes(kept.toByteArray)
    try
      PutMessages.sizeIn(metadata) shouldBe message.length
      use(metadata)
    finally metadata.close()

  private def read(schema: Array[Byte], header: Array[Byte], body: Array[Byte]): Read =
    val uploaded = new UploadedValues
    withMessage(schema, Array.emptyByteArray)(uploaded.batchIn).flatMap(_ =>
      withMessage(header, body)(
        uploaded.batchIn(_).flatMap(_.toRight("no batch").flatMap(_.values()))
      )
    )

  private def read(columns: FieldVector*): Read =
    val (header, body) = batchMessage(columns*)
    read(schemaMessage(columns.map(_.getField)*), header, body)

  private def nullable(tpe: ArrowType): FieldType = FieldType.nullable(tpe)
  private val bigint                              = new ArrowType.Int(64, true)

  private def one[V <: FieldVector](vector: V)(set: V => Unit): V =
    vector.allocateNew()
    set(vector)
    vector.setValueCount(1)
    vector

  private def of(tpe: ArrowType)(set: FieldVector => Unit): FieldVector =
    one(nullable(tpe).createNewSingleVector("p", allocator, null))(set)

  private def list(items: Long*): ListVector =
    val l = ListVector.empty("p", allocator)
    l.addOrGetVector[BigIntVector](nullable(bigint))
    one(l) { l =>
      l.startNewValue(0)
      items.zipWithIndex.foreach((n, i) => l.getDataVector.asInstanceOf[BigIntVector].setSafe(i, n))
      l.endValue(0, items.size)
    }

  "The values" should "be read as Arrow's own reader gives them, for every type" in {
    val uuid = UUID.fromString("12345678-1234-5678-1234-567812345678")
    val raw  = ByteBuffer.allocate(16)
    raw.putLong(uuid.getMostSignificantBits).putLong(uuid.getLeastSignificantBits)
    val named = new FieldType(
      true,
      new ArrowType.FixedSizeBinary(16),
      null,
      Map("other" -> "x", "ARROW:extension:name" -> "arrow.uuid").asJava
    )
    val big = LargeListVector.empty("p", allocator)
    big.addOrGetVector[BigIntVector](nullable(bigint))
    one(big) { l =>
      l.startNewValue(0)
      l.getDataVector.asInstanceOf[BigIntVector].setSafe(0, 5L)
      l.endValue(0, 1)
    }
    val fixed = FixedSizeListVector.empty("p", 2, allocator)
    fixed.addOrGetVector[BigIntVector](nullable(bigint))
    one(fixed) { l =>
      l.setNotNull(0)
      l.getDataVector.asInstanceOf[BigIntVector].setSafe(0, 6L)
      l.getDataVector.asInstanceOf[BigIntVector].setSafe(1, 7L)
    }
    val zone    = "Australia/Sydney"
    val columns = List[FieldVector](
      of(new ArrowType.Utf8) { case v: VarCharVector => v.setSafe(0, "é' ?".getBytes(UTF_8)) },
      of(new ArrowType.LargeUtf8) { case v: LargeVarCharVector => v.setSafe(0, "b".getBytes) },
      of(new ArrowType.Utf8View) { case v: ViewVarCharVector => v.setSafe(0, "short".getBytes) },
      of(new ArrowType.Utf8View) { case v: ViewVarCharVector =>
        v.setSafe(0, ("long " * 9).getBytes)
      },
      of(new ArrowType.Int(8, true)) { case v: TinyIntVector => v.setSafe(0, -1) },
      of(new ArrowType.Int(16, true)) { case v: SmallIntVector => v.setSafe(0, -2) },
      of(new ArrowType.Int(32, true)) { case v: IntVector => v.setSafe(0, -3) },
      of(bigint) { case v: BigIntVector => v.setSafe(0, Long.MinValue) },
      of(new ArrowType.Int(64, false)) { case v: UInt8Vector => v.setSafe(0, -1L) },
      of(new ArrowType.Bool) { case v: BitVector => v.setSafe(0, 1) },
      of(new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE)) { case v: Float4Vector =>
        v.setSafe(0, 1.5f)
      },
      of(new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE)) { case v: Float8Vector =>
        v.setSafe(0, 2.5)
      },
      of(new ArrowType.Decimal(9, 2, 128)) { case v: DecimalVector =>
        v.setSafe(0, new java.math.BigDecimal("-1.50"))
      },
      of(new ArrowType.Decimal(38, 2, 256)) { case v: Decimal256Vector =>
        v.setSafe(0, new java.math.BigDecimal("2.50"))
      },
      of(new ArrowType.Date(DateUnit.DAY)) { case v: DateDayVector => v.setSafe(0, 20000) },
      of(new ArrowType.Time(TimeUnit.MICROSECOND, 64)) { case v: TimeMicroVector =>
        v.setSafe(0, 1L)
      },
      of(new ArrowType.Timestamp(TimeUnit.MICROSECOND, null)) { case v: TimeStampMicroVector =>
        v.setSafe(0, 1L)
      },
      of(new ArrowType.Timestamp(TimeUnit.MICROSECOND, zone)) { case v: TimeStampMicroTZVector =>
        v.setSafe(0, 1L)
      },
      one(named.createNewSingleVector("p", allocator, null)) { case v: FixedSizeBinaryVector =>
        v.setSafe(0, raw.array)
      },
      of(bigint)(_ => ()),
      one(new NullVector("p"))(_ => ()),
      list(1, 2, 3),
      list(),
      big,
      fixed
    )
    try
      val expected = BoundStatement.valuesOf(columns.toVector)
      expected.map(_.size) shouldBe Right(columns.size)
      expected.toOption.get.count(_ == Value.Null) shouldBe 2
      expected.toOption.get should contain(Value.Uuid(uuid))
      read(columns*) shouldBe expected
    finally columns.foreach(_.close())
  }

  it should "all fit at the limits of a bind" in {
    val text = of(new ArrowType.Utf8) { case v: VarCharVector =>
      v.setSafe(0, Array.fill(BoundStatement.MaxTextBytes.toInt)('a'.toByte))
    }
    val items = list((1L to BoundStatement.MaxListElements.toLong)*)
    try read(text, items).map(_.size) shouldBe Right(2)
    finally List(text, items).foreach(_.close())
    val many = Vector.fill(BoundStatement.MaxParameters)(of(bigint) { case v: BigIntVector =>
      v.setSafe(0, 1L)
    })
    try read(many*).map(_.size) shouldBe Right(BoundStatement.MaxParameters)
    finally many.foreach(_.close())
    val each  = BoundStatement.MaxListElements / BoundStatement.MaxParameters
    val lists = Vector.fill(BoundStatement.MaxParameters) {
      val l = ListVector.empty("p", allocator)
      l.addOrGetVector[BitVector](nullable(new ArrowType.Bool))
      one(l) { l =>
        l.startNewValue(0)
        (0 until each).foreach(l.getDataVector.asInstanceOf[BitVector].setSafe(_, 1))
        l.endValue(0, each)
      }
    }
    try
      read(lists*).map(_.map { case Value.Many(items) => items.size; case _ => 0 }.sum) shouldBe
        Right(each * lists.size)
    finally lists.foreach(_.close())
  }

  it should "be refused past the size a message keeps" in {
    withMessage(Array[Byte](1), new Array[Byte](PutMessages.MaxValueBytes - 1))(
      PutMessages.valuesIn(_).map(_.map(_._2.capacity))
    ) shouldBe Right(Some(PutMessages.MaxValueBytes - 1))
    withMessage(Array[Byte](1), new Array[Byte](PutMessages.MaxValueBytes))(
      new UploadedValues().batchIn
    ).left.getOrElse("") should include("too much data")
  }

  it should "be refused by type, and never for a name" in {
    def why(field: Field) = read(schemaMessage(field), batch(), Array.emptyByteArray)
    def plain(tpe: ArrowType, items: Field*) = new Field("p", nullable(tpe), items.asJava)
    val number                               = plain(bigint)
    why(plain(new ArrowType.Binary)) shouldBe Left("parameters of type Binary are not supported")
    why(plain(new ArrowType.Struct, number)).left.getOrElse("") should include("Struct")
    why(plain(new ArrowType.Map(false), plain(new ArrowType.Struct, number, number))).left
      .getOrElse("") should include("Map")
    why(plain(new ArrowType.List, plain(new ArrowType.List, number))) shouldBe
      Left("a list of lists or structs is not supported")
    why(plain(new ArrowType.List, plain(new ArrowType.Struct, number))) shouldBe
      Left("a list of lists or structs is not supported")
    val coded = new FieldType(true, bigint, new DictionaryEncoding(1, false, null))
    why(new Field("p", coded, null)) shouldBe
      Left("dictionary encoded parameters are not supported")
  }

  private val threads =
    java.lang.management.ManagementFactory.getThreadMXBean
      .asInstanceOf[com.sun.management.ThreadMXBean]

  /** `use`, which must not make room for much, on the heap or off it. */
  private def small[A](use: => A): A =
    val before = threads.getCurrentThreadAllocatedBytes
    val out    = use
    (threads.getCurrentThreadAllocatedBytes - before) should be < (8L << 20)
    allocator.getPeakMemoryAllocation should be < (1L << 20)
    allocator.getAllocatedMemory shouldBe 0
    out

  private val number = new Field("p", nullable(bigint), null)
  private val unread = "the values could not be read"
  private val Bad    = Left(unread)

  "A message that lies" should "be refused before room is made for what it claims" in {
    val eight = new Array[Byte](8)
    val huge  = Int.MaxValue.toLong
    val ok    = schemaMessage(number)
    small(read(ok, batch(), eight)) shouldBe Right(Vector(Value.Integer(0)))

    def lie(
        what: String,
        header: Array[Byte],
        schema: Array[Byte] = ok,
        body: Array[Byte] = eight
    ) =
      withClue(s"$what: ")(small(read(schema, header, body)).left.getOrElse("read"))

    lie("items", batch(nodes = Seq(huge -> 0L))) should include("list elements")
    lie("items past an Int", batch(nodes = Seq(Long.MaxValue -> 0L))) should include(
      "list elements"
    )
    lie("fewer than no items", batch(nodes = Seq(-1L -> 0L))) shouldBe unread
    lie("nulls", batch(nodes = Seq(1L -> huge))) shouldBe unread
    lie("a node too many", batch(nodes = Seq(1L -> 0L, 1L -> 0L))) shouldBe unread
    lie("no node", batch(nodes = Nil)) shouldBe unread
    lie("no rows for its column", batch(nodes = Seq(0L -> 0L))) should include("no value")
    lie("a buffer's length", batch(buffers = Seq(0L -> 0L, 0L -> huge))) shouldBe unread
    lie("a buffer's place", batch(buffers = Seq(0L -> 0L, 8L -> 8L))) shouldBe unread
    lie("a sum past a Long", batch(buffers = Seq(0L -> 0L, Long.MaxValue -> 8L))) shouldBe unread
    lie("a place before the body", batch(buffers = Seq(0L -> 0L, -8L -> 8L))) shouldBe unread
    lie("a buffer too few", batch(buffers = Seq(0L -> 0L))) shouldBe unread
    lie("a buffer too many", batch(buffers = Seq.fill(3)(0L -> 8L))) shouldBe unread
    lie("a buffer too short", batch(buffers = Seq(0L -> 0L, 0L -> 1L))) should include("read")
    lie("view buffers for a number", batch(views = Seq(huge))) shouldBe unread
    val view = schemaMessage(new Field("p", nullable(new ArrowType.Utf8View), null))
    lie("view buffers", batch(views = Seq(huge)), view) shouldBe unread
    lie("view buffers below none", batch(views = Seq(-1L)), view) shouldBe unread
    lie("no view buffers", batch(), view) shouldBe unread
    lie("a codec", batch(compressed = true)) should include("compressed")
    lie("rows", batch(rows = huge)) shouldBe unread
    lie("rows below none", batch(rows = -1)) shouldBe unread
    lie("a dictionary", batch(kind = flatbuf.MessageHeader.DictionaryBatch)) should include(
      "dictionary"
    )
    lie("no kind", batch(kind = 0)) shouldBe unread
    lie("another kind", batch(kind = 99)) shouldBe unread
    lie("no flatbuffer", Array.fill[Byte](40)(-1)) shouldBe unread
    lie("one byte", Array[Byte](1)) shouldBe unread
  }

  it should "be refused when a list says it goes on past its items" in {
    val honest         = list(1)
    val (header, body) = batchMessage(honest)
    val schema         = schemaMessage(honest.getField)
    honest.close()
    read(schema, header, body) shouldBe Right(Vector(Value.Many(Vector(Value.Integer(1)))))
    List(50000000, Int.MaxValue, 2, -1).foreach { end =>
      withClue(s"$end: ")(
        small(read(schema, header, listEndingAt(body, end))).left
          .getOrElse("read") should include("outside")
      )
    }
  }

  it should "be refused for a schema whose parts name one another, without following them" in {
    small(read(nested(30), batch(), Array.emptyByteArray)).left.getOrElse("read") should include(
      "Struct"
    )
  }

  it should "be refused when many lists each claim the most items a list may have" in {
    val lists  = BoundStatement.MaxParameters
    val items  = new Field("p", nullable(bigint), null)
    val schema = schemaMessage(
      Vector.fill(lists)(new Field("p", nullable(new ArrowType.List), List(items).asJava))*
    )
    val one    = Seq(1L -> 0L, BoundStatement.MaxListElements.toLong -> 0L)
    val none   = 0L -> 0L
    val claims = batch(
      nodes = Seq.fill(lists)(one).flatten,
      buffers = Seq.fill(lists)(Seq(none, 0L -> 8L, none, none)).flatten
    )
    read(schema, claims, new Array[Byte](8)) shouldBe Bad
    allocator.getPeakMemoryAllocation should be < (1L << 20) + (1L << 19)
  }

  it should "be refused when a column brings a long list of metadata, which many may share" in {
    val one    = batch(buffers = Seq(0L -> 0L, 0L -> 16L))
    val shared = sharedMetadata(columns = BoundStatement.MaxParameters, entries = 400000)
    val start  = System.nanoTime()
    read(shared, one, new Array[Byte](16)) shouldBe Bad
    (System.nanoTime() - start) / 1000000L should be < 2000L
    val uuid = new java.util.LinkedHashMap[String, String]()
    (1 to 64).foreach(i => uuid.put(s"k$i", "v"))
    uuid.putAll(BoundStatement.UuidMetadata.asJava)
    val bytes = new FieldType(true, new ArrowType.FixedSizeBinary(16), null, uuid)
    read(schemaMessage(new Field("p", bytes, null)), one, new Array[Byte](16)) shouldBe Bad
  }

  /** `schema` with the length of the String `text` changed to `length`. */
  private def resized(schema: Array[Byte], text: String, length: Int): Array[Byte] =
    val at = schema.toSeq.indexOfSlice(text.getBytes.toSeq)
    at should be > 4
    val out = schema.clone()
    ByteBuffer.wrap(out).order(java.nio.ByteOrder.LITTLE_ENDIAN).putInt(at - 4, length)
    out

  it should "be refused when its time zone claims a length, and read whatever a name claims" in {
    val eight = new Array[Byte](8)
    val zone  = "Australia/Sydney"
    val stamp = new ArrowType.Timestamp(TimeUnit.MICROSECOND, zone)
    val zoned = schemaMessage(new Field("p", nullable(stamp), null))
    small(read(zoned, batch(), eight)).isRight shouldBe true
    val long = schemaMessage(
      new Field("p", nullable(new ArrowType.Timestamp(TimeUnit.MICROSECOND, "z" * 257)), null)
    )
    small(read(long, batch(), eight)) shouldBe Bad
    List(Int.MaxValue, 1 << 20, -1).foreach { length =>
      withClue(s"$length: ")(small(read(resized(zoned, zone, length), batch(), eight)) shouldBe Bad)
    }
    val named = schemaMessage(new Field("a-long-name", nullable(bigint), null))
    small(read(resized(named, "a-long-name", Int.MaxValue), batch(), eight)) shouldBe
      Right(Vector(Value.Integer(0)))
  }

  it should "be refused when it comes before its schema, or brings a second one" in {
    withMessage(batch(), new Array[Byte](8))(new UploadedValues().batchIn) shouldBe Bad
    val uploaded = new UploadedValues
    val schema   = schemaMessage(number)
    withMessage(schema, Array.emptyByteArray)(uploaded.batchIn) shouldBe Right(None)
    withMessage(schema, Array.emptyByteArray)(uploaded.batchIn) shouldBe Bad
  }

  it should "never throw, leak or take much memory, whichever of its bytes are wrong" in {
    val seed    = 20261226L
    val random  = new Random(seed)
    val stamp   = new ArrowType.Timestamp(TimeUnit.MICROSECOND, "UTC")
    val columns = List[FieldVector](
      of(new ArrowType.Utf8) { case v: VarCharVector => v.setSafe(0, "text".getBytes) },
      of(new ArrowType.Utf8View) { case v: ViewVarCharVector =>
        v.setSafe(0, ("long " * 9).getBytes)
      },
      of(stamp) { case v: TimeStampMicroTZVector => v.setSafe(0, 1L) },
      of(new ArrowType.Decimal(9, 2, 128)) { case v: DecimalVector =>
        v.setSafe(0, new java.math.BigDecimal("1.50"))
      },
      list(1, 2, 3)
    )
    val schema         = schemaMessage(columns.map(_.getField)*)
    val (header, body) = batchMessage(columns*)
    columns.foreach(_.close())
    read(schema, header, body).isRight shouldBe true
    val before = allocator.getPeakMemoryAllocation

    val extremes = Array(0, 1, -1, Int.MaxValue, Int.MinValue, 0x7ffffff0, 1 << 20, 50000000)
    def broken(bytes: Array[Byte]): Array[Byte] =
      val out = ByteBuffer.wrap(bytes.clone()).order(java.nio.ByteOrder.LITTLE_ENDIAN)
      (0 to random.nextInt(3)).foreach { _ =>
        if random.nextBoolean() then out.put(random.nextInt(bytes.length), random.nextInt().toByte)
        else
          out.putInt(
            random.nextInt(bytes.length / 4) * 4,
            extremes(random.nextInt(extremes.length))
          )
      }
      if random.nextInt(10) == 0 then out.array.take(random.nextInt(bytes.length))
      else out.array

    var refused = 0
    (1 to 30000).foreach { i =>
      val (s, h, b) = random.nextInt(3) match
        case 0 => (broken(schema), header, body)
        case 1 => (schema, broken(header), body)
        case _ => (schema, header, broken(body))
      val start = threads.getCurrentThreadAllocatedBytes
      val out   = withClue(s"seed $seed, message $i: ")(read(s, h, b))
      withClue(s"seed $seed, message $i: ") {
        (threads.getCurrentThreadAllocatedBytes - start) should be < (8L << 20)
        allocator.getAllocatedMemory shouldBe 0
      }
      if out.isLeft then refused += 1
    }
    info(s"$refused of 30000 refused")
    refused should be > 5000
    allocator.getPeakMemoryAllocation should be < math.max(before * 4, 1L << 20)
  }
