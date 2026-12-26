package ai.starlake.quack.edge

import com.google.flatbuffers.FlatBufferBuilder
import com.google.protobuf.ByteString
import org.apache.arrow.flatbuf
import org.apache.arrow.flight.impl.Flight
import org.apache.arrow.flight.sql.impl.FlightSql
import org.apache.arrow.vector.ipc.message.{IpcOption, MessageSerializer}
import org.apache.arrow.vector.types.pojo.{Field, Schema}
import org.apache.arrow.vector.{FieldVector, VectorSchemaRoot, VectorUnloader}

import java.nio.{ByteBuffer, ByteOrder}
import scala.jdk.CollectionConverters.*

/** The messages a client sends to bind values, as a client writes them or with any size in them. */
object BindMessages:

  /** The command of a bind to `handle`. */
  def command(handle: ByteString): Array[Byte] =
    com.google.protobuf.Any
      .pack(
        FlightSql.CommandPreparedStatementQuery
          .newBuilder()
          .setPreparedStatementHandle(handle)
          .build()
      )
      .toByteArray

  /** [[command]] as a DoPut's first message carries it. */
  def bindDescriptor(handle: ByteString): Flight.FlightDescriptor =
    Flight.FlightDescriptor
      .newBuilder()
      .setType(Flight.FlightDescriptor.DescriptorType.CMD)
      .setCmd(ByteString.copyFrom(command(handle)))
      .build()

  def schemaMessage(fields: Field*): Array[Byte] =
    bytesOf(MessageSerializer.serializeMetadata(new Schema(fields.asJava), IpcOption.DEFAULT))

  /** The header and body Arrow's own writer makes of one row of `columns`. */
  def batchMessage(columns: FieldVector*): (Array[Byte], Array[Byte]) =
    val root = new VectorSchemaRoot(columns.asJava)
    root.setRowCount(1)
    val batch = new VectorUnloader(root).getRecordBatch
    try
      val header = bytesOf(MessageSerializer.serializeMetadata(batch, IpcOption.DEFAULT))
      val body   = new Array[Byte](batch.computeBodyLength().toInt)
      batch.getBuffers.asScala.zip(batch.getBuffersLayout.asScala).foreach { (buffer, at) =>
        buffer.getBytes(0, body, at.getOffset.toInt, buffer.readableBytes().toInt)
      }
      header -> body
    finally batch.close()

  /** The header of a batch, with any numbers in it: by default one row of one number. */
  def batch(
      rows: Long = 1,
      nodes: Seq[(Long, Long)] = Seq(1L -> 0L),
      buffers: Seq[(Long, Long)] = Seq(0L -> 0L, 0L -> 8L),
      views: Seq[Long] = Nil,
      compressed: Boolean = false,
      kind: Byte = flatbuf.MessageHeader.RecordBatch
  ): Array[Byte] =
    val b = new FlatBufferBuilder()
    flatbuf.RecordBatch.startNodesVector(b, nodes.size)
    nodes.reverse.foreach((n, nulls) => flatbuf.FieldNode.createFieldNode(b, n, nulls))
    val nodesAt = b.endVector()
    flatbuf.RecordBatch.startBuffersVector(b, buffers.size)
    buffers.reverse.foreach((at, n) => flatbuf.Buffer.createBuffer(b, at, n))
    val buffersAt = b.endVector()
    val viewsAt   = flatbuf.RecordBatch.createVariadicBufferCountsVector(b, views.toArray)
    val codec     =
      if compressed then
        flatbuf.BodyCompression.createBodyCompression(b, flatbuf.CompressionType.ZSTD, 0)
      else 0
    flatbuf.RecordBatch.startRecordBatch(b)
    flatbuf.RecordBatch.addLength(b, rows)
    flatbuf.RecordBatch.addNodes(b, nodesAt)
    flatbuf.RecordBatch.addBuffers(b, buffersAt)
    if views.nonEmpty then flatbuf.RecordBatch.addVariadicBufferCounts(b, viewsAt)
    if compressed then flatbuf.RecordBatch.addCompression(b, codec)
    messageOf(b, kind, flatbuf.RecordBatch.endRecordBatch(b))

  /** A schema of one column whose parts name one another: a few bytes for each level of structs,
    * and two to the power of `depth` columns to whoever follows every name.
    */
  def nested(depth: Int): Array[Byte] =
    val b    = new FlatBufferBuilder()
    val leaf = field(b, flatbuf.Type.Int, flatbuf.Int.createInt(b, 32, true))
    val top  = (1 to depth).foldLeft(leaf) { (below, _) =>
      flatbuf.Struct_.startStruct_(b)
      val struct = flatbuf.Struct_.endStruct_(b)
      val twice  = flatbuf.Field.createChildrenVector(b, Array(below, below))
      field(b, flatbuf.Type.Struct_, struct, children = twice)
    }
    schemaOf(b, Array(top))

  /** `columns` columns that share one list of metadata, of the one entry `entries` times. */
  def sharedMetadata(columns: Int, entries: Int): Array[Byte] =
    val b     = new FlatBufferBuilder()
    val entry = flatbuf.KeyValue.createKeyValue(b, b.createString("k"), b.createString("v"))
    val all   = flatbuf.Field.createCustomMetadataVector(b, Array.fill(entries)(entry))
    val bytes = flatbuf.FixedSizeBinary.createFixedSizeBinary(b, 16)
    val one   = field(b, flatbuf.Type.FixedSizeBinary, bytes, metadata = all)
    schemaOf(b, Array.fill(columns)(one))

  private def field(
      b: FlatBufferBuilder,
      kind: Byte,
      tpe: Int,
      children: Int = 0,
      metadata: Int = 0
  ): Int =
    flatbuf.Field.startField(b)
    flatbuf.Field.addNullable(b, true)
    flatbuf.Field.addTypeType(b, kind)
    flatbuf.Field.addType(b, tpe)
    if children != 0 then flatbuf.Field.addChildren(b, children)
    if metadata != 0 then flatbuf.Field.addCustomMetadata(b, metadata)
    flatbuf.Field.endField(b)

  private def schemaOf(b: FlatBufferBuilder, fields: Array[Int]): Array[Byte] =
    val all = flatbuf.Schema.createFieldsVector(b, fields)
    flatbuf.Schema.startSchema(b)
    flatbuf.Schema.addFields(b, all)
    messageOf(b, flatbuf.MessageHeader.Schema, flatbuf.Schema.endSchema(b))

  private def messageOf(b: FlatBufferBuilder, kind: Byte, header: Int): Array[Byte] =
    flatbuf.Message.startMessage(b)
    flatbuf.Message.addVersion(b, flatbuf.MetadataVersion.V5)
    flatbuf.Message.addHeaderType(b, kind)
    flatbuf.Message.addHeader(b, header)
    flatbuf.Message.finishMessageBuffer(b, flatbuf.Message.endMessage(b))
    b.sizedByteArray()

  /** The body of a list's batch, as [[batchMessage]] gives it, its one row said to end at `end`:
    * the validity takes the first 8 bytes, then come the row's two offsets.
    */
  def listEndingAt(body: Array[Byte], end: Int): Array[Byte] =
    val forged = body.clone()
    ByteBuffer.wrap(forged).order(ByteOrder.LITTLE_ENDIAN).putInt(12, end)
    forged

  private def bytesOf(buffer: ByteBuffer): Array[Byte] =
    val copy  = buffer.duplicate()
    val bytes = new Array[Byte](copy.remaining)
    copy.get(bytes)
    bytes
