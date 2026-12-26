package ai.starlake.quack.edge

import org.apache.arrow.flatbuf
import org.apache.arrow.memory.ArrowBuf
import org.apache.arrow.vector.ipc.message.ArrowFieldNode
import org.apache.arrow.vector.types.pojo.{ArrowType, Field, FieldType}
import org.apache.arrow.vector.{FieldVector, TypeLayout}

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.US_ASCII
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

/** Reads the values a client binds to a prepared query, from the messages of one DoPut as
  * [[PutMessages]] keeps them.
  *
  * Arrow believes the sizes such a message gives of itself, so each is checked here first, and
  * Arrow is only handed types and buffers that passed. Reading past the end of a message throws.
  * The accessors that return a String make an array of the length the message claims, so they are
  * never called on a length that was not checked.
  */
final class UploadedValues:
  import UploadedValues.*

  private var schema = Option.empty[flatbuf.Schema]

  /** The batch in the message last read off the stream, None when it holds none. */
  def batchIn(metadata: ArrowBuf): Either[String, Option[Batch]] =
    PutMessages.valuesIn(metadata).flatMap {
      case None                 => Right(None)
      case Some((header, body)) =>
        orUnreadable {
          val message = flatbuf.Message.getRootAsMessage(header)
          message.headerType match
            case flatbuf.MessageHeader.Schema if schema.isDefined => Left(Unreadable)
            case flatbuf.MessageHeader.Schema                     =>
              schema = Some(message.header(new flatbuf.Schema).asInstanceOf[flatbuf.Schema])
              Right(None)
            case flatbuf.MessageHeader.RecordBatch =>
              val batch =
                message.header(new flatbuf.RecordBatch).asInstanceOf[flatbuf.RecordBatch]
              schema
                .filter(_.fieldsLength >= 0 && batch.length >= 0)
                .map(s => Some(Batch(s.fieldsLength, batch.length, () => values(s, batch, body))))
                .toRight(Unreadable)
            case flatbuf.MessageHeader.DictionaryBatch => Left(Dictionary)
            case _                                     => Left(Unreadable)
        }
    }

  private def values(
      schema: flatbuf.Schema,
      batch: flatbuf.RecordBatch,
      body: ArrowBuf
  ): Either[String, Vector[BoundStatement.Value]] =
    orUnreadable {
      if schema.fieldsLength > BoundStatement.MaxParameters then
        Left(BoundStatement.tooManyParameters)
      else if schema.endianness != flatbuf.Endianness.Little then
        Left("big endian parameters are not supported")
      else if batch.compression != null then Left("compressed parameters are not supported")
      else
        BoundStatement
          .traverse((0 until schema.fieldsLength).toVector)(i => fieldOf(schema.fields(i)))
          .flatMap(fields => loaded(fields, batch, body))
    }

  private def loaded(
      fields: Vector[Field],
      batch: flatbuf.RecordBatch,
      body: ArrowBuf
  ): Either[String, Vector[BoundStatement.Value]] =
    // The most items each column may claim, a list's before its items': Arrow makes room for them.
    val most = fields.flatMap(f =>
      1 +: f.getChildren.asScala.toVector.map(_ => BoundStatement.MaxListElements)
    )
    val nodes   = (0 until batch.nodesLength).iterator.map(batch.nodes(_))
    val buffers = (0 until batch.buffersLength).iterator.map(batch.buffers(_))
    val views   = (0 until batch.variadicBufferCountsLength).iterator.map(
      batch.variadicBufferCounts(_)
    )
    if batch.length != 1 || batch.nodesLength != most.size then Left(Unreadable)
    else if (0 until most.size).exists(i => batch.nodes(i).length > most(i)) then
      Left(BoundStatement.tooManyElements)
    else
      // Not Arrow's VectorLoader: it then sets the row count, and a list makes room for as many
      // items as its offsets claim.
      def load(vector: FieldVector): Unit =
        val node  = nodes.next()
        val tpe   = vector.getField.getType
        val extra = if tpe.isInstanceOf[ArrowType.Utf8View] then views.next() else 0L
        require(node.length >= 0 && node.nullCount >= 0 && node.nullCount <= node.length)
        require(extra >= 0 && extra <= batch.buffersLength)
        val own = Vector.fill(TypeLayout.getTypeBufferCount(tpe) + extra.toInt) {
          val b = buffers.next()
          require(b.offset >= 0 && b.length >= 0 && b.length <= body.capacity - b.offset)
          body.slice(b.offset, b.length)
        }
        vector.loadFieldBuffers(new ArrowFieldNode(node.length, node.nullCount), own.asJava)
        vector.getChildrenFromFields.asScala.foreach(load)

      // A column can only hold buffers of its own allocator's root. What Arrow makes for the columns
      // themselves, whatever the message claims, is held to a limit of its own.
      val allocator =
        body.getReferenceManager.getAllocator.newChildAllocator("bind", 0, MaxRoomBytes)
      try
        val columns = fields.map(_.createVector(allocator))
        try
          columns.foreach(load)
          if buffers.hasNext || views.hasNext then Left(Unreadable)
          else BoundStatement.valuesOf(columns)
        finally columns.foreach(_.close())
      finally allocator.close()

object UploadedValues:

  /** `rows` rows of `columns` columns, as the message claims. `values` reads the one row. */
  final case class Batch(
      columns: Int,
      rows: Long,
      values: () => Either[String, Vector[BoundStatement.Value]]
  )

  /** The most Arrow may make room for beside the message: which items are NULL, for as many as each
    * list claims. What a bind may hold at the limits of [[BoundStatement]] fits.
    */
  private[edge] val MaxRoomBytes = 1L << 20

  private val Unreadable = "the values could not be read"
  private val Dictionary = "dictionary encoded parameters are not supported"

  private def orUnreadable[A](read: => Either[String, A]): Either[String, A] =
    try read
    catch case NonFatal(_) => Left(Unreadable)

  private val Lists =
    Set(flatbuf.Type.List, flatbuf.Type.LargeList, flatbuf.Type.FixedSizeList)

  /** The types [[BoundStatement.valuesOf]] reads. */
  private val Plain = Set(
    flatbuf.Type.Null,
    flatbuf.Type.Int,
    flatbuf.Type.FloatingPoint,
    flatbuf.Type.Decimal,
    flatbuf.Type.Bool,
    flatbuf.Type.Utf8,
    flatbuf.Type.LargeUtf8,
    flatbuf.Type.Utf8View,
    flatbuf.Type.Date,
    flatbuf.Type.Time,
    flatbuf.Type.Timestamp,
    flatbuf.Type.FixedSizeBinary
  )

  /** A column, or the items of a list: its type and what tells a UUID, never its name. */
  private def fieldOf(field: flatbuf.Field, item: Boolean = false): Either[String, Field] =
    val kind = field.typeType
    if field.dictionary != null then Left(Dictionary)
    else if item && (Lists(kind) || field.childrenLength != 0) then Left(BoundStatement.ListOfLists)
    else if Lists(kind) then
      if field.childrenLength != 1 then Left(Unreadable)
      else fieldOf(field.children(0), item = true).map(items => made(field, List(items)))
    else if !Plain(kind) then
      Left(s"parameters of type ${flatbuf.Type.name(kind)} are not supported")
    else if field.childrenLength != 0 || field.customMetadataLength > MaxMetadata ||
      !zoneFits(field)
    then Left(Unreadable)
    else Right(made(field, Nil))

  private def made(field: flatbuf.Field, items: List[Field]): Field =
    val tpe      = ArrowType.getTypeForField(field)
    val metadata = if isUuid(field) then BoundStatement.UuidMetadata else Map.empty
    new Field("", new FieldType(true, tpe, null, metadata.asJava), items.asJava)

  /** The most entries of metadata a column may bring, which are searched for what tells a UUID:
    * many columns may name one long list of them.
    */
  private val MaxMetadata = 64

  private val MaxZoneBytes = 256

  /** Arrow reads the time zone of a timestamp as a String. */
  private def zoneFits(field: flatbuf.Field): Boolean =
    field.typeType != flatbuf.Type.Timestamp || {
      val zone = field
        .`type`(new flatbuf.Timestamp)
        .asInstanceOf[flatbuf.Timestamp]
        .timezoneAsByteBuffer
      zone == null || zone.remaining <= MaxZoneBytes
    }

  private def isUuid(field: flatbuf.Field): Boolean =
    field.typeType == flatbuf.Type.FixedSizeBinary &&
      (0 until field.customMetadataLength).exists { i =>
        val entry = field.customMetadata(i)
        BoundStatement.UuidMetadata.exists((key, value) =>
          is(entry.keyAsByteBuffer, key) && is(entry.valueAsByteBuffer, value)
        )
      }

  private def is(bytes: ByteBuffer, text: String): Boolean =
    bytes != null && bytes == ByteBuffer.wrap(text.getBytes(US_ASCII))
