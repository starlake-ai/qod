package ai.starlake.quack.edge

import com.google.protobuf.{
  ByteString,
  CodedInputStream,
  CodedOutputStream,
  InvalidProtocolBufferException
}
import io.grpc.ForwardingServerCallListener.SimpleForwardingServerCallListener
import io.grpc.{
  Metadata,
  MethodDescriptor,
  ServerCall,
  ServerCallHandler,
  ServerInterceptor,
  ServerInterceptors,
  ServerMethodDefinition,
  ServerServiceDefinition,
  Status
}
import org.apache.arrow.flight.FlightDescriptor
import org.apache.arrow.flight.impl.Flight.FlightData
import org.apache.arrow.flight.sql.impl.FlightSql
import org.apache.arrow.memory.ArrowBuf

import java.io.{ByteArrayInputStream, IOException, InputStream}
import java.nio.{ByteBuffer, ByteOrder}
import scala.jdk.CollectionConverters.*

/** What Arrow is handed of a message a client uploads: its command, and in place of the rest the
  * message's size.
  *
  * Arrow believes what such a message says of itself. It makes an array of the length a field
  * claims before it reads any of it, so six bytes from a client with a login asked for 2 GiB and
  * ended a manager that runs with `-XX:+ExitOnOutOfMemoryError`, as the image does. It then makes
  * room for the rows and list items a batch claims (1 GiB for a few hundred bytes), and builds the
  * columns of a schema whose parts may name one another many times over. So Arrow never parses any
  * of that: [[FlightProducerImpl]] counts the sizes against its limit ([[sizeIn]]). The values of a
  * bind go along as bytes ([[valuesIn]]), up to [[MaxValueBytes]] a message, for [[UploadedValues]]
  * to read under checks of its own. No other value is kept ([[Put]]).
  *
  * gRPC has checked the message against `maxInboundMessageBytes` before it gets here.
  */
object PutMessages:

  /** `service`, Arrow's, with the messages a client uploads read here first. */
  def withoutValues(service: ServerServiceDefinition): ServerServiceDefinition =
    val name    = service.getServiceDescriptor.getName
    val guarded = ServerServiceDefinition.builder(name)
    service.getMethods.asScala.foreach { method =>
      method.getMethodDescriptor.getBareMethodName match
        case "DoPut"      => puts(name, method).getMethods.asScala.foreach(guarded.addMethod(_))
        case "DoExchange" => guarded.addMethod(commandsOnly(method))
        case _            => guarded.addMethod(method)
    }
    guarded.build()

  private def commandsOnly[Q, R](
      method: ServerMethodDefinition[Q, R]
  ): ServerMethodDefinition[Q, R] =
    val descriptor = method.getMethodDescriptor
    val arrow      = descriptor.getRequestMarshaller
    val reader     = new MethodDescriptor.Marshaller[Q]:
      override def stream(value: Q): InputStream  = arrow.stream(value)
      override def parse(message: InputStream): Q =
        arrow.parse(new ByteArrayInputStream(commandOnly(message)))
    ServerMethodDefinition.create(
      descriptor.toBuilder(reader, descriptor.getResponseMarshaller).build(),
      method.getServerCallHandler
    )

  /** DoPut, each call's messages read by a [[Put]] of its own. */
  private def puts(
      service: String,
      method: ServerMethodDefinition[?, ?]
  ): ServerServiceDefinition =
    val alone = ServerServiceDefinition.builder(service).addMethod(method).build()
    ServerInterceptors.intercept(
      // Its messages then reach the interceptor as they came, and Arrow's marshaller after it.
      ServerInterceptors.useInputStreamMessages(alone),
      new ServerInterceptor:
        override def interceptCall[Q, R](
            call: ServerCall[Q, R],
            headers: Metadata,
            next: ServerCallHandler[Q, R]
        ): ServerCall.Listener[Q] =
          val put = new Put
          new SimpleForwardingServerCallListener[Q](next.startCall(call, headers)):
            override def onMessage(message: Q): Unit =
              val read = put.read(message.asInstanceOf[InputStream])
              super.onMessage(new ByteArrayInputStream(read).asInstanceOf[Q])
    )

  /** The FlightData message to hand Arrow for `message`: its command, if any, and its size as the
    * metadata. Protobuf's own reader checks every length against what the message holds. A command
    * Arrow cannot read is refused here, as Arrow throws on it after it made room for the message
    * and never gives that back.
    */
  private[edge] def commandOnly(message: InputStream): Array[Byte] =
    wellFormed {
      val in      = CodedInputStream.newInstance(message)
      var command = Option.empty[ByteString]
      var tag     = in.readTag()
      while tag != 0 do
        if tag == CommandTag then command = Some(in.readBytes())
        else skip(in, tag)
        tag = in.readTag()
      command.foreach(descriptorOf)
      rebuilt(command, in.getTotalBytesRead.toLong, Array.emptyByteArray)
    }

  /** Reads the messages of one DoPut in turn, each as [[commandOnly]] does, with what the call may
    * keep of its values. The first message with a command says what the call is, as it does to
    * Arrow: a client sends no other.
    *
    * A bind keeps the header and the body of each message, and is refused when a field comes twice:
    * protobuf takes the last one, and no client sends two. Any other call, an update, keeps the
    * header alone, which tells whether it brings values. A body that comes before its command is
    * dropped.
    */
  private[edge] final class Put:
    private var binds = Option.empty[Boolean]

    def read(message: InputStream): Array[Byte] = wellFormed {
      val in      = CodedInputStream.newInstance(message)
      val seen    = scala.collection.mutable.Set.empty[Int]
      var bind    = binds.contains(true)
      var twice   = false
      var command = Option.empty[ByteString]
      var header  = Array.emptyByteArray
      var body    = Array.emptyByteArray
      var kept    = 0L

      /** The field's bytes, or none once the message's values are over the limit. */
      def value(): Array[Byte] =
        val length = in.readRawVarint32()
        if kept != Dropped && length >= 0 && kept + length <= MaxValueBytes then
          kept += length
          in.readRawBytes(length)
        else
          in.skipRawBytes(length)
          if length > 0 then kept = Dropped
          Array.emptyByteArray
      var tag = in.readTag()
      while tag != 0 do
        if Known(tag) && !seen.add(tag) then twice = true
        if tag == CommandTag then
          val bytes = in.readBytes()
          command = Some(bytes)
          if binds.isEmpty then bind = isBind(descriptorOf(bytes))
        else if tag == HeaderTag then header = value()
        else if tag == BodyTag && bind then body = value()
        else skip(in, tag)
        tag = in.readTag()
      if bind && twice then throw new IOException("a field came twice")
      command.foreach(descriptorOf)
      if binds.isEmpty && command.isDefined then binds = Some(bind)
      val values =
        if kept == Dropped then Array(TooLarge)
        else withValues(header, if bind then body else Array.emptyByteArray)
      rebuilt(command, in.getTotalBytesRead.toLong, values)
    }

  private def skip(in: CodedInputStream, tag: Int): Unit =
    if !in.skipField(tag) then throw new IOException("a group that never started")

  private def descriptorOf(command: ByteString): FlightDescriptor =
    FlightDescriptor.deserialize(command.asReadOnlyByteBuffer())

  /** Whether Arrow's `FlightSqlProducer.acceptPut` takes the command for a bind. One that is no
    * FlightSQL command is Arrow's to refuse.
    */
  private def isBind(descriptor: FlightDescriptor): Boolean =
    descriptor.isCommand && {
      try
        com.google.protobuf.Any
          .parseFrom(descriptor.getCommand)
          .is(classOf[FlightSql.CommandPreparedStatementQuery])
      catch case _: InvalidProtocolBufferException => false
    }

  private def wellFormed(read: => Array[Byte]): Array[Byte] =
    try read
    catch
      case malformed: (IOException | UnsupportedOperationException) =>
        throw Status.INVALID_ARGUMENT
          .withDescription("malformed message")
          .withCause(malformed)
          .asRuntimeException()

  private def rebuilt(
      command: Option[ByteString],
      size: Long,
      values: Array[Byte]
  ): Array[Byte] =
    val metadata = ByteBuffer
      .allocate(SizeBytes + values.length)
      .order(ByteOrder.LITTLE_ENDIAN)
      .putLong(size)
      .put(values)
    val length =
      command.fold(0)(CodedOutputStream.computeBytesSize(CommandField, _)) +
        CodedOutputStream.computeByteArraySize(SizeField, metadata.array())
    val bytes = new Array[Byte](length)
    val out   = CodedOutputStream.newInstance(bytes)
    command.foreach(out.writeBytes(CommandField, _))
    out.writeByteArray(SizeField, metadata.array())
    out.checkNoSpaceLeft()
    bytes

  /** The header's length, the header and the body, the last two from a multiple of 8 bytes. */
  private def withValues(header: Array[Byte], body: Array[Byte]): Array[Byte] =
    if header.isEmpty then Array.emptyByteArray
    else
      val from = padded(SizeBytes + header.length)
      ByteBuffer
        .allocate(from + body.length)
        .order(ByteOrder.LITTLE_ENDIAN)
        .putLong(header.length.toLong)
        .put(header)
        .position(from)
        .put(body)
        .array()

  private def padded(length: Int): Int = (length + 7) & ~7

  /** The header and the body of the message last read off a stream of these, from its metadata:
    * None when it had no header, Left when they were over [[MaxValueBytes]]. The body is a slice of
    * `metadata` and goes with it.
    */
  def valuesIn(metadata: ArrowBuf): Either[String, Option[(ByteBuffer, ArrowBuf)]] =
    val length = if metadata == null then 0L else metadata.readableBytes()
    if length <= SizeBytes then Right(None)
    else if length == SizeBytes + 1 then
      Left(s"too much data: one bind takes at most $MaxValueBytes bytes")
    else
      val header = new Array[Byte](metadata.getLong(SizeBytes).toInt)
      metadata.getBytes(2L * SizeBytes, header)
      val from = SizeBytes + padded(SizeBytes + header.length).toLong
      Right(
        Some(
          ByteBuffer.wrap(header).order(ByteOrder.LITTLE_ENDIAN) ->
            metadata.slice(from, length - from)
        )
      )

  /** The most a message's header and body may hold to be kept: room for a bind at each of its
    * limits ([[BoundStatement]]).
    */
  private[edge] val MaxValueBytes = 2 << 20

  /** What `kept` counts once the values are not kept. */
  private val Dropped = -1L

  /** In place of the values, alone, when there were too many. */
  private val TooLarge = 1.toByte

  /** The size of the message last read off a stream of these, from its metadata. */
  def sizeIn(metadata: ArrowBuf): Long =
    if metadata == null || metadata.readableBytes() < SizeBytes then 0L else metadata.getLong(0)

  private val CommandField = FlightData.FLIGHT_DESCRIPTOR_FIELD_NUMBER
  private val SizeField    = FlightData.APP_METADATA_FIELD_NUMBER
  private val SizeBytes    = java.lang.Long.BYTES

  /** A field holding bytes has wire type 2, in the tag's last three bits. */
  private val CommandTag = (CommandField << 3) | 2
  private val HeaderTag  = (FlightData.DATA_HEADER_FIELD_NUMBER << 3) | 2
  private val BodyTag    = (FlightData.DATA_BODY_FIELD_NUMBER << 3) | 2

  /** The fields a bind may send once. */
  private val Known = Set(CommandTag, HeaderTag, (SizeField << 3) | 2, BodyTag)
