package ai.starlake.quack.edge

import com.google.protobuf.ByteString
import io.grpc.{MethodDescriptor, Status, StatusRuntimeException}
import org.apache.arrow.flight.{FlightGrpcUtils, NoOpFlightProducer}
import org.apache.arrow.flight.auth.ServerAuthHandler
import org.apache.arrow.flight.impl.Flight
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.io.{ByteArrayInputStream, InputStream}
import java.nio.{ByteBuffer, ByteOrder}
import scala.jdk.CollectionConverters.*

/** What the edge hands Arrow of a message a client uploads: its command and its size, whatever the
  * rest says of itself.
  */
class PutMessagesSpec extends AnyFlatSpec with Matchers:

  private val command =
    Flight.FlightDescriptor
      .newBuilder()
      .setType(Flight.FlightDescriptor.DescriptorType.CMD)
      .setCmd(ByteString.copyFromUtf8("UPDATE t SET a = 1"))
      .build()

  private def kept(message: Array[Byte]): Flight.FlightData =
    Flight.FlightData.parseFrom(PutMessages.commandOnly(new ByteArrayInputStream(message)))

  private def sizeOf(data: Flight.FlightData): Long =
    ByteBuffer.wrap(data.getAppMetadata.toByteArray).order(ByteOrder.LITTLE_ENDIAN).getLong

  private def refused(message: Array[Byte]): Status.Code =
    intercept[StatusRuntimeException](
      PutMessages.commandOnly(new ByteArrayInputStream(message))
    ).getStatus.getCode

  "commandOnly" should "keep the command and the size, and drop the values" in {
    val message = Flight.FlightData
      .newBuilder()
      .setFlightDescriptor(command)
      .setDataHeader(ByteString.copyFrom(new Array[Byte](100)))
      .setAppMetadata(ByteString.copyFromUtf8("the client's own"))
      .setDataBody(ByteString.copyFrom(new Array[Byte](5000)))
      .build()
      .toByteArray
    val got = kept(message)
    got.getFlightDescriptor shouldBe command
    got.getDataHeader.size shouldBe 0
    got.getDataBody.size shouldBe 0
    sizeOf(got) shouldBe message.length
  }

  it should "count a message with no command, an empty one included" in {
    val values =
      Flight.FlightData.newBuilder().setDataBody(ByteString.copyFrom(new Array[Byte](300))).build()
    kept(values.toByteArray).hasFlightDescriptor shouldBe false
    sizeOf(kept(values.toByteArray)) shouldBe values.toByteArray.length
    sizeOf(kept(Array.emptyByteArray)) shouldBe 0
  }

  // Arrow makes an array of the length a field claims before it reads any of it: these few bytes
  // ended a manager that exits on an OutOfMemoryError.
  it should "refuse a field that claims more than the message holds" in {
    val fields = Map(
      "the command"  -> Seq(0x0a),
      "the header"   -> Seq(0x12),
      "the metadata" -> Seq(0x1a),
      "the body"     -> Seq(0xc2, 0x3e),
      "an unknown"   -> Seq(0x22)
    )
    fields.foreach { (name, tag) =>
      withClue(s"$name: ") {
        val twoGiB   = Seq(0xff, 0xff, 0xff, 0xff, 0x07)
        val negative = Seq(0xff, 0xff, 0xff, 0xff, 0x0f)
        refused((tag ++ twoGiB).map(_.toByte).toArray) shouldBe Status.Code.INVALID_ARGUMENT
        refused((tag ++ negative).map(_.toByte).toArray) shouldBe Status.Code.INVALID_ARGUMENT
        refused((tag :+ 5 :+ 1).map(_.toByte).toArray) shouldBe Status.Code.INVALID_ARGUMENT
      }
    }
  }

  // Arrow throws on one after it made room for the rest of the message, and never gives it back.
  it should "refuse a command Arrow cannot read" in {
    val noKind  = Flight.FlightDescriptor.newBuilder().setCmd(command.getCmd).build().toByteString
    val badKind =
      Flight.FlightDescriptor.newBuilder().setTypeValue(9).setCmd(command.getCmd).build()
    val garbage = ByteString.copyFrom(Array[Byte](0x0a, 0x50, 0x01))
    List(noKind, badKind.toByteString, garbage).foreach { bytes =>
      val message = ByteString
        .copyFrom(Array[Byte](0x0a, bytes.size.toByte))
        .concat(bytes)
        .toByteArray
      refused(message) shouldBe Status.Code.INVALID_ARGUMENT
    }
  }

  it should "refuse what is no message" in {
    refused(Array(0x0c).map(_.toByte)) shouldBe Status.Code.INVALID_ARGUMENT
    refused(Array(0xff, 0xff).map(_.toByte)) shouldBe Status.Code.INVALID_ARGUMENT
  }

  // ---- a DoPut, whose command says what its messages keep ----

  private val bind   = BindMessages.bindDescriptor(ByteString.copyFromUtf8("handle"))
  private val header = Array.tabulate[Byte](5)(_.toByte)
  private val body   = Array.tabulate[Byte](9)(i => (i + 50).toByte)

  private def values(header: Array[Byte], body: Array[Byte]) = Flight.FlightData
    .newBuilder()
    .setDataHeader(ByteString.copyFrom(header))
    .setDataBody(ByteString.copyFrom(body))
    .build()
    .toByteArray

  private def commanded(by: Flight.FlightDescriptor) =
    Flight.FlightData.newBuilder().setFlightDescriptor(by).build().toByteArray

  /** What Arrow is handed as the metadata of each message of one call. */
  private def metadata(messages: Array[Byte]*): Seq[Array[Byte]] =
    val put = new PutMessages.Put
    messages.map { message =>
      val got = Flight.FlightData.parseFrom(put.read(new ByteArrayInputStream(message)))
      got.getDataHeader.size + got.getDataBody.size shouldBe 0
      sizeOf(got) shouldBe message.length
      got.getAppMetadata.toByteArray.drop(8)
    }

  private def refusedPut(messages: Array[Byte]*): Status.Code =
    intercept[StatusRuntimeException](metadata(messages*)).getStatus.getCode

  private val headerKept = Array[Byte](5, 0, 0, 0, 0, 0, 0, 0) ++ header ++ new Array[Byte](3)

  "A bind" should "keep the values of each message, up to a limit" in {
    metadata(commanded(bind) ++ values(header, body), values(header, body)).foreach(
      _ shouldBe headerKept ++ body
    )
    val over = values(header, new Array[Byte](PutMessages.MaxValueBytes))
    metadata(commanded(bind) ++ over, over).foreach(_.length shouldBe 1)
  }

  it should "be refused when a field comes twice, or claims more than the message holds" in {
    val whole = commanded(bind) ++ values(header, body)
    val named = Flight.FlightData
      .newBuilder()
      .setAppMetadata(ByteString.copyFromUtf8("m"))
      .build()
      .toByteArray
    for again <- List(commanded(bind), values(header, Array()), values(Array(), body)) do
      refusedPut(whole ++ again) shouldBe Status.Code.INVALID_ARGUMENT
      refusedPut(commanded(bind), whole ++ again) shouldBe Status.Code.INVALID_ARGUMENT
    refusedPut(commanded(bind) ++ named ++ named) shouldBe Status.Code.INVALID_ARGUMENT
    refusedPut(commanded(command) ++ commanded(bind)) shouldBe Status.Code.INVALID_ARGUMENT
    for tag <- List(Seq(0x12), Seq(0xc2, 0x3e)); length <- List(0x07, 0x0f) do
      val lie = (tag ++ Seq(0xff, 0xff, 0xff, 0xff, length)).map(_.toByte).toArray
      refusedPut(commanded(bind) ++ lie) shouldBe Status.Code.INVALID_ARGUMENT
      refusedPut(commanded(bind), lie) shouldBe Status.Code.INVALID_ARGUMENT
  }

  "Any other DoPut" should "keep the header alone, which tells that it brings values" in {
    val update = commanded(command)
    metadata(update ++ values(header, body), values(header, body)).foreach(_ shouldBe headerKept)
    metadata(update, values(Array(), body)).foreach(_ shouldBe Array.emptyByteArray)
    // Its first command says what the call is, to Arrow too.
    metadata(update, commanded(bind) ++ values(header, body)).last shouldBe headerKept
    metadata(commanded(bind) ++ update ++ values(header, body)).foreach(_ shouldBe headerKept)
    // A field that comes twice is read as protobuf reads it, the last one.
    metadata(update ++ values(Array[Byte](9), body) ++ values(header, body)).foreach(
      _ shouldBe headerKept
    )
    metadata(values(header, body), commanded(bind)).head shouldBe headerKept
  }

  "withoutValues" should "cover every method a client uploads messages on, and no other" in {
    val allocator = new org.apache.arrow.memory.RootAllocator()
    val executor  = java.util.concurrent.Executors.newSingleThreadExecutor()
    try
      val service = FlightGrpcUtils
        .createFlightService(
          allocator,
          new NoOpFlightProducer,
          ServerAuthHandler.NO_OP,
          executor
        )
        .bindService()
      val guarded = PutMessages.withoutValues(service)
      guarded.getServiceDescriptor.getName shouldBe service.getServiceDescriptor.getName
      val before = service.getMethods.asScala.map(m => m.getMethodDescriptor.getFullMethodName -> m)
      val changed = before.collect {
        case (name, method) if guarded.getMethod(name) ne method =>
          val now = guarded.getMethod(name)
          now.getMethodDescriptor.getFullMethodName shouldBe name
          now.getMethodDescriptor.getType shouldBe method.getMethodDescriptor.getType
          name.split('/').last
      }
      changed.toSet shouldBe Set("DoPut", "DoExchange")
      // Every method whose messages hold values, by what Arrow declares: a new one shows here.
      def uploads(m: MethodDescriptor[?, ?]) = !m.getType.clientSendsOneMessage()
      before
        .map(_._2.getMethodDescriptor)
        .filter(uploads)
        .map(_.getFullMethodName.split('/').last)
        .toSet shouldBe Set("DoPut", "DoExchange", "Handshake")
    finally
      executor.shutdown()
      allocator.close()
  }
