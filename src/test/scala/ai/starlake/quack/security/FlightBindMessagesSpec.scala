package ai.starlake.quack.security

import ai.starlake.quack.edge.BindMessages
import ai.starlake.quack.edge.adapter.TestArrow
import ai.starlake.quack.edge.meta.MetadataFilterRewriter
import ai.starlake.quack.edge.policy.ProtectedWriteGuard
import com.google.protobuf.ByteString
import io.grpc.{CallOptions, ClientCall, ManagedChannel, ManagedChannelBuilder, Metadata, Status}
import io.grpc.MethodDescriptor
import org.apache.arrow.flight.auth2.{ClientBearerHeaderHandler, ClientIncomingAuthHeaderMiddleware}
import org.apache.arrow.flight.grpc.CredentialCallOption
import org.apache.arrow.flight.impl.Flight
import org.apache.arrow.flight.sql.impl.FlightSql
import org.apache.arrow.flight.{
  Action,
  CallHeaders,
  CallOption,
  FlightCallHeaders,
  FlightClient,
  FlightDescriptor,
  FlightRuntimeException,
  HeaderCallOption,
  Location
}
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.complex.ListVector
import org.apache.arrow.vector.types.pojo.{ArrowType, FieldType}
import org.apache.arrow.vector.{BigIntVector, FieldVector}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.Eventually
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}

import java.io.{ByteArrayInputStream, InputStream}
import java.nio.charset.StandardCharsets
import java.util.Base64
import java.util.concurrent.{CompletableFuture, ConcurrentLinkedQueue, TimeUnit}
import scala.jdk.CollectionConverters.*

/** The messages of a bind over a real edge, sent byte by byte: whatever they say of themselves,
  * nothing is bound that was not read, and the server keeps none of it.
  */
class FlightBindMessagesSpec
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterAll
    with Eventually:

  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(10, Seconds), interval = Span(20, Millis))

  private val sent                         = new ConcurrentLinkedQueue[String]()
  private var h: FlightEdgeHarness.Harness = null
  private var allocator: RootAllocator     = null
  private var client: FlightClient         = null
  private var channel: ManagedChannel      = null
  private var session: CallOption          = null
  @volatile private var bearer: String     = null

  override def beforeAll(): Unit =
    h = FlightEdgeHarness.boot(
      SecurityFixtures.freshStore().store,
      wiring = FlightEdgeHarness.RouterWiring(
        nodeQuery = statement =>
          sent.add(statement)
          TestArrow.okResponse()
        ,
        spawnNodes = true,
        metadataFilterRewriter = new MetadataFilterRewriter(enabled = true, opaTenant = _ => false),
        protectedWriteGuard = ProtectedWriteGuard.disabled
      )
    )
    allocator = new RootAllocator()
    val login = new ClientBearerHeaderHandler():
      override def getCredentialCallOptionFromIncomingHeaders(
          headers: CallHeaders
      ): CredentialCallOption =
        bearer = headers.get("authorization")
        super.getCredentialCallOptionFromIncomingHeaders(headers)
    val auth = new ClientIncomingAuthHeaderMiddleware.Factory(login)
    client = FlightClient
      .builder(allocator, Location.forGrpcInsecure(h.host, h.port))
      .intercept(auth)
      .build()
    val headers = new FlightCallHeaders()
    headers.insert("tenant", SecurityFixtures.TenantId)
    headers.insert("pool", SecurityFixtures.PoolName)
    val basic = s"${SecurityFixtures.AliceUsername}:${SecurityFixtures.AlicePassword}"
    headers.insert(
      "authorization",
      "Basic " + Base64.getEncoder.encodeToString(basic.getBytes(StandardCharsets.UTF_8))
    )
    client.handshake(new HeaderCallOption(headers))
    session = auth.getCredentialCallOption
    channel = ManagedChannelBuilder.forAddress(h.host, h.port).usePlaintext().build()

  override def afterAll(): Unit =
    if channel != null then channel.shutdownNow()
    if client != null then client.close()
    if allocator != null then allocator.close()
    if h != null then h.shutdown()

  // ---- a client that sends any bytes ----

  private val asIs = new MethodDescriptor.Marshaller[Array[Byte]]:
    override def stream(value: Array[Byte]): InputStream  = new ByteArrayInputStream(value)
    override def parse(message: InputStream): Array[Byte] = message.readAllBytes()

  private val doPut = MethodDescriptor
    .newBuilder(asIs, asIs)
    .setType(MethodDescriptor.MethodType.BIDI_STREAMING)
    .setFullMethodName("arrow.flight.protocol.FlightService/DoPut")
    .build()

  /** Sends `messages` as one DoPut; what the server ended it with. */
  private def put(messages: Array[Byte]*): Status =
    val ended = new CompletableFuture[Status]()
    val call  = channel.newCall(doPut, CallOptions.DEFAULT.withDeadlineAfter(60, TimeUnit.SECONDS))
    val headers = new Metadata()
    headers.put(Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER), bearer)
    call.start(
      new ClientCall.Listener[Array[Byte]]:
        override def onClose(status: Status, trailers: Metadata): Unit = ended.complete(status)
      ,
      headers
    )
    call.request(16)
    messages.foreach(call.sendMessage)
    call.halfClose()
    ended.get(70, TimeUnit.SECONDS)

  private def prepare(statement: String): ByteString =
    val request =
      FlightSql.ActionCreatePreparedStatementRequest.newBuilder().setQuery(statement).build()
    val action =
      new Action("CreatePreparedStatement", com.google.protobuf.Any.pack(request).toByteArray)
    com.google.protobuf.Any
      .parseFrom(client.doAction(action, session).next().getBody)
      .unpack(classOf[FlightSql.ActionCreatePreparedStatementResult])
      .getPreparedStatementHandle

  /** The statement the node is sent once `handle` runs, or why it does not run. */
  private def run(handle: ByteString): Either[String, String] =
    sent.clear()
    try
      val info = client.getInfo(FlightDescriptor.command(BindMessages.command(handle)), session)
      val rows = client.getStream(info.getEndpoints.get(0).getTicket, session)
      try while rows.next() do ()
      finally rows.close()
      Right(sent.asScala.last)
    catch case refused: FlightRuntimeException => Left(refused.getMessage)

  // ---- its messages ----

  private def data(build: Flight.FlightData.Builder => Unit): Array[Byte] =
    val message = Flight.FlightData.newBuilder()
    build(message)
    message.build().toByteArray

  private def commanded(handle: ByteString): Array[Byte] =
    data(_.setFlightDescriptor(BindMessages.bindDescriptor(handle)))
  private def headed(header: Array[Byte]) = data(_.setDataHeader(ByteString.copyFrom(header)))
  private def bodied(body: Array[Byte])   = data(_.setDataBody(ByteString.copyFrom(body)))

  private def number(n: Long): BigIntVector =
    val v = new BigIntVector("p", allocator)
    v.allocateNew(1)
    v.set(0, n)
    v.setValueCount(1)
    v

  private def list(n: Long): ListVector =
    val l = ListVector.empty("p", allocator)
    l.addOrGetVector[BigIntVector](FieldType.nullable(new ArrowType.Int(64, true)))
    l.allocateNew()
    l.startNewValue(0)
    l.getDataVector.asInstanceOf[BigIntVector].setSafe(0, n)
    l.endValue(0, 1)
    l.setValueCount(1)
    l

  /** The schema, the batch's header and its body for one row of `column`. */
  private def messagesOf(column: FieldVector): (Array[Byte], Array[Byte], Array[Byte]) =
    try
      val (header, body) = BindMessages.batchMessage(column)
      (BindMessages.schemaMessage(column.getField), header, body)
    finally column.close()

  private val Statement = "SELECT a FROM t WHERE a IN ?"

  /** `messages` for a new handle are refused, bind nothing, and leave nothing behind. */
  private def refused(what: String)(messages: ByteString => Seq[Array[Byte]]): Unit =
    withClue(s"$what: ") {
      val handle = prepare(Statement)
      put(messages(handle)*).isOk shouldBe false
      run(handle).left.getOrElse("it ran") should include("none are bound")
      eventually(h.arrow.getAllocatedMemory shouldBe 0L)
    }

  private val (schema, header, body) = (() => {
    val own = new RootAllocator()
    try
      allocator = own
      messagesOf(number(7))
    finally
      own.close()
      allocator = null
  })()

  "A bind sent by hand" should "be read, and leave nothing behind" in {
    val handle = prepare(Statement)
    put(commanded(handle) ++ headed(schema), headed(header) ++ bodied(body)).isOk shouldBe true
    run(handle).getOrElse("refused") should include("(CAST('7' AS INTEGER))")
    eventually(h.arrow.getAllocatedMemory shouldBe 0L)
  }

  "A field" should "be refused for a length the message does not hold" in {
    val tags = Map(
      "the command"  -> Seq(0x0a),
      "the header"   -> Seq(0x12),
      "the metadata" -> Seq(0x1a),
      "the body"     -> Seq(0xc2, 0x3e)
    )
    // 2 GiB less a byte, a length below none, and a little too much.
    val lengths =
      List(Seq(0xff, 0xff, 0xff, 0xff, 0x07), Seq(0xff, 0xff, 0xff, 0xff, 0x0f), Seq(9, 1))
    for (name, tag) <- tags; length <- lengths do
      val lie = (tag ++ length).map(_.toByte).toArray
      refused(s"$name, in the schema's message")(handle =>
        Seq(commanded(handle) ++ headed(schema) ++ lie, headed(header) ++ bodied(body))
      )
      refused(s"$name, in the batch's message")(handle =>
        Seq(commanded(handle) ++ headed(schema), headed(header) ++ lie)
      )
  }

  it should "be refused when it comes twice" in {
    val (_, _, other) = messagesOf(number(8))
    val named         = data(_.setAppMetadata(ByteString.copyFromUtf8("m")))
    val batch         = headed(header) ++ bodied(body)
    refused("the header of the schema")(handle =>
      Seq(commanded(handle) ++ headed(schema) ++ headed(schema), batch)
    )
    refused("the command")(handle =>
      Seq(commanded(handle) ++ commanded(handle) ++ headed(schema), batch)
    )
    refused("the metadata")(handle =>
      Seq(commanded(handle) ++ headed(schema) ++ named ++ named, batch)
    )
    val sendsSchema = (handle: ByteString) => commanded(handle) ++ headed(schema)
    refused("the header of the batch")(handle => Seq(sendsSchema(handle), headed(header) ++ batch))
    refused("the body")(handle => Seq(sendsSchema(handle), batch ++ bodied(other)))
  }

  "A list" should "be refused for a length its items do not hold, and make no room for it" in {
    val (lists, one, items) = messagesOf(list(7))
    val honest              = prepare(Statement)
    put(commanded(honest) ++ headed(lists), headed(one) ++ bodied(items)).isOk shouldBe true
    run(honest).getOrElse("refused") should include("(CAST('7' AS INTEGER))")
    List(50000000, Int.MaxValue, 2, -1).foreach { end =>
      refused(s"$end items")(handle =>
        Seq(
          commanded(handle) ++ headed(lists),
          headed(one) ++ bodied(BindMessages.listEndingAt(items, end))
        )
      )
    }
    h.arrow.getPeakMemoryAllocation should be < (8L << 20)
  }

  "A schema" should "be refused when its parts name one another, and not be followed" in
    refused("30 levels")(handle =>
      Seq(commanded(handle) ++ headed(BindMessages.nested(30)), headed(header) ++ bodied(body))
    )
