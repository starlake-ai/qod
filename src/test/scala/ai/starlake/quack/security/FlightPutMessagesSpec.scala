package ai.starlake.quack.security

import ai.starlake.quack.edge.adapter.TestArrow
import ai.starlake.quack.edge.meta.MetadataFilterRewriter
import ai.starlake.quack.edge.policy.ProtectedWriteGuard
import org.apache.arrow.flight.{
  AsyncPutListener,
  FlightCallHeaders,
  FlightClient,
  FlightDescriptor,
  FlightRuntimeException,
  FlightStatusCode,
  HeaderCallOption
}
import org.apache.arrow.flight.sql.impl.FlightSql
import org.apache.arrow.vector.{BigIntVector, FieldVector, VarBinaryVector, VectorSchemaRoot}
import org.apache.arrow.vector.complex.ListVector
import org.apache.arrow.vector.types.pojo.{ArrowType, FieldType}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.charset.StandardCharsets
import java.util.Base64
import java.util.concurrent.ConcurrentLinkedQueue
import scala.jdk.CollectionConverters.*

/** The values a client uploads with an update, over a real edge: refused, and never loaded. */
class FlightPutMessagesSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll:

  private val Update                       = "UPDATE t SET a = 1"
  private val sent                         = new ConcurrentLinkedQueue[String]()
  private var h: FlightEdgeHarness.Harness = null
  private var client: FlightClient         = null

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
    client = h.newClient()

  override def afterAll(): Unit =
    if client != null then client.close()
    if h != null then h.shutdown()

  private def alice: HeaderCallOption =
    val headers = new FlightCallHeaders()
    val pair    = s"${SecurityFixtures.AliceUsername}:${SecurityFixtures.AlicePassword}"
    val basic   = Base64.getEncoder.encodeToString(pair.getBytes(StandardCharsets.UTF_8))
    headers.insert("authorization", s"Basic $basic")
    headers.insert("tenant", SecurityFixtures.TenantId)
    headers.insert("pool", SecurityFixtures.PoolName)
    new HeaderCallOption(headers)

  private val update = FlightDescriptor.command(
    com.google.protobuf.Any
      .pack(FlightSql.CommandStatementUpdate.newBuilder().setQuery(Update).build())
      .toByteArray
  )

  /** Sends the update with `batches` batches of `column`; the refusal, or None once it ran. `forge`
    * changes the column last, as setting the row count reads it.
    */
  private def put(column: FieldVector, batches: Int = 1, forge: () => Unit = () => ()) =
    val root = new VectorSchemaRoot(List(column).asJava)
    root.setRowCount(1)
    forge()
    sent.clear()
    try
      val stream = client.startPut(update, root, new AsyncPutListener(), alice)
      (1 to batches).foreach(_ => stream.putNext())
      stream.completed()
      stream.getResult()
      None
    catch case refused: FlightRuntimeException => Some(refused)

  private def ran: Boolean = sent.asScala.exists(_.contains(Update))

  "An update" should "be refused for its values, whatever length they claim" in {
    // Arrow loaded this batch by making room for 50 million numbers: 1 GiB for a few hundred bytes.
    val list = ListVector.empty("p", h.allocator)
    list.addOrGetVector[BigIntVector](FieldType.nullable(new ArrowType.Int(64, true)))
    list.allocateNew()
    list.startNewValue(0)
    list.getDataVector.asInstanceOf[BigIntVector].setSafe(0, 1L)
    list.endValue(0, 1)
    try
      put(list, forge = () => list.getOffsetBuffer.setInt(4, 50000000)).map(_.getMessage) shouldBe
        Some("bound parameters: values cannot be bound to an update")
      ran shouldBe false
    finally list.close()
  }

  it should "be refused once its values pass the limit, and not run" in {
    val mebibyte = new VarBinaryVector("p", h.allocator)
    mebibyte.allocateNew(1 << 20, 1)
    mebibyte.setSafe(0, new Array[Byte](1 << 20))
    mebibyte.setValueCount(1)
    try
      put(mebibyte, batches = 8).map(_.getMessage) shouldBe
        Some("bound parameters: values cannot be bound to an update")
      val over = put(mebibyte, batches = 20)
      over.map(_.status().code()) shouldBe Some(FlightStatusCode.INVALID_ARGUMENT)
      over.map(_.getMessage) shouldBe Some("bound parameters: too much data")
      ran shouldBe false
    finally mebibyte.close()
  }
