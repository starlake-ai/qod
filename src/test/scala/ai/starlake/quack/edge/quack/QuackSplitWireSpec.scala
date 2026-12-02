package ai.starlake.quack.edge.quack

import ai.starlake.quack.edge.adapter.QuackTestFixtures
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** The messages a distributed query's transfer reads and writes (plan E): a FETCH_RESPONSE's
  * counters and where its chunk blob starts, the SEND_DATA_REQUEST that carries the blob on, byte
  * for byte (whole, or as its head before a slice of the blob), the HEARTBEAT_REQUEST and the
  * CANCEL_REQUEST. Field layouts are upstream quack's (`serialize_quack_message.cpp`): the blob
  * follows the body object in both messages.
  */
class QuackSplitWireSpec extends AnyFlatSpec with Matchers:

  import QuackWire.*

  private def toHex(b: Array[Byte]): String = b.map(x => f"${x & 0xff}%02x").mkString

  "fetchPayload" should "read a FETCH_RESPONSE's counters and find its chunk blob" in:
    val withChunk = QuackTestFixtures.serializeSampleFetchResponse(true)
    val p         = fetchPayload(withChunk).toOption.get
    p.chunkCount shouldBe 1L
    p.blobStart should be > 0
    p.blobStart should be < withChunk.length
    val terminal = QuackTestFixtures.serializeSampleFetchResponse(false)
    fetchPayload(terminal).toOption.get.chunkCount shouldBe 0L

  it should "refuse any other message" in:
    fetchPayload(QuackTestFixtures.serializeSampleErrorResponse("boom")).isLeft shouldBe true
    fetchPayload(encodeDisconnect("C")).isLeft shouldBe true

  "encodeSendData" should "write a batch: stream, chunk count, batch index, then the blob untouched" in:
    toHex(
      encodeSendData("C", 5L, "s", 2L, None, Some(1L), Array(0xaa.toByte, 0xbb.toByte), 0)
    ) shouldBe
      "01000902000143030005ffff" + "01000173020002040001ffff" + "aabb"

  it should "write the end of a stream: the total and no blob" in:
    toHex(encodeSendData("C", 5L, "s", 0L, Some(3L), None, Array.emptyByteArray, 0)) shouldBe
      "01000902000143030005ffff" + "01000173030003ffff"

  it should "carry a FETCH_RESPONSE's blob on byte for byte" in:
    val fetch = QuackTestFixtures.serializeSampleFetchResponse(true)
    val p     = fetchPayload(fetch).toOption.get
    val sent  = encodeSendData("C", 5L, "p_x_0", p.chunkCount, None, Some(1L), fetch, p.blobStart)
    val blob  = fetch.drop(p.blobStart)
    sent.takeRight(blob.length) shouldBe blob
    frame(sent).toOption.get.header shouldBe Header(Type.DataRequest, "C", 5L)

  "encodeSendDataHead" should "be the SEND_DATA_REQUEST up to its blob" in:
    val fetch = QuackTestFixtures.serializeSampleFetchResponse(true)
    val p     = fetchPayload(fetch).toOption.get
    encodeSendDataHead("C", 5L, "p_x_0", p.chunkCount, None, Some(1L)) ++ fetch.drop(
      p.blobStart
    ) shouldBe
      encodeSendData("C", 5L, "p_x_0", p.chunkCount, None, Some(1L), fetch, p.blobStart)

  "encodeHeartbeat" should "be a bare HEARTBEAT_REQUEST on the connection" in:
    toHex(encodeHeartbeat("C")) shouldBe
      "010010" + "02000143" + "0300ffffffffffffffffff01" + "ffff" + "ffff"

  "encodeCancel" should "cancel every query of the connection: field 1, the wildcard uuid" in:
    toHex(encodeCancel("C")) shouldBe
      "01000c" + "02000143" + "0300ffffffffffffffffff01" + "ffff" + "01000000" + "ffff"
