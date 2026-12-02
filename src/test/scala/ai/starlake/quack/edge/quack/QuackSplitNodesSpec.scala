package ai.starlake.quack.edge.quack

import ai.starlake.quack.split.TransferResult
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class QuackSplitNodesSpec extends AnyFlatSpec with Matchers:

  "QuackSplitNodes.classify" should "read a node's QoD refusal of the caller's fragment as refused" in {
    QuackSplitNodes.classify("Permission Error: QoD: no grant on t") shouldBe TransferResult.Refused
    QuackSplitNodes.classify(
      "Invalid Input Error: Authorization callback failed: Permission Error: QoD: no grant on t"
    ) shouldBe TransferResult.Refused
  }

  it should "read anything else as failed, a user's text quoting the words included" in {
    QuackSplitNodes.classify(
      "Out of Memory Error: could not allocate"
    ) shouldBe TransferResult.Failed
    QuackSplitNodes.classify(
      "Invalid Input Error: QoD: Permission Error"
    ) shouldBe TransferResult.Failed
    QuackSplitNodes.classify("node error") shouldBe TransferResult.Failed
  }

  "QuackSplitNodes.hello" should "ask the node for the manager's lease on protocol 3" in {
    val h = QuackSplitNodes.hello(30)
    h.minVersion shouldBe QuackFrontDoor.ProtocolVersion
    h.maxVersion shouldBe QuackFrontDoor.ProtocolVersion
    h.heartbeatTimeoutSec shouldBe 30L
    h.clientId shouldBe "qod-split"
    h.authString shouldBe ""
  }
