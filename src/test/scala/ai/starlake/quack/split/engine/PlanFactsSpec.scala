package ai.starlake.quack.split.engine

import io.circe.Json
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** Plan facts v2 as the planner reads them: every TPC-H golden decodes and keeps the format's
  * invariants; a refusal reads as its code; a document breaking an invariant is unreadable.
  */
class PlanFactsSpec extends AnyFlatSpec with Matchers:

  "PlanFacts.read" should "read all 22 TPC-H goldens" in:
    TpchFacts.Names.foreach { name =>
      val facts = TpchFacts.load(name)
      withClue(name)(facts.root shouldBe facts.operators.size - 1)
    }

  it should "read Q5's six gets and its joins" in:
    val facts = TpchFacts.load("q05")
    facts.gets.map(_.body.asInstanceOf[OpBody.Get].table).toSet shouldBe
      Set("lineitem", "orders", "customer", "supplier", "nation", "region")
    facts.op(5).body shouldBe OpBody.Join(
      "inner",
      List(
        Condition(
          "=",
          Some(FactKey.Col(9, None)),
          Some(FactKey.Col(11, None)),
          Some("INTEGER"),
          Nil
        )
      ),
      None,
      false
    )
    facts.op(0).estimate shouldBe 60000L

  it should "find the materialized CTE a reference reads" in:
    val facts = TpchFacts.load("q17")
    val ref   = facts.operators.find(_.body.isInstanceOf[OpBody.CteRef]).get
    val id    = ref.body.asInstanceOf[OpBody.CteRef].cteId
    facts.cteOf(id).map(_.body) shouldBe Some(OpBody.MaterializedCte(id))

  it should "read a refusal as its code" in:
    PlanFacts.read("""{"v":2,"refusal":"writes","hash":""}""") shouldBe
      Right(FactsAnswer.Refused("writes"))

  it should "refuse another version" in:
    PlanFacts.read("""{"v":1,"refusal":""}""").isLeft shouldBe true

  it should "refuse facts whose root is not the last operator" in:
    val doc = TpchFacts.document("q06", 1)
    PlanFacts.read(doc.deepMerge(Json.obj("root" -> Json.fromInt(0)))).isLeft shouldBe true

  it should "refuse an operator type outside the closed list" in:
    val doc = TpchFacts.document("q06", 1)
    val ops = doc.hcursor.downField("operators").as[List[Json]].toOption.get
    val bad = ops.head.deepMerge(Json.obj("type" -> Json.fromString("pivot")))
    PlanFacts
      .read(doc.deepMerge(Json.obj("operators" -> Json.arr((bad :: ops.tail)*))))
      .isLeft shouldBe
      true
