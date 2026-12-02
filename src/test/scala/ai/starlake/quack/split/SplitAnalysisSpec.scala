package ai.starlake.quack.split

import org.scalatest.EitherValues
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class SplitAnalysisSpec extends AnyFlatSpec with Matchers with EitherValues:

  // The shape of a planning call's canonical answer (qod-node split_plan.cpp, AnswerSplit).
  private val Answer =
    """{"aggregate":"decomposable","countDistinct":false,"groups":[{"column":"g","ref":0}],
      |"joins":[{"keys":[{"left":[0,"k"],"right":[1,"k"],"type":"INTEGER"}],"left":[0],"right":[1],"type":"inner"}],
      |"limit":false,"orderBy":true,"refusal":"",
      |"schema":[{"name":"g","type":"INTEGER"},{"name":"s","type":"DOUBLE"}],
      |"tables":[{"catalog":"lake","columns":["g","k","v"],
      |"filters":[{"column":"k","op":"<","type":"INTEGER","value":"2800"},{"column":"g","op":"in","type":"INTEGER","values":["1","2"]}],
      |"keys":["g","k"],"kind":"ducklake","masked":["v"],"ref":0,"schema":"main","table":"t"},
      |{"catalog":"lake","columns":["k"],"filters":[],"keys":["k"],"kind":"ducklake","masked":[],"ref":1,"schema":"main","table":"u"}],
      |"v":1,"windowPartitions":[[{"column":"g","ref":0}]],"windows":"partitioned"}""".stripMargin

  "SplitAnalysis.parse" should "read every member of a planning call's answer" in {
    val a = SplitAnalysis.parse(Answer).fold(e => fail(e), identity)
    a.refused shouldBe false
    a.schema shouldBe List(ResultColumn("g", "INTEGER"), ResultColumn("s", "DOUBLE"))
    a.tables shouldBe List(
      TableFacts(
        0,
        "lake",
        "main",
        "t",
        "ducklake",
        List("v"),
        List(
          TableFilter("k", "<", "INTEGER", List("2800")),
          TableFilter("g", "in", "INTEGER", List("1", "2"))
        ),
        List("g", "k"),
        List("g", "k", "v")
      ),
      TableFacts(1, "lake", "main", "u", "ducklake", Nil, Nil, List("k"), List("k"))
    )
    a.joins shouldBe List(
      JoinFacts(
        "inner",
        List(0),
        List(1),
        List(JoinKey(RefColumn(0, "k"), RefColumn(1, "k"), "INTEGER"))
      )
    )
    a.aggregate shouldBe "decomposable"
    a.groups shouldBe List(RefColumn(0, "g"))
    a.countDistinct shouldBe false
    a.windows shouldBe "partitioned"
    a.windowPartitions shouldBe List(List(RefColumn(0, "g")))
    a.orderBy shouldBe true
    a.limit shouldBe false
  }

  it should "read a refusal, which carries no shape" in {
    val a = SplitAnalysis
      .parse("""{"refusal":"table_in_view","schema":[],"tables":[],"v":1}""")
      .fold(e => fail(e), identity)
    a.refused shouldBe true
    a.refusal shouldBe "table_in_view"
    a.tables shouldBe Nil
    a.aggregate shouldBe "none"
    a.windows shouldBe "none"
  }

  it should "refuse another version" in {
    SplitAnalysis
      .parse("""{"refusal":"","schema":[],"tables":[],"v":2}""")
      .left
      .value should include("version 2")
  }

  it should "refuse what is not JSON" in {
    SplitAnalysis.parse("{").left.value should startWith("not JSON")
  }

  it should "refuse an accepted analysis missing a member of its shape" in {
    val without = Answer.replace("\"limit\":false,", "")
    without should not include "\"limit\""
    SplitAnalysis.parse(without).left.value should include("limit")
  }
