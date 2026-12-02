package ai.starlake.quack.split

import io.circe.parser.parse
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class WriterSpecSpec extends AnyFlatSpec with Matchers:

  private val Spec = WriterSpec(
    sql = "SELECT count(*) AS c FROM t WHERE s = 'it''s'",
    snapshot = Some(42L),
    fragments = 2,
    combine = "reaggregate",
    schema = List(ResultColumn("c", "BIGINT")),
    cuts = List(
      WriterCut(
        0,
        "d",
        "DATE",
        Nil,
        Cutting.ranges(Vector(Bound(BigDecimal(18300), "2020-02-08")))
      )
    )
  )

  "WriterSpec.json" should "be the spec qod_split_write reads" in {
    Spec.json shouldBe parse(
      """{"v":2,"sql":"SELECT count(*) AS c FROM t WHERE s = 'it''s'","snapshot":42,"fragments":2,
        |"combine":"reaggregate","schema":[{"name":"c","type":"BIGINT"}],
        |"cuts":[{"ref":0,"column":"d","type":"DATE","columns":[],
        |"ranges":[{"lo":null,"hi":"2020-02-08","nulls":true},{"lo":"2020-02-08","hi":null,"nulls":false}]}]}""".stripMargin
    ).toOption.get
  }

  it should "write a null snapshot for a statement that needs no pin" in {
    Spec.copy(snapshot = None).json.hcursor.downField("snapshot").focus.get.isNull shouldBe true
  }

  "WriterSpec.call" should "quote the spec as one SQL string literal" in {
    Spec.call should startWith("FROM system.main.qod_split_write('{")
    Spec.call should include("'it''''s'")
    Spec.call should endWith("}')")
  }

  it should "carry a run's id and its partial-row cap only when the run sets them" in {
    Spec.json.hcursor.downField("run").succeeded shouldBe false
    Spec.json.hcursor.downField("cap").succeeded shouldBe false
    val run = Spec.copy(run = Some("0123456789abcdef0123456789abcdef"), cap = Some(1000L)).json
    run.hcursor.get[String]("run") shouldBe Right("0123456789abcdef0123456789abcdef")
    run.hcursor.get[Long]("cap") shouldBe Right(1000L)
  }

  private val Run = Spec.copy(run = Some("0123456789abcdef0123456789abcdef"), cap = Some(10L))

  private val Concat = Run.copy(combine = "concatenate")

  /** An answer of `fragments` statements per list; `over` is the raw JSON of its `over` member, or
    * none; `lists` replaces any list's JSON by key.
    */
  private def answer(
      fragments: Int,
      over: Option[String] = Some(""""SELECT 1""""),
      v: Int = WriterSpec.Version,
      lists: Map[String, String] = Map.empty
  ): String =
    val n            = (0 until fragments).map(i => s""""s$i"""").mkString(",")
    def l(k: String) = lists.getOrElse(k, s"[$n]")
    val o            = over.fold("")(x => s""","over":$x""")
    s"""{"v":$v,"fragments":${l("fragments")},"combine":"SELECT 2","create":${l(
        "create"
      )},"load":${l("load")},"drop":${l("drop")}$o}"""

  "WriterAnswer.parse" should "read a run's statements, one per fragment" in {
    WriterAnswer.parse(answer(2), Run) shouldBe Some(
      WriterAnswer(
        Vector("s0", "s1"),
        "SELECT 2",
        Vector("s0", "s1"),
        Vector("s0", "s1"),
        Vector("s0", "s1"),
        Some("SELECT 1")
      )
    )
  }

  it should "take no check from a concatenate combine, whose node decides it from the group keys" in {
    WriterAnswer.parse(answer(2, over = None), Concat).map(_.over) shouldBe Some(None)
    WriterAnswer.parse(answer(2), Concat).map(_.over) shouldBe Some(Some("SELECT 1"))
  }

  it should "refuse a capped reaggregate answer with no check, an empty one or a null one" in {
    WriterAnswer.parse(answer(2, over = None), Run) shouldBe None
    WriterAnswer.parse(answer(2, over = Some("\"\"")), Run) shouldBe None
    WriterAnswer.parse(answer(2, over = Some("null")), Run) shouldBe None
    WriterAnswer.parse(answer(2, over = Some("7")), Concat) shouldBe None
    WriterAnswer.parse(answer(2, over = Some("null")), Concat) shouldBe None
  }

  it should "refuse an answer it cannot hold to the spec" in {
    WriterAnswer.parse(answer(3), Run) shouldBe None
    WriterAnswer.parse(answer(2, v = 1), Run) shouldBe None
    WriterAnswer.parse("""{"v":2,"fragments":["a","b"],"combine":"c"}""", Run) shouldBe None
    WriterAnswer.parse(answer(2).replace("SELECT 2", ""), Run) shouldBe None
    WriterAnswer.parse(answer(2), Run.copy(cap = None)) shouldBe None
    WriterAnswer.parse("not json", Run) shouldBe None
  }

  it should "refuse a list of the wrong size or with an empty element, whichever list it is" in {
    val two = """["a","b"]"""
    Seq("fragments", "create", "load", "drop").foreach { key =>
      WriterAnswer.parse(answer(2, lists = Map(key -> """["a","b","c"]""")), Run) shouldBe None
      WriterAnswer.parse(answer(2, lists = Map(key -> """["a"]""")), Run) shouldBe None
      WriterAnswer.parse(answer(2, lists = Map(key -> """["a",""]""")), Run) shouldBe None
      WriterAnswer.parse(answer(2, lists = Map(key -> two)), Run) should not be None
    }
    val without = answer(2).replace(""""load":["s0","s1"],""", "")
    WriterAnswer.parse(without, Run) shouldBe None
  }

  it should "refuse the answer to a spec that has no run" in {
    WriterAnswer.parse(answer(2), Run.copy(run = None)) shouldBe None
  }

  it should "print counts, never the statements" in {
    val shown = WriterAnswer.parse(answer(2), Run).get.toString
    shown should not include "SELECT"
    shown should not include "s0"
    shown should include("2")
  }
