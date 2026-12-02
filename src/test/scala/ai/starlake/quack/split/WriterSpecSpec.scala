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
