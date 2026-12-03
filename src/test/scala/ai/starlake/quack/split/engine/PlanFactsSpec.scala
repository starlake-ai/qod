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
    PlanFacts.read("""{"v":1,"refusal":""}""") shouldBe Left(
      "DecodingFailure at : plan facts version 1, expected 2"
    )

  it should "refuse facts whose root is not the last operator" in:
    val doc = TpchFacts.document("q06", 1)
    PlanFacts.read(doc.deepMerge(Json.obj("root" -> Json.fromInt(0)))) shouldBe
      Left("root 0 is not the last operator")

  it should "refuse an operator type outside the closed list" in:
    val doc = TpchFacts.document("q06", 1)
    val ops = doc.hcursor.downField("operators").as[List[Json]].toOption.get
    val bad = ops.head.deepMerge(Json.obj("type" -> Json.fromString("pivot")))
    PlanFacts
      .read(doc.deepMerge(Json.obj("operators" -> Json.arr((bad :: ops.tail)*)))) shouldBe
      Left("DecodingFailure at .operators[0]: unknown operator type pivot")

  // Hand-written documents, one per shape the TPC-H goldens do not hold. The member names and
  // value shapes are plan_facts.cpp's.

  private def s(v: String): Json                                      = Json.fromString(v)
  private def i(v: Int): Json                                         = Json.fromInt(v)
  private def b(v: Boolean): Json                                     = Json.fromBoolean(v)
  private def col(id: Int, tpe: String, extra: (String, Json)*): Json =
    Json.obj(("id" -> i(id)) +: ("type" -> s(tpe)) +: extra*)
  private def op(
      id: Int,
      tpe: String,
      children: List[Int],
      output: List[Int],
      extra: (String, Json)*
  ): Json =
    Json.obj(
      ("id"         -> i(id)) +: ("type"                          -> s(tpe)) +:
        ("children" -> Json.arr(children.map(i)*)) +: ("estimate" -> i(10)) +:
        ("output"   -> Json.arr(output.map(i)*)) +: extra*
    )
  private def key(c: Int): Json        = Json.obj("col" -> i(c))
  private def eq(l: Int, r: Int): Json =
    Json.obj("op" -> s("="), "left" -> key(l), "right" -> key(r), "hashType" -> s("INTEGER"))

  /** A described document over `ops` and `columns` whose result is column 0. */
  private def doc(ops: List[Json], columns: List[Json], clock: Option[Json] = None): Json =
    Json.obj(
      ("v"           -> i(2)) +: ("refusal"           -> s("")) +: ("root" -> i(ops.size - 1)) +:
        ("operators" -> Json.arr(ops*)) +: ("columns" -> Json.arr(columns*)) +:
        ("schema"    -> Json.arr(Json.obj("name" -> s("a"), "type" -> s("INTEGER")))) +:
        ("result"    -> Json.arr(i(0))) +: ("hash"    -> s("")) +:
        clock.map("clock" -> _).toList*
    )

  private def described(json: Json): PlanFacts =
    PlanFacts.read(json) match
      case Right(FactsAnswer.Described(facts)) => facts
      case other                               => fail(s"not described: $other")

  private val Ints = List(col(0, "INTEGER"))

  it should "read a set operation of three children" in:
    val facts = described(
      doc(
        List(
          op(0, "dummy_scan", Nil, List(0)),
          op(1, "dummy_scan", Nil, List(0)),
          op(2, "dummy_scan", Nil, List(0)),
          op(3, "set_operation", List(0, 1, 2), List(0), "setOp" -> s("union"), "all" -> b(true))
        ),
        Ints
      )
    )
    facts.op(3).children shouldBe List(0, 1, 2)
    facts.op(3).body shouldBe OpBody.SetOperation("union", true)

  it should "refuse a set operation of one child" in:
    PlanFacts.read(
      doc(
        List(
          op(0, "dummy_scan", Nil, List(0)),
          op(1, "set_operation", List(0), List(0), "setOp" -> s("union"), "all" -> b(false))
        ),
        Ints
      )
    ) shouldBe Left("operator 1 has 1 children")

  it should "refuse a join of three children" in:
    PlanFacts.read(
      doc(
        List(
          op(0, "dummy_scan", Nil, List(0)),
          op(1, "dummy_scan", Nil, List(0)),
          op(2, "dummy_scan", Nil, List(0)),
          op(3, "cross_product", List(0, 1, 2), List(0))
        ),
        Ints
      )
    ) shouldBe Left("operator 3 has 3 children")

  it should "refuse a column that comes from itself or from a column after it" in:
    val scan = List(op(0, "dummy_scan", Nil, List(0, 1, 2)))
    PlanFacts.read(
      doc(scan, List(col(0, "INTEGER"), col(1, "INTEGER", "from" -> i(1)), col(2, "INTEGER")))
    ) shouldBe Left("column 1 comes from a column not before it")
    // Two columns, each from the other: a loop the lineage walk would never leave.
    PlanFacts.read(
      doc(
        scan,
        List(
          col(0, "INTEGER"),
          col(1, "INTEGER", "from" -> i(2)),
          col(2, "INTEGER", "from" -> i(1))
        )
      )
    ) shouldBe Left("column 1 comes from a column not before it")
    described(
      doc(scan, List(col(0, "INTEGER"), col(1, "INTEGER", "from" -> i(0)), col(2, "INTEGER")))
    ).column(1).from shouldBe Some(0)

  it should "refuse a CTE reference numbered before its CTE's definition" in:
    def cte(defined: Int, ref: Int): Json =
      doc(
        List(
          if ref == 0 then op(0, "cte_ref", Nil, List(0), "cteId" -> i(0))
          else op(0, "dummy_scan", Nil, List(1)),
          if ref == 1 then op(1, "cte_ref", Nil, List(0), "cteId" -> i(0))
          else op(1, "dummy_scan", Nil, List(1)),
          op(2, "materialized_cte", List(defined, ref), List(0), "cteId" -> i(0))
        ),
        List(col(0, "INTEGER"), col(1, "INTEGER"))
      )
    PlanFacts.read(cte(defined = 1, ref = 0)) shouldBe
      Left("cte_ref 0 comes before the definition of CTE 0")
    described(cte(defined = 0, ref = 1)).op(1).body shouldBe OpBody.CteRef(0)

  it should "read a get, a window, a distinct and two limits" in:
    val facts = described(
      doc(
        List(
          op(
            0,
            "get",
            Nil,
            List(0, 1, 2),
            "catalog" -> s("lake"),
            "schema"  -> s("main"),
            "table"   -> s("t"),
            "kind"    -> s("ducklake"),
            "masked"  -> Json.arr(),
            "filters" -> Json.arr(
              Json.obj(
                "column" -> s("a"),
                "op"     -> s("in"),
                "type"   -> s("INTEGER"),
                "values" -> Json.arr(s("1"), s("2"), s("3"))
              )
            ),
            "keys" -> Json.arr(s("a"))
          ),
          op(
            1,
            "window",
            List(0),
            List(0, 1, 2, 3),
            "windows" -> Json.arr(
              Json.obj(
                "column"     -> i(3),
                "function"   -> s("row_number"),
                "partitions" -> Json.arr(key(0)),
                "orders"     -> Json.arr(
                  Json.obj("key" -> key(0), "order" -> s("DESCENDING"), "nulls" -> s("NULLS_LAST"))
                ),
                "distinct" -> b(false),
                "filter"   -> b(false)
              )
            )
          ),
          op(
            2,
            "distinct",
            List(1),
            List(0, 3),
            "distinctType" -> s("distinct_on"),
            "on"           -> Json.arr(key(0)),
            "orders"       -> Json.arr()
          ),
          op(3, "limit", List(2), List(0, 3), "limit" -> i(10), "offset"     -> Json.Null),
          op(4, "limit", List(3), List(0, 3), "limit" -> Json.Null, "offset" -> Json.Null)
        ),
        List(
          col(
            0,
            "INTEGER",
            "name"   -> s("a"),
            "source" -> Json.obj("op" -> i(0), "column" -> s("a"))
          ),
          col(1, "BIGINT", "virtual" -> b(true)),
          col(2, "INTEGER", "name"   -> s("s"), "partial" -> b(true)),
          col(3, "BIGINT")
        )
      )
    )
    facts.op(0).body shouldBe OpBody.Get(
      "lake",
      "main",
      "t",
      "ducklake",
      Nil,
      List(GetFilter("a", "in", "INTEGER", List("1", "2", "3"))),
      List("a")
    )
    facts.column(1) shouldBe FactColumn(1, "BIGINT", None, true, false, None, None)
    facts.column(2) shouldBe FactColumn(2, "INTEGER", Some("s"), false, true, None, None)
    facts.op(1).body shouldBe OpBody.Window(
      List(
        WindowCall(
          3,
          "row_number",
          List(FactKey.Col(0, None)),
          List(FactOrder(FactKey.Col(0, None), "DESCENDING", "NULLS_LAST")),
          false,
          false
        )
      )
    )
    facts.op(2).body shouldBe OpBody.Distinct("distinct_on", List(FactKey.Col(0, None)), Nil)
    facts.op(3).body shouldBe OpBody.Limit(Some(10L), None)
    facts.op(4).body shouldBe OpBody.Limit(None, None)

  it should "read delim, any and cross joins, an empty result, a dummy scan and the clock" in:
    val facts = described(
      doc(
        List(
          op(0, "dummy_scan", Nil, List(0)),
          op(1, "delim_get", Nil, List(0), "delimId" -> i(7)),
          op(
            2,
            "delim_join",
            List(0, 1),
            List(0),
            "joinType"   -> s("inner"),
            "conditions" -> Json.arr(eq(0, 0)),
            "delimId"    -> i(7),
            "flipped"    -> b(true),
            "delimKeys"  -> Json.arr(key(0))
          ),
          op(3, "empty_result", Nil, List(0)),
          op(4, "any_join", List(2, 3), List(0), "joinType" -> s("left"), "cols" -> Json.arr(i(0))),
          op(5, "dummy_scan", Nil, List(0)),
          op(6, "cross_product", List(4, 5), List(0))
        ),
        Ints,
        Some(
          Json.obj(
            "start"    -> Json.fromLong(1796000000000000L),
            "timeZone" -> s("UTC"),
            "calendar" -> s("gregorian")
          )
        )
      )
    )
    facts.op(0).body shouldBe OpBody.DummyScan
    facts.op(1).body shouldBe OpBody.DelimGet(7)
    facts.op(2).body shouldBe OpBody.DelimJoin(
      "inner",
      List(
        Condition("=", Some(FactKey.Col(0, None)), Some(FactKey.Col(0, None)), Some("INTEGER"), Nil)
      ),
      7,
      true,
      List(FactKey.Col(0, None))
    )
    facts.op(3).body shouldBe OpBody.EmptyResult
    facts.op(4).body shouldBe OpBody.AnyJoin("left", List(0))
    facts.op(6).body shouldBe OpBody.CrossProduct
    facts.clock shouldBe Some(Clock(1796000000000000L, "UTC", "gregorian"))
