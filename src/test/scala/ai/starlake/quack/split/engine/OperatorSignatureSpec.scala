package ai.starlake.quack.split.engine

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** [[OperatorSignature]]: the same operator of two statements of one shape signs alike, whatever
  * their literals, LIMIT counts and estimates; an operator that computes differently signs apart,
  * and so does every operator above it.
  */
class OperatorSignatureSpec extends AnyFlatSpec with Matchers:
  import EnginePlannerSpec.{BigCols, SmallCols}

  /** big, its g compared with `value` in its scan, joined to small, its x compared with `value`
    * again, grouped on g, the first `limit` groups, projected.
    */
  private final case class Statement(facts: PlanFacts, big: Node, joined: Node, agg: Node)

  private def statement(
      value: String = "5",
      limit: Long = 10L,
      estimate: Long = 1000000L,
      joinType: String = "inner",
      rowFiltered: Boolean = false
  ): Statement =
    val b   = new FactsBuilder
    val big = b.get(
      "big",
      BigCols,
      estimate,
      filters = List(GetFilter("g", "=", "BIGINT", List(value))),
      rowFiltered = rowFiltered
    )
    val small  = b.get("small", SmallCols, 1000L)
    val joined = b.join(joinType, big, small, List(big.cols(1) -> small.cols(0)), estimate / 2)
    val kept   =
      b.filter(joined, estimate / 4, List(FilterTerm(big.cols(3), ">", "BIGINT", List(value))))
    val agg = b.aggregate(kept, List(big.cols(1)), List(("sum", Some(big.cols(2)), false)), 1000L)
    val top = b.limit(agg, limit)
    Statement(b.build(b.projection(top, top.cols)), big, joined, agg)

  "an operator's signature" should "be the same in two statements of one shape, whatever their literals, limits and estimates" in {
    OperatorSignature.of(statement().facts) shouldBe
      OperatorSignature.of(statement(value = "7", limit = 20L, estimate = 4000000L).facts)
  }

  it should "differ for an operator that computes differently, and for every operator above it" in {
    val inner = statement()
    val left  = statement(joinType = "left")
    val a     = OperatorSignature.of(inner.facts)
    val b     = OperatorSignature.of(left.facts)
    a(inner.big.op) shouldBe b(left.big.op)
    a(inner.joined.op) should not be b(left.joined.op)
    a(inner.agg.op) should not be b(left.agg.op)
  }

  it should "differ for a get a row policy filters" in {
    val open     = statement()
    val filtered = statement(rowFiltered = true)
    OperatorSignature.of(open.facts)(open.big.op) should not be
      OperatorSignature.of(filtered.facts)(filtered.big.op)
  }

  it should "be the same for two operators of one statement that compute the same thing" in {
    val b     = new FactsBuilder
    val g1    = b.get("big", BigCols, 1000L)
    val p1    = b.projection(g1, List(g1.cols(0)))
    val g2    = b.get("big", BigCols, 3000L)
    val p2    = b.projection(g2, List(g2.cols(0)))
    val union = b.setOperation("union", all = true, List(p1, p2), 4000L)
    val signs = OperatorSignature.of(b.unchecked(union))
    signs(g1.op) shouldBe signs(g2.op)
    signs(p1.op) shouldBe signs(p2.op)
  }

  it should "follow a CTE reference's definition" in {
    def referenced(table: String): String =
      val b    = new FactsBuilder
      val defn = b.get(table, SmallCols, 100L)
      val ref  = b.cteRef(0, defn)
      val body = b.projection(ref, ref.cols)
      OperatorSignature.of(b.unchecked(b.materializedCte(0, defn, body)))(ref.op)
    referenced("small") shouldBe referenced("small")
    referenced("small") should not be referenced("nums")
  }

  it should "be 64 hex digits, the same at every call" in {
    val facts = statement().facts
    val signs = OperatorSignature.of(facts)
    signs.size shouldBe facts.operators.size
    signs.foreach(_ should fullyMatch regex "[0-9a-f]{64}")
    OperatorSignature.of(facts) shouldBe signs
  }

  /** `facts` with every get's key columns set to `keys`, whatever columns it reads. */
  private def keyedOn(facts: PlanFacts, keys: List[String]): PlanFacts =
    facts.copy(operators = facts.operators.map { op =>
      op.body match
        case g: OpBody.Get => op.copy(body = g.copy(keys = keys))
        case _             => op
    })

  it should "differ for two gets of one table, with the same keys and types, that read different columns, and for every operator above them" in {
    val b     = new FactsBuilder
    val g1    = b.get("big", List("k" -> "BIGINT", "x" -> "BIGINT"), 1000L)
    val a1    = b.aggregate(g1, List(g1.cols(0)), List(("sum", Some(g1.cols(1)), false)), 100L)
    val g2    = b.get("big", List("k" -> "BIGINT", "g" -> "BIGINT"), 1000L)
    val a2    = b.aggregate(g2, List(g2.cols(0)), List(("sum", Some(g2.cols(1)), false)), 100L)
    val union = b.setOperation("union", all = true, List(a1, a2), 200L)
    val signs = OperatorSignature.of(keyedOn(b.unchecked(union), List("k")))
    signs(g1.op) should not be signs(g2.op)
    signs(a1.op) should not be signs(a2.op)
  }

  it should "be the same for two gets of one table that read the same columns" in {
    val b     = new FactsBuilder
    val g1    = b.get("big", List("k" -> "BIGINT", "x" -> "BIGINT"), 1000L)
    val g2    = b.get("big", List("k" -> "BIGINT", "x" -> "BIGINT"), 3000L)
    val union = b.setOperation("union", all = true, List(g1, g2), 4000L)
    val signs = OperatorSignature.of(keyedOn(b.unchecked(union), List("k")))
    signs(g1.op) shouldBe signs(g2.op)
  }

  it should "sign a get's column with no name apart from every named one" in {
    def read(name: Option[String]): String =
      val b     = new FactsBuilder
      val g     = b.get("big", List("k" -> "BIGINT", "x" -> "BIGINT"), 1000L)
      val facts = keyedOn(b.unchecked(g), List("k"))
      val c     = g.cols(1)
      val named = facts.columns.updated(c, facts.column(c).copy(name = name))
      OperatorSignature.of(facts.copy(columns = named))(g.op)
    val unnamed = read(None)
    List("x", "-", "?", "\"-\"", "<none>").foreach(n => read(Some(n)) should not be unnamed)
  }

  it should "sign apart gets whose names write alike once joined: schema and table, keys, masked columns, pushed filters" in {
    def signed(change: OpBody.Get => OpBody.Get): String =
      val b     = new FactsBuilder
      val g     = b.get("big", List("k" -> "BIGINT", "x" -> "BIGINT"), 1000L)
      val facts = b.unchecked(g)
      val ops   = facts.operators.map { op =>
        op.body match
          case get: OpBody.Get => op.copy(body = change(get))
          case _               => op
      }
      OperatorSignature.of(facts.copy(operators = ops))(g.op)
    def filter(column: String) = GetFilter(column, "=", "BIGINT", List("1"))
    signed(_.copy(schema = "a.b", table = "c")) should not be
      signed(_.copy(schema = "a", table = "b.c"))
    signed(_.copy(keys = List("k,x"))) should not be signed(_.copy(keys = List("k", "x")))
    signed(_.copy(masked = List("k,x"))) should not be signed(_.copy(masked = List("k", "x")))
    signed(_.copy(filters = List(filter("k = BIGINT;x")))) should not be
      signed(_.copy(filters = List(filter("k"), filter("x"))))
  }
