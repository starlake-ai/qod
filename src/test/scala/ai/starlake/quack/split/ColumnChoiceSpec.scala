package ai.starlake.quack.split

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class ColumnChoiceSpec extends AnyFlatSpec with Matchers:

  private val Int64 = SplitType.of("int64").get

  private def b(v: Int): Bound = Bound(BigDecimal(v), v.toString)

  /** Four files of 100 bytes holding [100 i, 100 i + 99] and no NULL: cuts well at N = 4 (score
    * 0.25).
    */
  private val Disjoint = (0 until 4).toList.map(i =>
    FileSpan(i, 100, Some(b(i * 100)), Some(b(i * 100 + 99)), mayHoldNulls = false)
  )

  /** Four files each spanning almost everything, with no NULL: never cuts well. */
  private val Wide = (0 until 4).toList.map(i =>
    FileSpan(i, 100, Some(b(i)), Some(b(1000 - i)), mayHoldNulls = false)
  )

  private def candidate(
      name: String,
      files: List[FileSpan],
      partition: Boolean = false,
      sortKey: Boolean = false,
      groupKey: Boolean = false
  ) = Candidate(
    CatalogColumn(name.hashCode.toLong, name, "int64"),
    Int64,
    files,
    partition,
    sortKey,
    groupKey
  )

  "ColumnChoice.choose" should "take a group key before a partition, a sort key or a better score" in {
    val out = ColumnChoice.choose(
      List(
        candidate("p", Disjoint, partition = true),
        candidate("s", Disjoint, sortKey = true),
        candidate("g", Disjoint, groupKey = true)
      ),
      4,
      1.5
    )
    out.map(c => (c.column.name, c.reason, c.fragments)) shouldBe Some(("g", "group_key", 4))
  }

  it should "take a partition column, then a sort key, then the best score" in {
    ColumnChoice
      .choose(
        List(candidate("s", Disjoint, sortKey = true), candidate("p", Disjoint, partition = true)),
        4,
        1.5
      )
      .map(c => (c.column.name, c.reason)) shouldBe Some(("p", "partition"))
    ColumnChoice
      .choose(List(candidate("x", Disjoint), candidate("s", Disjoint, sortKey = true)), 4, 1.5)
      .map(c => (c.column.name, c.reason)) shouldBe Some(("s", "sort_key"))
    ColumnChoice
      .choose(List(candidate("x", Disjoint)), 4, 1.5)
      .map(c => (c.column.name, c.reason)) shouldBe
      Some(("x", "best"))
  }

  it should "skip a column that does not cut well, a group key included" in {
    ColumnChoice
      .choose(List(candidate("g", Wide, groupKey = true), candidate("x", Disjoint)), 4, 1.5)
      .map(_.column.name) shouldBe Some("x")
    ColumnChoice.choose(List(candidate("w", Wide)), 4, 1.5) shouldBe None
  }

  it should "score only the first ten candidates" in {
    val many = List.fill(10)(candidate("w", Wide)) :+ candidate("x", Disjoint)
    ColumnChoice.choose(many, 4, 1.5) shouldBe None
  }

  it should "carry the bounds and the files of the chosen column" in {
    val out = ColumnChoice.choose(List(candidate("x", Disjoint)), 4, 1.5).get
    out.bounds.map(_.text) shouldBe Vector("100", "200", "300")
    out.files shouldBe Disjoint
    out.score shouldBe 0.25
  }
