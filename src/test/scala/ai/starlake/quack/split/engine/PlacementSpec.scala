package ai.starlake.quack.split.engine

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** Where rows are, as operators carry it: through bare column copies, across an inner join's equal
  * columns, and when two inputs meet in one task.
  */
class PlacementSpec extends AnyFlatSpec with Matchers:
  import Placement.*

  "Placement.carry" should "follow bare copies and drop columns the output leaves" in:
    carry(Hash(List(HashKey(Set(1), "BIGINT"))), Set(5), List(1 -> 5)) shouldBe
      Hash(List(HashKey(Set(5), "BIGINT")))
    carry(Range(0, Set(1, 2)), Set(2), Nil) shouldBe Range(0, Set(2))

  it should "lose a placement whose key leaves the output" in:
    carry(Hash(List(HashKey(Set(1), "BIGINT"))), Set(2), Nil) shouldBe Opaque
    carry(Range(0, Set(1)), Set(2), Nil) shouldBe Opaque

  "Placement.joined" should "add the other side of a plain pair, not of a cast one" in:
    val plain = KeyPair(1, None, 7, None, "BIGINT")
    val cast  = KeyPair(2, Some("BIGINT"), 8, None, "BIGINT")
    joined(Range(0, Set(1, 2)), List(plain, cast)) shouldBe Range(0, Set(1, 2, 7))

  "Placement.colocated" should "match hash keys pair by pair, hashed alike" in:
    val pairs = List(KeyPair(1, None, 7, None, "BIGINT"))
    colocated(
      Hash(List(HashKey(Set(1), "BIGINT"))),
      Hash(List(HashKey(Set(7), "BIGINT"))),
      pairs
    ) shouldBe true
    colocated(
      Hash(List(HashKey(Set(1), "BIGINT"))),
      Hash(List(HashKey(Set(7), "VARCHAR"))),
      pairs
    ) shouldBe false
    colocated(
      Hash(List(HashKey(Set(1), "BIGINT"))),
      Hash(List(HashKey(Set(9), "BIGINT"))),
      pairs
    ) shouldBe false

  it should "match ranges of one family on a plain pair only" in:
    colocated(
      Range(3, Set(1)),
      Range(3, Set(7)),
      List(KeyPair(1, None, 7, None, "BIGINT"))
    ) shouldBe true
    colocated(
      Range(3, Set(1)),
      Range(4, Set(7)),
      List(KeyPair(1, None, 7, None, "BIGINT"))
    ) shouldBe false
    colocated(
      Range(3, Set(1)),
      Range(3, Set(7)),
      List(KeyPair(1, Some("HUGEINT"), 7, None, "HUGEINT"))
    ) shouldBe
      false
    colocated(Opaque, Opaque, List(KeyPair(1, None, 7, None, "BIGINT"))) shouldBe false

  "Placement.matchingPairs" should "find the pairs a hash placement's keys are one side of" in:
    val pairs = List(KeyPair(1, None, 7, None, "BIGINT"), KeyPair(2, None, 8, None, "BIGINT"))
    matchingPairs(Hash(List(HashKey(Set(2), "BIGINT"))), pairs, leftSide = true) shouldBe Some(
      List(pairs(1))
    )
    matchingPairs(Hash(List(HashKey(Set(8), "BIGINT"))), pairs, leftSide = false) shouldBe Some(
      List(pairs(1))
    )
    matchingPairs(Hash(List(HashKey(Set(3), "BIGINT"))), pairs, leftSide = true) shouldBe None

  "Placement.hashable" should "refuse a collated type" in:
    hashable("VARCHAR") shouldBe true
    hashable("VARCHAR COLLATE NOCASE") shouldBe false
