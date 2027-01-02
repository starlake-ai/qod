package ai.starlake.quack.edge.quack

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class OwedCommitSpec extends AnyFlatSpec with Matchers:

  "OwedCommit" should "be committed once its COMMIT succeeded, not once it was taken" in:
    val commit = new OwedCommit(stamped = true)
    commit.underWay shouldBe false
    commit.take() shouldBe true
    commit.committedAtEnd shouldBe false
    commit.underWay shouldBe true
    commit.tryDisarm() shouldBe false
    commit.succeeded()
    commit.committedAtEnd shouldBe true
    commit.underWay shouldBe true
    commit.ended()
    commit.underWay shouldBe false
    commit.tryDisarm() shouldBe false
