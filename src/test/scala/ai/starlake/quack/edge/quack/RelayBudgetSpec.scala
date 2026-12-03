package ai.starlake.quack.edge.quack

import cats.effect.IO
import cats.effect.unsafe.implicits.global
import cats.syntax.all.*
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.concurrent.duration.*

class RelayBudgetSpec extends AnyFlatSpec with Matchers:

  "RelayBudget.stepsFor" should "give one step per StepBytes, and at least one" in {
    RelayBudget.stepsFor(0L) shouldBe 1L
    RelayBudget.stepsFor(RelayBudget.StepBytes - 1) shouldBe 1L
    RelayBudget.stepsFor(3 * RelayBudget.StepBytes + 5) shouldBe 3L
  }

  "a relay budget" should "hold a step while every step is taken, and let it go once one is given back" in {
    val budget = RelayBudget(2 * RelayBudget.StepBytes)
    budget.steps shouldBe 2L
    val held = (budget.step, budget.step).tupled.use { _ =>
      for
        third <- budget.step.use_.timeout(200.millis).attempt
        left  <- budget.available
      yield (third.isLeft, left)
    }
    held.unsafeRunSync() shouldBe (true, 0L)
    budget.available.unsafeRunSync() shouldBe 2L
    budget.step.use_.timeout(1.second).unsafeRunSync()
  }
