package ai.starlake.quack.edge.adapter

import cats.effect.{Deferred, IO, Ref}
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.concurrent.duration.*

final class NodeInterruptSpec extends AnyFlatSpec with Matchers:

  "untilStopped" should "ask again while the node does not answer the first cancel" in:
    val (asked, ended) = (for
      asked   <- Ref[IO].of(0)
      stopped <- Deferred[IO, Unit]
      // As a node answers: the first cancel once the statement stopped, the next ones at once. Here
      // the first two are lost and the third stops it.
      cancel = asked.updateAndGet(_ + 1).flatMap {
        case 1 => stopped.get
        case 3 => stopped.complete(()).void
        case _ => IO.unit
      }
      ended <- NodeInterrupt.untilStopped(cancel).timeout(3.seconds).attempt
      n     <- asked.get
    yield (n, ended)).unsafeRunSync()
    ended shouldBe Right(())
    asked shouldBe 3

  it should "ask once when the node answers at once" in:
    val asked = (for
      asked <- Ref[IO].of(0)
      _     <- NodeInterrupt.untilStopped(asked.update(_ + 1))
      _     <- IO.sleep(NodeInterrupt.Every * 2)
      n     <- asked.get
    yield n).unsafeRunSync()
    asked shouldBe 1

  it should "go on waiting for the first answer when a later cancel fails" in:
    val answer = (for
      asked <- Ref[IO].of(0)
      cancel = asked.updateAndGet(_ + 1).flatMap {
        case 1 => IO.sleep(NodeInterrupt.Every * 3).as("stopped")
        case _ => IO.raiseError(new java.io.IOException("refused"))
      }
      answer <- NodeInterrupt.untilStopped(cancel)
    yield answer).timeout(3.seconds).unsafeRunSync()
    answer shouldBe "stopped"

  "around" should "let a cancel under way end when the call answers before the statement stopped" in:
    val (answer, stopped) = (for
      stop    <- Deferred[IO, Unit]
      sent    <- Deferred[IO, Unit]
      stopped <- Ref[IO].of(false)
      cancel = sent.complete(()) *> IO.sleep(300.millis) *> stopped.set(true)
      answer <- NodeInterrupt.around(stop, cancel)(stop.complete(()) *> sent.get.as("answer"))
      s      <- stopped.get
    yield (answer, s)).timeout(3.seconds).unsafeRunSync()
    answer shouldBe "answer"
    stopped shouldBe true
