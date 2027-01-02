package ai.starlake.quack.edge.adapter

import cats.effect.IO
import cats.effect.kernel.DeferredSource

import scala.concurrent.duration.*

/** How a node call is interrupted: by the node, never by cancelling the call. Every statement the
  * router sends hands its call an interrupt, which a kill or the statement's deadline completes
  * ([[ai.starlake.quack.edge.ActiveStatementRegistry]], GHSA-5px6-7m8w-p99q), and an engine run's
  * final stage one its run completes at a kill or at the run's deadline
  * ([[ai.starlake.quack.split.engine.EngineRunner]]); a call cancelled while its statement runs
  * interrupts it the same way ([[QuackHttpClient]]). A call given one keeps its statement unsent
  * when the interrupt completed before it left; once it left, the call has the node interrupt it (a
  * CANCEL_REQUEST on the call's own connection, which a node answers while the statement's request
  * waits, decision 10) and still ends with the node's own answer, so an answer arriving meanwhile
  * is the caller's to close and the node is never left running the statement.
  */
object NodeInterrupt:

  /** How often a call whose interrupt completed asks its node again, while the call lasts: a cancel
    * that reaches the node before the statement began finds nothing to stop.
    */
  val Every: FiniteDuration = 200.millis

  /** The bound on one stop: a cancel, and the ones that follow it ([[untilStopped]]). */
  val Within: FiniteDuration = 2.seconds

  /** What a call answers when its interrupt completed before the statement left: nothing sent. */
  val Unsent = "the statement was interrupted before it was sent"

  /** `call`, during which `cancel` goes to the node once `interrupt` completes, and again every
    * [[Every]] until `call` ends. `cancel` must be bounded and never fail; `call` is neither
    * cancelled nor changed: it ends with the node's answer, once a `cancel` under way has ended, as
    * a node can answer the statement's request before the statement stopped.
    */
  def around[A](interrupt: DeferredSource[IO, Unit], cancel: IO[Unit])(call: IO[A]): IO[A] =
    (interrupt.get *> (cancel.uncancelable *> IO.sleep(Every)).foreverM).background.surround(call)

  /** `cancel`, one CANCEL_REQUEST, and another every [[Every]] until the first is answered, with
    * its answer. A node answers a connection's first cancel once the statement stopped and the next
    * ones at once, so while the first waits, the interrupt may have been lost: DuckDB drops one
    * that lands as a COMMIT in the statement's own request ends. What becomes of the next ones does
    * not matter. The caller bounds it, and runs nothing more on the connection, which a late cancel
    * would interrupt.
    */
  def untilStopped[A](cancel: IO[A]): IO[A] =
    IO.race(cancel, (IO.sleep(Every) *> cancel.attempt).foreverM).map(_.merge)

  /** Logged, once per connection, when a node answered no cancel within the bound: it may still run
    * the statement, which nothing in QoD can stop once its connection is gone.
    */
  def notStopped(node: String, connectionId: String, within: FiniteDuration): String =
    s"node $node did not confirm within ${within.toSeconds} s that it stopped a statement " +
      s"(connection ${connectionId.take(8)}): if its CPU stays busy, restart it"

  /** An interrupt that completes once `a` or `b` does: a caller's interrupt and the call's own
    * cancel ([[QuackHttpClient]]), so either has the node interrupt the statement.
    */
  def either(a: DeferredSource[IO, Unit], b: DeferredSource[IO, Unit]): DeferredSource[IO, Unit] =
    new DeferredSource[IO, Unit]:
      def get: IO[Unit]            = IO.race(a.get, b.get).void
      def tryGet: IO[Option[Unit]] = a.tryGet.flatMap(_.fold(b.tryGet)(done => IO.pure(Some(done))))
