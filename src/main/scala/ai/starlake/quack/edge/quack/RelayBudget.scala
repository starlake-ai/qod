package ai.starlake.quack.edge.quack

import cats.effect.{IO, Resource, SyncIO}
import cats.effect.std.Semaphore

/** The bytes split runs may hold in relayed batches at once on this replica (plan E, decision 28).
  * A FETCH answer is held whole until the coordinator answered its SEND_DATA, and a node's batch
  * targets 32 MiB, so each relay step takes one of `steps` steps of [[RelayBudget.StepBytes]] first
  * and gives it back after; an `OutOfMemoryError` is fatal to the manager. The wait is cancelable:
  * a run that waits is slower, never refused. It counts steps, not bytes: a batch past the target
  * is held whole all the same, and a step taken before a FETCH is held through the fragment's
  * compute until its batch comes (decision 28's costs).
  */
final class RelayBudget private (val steps: Long, slots: Semaphore[IO]):

  /** One relay step's share, held while the Resource is used. */
  def step: Resource[IO, Unit] =
    Resource.makeFull[IO, Unit](poll => poll(slots.acquire))(_ => slots.release)

  /** The steps no relay holds now. */
  def available: IO[Long] = slots.available

object RelayBudget:

  /** One step: twice a node's FETCH batch target (`quack_settings.hpp`), so a batch and the JDK
    * publisher's copy of it fit one.
    */
  val StepBytes: Long = 64L << 20

  /** The steps `bytes` hold, at least one. */
  def stepsFor(bytes: Long): Long = math.max(1L, bytes / StepBytes)

  def apply(bytes: Long): RelayBudget =
    val steps = stepsFor(bytes)
    new RelayBudget(steps, Semaphore.in[SyncIO, IO](steps).unsafeRunSync())

  /** A fifth of the heap, as `ConnectionBudget` shares it: one budget for the process, by
    * construction (decision 28).
    */
  lazy val default: RelayBudget = apply(Runtime.getRuntime.maxMemory() / 5)
