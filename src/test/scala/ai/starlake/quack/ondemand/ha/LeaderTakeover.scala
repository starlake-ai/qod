package ai.starlake.quack.ondemand.ha

import scala.concurrent.duration.*

/** How a spec checks that a manager which gave up the leader lock left it to another replica. */
object LeaderTakeover:

  /** Under the eight ticks (8 s at the specs' one-second tick) after which the server ends a silent
    * session by itself ([[LockSession.heartbeatDeadlineSec]]): past them a replica leads even when
    * the lock was never released.
    */
  private val Bound: FiniteDuration = 4.seconds

  /** Ticks `replica` until it leads, for at most [[Bound]], and answers whether it does. One tick
    * is not enough: `close()` returns once the client's end is closed, and Postgres frees the
    * session's lock a moment later, when its backend ends.
    */
  def leads(replica: HaCoordinator): Boolean =
    val deadline = System.nanoTime() + Bound.toNanos
    replica.tickNow()
    while !replica.isLeader && System.nanoTime() < deadline do
      Thread.sleep(50)
      replica.tickNow()
    replica.isLeader
