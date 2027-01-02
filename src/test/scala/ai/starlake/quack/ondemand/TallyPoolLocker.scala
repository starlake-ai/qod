package ai.starlake.quack.ondemand

import ai.starlake.quack.model.PoolKey
import ai.starlake.quack.ondemand.ha.PoolLocker
import cats.effect.IO

import java.util.concurrent.atomic.AtomicInteger
import scala.collection.concurrent.TrieMap

/** The in-process pool lock, counting per pool the times it was taken. */
final class TallyPoolLocker extends PoolLocker:
  private val inner = PoolLocker.inProcess()
  private val taken = TrieMap.empty[PoolKey, AtomicInteger]

  private def tally(key: PoolKey): IO[Unit] =
    IO(taken.getOrElseUpdate(key, new AtomicInteger(0)).incrementAndGet()).void

  def withLock[A](key: PoolKey)(io: IO[A]): IO[A] = inner.withLock(key)(tally(key) *> io)

  override def tryWithLock[A](key: PoolKey)(io: IO[A]): IO[Option[A]] =
    inner.tryWithLock(key)(tally(key) *> io)

  /** The times `key`'s lock was taken. */
  def of(key: PoolKey): Int = taken.get(key).fold(0)(_.get)
