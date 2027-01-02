package ai.starlake.quack.boot

import ai.starlake.quack.HibernationConfig
import ai.starlake.quack.model.PoolKey
import ai.starlake.quack.ondemand.hibernate.HibernationView
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant
import scala.concurrent.duration.DurationInt

class HibernationWiringSpec extends AnyFlatSpec with Matchers:
  private val poolKey       = PoolKey("t", "db", "p")
  private val cfg           = HibernationConfig()
  private val now           = Instant.parse("2026-09-03T12:00:00Z")
  private def idleView      = HibernationView(poolKey, false, false, 1, 30.minutes)
  private def staleActivity = Map(poolKey -> now.minusSeconds(31 * 60))

  private def wiring(
      leader: Boolean,
      suspend: PoolKey => IO[Either[String, Unit]],
      onFlush: () => Unit = () => ()
  ) =
    new HibernationWiring(
      cfg,
      views = () => List(idleView),
      activityByKey = () => staleActivity,
      flushLocal = onFlush,
      purge = () => (),
      suspend = suspend,
      isLeader = () => leader,
      now = () => now
    )

  "sweep" should "flush local activity on every replica but only suspend as leader" in:
    var flushed   = 0
    var suspended = 0
    val w         =
      wiring(leader = false, suspend = _ => IO { suspended += 1; Right(()) }, () => flushed += 1)
    w.sweep().unsafeRunSync()
    flushed shouldBe 1
    suspended shouldBe 0

  it should "suspend an idle pool as leader" in:
    var suspended = List.empty[PoolKey]
    val w = wiring(leader = true, suspend = k => IO { suspended = suspended :+ k; Right(()) })
    w.sweep().unsafeRunSync()
    suspended shouldBe List(poolKey)

  it should "retry a failed suspend on the next sweep" in:
    var calls = 0
    val w     = wiring(leader = true, suspend = _ => IO { calls += 1; Left("boom") })
    w.sweep().unsafeRunSync()
    w.sweep().unsafeRunSync()
    calls shouldBe 2

  it should "retry a pool its suspend found busy on the next sweep, as a skip, not a failure" in:
    import ai.starlake.quack.ondemand.runtime.testkit.LogCapture
    var calls = 0
    val w     = wiring(
      leader = true,
      suspend = k =>
        IO(calls += 1) *> IO.defer {
          if calls == 1 then
            IO.raiseError(new ai.starlake.quack.ondemand.PoolSupervisor.PoolBusy(k, "test"))
          else IO.pure(Right(()))
        }
    )
    val (_, events) =
      LogCapture.logged(classOf[HibernationWiring].getName)(w.sweep().unsafeRunSync())
    // A failed suspend warns; a busy pool is only noted.
    events.filter(_.getLevel == ch.qos.logback.classic.Level.WARN) shouldBe empty
    events.map(_.getFormattedMessage).exists(_.contains("is busy")) shouldBe true
    w.sweep().unsafeRunSync()
    calls shouldBe 2

  it should "warn when a suspend throws for any other reason" in:
    import ai.starlake.quack.ondemand.runtime.testkit.LogCapture
    val w = wiring(leader = true, suspend = _ => IO.raiseError(new RuntimeException("boom")))
    val (_, events) =
      LogCapture.logged(classOf[HibernationWiring].getName)(w.sweep().unsafeRunSync())
    events.exists(_.getLevel == ch.qos.logback.classic.Level.WARN) shouldBe true

  it should "drop a suspended pool's first-seen baseline" in:
    // Never-active pool: first sweep baselines, a later sweep suspends and clears.
    var t         = now
    var suspended = 0
    val w         = new HibernationWiring(
      cfg,
      views = () => List(idleView),
      activityByKey = () => Map.empty,
      flushLocal = () => (),
      purge = () => (),
      suspend = _ => IO { suspended += 1; Right(()) },
      isLeader = () => true,
      now = () => t
    )
    w.sweep().unsafeRunSync()
    suspended shouldBe 0
    w.firstSeenForTest shouldBe Map(poolKey -> now)
    t = now.plusSeconds(31 * 60)
    w.sweep().unsafeRunSync()
    suspended shouldBe 1
    w.firstSeenForTest shouldBe empty

  it should "suspend several pools side by side, at most MaxInParallel at a time" in:
    val keys     = (1 to 10).map(i => PoolKey("t", "db", s"p$i")).toList
    val inFlight = new java.util.concurrent.atomic.AtomicInteger(0)
    val most     = new java.util.concurrent.atomic.AtomicInteger(0)
    // Never active: the first sweep only sees them, the next one finds them idle.
    @volatile var clock = now
    val w               = new HibernationWiring(
      cfg,
      views = () => keys.map(k => idleView.copy(key = k)),
      activityByKey = () => Map.empty,
      flushLocal = () => (),
      purge = () => (),
      suspend = k =>
        IO(most.accumulateAndGet(inFlight.incrementAndGet(), math.max)) *>
          IO.sleep(300.millis) *> IO(inFlight.decrementAndGet()) *>
          IO.pure(if k.pool == "p1" then Left("boom") else Right(())),
      isLeader = () => true,
      now = () => clock
    )
    w.sweep().unsafeRunSync()
    w.firstSeenForTest.keySet shouldBe keys.toSet
    clock = now.plusSeconds(31 * 60)
    w.sweep().unsafeRunSync()
    most.get shouldBe ai.starlake.quack.ondemand.PoolSupervisor.MaxInParallel
    // Only the pool whose suspend failed stays a running candidate.
    w.firstSeenForTest.keySet shouldBe Set(keys.head)

object HibernationWiringSupportSpec

class HibernationIdleForSpec extends AnyFlatSpec with Matchers:
  "idleFor" should "treat 0 as an explicit opt-out even with a manager-wide default" in:
    HibernationWiringSupport.idleFor(Some(0), HibernationConfig(defaultIdleMinutes = 30)) shouldBe
      None

  it should "floor a per-pool window at 5 minutes" in:
    HibernationWiringSupport.idleFor(Some(60), HibernationConfig()) shouldBe Some(300.seconds)

  it should "fall back to the manager-wide default when unset" in:
    HibernationWiringSupport.idleFor(None, HibernationConfig(defaultIdleMinutes = 30)) shouldBe
      Some(30.minutes)

  it should "yield no participant when unset and no default" in:
    HibernationWiringSupport.idleFor(None, HibernationConfig()) shouldBe None

  it should "floor the manager-wide default at 5 minutes" in:
    HibernationWiringSupport.idleFor(None, HibernationConfig(defaultIdleMinutes = 1)) shouldBe
      Some(5.minutes)
