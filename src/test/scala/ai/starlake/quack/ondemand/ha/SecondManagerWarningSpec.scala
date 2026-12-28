package ai.starlake.quack.ondemand.ha

import ai.starlake.quack.ondemand.state.testkit.{StallProxy, TestPostgres}
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.sql.DriverManager
import scala.collection.mutable.ListBuffer
import scala.concurrent.duration.*

class SecondManagerWarningSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll:

  import TestPostgres.{pgHost, pgPass, pgPort, pgUser}

  // An advisory lock belongs to one database: a database of its own keeps other suites out.
  private val db      = s"second_manager_${System.nanoTime()}"
  private val session = LockSession(1)

  override def beforeAll(): Unit =
    if TestPostgres.reachable then TestPostgres.psql("postgres", s"CREATE DATABASE $db")

  override def afterAll(): Unit =
    if TestPostgres.reachable then TestPostgres.dropDatabase(db)

  private def requirePg(): Unit =
    if !TestPostgres.reachable then
      cancel(s"local Postgres not reachable at $pgHost:$pgPort (SL_TEST_PG_* envs); skipping")

  /** A manager of the test, on a clock the test moves. */
  private class Manager(url: String = TestPostgres.dbUrl(db)):
    var now: Long = 0L
    val said      = ListBuffer.empty[String]
    val warning   =
      new SecondManagerWarning(url, pgUser, pgPass, session, said += _, nowNanos = () => now)

    def tickAfter(seconds: Int): Unit =
      now += seconds * 1_000_000_000L
      warning.tickNow()

  private def withManagers[A](managers: Manager*)(body: => A): A =
    try body
    finally managers.foreach(_.warning.close())

  /** Ticks `m` until it holds the lock, which Postgres frees once the holder's session ended. */
  private def tickUntilHeld(m: Manager): Unit =
    val deadline = System.nanoTime() + 10.seconds.toNanos
    def held     = locksHeldBy(m) == 1
    while !held && System.nanoTime() < deadline do
      m.warning.tickNow()
      Thread.sleep(50)
    held shouldBe true

  /** Advisory locks the session of `m` holds, as the server sees it. */
  private def locksHeldBy(m: Manager): Int =
    m.warning.connection.fold(0) { c =>
      val rs = c
        .createStatement()
        .executeQuery(
          "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND granted " +
            "AND pid = pg_backend_pid()"
        )
      rs.next()
      rs.getInt(1)
    }

  "SecondManagerWarning" should "say so once when another manager stays on the control plane" in {
    requirePg()
    val first  = new Manager
    val second = new Manager
    withManagers(first, second) {
      first.warning.tickNow()
      second.warning.tickNow()
      second.tickAfter(session.releaseAfterSec)
      second.said shouldBe empty
      second.tickAfter(1)
      second.tickAfter(3600)
      second.said.toList shouldBe List(SecondManagerWarning.Message)
      first.tickAfter(3600)
      first.said shouldBe empty
    }
  }

  it should "say nothing when the earlier manager stops while the new one starts" in {
    requirePg()
    val old   = new Manager
    val fresh = new Manager
    withManagers(old, fresh) {
      old.warning.tickNow()
      fresh.warning.tickNow()
      fresh.tickAfter(session.releaseAfterSec)
      old.warning.close()
      tickUntilHeld(fresh)
      fresh.tickAfter(3600)
      fresh.said shouldBe empty
    }
  }

  it should "report a later manager too, once the one it reported is gone" in {
    requirePg()
    val first  = new Manager
    val second = new Manager
    val third  = new Manager
    withManagers(first, second, third) {
      first.warning.tickNow()
      second.warning.tickNow()
      second.tickAfter(session.releaseAfterSec + 1)
      second.said should have size 1
      first.warning.close()
      tickUntilHeld(second)
      third.warning.tickNow()
      third.tickAfter(session.releaseAfterSec + 1)
      third.said should have size 1
      second.said should have size 1
    }
  }

  it should "take the lock again after its session ended, without a word" in {
    requirePg()
    val m = new Manager
    withManagers(m) {
      m.warning.tickNow()
      val pid = m.warning.connection.get
        .unwrap(classOf[org.postgresql.PGConnection])
        .getBackendPID
      val admin = DriverManager.getConnection(TestPostgres.adminUrl, pgUser, pgPass)
      try admin.createStatement().execute(s"SELECT pg_terminate_backend($pid)")
      finally admin.close()
      m.tickAfter(1) // finds the session gone, and drops it
      m.warning.connection shouldBe None
      tickUntilHeld(m)
      m.tickAfter(3600)
      m.said shouldBe empty
    }
  }

  it should "leave a control plane that does not answer for the next tick" in {
    requirePg()
    val proxy = new StallProxy(pgHost, pgPort.toInt)
    val m     = new Manager(proxy.url(db))
    try
      withManagers(m) {
        m.warning.tickNow()
        locksHeldBy(m) shouldBe 1
        proxy.stall()
        m.tickAfter(1)
        m.warning.connection shouldBe None
        m.tickAfter(3600)
        m.said shouldBe empty
      }
    finally proxy.close()
  }

  it should "tick while it is used, and free the lock at the end" in {
    requirePg()
    val m     = new Manager
    val after = new Manager
    withManagers(after) {
      m.warning.running
        .use(_ => IO.sleep(100.millis).whileM_(IO(m.warning.connection.isEmpty)))
        .timeout(20.seconds)
        .unsafeRunSync()
      tickUntilHeld(after)
    }
  }
