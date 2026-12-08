package ai.starlake.quack.ondemand.ha

import ai.starlake.quack.ondemand.state.testkit.TestPostgres
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.sql.{Connection, DriverManager}

class LockSessionSpec extends AnyFlatSpec with Matchers:

  import TestPostgres.{pgHost, pgPass, pgPort, pgUser}
  private val url = s"jdbc:postgresql://$pgHost:$pgPort/postgres"

  "LockSession" should "derive every bound from the HA tick" in {
    val s = LockSession(3)
    s.socketTimeoutSec shouldBe 9
    s.leaseSec shouldBe 12
    (s.keepaliveIdleSec, s.keepaliveIntervalSec, s.keepaliveCount) shouldBe (12, 3, 4)
    s.releaseAfterSec shouldBe 24
    s.tcpUserTimeoutMs shouldBe 24000
    s.lockWaitSliceMs shouldBe 3000
  }

  it should "stop a leader's claim before the server can free its lock, at every tick it takes" in
    (1 to LockSession.MaxTickSec).foreach { tick =>
      val s = LockSession(tick)
      withClue(s"tick $tick: ") {
        // A healthy tick confirms the lock again within the lease.
        s.leaseSec should be >= tick + s.socketTimeoutSec
        // The lease ends before the server ends a lost leader's session, both paths alike.
        s.leaseSec should be < s.releaseAfterSec
        s.tcpUserTimeoutMs shouldBe s.releaseAfterSec * 1000
        // A pool lock's wait answers well inside the socket timeout.
        s.lockWaitSliceMs should be < s.socketTimeoutSec * 1000
      }
    }

  it should "refuse a tick outside 1 to 60 seconds, naming the setting" in {
    List(-1, 0, 61).foreach { tick =>
      LockSession.tickSecRefusal(tick).getOrElse(fail(s"tick $tick accepted")) should include(
        "QOD_LEADER_RETRY_SEC"
      )
      an[IllegalArgumentException] should be thrownBy LockSession(tick)
    }
    List(1, 3, 60).foreach(tick => LockSession.tickSecRefusal(tick) shouldBe None)
  }

  it should "give pgjdbc a bound on every wait and TCP keepalive" in {
    val p = LockSession(3).properties("u", "p", "qod-test")
    p.getProperty("socketTimeout") shouldBe "9"
    p.getProperty("connectTimeout") shouldBe "9"
    p.getProperty("loginTimeout") shouldBe "9"
    p.getProperty("tcpKeepAlive") shouldBe "true"
    p.getProperty("ApplicationName") shouldBe "qod-test"
    (p.getProperty("user"), p.getProperty("password")) shouldBe ("u", "p")
  }

  it should "open a session the server ends a few ticks after it loses the client" in {
    TestPostgres.ensureReachable()
    val s = LockSession(3)
    val c = s.open(url, pgUser, pgPass, "qod-lock-session-spec")
    try
      LockSessionSpec.serverEnds(c) shouldBe LockSessionSpec.expected(s)
      c.getNetworkTimeout shouldBe 9000
    finally c.close()
  }

object LockSessionSpec:

  private def setting(c: Connection, name: String): String =
    val st = c.createStatement()
    try
      val rs = st.executeQuery(s"SELECT current_setting('$name')")
      rs.next()
      rs.getString(1)
    finally st.close()

  /** The keepalive settings of `c`'s session, as the server applies them to its socket. */
  def serverEnds(c: Connection): Map[String, String] =
    List(
      "tcp_keepalives_idle",
      "tcp_keepalives_interval",
      "tcp_keepalives_count",
      "tcp_user_timeout"
    )
      .map(n => n -> setting(c, n))
      .toMap

  /** Whether the test server can set `tcp_user_timeout` (Linux): elsewhere it reads 0. */
  private lazy val serverSetsUserTimeout: Boolean =
    import TestPostgres.{pgHost, pgPass, pgPort, pgUser}
    val c =
      DriverManager.getConnection(s"jdbc:postgresql://$pgHost:$pgPort/postgres", pgUser, pgPass)
    try
      c.createStatement().execute("SET tcp_user_timeout = 1000")
      setting(c, "tcp_user_timeout") == "1000"
    finally c.close()

  /** What [[serverEnds]] reads on a session `s` opened. */
  def expected(s: LockSession): Map[String, String] =
    Map(
      "tcp_keepalives_idle"     -> s.keepaliveIdleSec.toString,
      "tcp_keepalives_interval" -> s.keepaliveIntervalSec.toString,
      "tcp_keepalives_count"    -> s.keepaliveCount.toString,
      "tcp_user_timeout" -> (if serverSetsUserTimeout then s.tcpUserTimeoutMs else 0).toString
    )
