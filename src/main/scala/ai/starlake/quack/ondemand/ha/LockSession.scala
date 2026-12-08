package ai.starlake.quack.ondemand.ha

import java.sql.{Connection, DriverManager}
import java.util.Properties

/** How the manager opens its advisory-lock sessions on the control plane, and every bound they
  * carry, all derived from the HA tick, `QOD_LEADER_RETRY_SEC` (#407). Two kinds of sessions hold
  * such locks: the [[HaCoordinator]]'s one connection (the leader lock and the LISTENs) and
  * [[PgPoolLocker]]'s, one per pool mutation. A session advisory lock lasts as long as its session,
  * so each end of the connection bounds how long it trusts the other:
  *
  *   - The server ends the session of a client it lost [[releaseAfterSec]] after it last heard from
  *     it, which frees the session's locks. Postgres learns that a client vanished (its host lost,
  *     the network cut) only from TCP: from keepalives while it has nothing to send, which Linux
  *     starts after two idle hours and gives up on 11 minutes later, and from retransmissions while
  *     it has, such as a NOTIFY to a LISTENing session, which Linux gives up on after about 15
  *     minutes. [[open]] sets the session's own `tcp_keepalives_idle`, `tcp_keepalives_interval`,
  *     `tcp_keepalives_count` and `tcp_user_timeout`, which bound both. A client that is up and
  *     reachable answers the keepalives, so a long pool mutation keeps its lock.
  *   - The client waits at most [[socketTimeoutSec]] for an answer (pgjdbc's `socketTimeout`,
  *     unbounded by default), then the statement fails and the caller drops the connection, so a
  *     tick whose answer was lost demotes instead of waiting for ever. A pool lock's wait, which
  *     lasts as long as another replica's mutation, is a series of waits of [[lockWaitSliceMs]].
  *   - A leader claims its lock for [[leaseSec]] after it sent the last round trip that found the
  *     lock held, whatever its tick is blocked on ([[HaCoordinator.leaderTerm]]).
  *
  * The lease ends before the server can free the lock, as the server counts from when it last heard
  * from the leader, which is after that send: a replica stops leading at least four ticks before
  * another can win the lock. The settings are the session's own (`SET`, not the `options` startup
  * parameter, which connection poolers refuse). A server that cannot set `tcp_user_timeout` (it
  * needs Linux) reads it as 0 and still ends the session through the keepalives, after the same
  * time, while it has nothing to send.
  */
final case class LockSession(tickSec: Int):
  LockSession.tickSecRefusal(tickSec).foreach(r => throw new IllegalArgumentException(r))

  /** pgjdbc's `socketTimeout`, `connectTimeout` and `loginTimeout`: three ticks. */
  val socketTimeoutSec: Int = 3 * tickSec

  /** How long after the send of its last confirmed round trip a leader still claims its lock: the
    * tick plus the socket timeout, the longest a healthy tick takes to confirm it again.
    */
  val leaseSec: Int = tickSec + socketTimeoutSec

  val keepaliveIdleSec: Int     = 4 * tickSec
  val keepaliveIntervalSec: Int = tickSec
  val keepaliveCount: Int       = 4

  /** How long after it last heard from a client the server ends its session: eight ticks. */
  val releaseAfterSec: Int = keepaliveIdleSec + keepaliveIntervalSec * keepaliveCount

  /** `tcp_user_timeout`: the same bound while the server has unacknowledged data in flight. On
    * Linux it also replaces the keepalive count, and agrees with it.
    */
  val tcpUserTimeoutMs: Int = releaseAfterSec * 1000

  /** `lock_timeout` of one wait for a pool lock: one tick, well inside the socket timeout. */
  val lockWaitSliceMs: Int = tickSec * 1000

  /** The session settings [[open]] applies, in order. */
  val sessionSettings: List[(String, Int)] = List(
    "tcp_keepalives_idle"     -> keepaliveIdleSec,
    "tcp_keepalives_interval" -> keepaliveIntervalSec,
    "tcp_keepalives_count"    -> keepaliveCount,
    "tcp_user_timeout"        -> tcpUserTimeoutMs
  )

  /** pgjdbc's properties: the login, a bound on the connect, the login and every wait for an
    * answer, TCP keepalive on the client's socket (at the OS's timers: pgjdbc sets none), and the
    * name `pg_stat_activity` shows.
    */
  def properties(user: String, password: String, applicationName: String): Properties =
    val props = new Properties()
    props.setProperty("user", user)
    props.setProperty("password", password)
    props.setProperty("ApplicationName", applicationName)
    props.setProperty("connectTimeout", socketTimeoutSec.toString)
    props.setProperty("loginTimeout", socketTimeoutSec.toString)
    props.setProperty("socketTimeout", socketTimeoutSec.toString)
    props.setProperty("tcpKeepAlive", "true")
    props

  /** A connection with [[properties]] whose session has [[sessionSettings]]; closed when a setting
    * fails.
    */
  def open(jdbcUrl: String, user: String, password: String, applicationName: String): Connection =
    val c = DriverManager.getConnection(jdbcUrl, properties(user, password, applicationName))
    try
      val st = c.createStatement()
      try sessionSettings.foreach((name, value) => st.execute(s"SET $name = $value"))
      finally st.close()
      c
    catch
      case t: Throwable =>
        try c.close()
        catch case _: Throwable => ()
        throw t

object LockSession:

  /** The longest HA tick: the server then frees a lost replica's locks after eight minutes. */
  val MaxTickSec: Int = 60

  Class.forName("org.postgresql.Driver")

  /** Why `tickSec` cannot be the HA tick, None when it can. */
  def tickSecRefusal(tickSec: Int): Option[String] =
    Option.when(tickSec < 1 || tickSec > MaxTickSec)(
      s"QOD_LEADER_RETRY_SEC (quack-on-demand.ha.leaderRetrySec) is $tickSec: it must be 1 to " +
        s"$MaxTickSec seconds, as the HA lock sessions' timeouts are multiples of it"
    )
