package ai.starlake.quack.ondemand.ha

import cats.effect.{IO, Resource}
import com.typesafe.scalalogging.LazyLogging

import java.sql.Connection
import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.duration.DurationInt
import scala.util.control.NonFatal

/** Says so when another manager uses this control plane while HA is off (#593). Two such managers
  * work against each other: with local nodes, each one's reconcile takes the other's node for dead
  * and restarts it, and nothing at the default log level tells why queries fail.
  *
  * A manager holds a session advisory lock of its own key for as long as it runs. One that does not
  * get it tries again every tick, and calls `report` once the lock has been held for longer than
  * the server keeps a lost client's session ([[LockSession.releaseAfterSec]]). Until then the
  * holder may be an earlier manager still stopping, or a session whose host was lost, this
  * manager's own included, and neither is worth an error. The manager that remains gets the lock,
  * so a later one is reported too.
  *
  * It only reports. It never refuses a boot, and a control plane it cannot read or lock is left for
  * the next tick. Like the HA locks it needs a session of its own: a pooler in transaction mode
  * gives it none, and it then says nothing, or names a manager that is gone.
  */
final class SecondManagerWarning(
    jdbcUrl: String,
    user: String,
    password: String,
    session: LockSession,
    report: String => Unit,
    nowNanos: () => Long = () => System.nanoTime()
) extends LazyLogging:

  private val closed = new AtomicBoolean(false)

  // Written by the tick alone, but for `conn`, which `close` reads.
  @volatile private var conn: Option[Connection] = None
  private var held: Boolean                      = false
  private var refusedSince: Option[Long]         = None
  private var reported: Boolean                  = false

  /** One synchronous pass: connect when needed, then try the lock, or check that its session is
    * still there. Drops the connection on any failure.
    */
  def tickNow(): Unit =
    if !closed.get() then
      try
        val c = conn.getOrElse(connect())
        if held then ping(c)
        else if tryLock(c) then
          if reported then logger.info("the other manager on this control plane is gone")
          held = true
          refusedSince = None
          reported = false
        else refused()
      catch
        case NonFatal(t) =>
          logger.debug(s"second manager check failed: ${t.getMessage}")
          held = false
          refusedSince = None
          closeQuietly()

  private def refused(): Unit =
    val now   = nowNanos()
    val since = refusedSince.getOrElse(now)
    refusedSince = Some(since)
    if !reported && now - since > session.releaseAfterSec * 1_000_000_000L then
      reported = true
      report(SecondManagerWarning.Message)

  /** Ticks from the start of `use` to its end, which frees the lock. The end does not wait for a
    * tick in flight: an unreachable control plane would hold the shutdown.
    */
  def running: Resource[IO, Unit] =
    val ticks = (IO.blocking(tickNow()) *> IO.sleep(session.tickSec.seconds)).foreverM
    Resource
      .make(ticks.start)(fiber => fiber.cancel.start *> IO.blocking(close()))
      .map(_ => ())

  def close(): Unit =
    closed.set(true)
    closeQuietly()

  /** Visible for tests: the session this manager holds now. */
  private[ha] def connection: Option[Connection] = conn

  private def connect(): Connection =
    val c = session.open(
      jdbcUrl,
      user,
      password,
      SecondManagerWarning.ApplicationName,
      LockSession.Holder.Coordinator
    )
    conn = Some(c)
    c

  private def tryLock(c: Connection): Boolean =
    val st = c.prepareStatement("SELECT pg_try_advisory_lock(hashtext(?))")
    try
      st.setString(1, SecondManagerWarning.LockKey)
      val rs = st.executeQuery()
      rs.next() && rs.getBoolean(1)
    finally st.close()

  private def ping(c: Connection): Unit =
    val st = c.createStatement()
    try st.execute("SELECT 1")
    finally st.close()

  private def closeQuietly(): Unit =
    conn.foreach(c =>
      try c.close()
      catch case NonFatal(_) => ()
    )
    conn = None

object SecondManagerWarning:

  /** Seconds between two tries, from which [[LockSession]] derives every bound: a lock refused for
    * more than 40 s is reported. Not `QOD_LEADER_RETRY_SEC`, which only HA reads and checks.
    */
  val TickSec: Int = 5

  /** What `pg_stat_activity` shows for the session of each manager. */
  val ApplicationName: String = "qod-single-manager"

  private[ha] val LockKey = "qod-single-manager"

  val Message: String =
    "another manager is using this control plane, and HA is off. Two managers on one control plane " +
      "work against each other: with local nodes, each restarts the other's, and queries fail. " +
      "Stop one of them, or give each its own control-plane database. To run several managers on " +
      "purpose, use HA (Kubernetes or fleet)."
