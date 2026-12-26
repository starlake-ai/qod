package ai.starlake.quack.security

import ai.starlake.quack.edge.ConnectionContext
import ai.starlake.quack.edge.adapter.TestArrow
import ai.starlake.quack.edge.admin.AdminStatementExecutor
import ai.starlake.quack.edge.meta.MetadataFilterRewriter
import ai.starlake.quack.edge.policy.ProtectedWriteGuard
import ai.starlake.quack.ondemand.auth.{PatPrincipal, PatRecheck, SessionScope, TokenRestriction}
import ai.starlake.quack.ondemand.SupervisorError
import ai.starlake.quack.ondemand.state.RbacUser
import cats.effect.IO
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.sql.{Connection, DriverManager, SQLException}
import java.time.Instant
import java.util.Properties
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}

/** A tenant user's personal access token on the FlightSQL wire, through the real edge. */
class FlightPatSpec extends AnyFlatSpec with Matchers:

  private val Token = "qod_pat_flight_spec"

  /** What the token reads return, how many there were, and the lease clock: set per test. */
  private final class TokenState:
    val answer                   = new AtomicReference[PatRecheck](PatRecheck.Live(None))
    val reads                    = new AtomicInteger(0)
    val now                      = new AtomicReference[Instant](Instant.now())
    def advance(sec: Long): Unit =
      now.updateAndGet(_.plusSeconds(sec))
      ()

  private def withEdge(body: (String, Int) => Unit): Unit =
    withEdgeWired(identity, new TokenState)(body)

  private def withToken(state: TokenState)(body: (String, Int) => Unit): Unit =
    withEdgeWired(identity, state)(body)

  /** The edge with `wire` applied to its statement-pipeline wiring. */
  private def withEdgeWired(
      wire: FlightEdgeHarness.RouterWiring => FlightEdgeHarness.RouterWiring,
      state: TokenState = new TokenState
  )(body: (String, Int) => Unit): Unit =
    val fix   = SecurityFixtures.freshStore()
    val alice = fix.store
      .findUser(Some(SecurityFixtures.TenantId), SecurityFixtures.AliceUsername)
      .getOrElse(fail("fixture has no alice"))
    val pat = PatPrincipal(
      RbacUser(alice.id, Some(SecurityFixtures.TenantId), alice.username, kind = alice.kind),
      "pat-flight",
      SessionScope(false, Set.empty),
      isAdmin = false,
      TokenRestriction.Unrestricted
    )
    val h = FlightEdgeHarness.boot(
      fix.store,
      wiring = wire(
        FlightEdgeHarness.RouterWiring(
          spawnNodes = true,
          metadataFilterRewriter =
            new MetadataFilterRewriter(enabled = true, opaTenant = _ => false),
          protectedWriteGuard = ProtectedWriteGuard.disabled
        )
      ),
      patOf = t => Option.when(t == Token)(pat),
      patRecheck = _ =>
        state.reads.incrementAndGet()
        state.answer.get()
      ,
      leaseClock = () => state.now.get()
    )
    try body(h.host, h.port)
    finally h.shutdown()

  private def jdbc(host: String, port: Int, props: Properties): Connection =
    Class.forName("org.apache.arrow.driver.jdbc.ArrowFlightJdbcDriver")
    DriverManager.getConnection(
      s"jdbc:arrow-flight-sql://$host:$port/?useEncryption=false" +
        s"&tenant=${SecurityFixtures.TenantId}&pool=${SecurityFixtures.PoolName}",
      props
    )

  /** The Flight status code and message under a JDBC failure. The driver shades Arrow Flight, so
    * its `FlightRuntimeException` is found by name and read by reflection.
    */
  private def flightError(e: SQLException): (String, String) =
    Iterator
      .iterate[Throwable](e)(_.getCause)
      .takeWhile(_ != null)
      .find(_.getClass.getSimpleName == "FlightRuntimeException")
      .map { t =>
        val status = t.getClass.getMethod("status").invoke(t)
        (status.getClass.getMethod("code").invoke(status).toString, String.valueOf(t.getMessage))
      }
      .getOrElse(fail(s"no Flight error under $e"))

  "a PAT" should "run statements with JDBC's token= property" in withEdge { (host, port) =>
    val p = new Properties(); p.setProperty("token", Token)
    val c = jdbc(host, port, p)
    try
      (1 to 2).foreach(_ => c.createStatement().executeQuery("SELECT 1").next() shouldBe true)
      val ps = c.prepareStatement("SELECT 1")
      ps.executeQuery().next() shouldBe true
    finally c.close()
  }

  it should "run statements as the Basic password with the user 'token'" in withEdge {
    (host, port) =>
      val p = new Properties(); p.setProperty("user", "token"); p.setProperty("password", Token)
      val c = jdbc(host, port, p)
      try c.createStatement().executeQuery("SELECT 1").next() shouldBe true
      finally c.close()
  }

  it should "be refused once revoked, on a session it already opened" in withEdge { (host, port) =>
    val p = new Properties(); p.setProperty("user", "token"); p.setProperty("password", Token)
    val c = jdbc(host, port, p)
    try
      c.createStatement().executeQuery("SELECT 1").next() shouldBe true
      ConnectionContext.dropByPats(Set("pat-flight")) should be >= 1
      intercept[SQLException](c.createStatement().executeQuery("SELECT 1"))
    finally
      // Closing replays the dropped session too, so the driver's own close is refused as well.
      scala.util.Try(c.close())
  }

  it should "be refused once stopped, on a session it already opened, with no kill delivered" in {
    val state = new TokenState
    withToken(state) { (host, port) =>
      val p = new Properties(); p.setProperty("token", Token)
      val c = jdbc(host, port, p)
      try
        c.createStatement().executeQuery("SELECT 1").next() shouldBe true
        state.answer.set(PatRecheck.Stopped)
        state.advance(11)
        val e = intercept[SQLException](c.createStatement().executeQuery("SELECT 1"))
        // Refused as a session the edge no longer holds: the lease's read ended it.
        val (code, message) = flightError(e)
        code shouldBe "UNAUTHENTICATED"
        message should include("no connection context for peer")
        state.reads.get() shouldBe 1
      finally scala.util.Try(c.close())
    }
  }

  it should "read its token at most once per 10 s" in {
    val state = new TokenState
    withToken(state) { (host, port) =>
      val p = new Properties(); p.setProperty("token", Token)
      val c = jdbc(host, port, p)
      try
        (1 to 3).foreach(_ => c.createStatement().executeQuery("SELECT 1").next() shouldBe true)
        state.reads.get() shouldBe 0
        state.advance(11)
        c.createStatement().executeQuery("SELECT 1").next() shouldBe true
        c.createStatement().executeQuery("SELECT 1").next() shouldBe true
        state.reads.get() shouldBe 1
      finally c.close()
    }
  }

  it should "answer a retryable UNAVAILABLE and keep the session when its token cannot be read" in {
    val state = new TokenState
    withToken(state) { (host, port) =>
      val p = new Properties(); p.setProperty("token", Token)
      val c = jdbc(host, port, p)
      try
        c.createStatement().executeQuery("SELECT 1").next() shouldBe true
        state.answer.set(PatRecheck.Unavailable)
        state.advance(11)
        val e               = intercept[SQLException](c.createStatement().executeQuery("SELECT 1"))
        val (code, message) = flightError(e)
        code shouldBe "UNAVAILABLE"
        message should include("cannot check this session's personal access token")
        state.answer.set(PatRecheck.Live(None))
        c.createStatement().executeQuery("SELECT 1").next() shouldBe true
        state.reads.get() shouldBe 2
      finally c.close()
    }
  }

  it should "be refused when unknown" in withEdge { (host, port) =>
    val p = new Properties(); p.setProperty("token", "qod_pat_unknown")
    intercept[SQLException](jdbc(host, port, p).createStatement().executeQuery("SELECT 1"))
  }

  // alice is a tenant admin (kind `admin`): the admin dialect would let her session create users.
  // A token session runs the statement as any other one instead (to the node, which refuses it),
  // as REST and MCP do, so a token restricted with dropAdmin or a read-only ceiling cannot mint
  // credentials.
  it should "never use the admin SQL dialect, where a password session does" in {
    val created = new java.util.concurrent.ConcurrentLinkedQueue[String]()
    val atNode  = new java.util.concurrent.ConcurrentLinkedQueue[String]()
    val wire    = (w: FlightEdgeHarness.RouterWiring) =>
      w.copy(
        nodeQuery = sql => { atNode.add(sql); TestArrow.okResponse() },
        adminExecutor = Some(sup =>
          new AdminStatementExecutor(
            sup,
            createUserFn = (_, name, _, _, _) =>
              IO(created.add(name)) *> IO.pure(Left(SupervisorError.Internal("recorded")))
          )
        )
      )
    def run(user: String, password: String, name: String)(host: String, port: Int): Unit =
      val p = new Properties(); p.setProperty("user", user); p.setProperty("password", password)
      val c = jdbc(host, port, p)
      try scala.util.Try(c.createStatement().execute(s"CREATE USER $name PASSWORD 'x' ADMIN"))
      finally c.close()
    withEdgeWired(wire)(run("token", Token, "pat_minted"))
    created.toArray.toList shouldBe Nil
    atNode.toArray.toList.map(_.toString).exists(_.contains("CREATE USER pat_minted")) shouldBe
      true
    atNode.clear()
    withEdgeWired(wire)(run(SecurityFixtures.AliceUsername, SecurityFixtures.AlicePassword, "pw"))
    created.toArray.toList shouldBe List("pw")
    atNode.toArray.toList.map(_.toString).exists(_.contains("CREATE USER")) shouldBe false
  }
