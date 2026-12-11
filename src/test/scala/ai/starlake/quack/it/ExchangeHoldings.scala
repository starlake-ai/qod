package ai.starlake.quack.it

import ai.starlake.quack.edge.adapter.{NodeLoadTracker, QuackHttpAdapter, QuackHttpClient}
import ai.starlake.quack.edge.authz.{NodeKeys, PolicyVersions, ReadOnlyCatalogs}
import ai.starlake.quack.it.authz.AuthzStack
import ai.starlake.quack.model.{PoolKey, Role, RunningNode}
import ai.starlake.quack.ondemand.state.testkit.TestPostgres
import cats.effect.unsafe.implicits.global
import org.apache.arrow.memory.BufferAllocator

import java.sql.{Connection, DriverManager}
import java.time.Instant
import scala.concurrent.duration.*
import scala.util.{Try, Using}

/** What the nodes of a pool of `stack`'s tenant `tenant` hold of the distributed engine's exchange,
  * read as `qod_authz_stats()` counts it (its `exchange_runs` and `exchange_partitions`) by a node
  * client of the test's own, which signs as the system principal with the manager's node key.
  * `lake` is the pool's tenant-db, read when a node is listed (a spec names it once its database is
  * made).
  */
final class ExchangeHoldings(
    stack: AuthzStack,
    tenant: String,
    lake: () => String,
    allocator: BufferAllocator
):

  private def controlPlane[A](f: Connection => A): A =
    Using.resource(
      DriverManager.getConnection(
        TestPostgres.dbUrl(stack.dbName),
        TestPostgres.pgUser,
        TestPostgres.pgPass
      )
    )(f)

  /** The nodes of `pool` the control plane lists. */
  def nodesOf(pool: String): List[RunningNode] =
    controlPlane { c =>
      val st = c.prepareStatement(
        "SELECT n.node_id, n.host, n.port, n.token FROM qodstate_node n " +
          "JOIN qodstate_pool p ON p.id = n.pool_id WHERE p.name = ?"
      )
      st.setString(1, pool)
      val rs  = st.executeQuery()
      val out = List.newBuilder[RunningNode]
      while rs.next() do
        out += RunningNode(
          rs.getString(1),
          PoolKey(tenant, lake(), pool),
          Role.Dual,
          rs.getString(2),
          rs.getInt(3),
          rs.getString(4),
          None,
          None,
          Instant.now()
        )
      out.result()
    }

  private lazy val adapter: QuackHttpAdapter =
    val secret = controlPlane { c =>
      val rs = c.createStatement().executeQuery("SELECT key_secret FROM qodstate_node_authz")
      if !rs.next() then throw new IllegalStateException("no node key in the control plane")
      rs.getString(1)
    }
    new QuackHttpAdapter(
      new QuackHttpClient(allocator),
      new NodeLoadTracker,
      new NodeKeys(
        secret,
        "http://127.0.0.1:1",
        versions = PolicyVersions.zero,
        readOnlyCatalogs = ReadOnlyCatalogs.none
      )
    )

  /** What each node of `pool` holds of the exchange, (runs, partitions); None for a node that did
    * not answer.
    */
  def held(pool: String): Map[String, Option[(Long, Long)]] = held(pool, Set.empty)

  /** [[held]] on the nodes of `pool` but `except`: a node that does not answer (one stopped) is
    * never asked.
    */
  def held(pool: String, except: Set[String]): Map[String, Option[(Long, Long)]] =
    nodesOf(pool)
      .filterNot(n => except(n.nodeId))
      .map { n =>
        n.nodeId -> Try(adapter.authzStats(n).unsafeRunSync()).toOption.flatten
          .map(s => (s.exchangeRuns, s.exchangePartitions))
      }
      .toMap

  /** Until each of the `nodes` nodes of `pool` answers, holding nothing of any run (each run was
    * closed, or dropped by its node once its directive expired), within `within`.
    */
  def nothingHeld(pool: String, nodes: Int, within: FiniteDuration): Unit =
    var last = Map.empty[String, Option[(Long, Long)]]
    Try(stack.await(s"nothing held on the nodes of $pool", within) {
      last = held(pool)
      Option.when(last.size == nodes && last.values.forall(_.contains((0L, 0L))))(())
    }).fold(
      e => throw new IllegalStateException(s"$e; held (runs, partitions) per node: $last"),
      identity
    )
