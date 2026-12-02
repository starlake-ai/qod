package ai.starlake.quack.ondemand.state

import ai.starlake.quack.ondemand.state.testkit.TestPostgres
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.sql.Connection
import java.util.concurrent.{CountDownLatch, FutureTask, TimeUnit}
import scala.jdk.CollectionConverters._
import scala.util.Try

/** Liquibase 0062: named row policies, unique per tenant and table, with a command. Needs the local
  * Postgres of TestPostgres.
  */
class RowPolicyNameStoreSpec extends AnyFlatSpec with Matchers:
  TestPostgres.dropStrayTestDatabases("qodrpn")

  private val Changelog = "db/changelog/db.changelog-master.yaml"

  /** A fresh database, migrated in full, holding tenants acme and globex and their roles. */
  private def withStore(test: PostgresControlPlaneStore => Unit): Unit =
    withDatabase { url =>
      new LiquibaseRunner(url, TestPostgres.pgUser, TestPostgres.pgPass).run()
      val store = new PostgresControlPlaneStore(url, TestPostgres.pgUser, TestPostgres.pgPass)
      try
        exec(store)(
          "INSERT INTO qodstate_tenant (id, display_name) VALUES ('acme', 'acme'), ('globex', 'globex')",
          "INSERT INTO qodstate_role (id, tenant_id, name) VALUES ('r-a', 'acme', 'rep'), ('r-b', 'acme', 'mgr'), ('r-g', 'globex', 'rep')"
        )
        test(store)
      finally store.close()
    }

  /** Runs the changelog up to, not including, Liquibase 0062, then `seed` on that schema, then the
    * whole changelog, to test the migration of stored rows.
    */
  private def withMigratedStore(seed: String*)(test: PostgresControlPlaneStore => Unit): Unit =
    withDatabase { url =>
      runChangelogBefore(url, "0062-row-policy-name-command")
      val c = java.sql.DriverManager.getConnection(url, TestPostgres.pgUser, TestPostgres.pgPass)
      try
        seed.foreach { sql =>
          val st = c.createStatement()
          try st.execute(sql)
          finally st.close()
        }
      finally c.close()
      new LiquibaseRunner(url, TestPostgres.pgUser, TestPostgres.pgPass).run()
      val store = new PostgresControlPlaneStore(url, TestPostgres.pgUser, TestPostgres.pgPass)
      try test(store)
      finally store.close()
    }

  private def withDatabase(test: String => Unit): Unit =
    TestPostgres.ensureReachable()
    val dbName = s"qodrpn_test_${java.util.UUID.randomUUID().toString.take(8)}"
    TestPostgres.psql("postgres", s"""CREATE DATABASE "$dbName"""")
    try test(TestPostgres.dbUrl(dbName))
    finally Try(TestPostgres.dropDatabase(dbName))

  /** Applies every changeset of the master changelog that comes before `changeSetId`. */
  private def runChangelogBefore(url: String, changeSetId: String): Unit =
    val jdbc = java.sql.DriverManager.getConnection(url, TestPostgres.pgUser, TestPostgres.pgPass)
    try
      val db = liquibase.database.DatabaseFactory.getInstance
        .findCorrectDatabaseImplementation(new liquibase.database.jvm.JdbcConnection(jdbc))
      val lb =
        new liquibase.Liquibase(Changelog, new liquibase.resource.ClassLoaderResourceAccessor, db)
      try
        val ids    = lb.getDatabaseChangeLog.getChangeSets.asScala.map(_.getId).toList
        val before = ids.indexOf(changeSetId)
        assert(before > 0, s"changeset $changeSetId is not in $Changelog")
        lb.update(before, new liquibase.Contexts, new liquibase.LabelExpression)
      finally lb.close()
    finally jdbc.close()

  private def exec(s: PostgresControlPlaneStore)(sqls: String*): Unit =
    val c: Connection = s.jdbcDataSource.getConnection
    try
      sqls.foreach { sql =>
        val st = c.createStatement()
        try st.execute(sql)
        finally st.close()
      }
    finally c.close()

  private def rp(id: String, role: String, table: String, name: String) =
    RoleRowPolicy(id, role, "sales", "public", table, "true", RowPolicyCommand.Select, name)

  "the store" should "round-trip the name and the command" in withStore { s =>
    s.insertRowPolicyIfNameFree(rp("p1", "r-a", "orders", "emea_rows"), "acme")
      .isRight shouldBe true
    s.getRowPolicy("p1").map(p => (p.name, p.command)) shouldBe
      Some(("emea_rows", RowPolicyCommand.Select))
    s.snapshot().rowPolicies.map(_.name) shouldBe List("emea_rows")
  }

  it should "hold a name once per tenant and table, across roles, folded" in withStore { s =>
    val first = rp("p1", "r-a", "orders", "EMEA_rows")
    s.insertRowPolicyIfNameFree(first, "acme") shouldBe Right(first)
    s.insertRowPolicyIfNameFree(rp("p2", "r-b", "ORDERS", "emea_ROWS"), "acme")
      .left
      .map(_.id) shouldBe
      Left("p1")
    s.insertRowPolicyIfNameFree(rp("p3", "r-a", "orders", "apac_rows"), "acme")
      .isRight shouldBe true
    s.insertRowPolicyIfNameFree(rp("p4", "r-a", "lineitem", "emea_rows"), "acme")
      .isRight shouldBe true
    s.insertRowPolicyIfNameFree(rp("p5", "r-g", "orders", "emea_rows"), "globex")
      .isRight shouldBe true
    s.listTenantRowPolicies("acme").map(_.id).sorted shouldBe List("p1", "p3", "p4")
  }

  it should "alter role, name and predicate, refusing a name another policy holds" in withStore {
    s =>
      s.insertRowPolicyIfNameFree(rp("p1", "r-a", "orders", "emea_rows"), "acme")
      s.insertRowPolicyIfNameFree(rp("p2", "r-a", "orders", "apac_rows"), "acme")
      s.alterRowPolicyIfNameFree(
        rp("p1", "r-b", "orders", "europe_rows").copy(predicateSql = "x = 1"),
        "acme"
      ) shouldBe Right(true)
      s.getRowPolicy("p1").map(p => (p.roleId, p.name, p.predicateSql, p.command)) shouldBe
        Some(("r-b", "europe_rows", "x = 1", RowPolicyCommand.Select))
      s.alterRowPolicyIfNameFree(rp("p1", "r-b", "orders", "APAC_rows"), "acme")
        .left
        .map(_.id) shouldBe
        Left("p2")
      s.alterRowPolicyIfNameFree(rp("p9", "r-b", "orders", "x"), "acme") shouldBe Right(false)
  }

  it should "let one of several concurrent writers of one folded name insert" in withStore { s =>
    val spellings = List("emea", "EMEA", "Emea", "eMEA", "EmEa", "emeA")
    val start     = new CountDownLatch(1)
    val tasks     = spellings.zipWithIndex.map { (n, i) =>
      val task = new FutureTask[Either[RoleRowPolicy, RoleRowPolicy]](() =>
        start.await()
        s.insertRowPolicyIfNameFree(
          rp(s"p$i", if i % 2 == 0 then "r-a" else "r-b", "orders", n),
          "acme"
        )
      )
      new Thread(task).start()
      task
    }
    start.countDown()
    tasks.map(_.get(30, TimeUnit.SECONDS)).count(_.isRight) shouldBe 1
  }

  it should "refuse a blank name, an unknown command and a row with neither clause" in withStore {
    s =>
      val base =
        "INSERT INTO qodstate_role_row_policy (id, role_id, catalog_name, schema_name, table_name"
      Try(
        exec(s)(s"$base, predicate_sql, name) VALUES ('x', 'r-a', 's', 'p', 't', 'true', '  ')")
      ).isFailure shouldBe true
      Try(
        exec(s)(
          s"$base, predicate_sql, name, command) VALUES ('y', 'r-a', 's', 'p', 't', 'true', 'n', 'UPSERT')"
        )
      ).isFailure shouldBe true
      Try(exec(s)(s"$base, name) VALUES ('z', 'r-a', 's', 'p', 't', 'n')")).isFailure shouldBe true
  }

  // Liquibase 0062 names every stored policy as RowPolicyName.generated does: the role name
  // lowercased, control characters as '_', cut to 50 characters, then '_all', numbered within a
  // tenant, a table (its names lowercased) and that base.
  "Liquibase 0062" should "name stored policies <role>_all, numbered per tenant and table" in
    withMigratedStore(
      "INSERT INTO qodstate_tenant (id, display_name) VALUES ('acme', 'acme'), ('globex', 'globex')",
      s"""INSERT INTO qodstate_role (id, tenant_id, name) VALUES
         |  ('r-rep', 'acme', 'Rep'), ('r-long', 'acme', '${"a" * 60}'),
         |  ('r-long2', 'acme', '${"a" * 55}'), ('r-ctl', 'acme', E'x\\x07y'),
         |  ('r-grep', 'globex', 'Rep')""".stripMargin,
      """INSERT INTO qodstate_role_row_policy
        |  (id, role_id, catalog_name, schema_name, table_name, predicate_sql) VALUES
        |  ('p1', 'r-rep', 'sales', 'public', 'Orders', 'true'),
        |  ('p2', 'r-rep', 'sales', 'public', 'orders', 'true'),
        |  ('p3', 'r-rep', 'sales', 'public', 'lineitem', 'true'),
        |  ('p4', 'r-long', 'sales', 'public', 'orders', 'true'),
        |  ('p5', 'r-long2', 'sales', 'public', 'orders', 'true'),
        |  ('p6', 'r-ctl', 'sales', 'public', 'orders', 'true'),
        |  ('p7', 'r-grep', 'sales', 'public', 'orders', 'true')""".stripMargin
    ) { s =>
      val named = s.snapshot().rowPolicies.map(p => p.id -> (p.name, p.command)).toMap
      val long  = RowPolicyName.generated("a" * 60, RowPolicyCommand.All, _ => false)
      long shouldBe "a" * 50 + "_all"
      named shouldBe Map(
        "p1" -> ("rep_all", RowPolicyCommand.All),
        "p2" -> ("rep_all_2", RowPolicyCommand.All),
        "p3" -> ("rep_all", RowPolicyCommand.All),
        "p4" -> (long, RowPolicyCommand.All),
        "p5" -> (s"${long}_2", RowPolicyCommand.All),
        "p6" -> ("x_y_all", RowPolicyCommand.All),
        "p7" -> ("rep_all", RowPolicyCommand.All)
      )
      named.values.map(_._1).foreach(n => RowPolicyName.validate(n) shouldBe Right(n))
      RowPolicyName.generated("x\u0007y", RowPolicyCommand.All, _ => false) shouldBe "x_y_all"
    }
