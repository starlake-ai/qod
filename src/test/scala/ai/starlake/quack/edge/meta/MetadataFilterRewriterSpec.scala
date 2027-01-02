package ai.starlake.quack.edge.meta

import ai.starlake.quack.BoundedRun
import ai.starlake.quack.edge.cls.SchemaContext
import ai.starlake.quack.ondemand.rbac.EffectiveSet
import ai.starlake.quack.ondemand.state.{RbacUser, RolePermission}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.concurrent.duration.*

class MetadataFilterRewriterSpec extends AnyFlatSpec with Matchers:

  import MetadataFilterOutcome._
  import MetadataFilterRewriter.{flatRows, FilterableTables}

  private val rw  = new MetadataFilterRewriter(enabled = true, opaTenant = _ => false)
  private val ctx =
    SchemaContext(
      defaultDatabase = Some("acme_tpch"),
      defaultSchema = Some("tpch1"),
      attachedCatalogs = Set.empty
    )

  private val tenantUser =
    RbacUser(id = "u-1", tenant = Some("acme"), username = "alice", kind = "user")
  private val superuser =
    RbacUser(id = "u-0", tenant = None, username = "root", kind = "admin")

  private def grant(cat: String, sch: String, tab: String, verb: String = "RO") =
    RolePermission("rp-x", "r-1", cat, sch, tab, verb)

  private def eff(user: RbacUser, perms: RolePermission*) =
    EffectiveSet(user, Nil, Nil, perms.toList, Nil)

  /** Run the rewrite and echo, at info level, the original SQL, the grants in scope and the
    * outcome, so the test report shows the before/after of every case.
    */
  private def go(
      sql: String,
      effSet: EffectiveSet,
      rewriter: MetadataFilterRewriter = rw
  ): MetadataFilterOutcome =
    val outcome = rewriter.rewrite(sql, effSet, ctx)
    val grants  =
      effSet.permissions.map(p => s"${p.catalogName}.${p.schemaName}.${p.tableName}:${p.verb}")
    val result = outcome match
      case Rewritten(s)   => s
      case Passthrough    => s"$sql  [passthrough]"
      case Denied(reason) => s"[denied] $reason"
    info(s"original: $sql")
    info(s"grants:   ${if grants.isEmpty then "(none)" else grants.mkString("  ;  ")}")
    info(s"result:   $result")
    outcome

  "rewrite" should "wrap information_schema.tables with a single-table grant predicate" in {
    go(
      "SELECT table_name FROM information_schema.tables",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) match
      case Rewritten(sql) =>
        sql should include(") \"tables\" WHERE (")
        sql should include("table_schema = 'tpch1' AND table_name = 'customer'")
        sql should include("table_schema IN ('information_schema', 'pg_catalog')")
      case other => fail(s"expected Rewritten, got $other")
  }

  it should "OR multiple grants and honor wildcards" in {
    go(
      "SELECT * FROM information_schema.columns",
      eff(
        tenantUser,
        grant("acme_tpch", "tpch1", "customer"),
        grant("*", "sales", "*"),
        grant("acme_tpch", "*", "orders", verb = "RW")
      )
    ) match
      case Rewritten(sql) =>
        sql should include("table_schema = 'tpch1' AND table_name = 'customer'")
        sql should include("table_schema = 'sales'")
        sql should include("table_name = 'orders'")
      case other => fail(s"expected Rewritten, got $other")
  }

  it should "list another catalog's grant under that catalog only, and ignore non-Read verbs" in {
    go(
      "SELECT * FROM information_schema.tables",
      eff(
        tenantUser,
        grant("other_db", "tpch1", "customer"),
        grant("acme_tpch", "tpch1", "orders", verb = "DDL")
      )
    ) match
      case Rewritten(sql) =>
        sql should include(
          "lower(table_catalog) = 'other_db' AND ((table_schema = 'tpch1' AND table_name = 'customer'))"
        )
        (sql should not).include("orders")
        (sql should not).include("'acme_tpch'")
        sql should include("table_schema IN ('information_schema', 'pg_catalog')")
      case other => fail(s"expected Rewritten, got $other")
  }

  it should "filter schemata on schema_name and make a table grant expose its schema" in {
    go(
      "SELECT schema_name FROM information_schema.schemata",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) match
      case Rewritten(sql) =>
        sql should include("schema_name = 'tpch1'")
        sql should include("schema_name IN ('information_schema', 'pg_catalog')")
      case other => fail(s"expected Rewritten, got $other")
  }

  it should "produce the system-only predicate for a zero-grant principal" in {
    go("SELECT * FROM information_schema.tables", eff(tenantUser)) match
      case Rewritten(sql) =>
        sql should include("table_schema IN ('information_schema', 'pg_catalog')")
        (sql should not).include(" OR ")
      case other => fail(s"expected Rewritten, got $other")
  }

  it should "preserve the alias of the wrapped reference" in {
    go(
      "SELECT t.table_name FROM information_schema.tables t",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) match
      case Rewritten(sql) =>
        sql.toLowerCase should include(") t")
        sql should include("t.table_name")
      case other => fail(s"expected Rewritten, got $other")
  }

  it should "wrap a reference nested inside a subquery" in {
    go(
      "SELECT 1 WHERE EXISTS (SELECT 1 FROM information_schema.tables WHERE table_name = 'x')",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) match
      case Rewritten(sql) =>
        sql should include("table_schema = 'tpch1' AND table_name = 'customer'")
      case other => fail(s"expected Rewritten, got $other")
  }

  it should "wrap a reference nested inside a parenthesized predicate" in {
    go(
      "SELECT 1 WHERE (1 = 0 OR EXISTS (SELECT 1 FROM information_schema.tables " +
        "WHERE table_name = 'x'))",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) match
      case Rewritten(sql) =>
        sql should include("table_schema = 'tpch1' AND table_name = 'customer'")
      case other => fail(s"expected Rewritten, got $other")
  }

  it should "wrap a reference nested inside a CTE body" in {
    go(
      "WITH t AS (SELECT table_name FROM information_schema.tables) SELECT * FROM t",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) match
      case Rewritten(sql) =>
        sql should include("table_schema = 'tpch1' AND table_name = 'customer'")
      case other => fail(s"expected Rewritten, got $other")
  }

  it should "wrap a reference on the right-hand side of a join" in {
    go(
      "SELECT * FROM tpch1.customer c JOIN information_schema.columns ic ON TRUE",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) match
      case Rewritten(sql) =>
        sql should include("table_schema = 'tpch1' AND table_name = 'customer'")
        sql should include(") \"columns\" WHERE (")
      case other => fail(s"expected Rewritten, got $other")
  }

  it should "wrap every arm of a set operation" in {
    go(
      "SELECT table_name FROM information_schema.tables " +
        "UNION ALL SELECT table_name FROM information_schema.views",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) match
      case Rewritten(sql) =>
        sql should include(") \"tables\" WHERE (")
        sql should include(") \"views\" WHERE (")
        java.util.regex.Pattern
          .quote("table_name = 'customer'")
          .r
          .findAllMatchIn(sql)
          .size shouldBe 2
      case other => fail(s"expected Rewritten, got $other")
  }

  it should "wrap both legs of a self-join on the same filterable table" in {
    go(
      "SELECT * FROM information_schema.tables a, information_schema.tables b",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) match
      case Rewritten(sql) =>
        java.util.regex.Pattern
          .quote("table_name = 'customer'")
          .r
          .findAllMatchIn(sql)
          .size shouldBe 2
      case other => fail(s"expected Rewritten, got $other")
  }

  it should "deny a filterable reference the substitution walker cannot reach (fail-closed)" in {
    go(
      "SELECT coalesce((SELECT count(*) FROM information_schema.tables), 0)",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) match
      case Denied(_) => succeed
      case other     => fail(s"expected Denied, got $other")
  }

  // The cross-check counts filterable table OCCURRENCES, not the de-duplicated names
  // jsqlparser's finder reports: with names, one substituted FROM item would mask every other
  // unreachable reference to the SAME table, which is a full enumeration bypass.

  it should "deny an unreachable reference masked by a substituted one (function argument)" in {
    go(
      "SELECT coalesce((SELECT string_agg(table_name, ',') FROM information_schema.tables), 'x') " +
        "FROM information_schema.tables",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) match
      case Denied(_) => succeed
      case other     => fail(s"expected Denied, got $other")
  }

  it should "deny an unreachable reference masked by a substituted one (CASE existence oracle)" in {
    go(
      "SELECT CASE WHEN EXISTS (SELECT 1 FROM information_schema.tables " +
        "WHERE table_name = 'secret') THEN 1 ELSE 0 END FROM information_schema.tables",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) match
      case Denied(_) => succeed
      case other     => fail(s"expected Denied, got $other")
  }

  // Neither the substitution walk nor jsqlparser's traversal descends ORDER BY, GROUP BY or
  // window PARTITION BY subqueries, so a reference hiding there is invisible to both. The
  // textual tripwire is what denies these: it does not depend on knowing the traversal's gaps.

  it should "deny a sole reference hidden in an ORDER BY subquery" in {
    go(
      "SELECT 1 FROM tpch1.customer ORDER BY (SELECT count(*) FROM information_schema.tables)",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) match
      case Denied(_) => succeed
      case other     => fail(s"expected Denied, got $other")
  }

  it should "deny a sole reference hidden in a GROUP BY existence oracle" in {
    go(
      "SELECT count(*) FROM tpch1.customer GROUP BY CASE WHEN EXISTS (SELECT 1 FROM " +
        "information_schema.columns WHERE table_name = 'salaries' AND column_name = 'ssn') " +
        "THEN 1 ELSE 0 END",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) match
      case Denied(_) => succeed
      case other     => fail(s"expected Denied, got $other")
  }

  it should "deny a sole reference hidden in a window PARTITION BY subquery" in {
    go(
      "SELECT count(*) OVER (PARTITION BY (SELECT count(*) FROM information_schema.tables)) " +
        "FROM tpch1.customer",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) match
      case Denied(_) => succeed
      case other     => fail(s"expected Denied, got $other")
  }

  it should "deny an ORDER BY reference masked by a substituted FROM item" in {
    go(
      "SELECT table_name FROM information_schema.tables " +
        "ORDER BY (SELECT count(*) FROM information_schema.tables)",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) match
      case Denied(_) => succeed
      case other     => fail(s"expected Denied, got $other")
  }

  it should "deny an ORDER BY reference behind an apostrophe in a quoted identifier" in {
    go(
      """SELECT "a'b" FROM tpch1.customer """ +
        "ORDER BY (SELECT count(*) FROM information_schema.tables WHERE table_schema = 'z')",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) match
      case Denied(_) => succeed
      case other     => fail(s"expected Denied, got $other")
  }

  it should "deny a GROUP BY oracle behind an apostrophe in a quoted identifier" in {
    go(
      """SELECT "a'b" FROM tpch1.customer GROUP BY CASE WHEN EXISTS (SELECT 1 FROM """ +
        "information_schema.columns WHERE table_name = 'salaries') THEN 1 ELSE 0 END",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) match
      case Denied(_) => succeed
      case other     => fail(s"expected Denied, got $other")
  }

  // Interior comments separate tokens for the lexer but not for a regex, so a reference spelled
  // information_schema/**/.tables is one reference to the parser and none to raw text. The
  // tripwire therefore counts jsqlparser's re-serialization, where such spellings are canonical.

  it should "deny an ORDER BY reference with a comment before the dot" in {
    go(
      "SELECT 1 FROM tpch1.customer ORDER BY (SELECT count(*) FROM information_schema/**/.tables)",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) should matchPattern { case Denied(_) => }
  }

  it should "deny an ORDER BY reference with a comment after the dot" in {
    go(
      "SELECT 1 FROM tpch1.customer ORDER BY (SELECT count(*) FROM information_schema./**/tables)",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) should matchPattern { case Denied(_) => }
  }

  it should "deny an ORDER BY reference split by a line comment" in {
    go(
      "SELECT 1 FROM tpch1.customer ORDER BY (SELECT count(*) FROM information_schema--x\n.tables)",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) should matchPattern { case Denied(_) => }
  }

  it should "deny a GROUP BY oracle spelled with an interior comment" in {
    go(
      "SELECT count(*) FROM tpch1.customer GROUP BY CASE WHEN EXISTS (SELECT 1 FROM " +
        "information_schema/**/.columns WHERE table_name = 'salaries') THEN 1 ELSE 0 END",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) should matchPattern { case Denied(_) => }
  }

  it should "still rewrite an interior-comment reference in a reachable position" in {
    go(
      "SELECT * FROM information_schema/**/.tables",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) match
      case Rewritten(sql) =>
        sql should include("table_schema = 'tpch1' AND table_name = 'customer'")
      case other => fail(s"expected Rewritten, got $other")
  }

  // DuckDB resolves `system.information_schema.tables` to the very view the filter narrows, and no
  // other catalog has an information_schema: a filterable reference of any catalog but the
  // session's is refused, never left to the node (C1).
  it should "refuse a filterable reference of the system catalog or of another catalog" in {
    val e = eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    List(
      "SELECT table_catalog, table_name FROM system.information_schema.tables",
      "SELECT * FROM \"system\".\"information_schema\".\"columns\"",
      "SELECT * FROM SYSTEM.INFORMATION_SCHEMA.VIEWS",
      "SELECT * FROM other_db.information_schema.schemata",
      "SELECT count(*) FROM tpch1.customer GROUP BY (SELECT count(*) FROM " +
        "system.information_schema.tables)",
      "SELECT * FROM information_schema.tables t JOIN system.information_schema.columns c " +
        "USING (table_name)"
    ).foreach(sql => withClue(sql)(go(sql, e) shouldBe a[Denied]))
    // The nearest admitted: the session catalog's own, rewritten.
    go("SELECT * FROM acme_tpch.information_schema.tables", e) shouldBe a[Rewritten]
  }

  // A statement jsqlparser cannot read (`^@`) comes back as an opaque statement whose text keeps
  // the caller's comments, and a comment between `information_schema` and the dot hid the name
  // from the serialized-text count: the node then read the listing unfiltered (re-review C1-a).
  // Counted on DuckDB's own tokens, comments dropped, it is refused.
  it should "refuse a commented listing name in a statement it cannot parse" in {
    val e = eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    for
      view    <- List("tables", "columns", "views")
      comment <- List("/**/", "--x\n", "/* a */ ")
    do
      val sql =
        s"SELECT table_catalog, table_name FROM information_schema${comment}.$view " +
          "WHERE table_name ^@ ''"
      withClue(sql)(go(sql, e) shouldBe a[Denied])
    go(
      "SELECT table_name FROM information_schema --x\n . /* y */ \"schemata\" WHERE 1 ^@ 1",
      e
    ) shouldBe a[Denied]
    go(
      "SELECT table_catalog, table_name, view_definition FROM information_schema/**/.views " +
        "WHERE table_name ^@ ''",
      eff(tenantUser, grant("lake", "main", "events"))
    ) shouldBe a[Denied]
    // Text the gateway cannot even render (a quote or dollar string left open) is counted on its
    // own text: there the comment hid the name, and the filter passed it through.
    List(
      "SELECT table_name FROM information_schema/**/.tables WHERE x = '''",
      "SELECT table_name FROM information_schema--x\n.views WHERE x = E'\\\\''",
      "SELECT table_name FROM information_schema/* y */.columns WHERE 1 ^@ 1 AND $$ = 'x'"
    ).foreach(sql => withClue(sql)(go(sql, e) shouldBe a[Denied]))
    // The nearest admitted: the same unreadable shape naming no listing passes untouched.
    go("SELECT v FROM tpch1.customer WHERE v ^@ ''", e) shouldBe Passthrough
  }

  // Re-review I-a: the filtered information_schema rows named a schema and a table, never a
  // catalog, so a grant on the session catalog's main.events also listed another attached
  // catalog's main.events, view SQL included. Pinned to the session catalog, like duckdb_*().
  it should "pin the filtered information_schema rows to the session catalog" in {
    val one = eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    val all = eff(tenantUser, grant("*", "*", "*", verb = "RO"))
    for (meta, col) <- List(
        "tables"   -> "table_catalog",
        "columns"  -> "table_catalog",
        "views"    -> "table_catalog",
        "schemata" -> "catalog_name"
      )
    do
      List(one, all).foreach { e =>
        go(s"SELECT * FROM information_schema.$meta", e) match
          case Rewritten(sql) =>
            withClue(sql)(sql should include(s"lower($col) = 'acme_tpch'"))
            // A wildcard grant no longer widens the listing to every catalog.
            withClue(sql)(sql should not include "WHERE TRUE")
          case other => fail(s"expected Rewritten for $meta, got $other")
      }
  }

  // Re-review I-a2: one pin for every grant over-narrowed. A grant naming another catalog the pool
  // attaches (a federated `pgsrc`) covers it on the node, so it is listed, under its own catalog;
  // a wildcard catalog covers the session catalog only (the node's rule: the tenant's database
  // catalogs, never a federated one), so it is listed under that one. No grant ever lists the
  // DuckLake metadata catalog, the system catalog's own objects or temp.
  it should "pin each grant's rows to the catalog that grant covers" in {
    val fed =
      eff(tenantUser, grant("pgsrc", "public", "*"), grant("acme_tpch", "tpch1", "customer"))
    val all = eff(tenantUser, grant("*", "*", "*", verb = "RO"))
    val odd = eff(
      tenantUser,
      grant("__ducklake_metadata_acme_tpch", "main", "*"),
      grant("system", "main", "*"),
      grant("temp", "main", "*")
    )
    List("tables", "columns", "views", "schemata").foreach { meta =>
      val col = if meta == "schemata" then "catalog_name" else "table_catalog"
      def sqlOf(e: EffectiveSet): String = go(s"SELECT * FROM information_schema.$meta", e) match
        case Rewritten(sql) => sql
        case other          => fail(s"expected Rewritten for $meta, got $other")
      val f = sqlOf(fed)
      withClue(f)(f should include(s"lower($col) = 'pgsrc'"))
      withClue(f)(f should include(s"lower($col) = 'acme_tpch'"))
      val a = sqlOf(all)
      withClue(a)(a should include(s"lower($col) = 'acme_tpch'"))
      withClue(a)((a should not).include("pgsrc"))
      val o = sqlOf(odd).toLowerCase
      withClue(o)((o should not).include("__ducklake_metadata"))
      withClue(o)((o should not).include("'temp'"))
      withClue(o)((o should not).include(s"lower($col) = 'system'"))
    }
    List("duckdb_tables", "duckdb_views", "duckdb_columns", "duckdb_schemas").foreach { fn =>
      go(s"SELECT * FROM $fn()", fed) match
        case Rewritten(sql) =>
          withClue(sql)(sql should include("lower(database_name) = 'pgsrc'"))
          withClue(sql)(sql should include("lower(database_name) = 'acme_tpch'"))
        case other => fail(s"expected Rewritten for $fn, got $other")
    }
    // An information_schema grant on another catalog opens no unfiltered listing.
    go(
      "SELECT * FROM information_schema.tables",
      eff(tenantUser, grant("pgsrc", "information_schema", "*"))
    ) shouldBe a[Rewritten]
  }

  // A string names a listing to whatever parses it on the node (query(), query_table()): refused
  // however the name is spelled inside it, a comment, an E-string escape or a nested literal
  // included, where the serialized-text count alone saw no reference (C1).
  it should "refuse a string literal that names a listing however it is spelled" in {
    val e = eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    List(
      "SELECT * FROM query('SELECT table_name FROM information_schema./**/tables')",
      "SELECT * FROM query('SELECT table_name FROM information_schema . /* x */ \"tables\"')",
      "SELECT * FROM query('SELECT table_name FROM information_schema.--x\ntables')",
      "SELECT * FROM query('SELECT ''--'', table_name FROM information_schema.--x\ntables')",
      "SELECT * FROM query(E'SELECT table_name FROM information\\x5fschema.tables')",
      "SELECT * FROM query('SELECT * FROM query(''SELECT 1 FROM information_schema./**/views'')')",
      "SELECT * FROM query(E'SELECT * FROM \\x64uckdb_views()')",
      "SELECT * FROM query_table('information_schema.\"columns\"')",
      "SELECT * FROM query_table(['INFORMATION_SCHEMA.SCHEMATA'])"
    ).foreach(sql => withClue(sql)(go(sql, e) shouldBe a[Denied]))
    // The nearest admitted: a literal naming the schema, or a listing word, but not both.
    go("SELECT * FROM tpch1.customer WHERE note = 'information_schema'", e) shouldBe Passthrough
    go("SELECT * FROM tpch1.customer WHERE note = 'tables and views'", e) shouldBe Passthrough
    go(
      "SELECT table_name FROM information_schema.tables WHERE table_schema <> 'information_schema'",
      e
    ) shouldBe a[Rewritten]
  }

  // Where the tripwire counts decides these two, and the answer has moved twice: it counted a
  // stripped copy of the caller's text (both passed), then the raw text (both denied), and now
  // jsqlparser's re-serialization. Comments do not survive serialization, so a mention in one
  // passes again; a string literal does survive, so a mention in one still denies. Both stay as
  // pins of the accepted over-denial surface.

  it should "deny the phrase inside a string literal (accepted over-denial)" in {
    go(
      "SELECT * FROM tpch1.customer WHERE note = 'see information_schema.tables'",
      eff(tenantUser)
    ) should matchPattern { case Denied(_) => }
  }

  it should "not trip on the phrase inside comments" in {
    go("-- see information_schema.tables\nSELECT * FROM tpch1.customer", eff(tenantUser)) shouldBe
      Passthrough
    go("/* see information_schema.views */ SELECT * FROM tpch1.customer", eff(tenantUser)) shouldBe
      Passthrough
  }

  // Multi-statement batches. A single parse reads only the FIRST statement, so everything after
  // the first semicolon used to reach the node untouched while the validator admitted the batch
  // as a pure read. Each statement is processed on its own and the batch is re-serialized whole.

  /** Every occurrence of the filterable table that is NOT the inside of a derived table, i.e. what
    * would reach the node as an unfiltered catalog read.
    */
  private def bareRefs(sql: String): Int =
    """(?i)FROM\s+information_schema\.tables(?!\s+WHERE\s+\()""".r.findAllMatchIn(sql).size

  it should "filter a metadata read hiding after the first statement of a batch" in {
    go("SELECT 1; SELECT * FROM information_schema.tables", eff(tenantUser)) match
      case Rewritten(sql) =>
        sql should include("SELECT 1")
        sql should include("table_schema IN ('information_schema', 'pg_catalog')")
        bareRefs(sql) shouldBe 0
      case Denied(_) => succeed
      case other     => fail(s"expected Rewritten or Denied, got $other")
  }

  it should "keep both statements of a batch, filtering only the metadata one" in {
    go(
      "SELECT * FROM tpch1.customer; SELECT * FROM information_schema.tables",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) match
      case Rewritten(sql) =>
        sql should include("tpch1.customer")
        sql should include("table_schema = 'tpch1' AND table_name = 'customer'")
        bareRefs(sql) shouldBe 0
      case other => fail(s"expected Rewritten, got $other")
  }

  it should "preserve a leading USE while filtering the statement after it" in {
    go(
      "USE mem.main; SELECT table_name FROM information_schema.tables",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) match
      case Rewritten(sql) =>
        // The printer spaces a qualified name as `mem . main`, so match the parts, not the gaps.
        """(?i)USE\s+mem\s*\.\s*main""".r.findFirstIn(sql) should not be empty
        sql should include("table_schema = 'tpch1' AND table_name = 'customer'")
        bareRefs(sql) shouldBe 0
      case other => fail(s"expected Rewritten, got $other")
  }

  it should "replace a SHOW TABLES that follows another statement in a batch" in {
    go("USE mem.main; SHOW TABLES", eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))) match
      case Rewritten(sql) =>
        """(?i)USE\s+mem\s*\.\s*main""".r.findFirstIn(sql) should not be empty
        sql should include("table_name AS name")
        sql should include("table_name = 'customer'")
      case other => fail(s"expected Rewritten, got $other")
  }

  it should "deny a SHOW TABLES variant that follows another statement in a batch" in {
    go(
      "USE mem.main; SHOW TABLES FROM tpch1",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) should matchPattern { case Denied(_) => }
  }

  it should "filter every metadata statement of a batch, dropping none" in {
    go(
      "SELECT * FROM information_schema.columns; SELECT * FROM information_schema.tables",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) match
      case Rewritten(sql) =>
        sql should include(") \"columns\" WHERE (")
        sql should include(") \"tables\" WHERE (")
        java.util.regex.Pattern
          .quote("table_name = 'customer'")
          .r
          .findAllMatchIn(sql)
          .size shouldBe 2
        bareRefs(sql) shouldBe 0
      case other => fail(s"expected Rewritten, got $other")
  }

  it should "deny a batch whose write statement reads the catalog" in {
    go(
      "SELECT 1; CREATE TABLE mine AS SELECT * FROM information_schema.tables",
      eff(tenantUser, grant("acme_tpch", "tpch1", "mine", verb = "ALL"))
    ) should matchPattern { case Denied(_) => }
  }

  // Time travel. The ACL validator strips `AT (VERSION => n)` before parsing, so it sees clean
  // SQL and admits the metadata read. The rewriter must strip the same clauses or it parses
  // something the validator never saw - and an AT clause AFTER the reference used to collapse the
  // statement into an opaque tail that no longer mentioned information_schema at all.

  it should "filter a metadata read when a time-travel clause follows it" in {
    go(
      "SELECT it.* FROM information_schema.tables it, tpch1.customer AT (VERSION => 1) c",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) match
      case Rewritten(sql) =>
        sql should include("table_schema = 'tpch1' AND table_name = 'customer'")
        bareRefs(sql) shouldBe 0
      case Denied(_) => succeed
      case other     => fail(s"expected Rewritten or Denied, got $other")
  }

  it should "filter a metadata read when a time-travel clause precedes it" in {
    go(
      "SELECT it.* FROM tpch1.customer AT (VERSION => 1) c, information_schema.tables it",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) match
      case Rewritten(sql) =>
        sql should include("table_schema = 'tpch1' AND table_name = 'customer'")
        bareRefs(sql) shouldBe 0
      case Denied(_) => succeed
      case other     => fail(s"expected Rewritten or Denied, got $other")
  }

  it should "filter a metadata read behind a time-travel shape in a dollar-quoted string" in {
    // The shape is not a clause on DuckDB's tokens; stripping it deleted the subquery from what
    // this filter parsed, so the node read information_schema unfiltered.
    go(
      "SELECT $$ at (VERSION => $$ || (SELECT count(*) FROM information_schema.tables) || $$ ) $$",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) should not be Passthrough
  }

  it should "deny rather than ship a filtered rewrite that would drop a time-travel clause" in {
    go(
      "SELECT it.* FROM information_schema.tables it, tpch1.customer AT (VERSION => 1) c",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) should matchPattern { case Denied(_) => }
  }

  it should "deny an unparseable statement that names a filterable table" in {
    // Two arms: text the parser rejects outright, and text it swallows into an opaque
    // statement that serializes to nothing.
    go("'unterminated information_schema.tables", eff(tenantUser)) should matchPattern {
      case Denied(_) =>
    }
    go("SELECT * FROM information_schema.tables WHERE ((", eff(tenantUser)) should matchPattern {
      case Denied(_) =>
    }
  }

  /** The filter's fail-closed story rests on it reading each statement the same way the ACL
    * validator does. Where it cannot account for a statement at all, the validator must be refusing
    * that statement - otherwise the pair admits something neither one filtered, which is exactly
    * how the time-travel gap above leaked. Pinned on shapes that truncate at a choke point, leaving
    * an opaque tail that no longer mentions the table.
    */
  it should "only pass a statement it cannot account for when the ACL parser refuses it" in {
    val adversarial = List(
      "SELECT * FROM information_schema.tables WHERE x IN (SELECT",
      "SELECT * FROM information_schema.tables WHERE ((",
      "SELECT it.* FROM information_schema.tables it, tpch1.customer AT (VERSION => 1) c"
    )
    val cfg = ai.starlake.acl.model.Config.forDuckDB("acme_tpch", "tpch1")
    for stmt <- adversarial do
      go(stmt, eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))) match
        case Passthrough =>
          val results = ai.starlake.acl.parser.SqlParser.extract(stmt, cfg).statements
          val refused = results.exists {
            case _: ai.starlake.acl.parser.StatementResult.ParseError => true
            case _                                                    => false
          }
          withClue(s"$stmt: rewriter passed it, so the validator must refuse it: ") {
            refused shouldBe true
          }
        case _ => succeed // filtered or denied here: nothing left to trust the validator for
  }

  it should "still pass an unparseable statement that names nothing filterable" in {
    go("THIS IS NOT SQL", eff(tenantUser)) shouldBe Passthrough
    go("USE mem", eff(tenantUser)) shouldBe Passthrough
  }

  it should "escape quotes in grant values" in {
    go(
      "SELECT * FROM information_schema.tables",
      eff(tenantUser, grant("acme_tpch", "tp'ch", "cust'omer"))
    ) match
      case Rewritten(sql) =>
        sql should include("'tp''ch'")
        sql should include("'cust''omer'")
      case other => fail(s"expected Rewritten, got $other")
  }

  it should "pass through superusers, explicit information_schema grants, wildcard-ALL, and disabled" in {
    val stmt = "SELECT * FROM information_schema.tables"
    go(stmt, eff(superuser)) shouldBe Passthrough
    go(stmt, eff(tenantUser, grant("acme_tpch", "information_schema", "*"))) shouldBe Passthrough
    go(stmt, eff(tenantUser, grant("*", "*", "*", verb = "ALL"))) shouldBe Passthrough
    go(
      stmt,
      eff(tenantUser),
      rewriter = new MetadataFilterRewriter(enabled = false, opaTenant = _ => false)
    ) shouldBe
      Passthrough
  }

  it should "pass through statements touching no filterable table" in {
    go("SELECT * FROM tpch1.customer", eff(tenantUser)) shouldBe Passthrough
    go("SELECT * FROM pg_catalog.pg_tables", eff(tenantUser)) shouldBe Passthrough
    go("SELECT * FROM information_schema.key_column_usage", eff(tenantUser)) shouldBe Passthrough
  }

  it should "replace SHOW TABLES with the filtered current-schema listing" in {
    go("SHOW TABLES", eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))) match
      case Rewritten(sql) =>
        sql should include("table_name AS name")
        sql should include("table_schema = 'tpch1'")
        sql should include("table_name = 'customer'")
      case other => fail(s"expected Rewritten, got $other")
  }

  it should "deny SHOW TABLES variants it cannot rewrite (fail-closed)" in {
    for stmt <- List("SHOW TABLES FROM tpch1", "SHOW TABLES IN tpch1", "SHOW TABLES LIKE 'c%'") do
      go(stmt, eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))) match
        case Denied(_) => succeed
        case other     => fail(s"$stmt: expected Denied, got $other")
  }

  it should "replace a comment-prefixed SHOW TABLES that dodges the textual fast path" in {
    go("/* c */ SHOW TABLES", eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))) match
      case Rewritten(sql) =>
        sql should include("table_name AS name")
        sql should include("table_schema = 'tpch1'")
        sql should include("table_name = 'customer'")
      case other => fail(s"expected Rewritten, got $other")
  }

  it should "deny a comment-prefixed SHOW TABLES variant" in {
    go(
      "/* c */ SHOW TABLES FROM tpch1",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) match
      case Denied(_) => succeed
      case other     => fail(s"expected Denied, got $other")
  }

  // ---- DuckDB catalog functions (issue #114) --------------------------------------------
  //
  // The quack client's ATTACH syncs the remote catalog with `duckdb_tables() UNION ALL
  // duckdb_views()`, so the four catalog functions are filtered like information_schema:
  // narrowed to the SESSION catalog and the principal's Read-covering grants.

  "catalog functions" should "wrap duckdb_tables() with the session-catalog and grant predicate" in {
    go(
      "SELECT schema_name, table_name FROM duckdb_tables()",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) match
      case Rewritten(sql) =>
        sql should include(
          "FROM duckdb_tables() WHERE schema_oid NOT IN (SELECT oid FROM duckdb_schemas() WHERE parent_schema_oid IS NOT NULL) AND ((lower(database_name) = 'acme_tpch' AND ("
        )
        sql should include("schema_name = 'tpch1' AND table_name = 'customer'")
        sql should not include "table_schema"
      case other => fail(s"expected Rewritten, got $other")
  }

  it should "rewrite both arms of the quack client's catalog sync query" in {
    go(
      "SELECT schema_name, sql, 'table' FROM duckdb_tables() " +
        "UNION ALL SELECT schema_name, view_name, 'view' FROM duckdb_views()",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"), grant("*", "sales", "*"))
    ) match
      case Rewritten(sql) =>
        sql should include(
          "FROM duckdb_tables() WHERE schema_oid NOT IN (SELECT oid FROM duckdb_schemas() WHERE parent_schema_oid IS NOT NULL) AND ((lower(database_name) = 'acme_tpch'"
        )
        sql should include(
          "FROM duckdb_views() WHERE schema_oid NOT IN (SELECT oid FROM duckdb_schemas() WHERE parent_schema_oid IS NOT NULL) AND ((lower(database_name) = 'acme_tpch'"
        )
        sql should include("schema_name = 'tpch1' AND table_name = 'customer'")
        sql should include("schema_name = 'tpch1' AND view_name = 'customer'")
        sql should include("(schema_name = 'sales')")
        sql should include("'table'")
        sql should include("'view'")
      case other => fail(s"expected Rewritten, got $other")
  }

  it should "filter duckdb_schemas() on schema_name and duckdb_columns() on table_name" in {
    go(
      "SELECT * FROM duckdb_schemas()",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) match
      case Rewritten(sql) =>
        sql should include(
          "FROM duckdb_schemas() WHERE parent_schema_oid IS NULL AND ((lower(database_name) = 'acme_tpch' AND ("
        )
        sql should include("schema_name = 'tpch1'")
        sql should not include "table_name"
      case other => fail(s"expected Rewritten, got $other")
    go("SELECT * FROM duckdb_columns()", eff(tenantUser, grant("acme_tpch", "*", "orders"))) match
      case Rewritten(sql) =>
        sql should include(
          "FROM duckdb_columns() WHERE schema_oid NOT IN (SELECT oid FROM duckdb_schemas() WHERE parent_schema_oid IS NOT NULL) AND ((lower(database_name) = 'acme_tpch' AND ("
        )
        sql should include("(table_name = 'orders')")
      case other => fail(s"expected Rewritten, got $other")
  }

  it should "keep the session catalog's main schema in duckdb_schemas(), grants or none" in {
    // The quack client binds `<alias>.query(...)` through the attached catalog's `main` schema,
    // which it builds from this listing: without the row, a member with no grant in `main` gets
    // "Table Function with name query does not exist" on every statement (issue #299).
    val keepMain = "(lower(database_name) = 'acme_tpch' AND schema_name = 'main')"
    go("SELECT * FROM duckdb_schemas()", eff(tenantUser, grant("acme_tpch", "tpch1", "t"))) match
      case Rewritten(sql) =>
        sql should include(keepMain)
        sql should include("schema_name = 'tpch1'")
      case other => fail(s"expected Rewritten, got $other")
    go("SELECT * FROM duckdb_schemas()", eff(tenantUser)) match
      case Rewritten(sql) =>
        sql should include(keepMain)
        sql.toUpperCase should not include "WHERE FALSE"
      case other => fail(s"expected Rewritten, got $other")
    // Tables stay grant-filtered: a schema row lists no table.
    go("SELECT * FROM duckdb_tables()", eff(tenantUser)) match
      case Rewritten(sql) =>
        sql should not include "'main'"
        sql.toUpperCase should include("WHERE FALSE)")
      case other => fail(s"expected Rewritten, got $other")
  }

  it should "collapse a wildcard grant to TRUE and a zero-grant principal to FALSE" in {
    // jsqlparser re-serializes boolean literals in lowercase.
    go("SELECT * FROM duckdb_tables()", eff(tenantUser, grant("*", "*", "*", verb = "RO"))) match
      case Rewritten(sql) =>
        sql.toUpperCase should include("AND ((LOWER(DATABASE_NAME) = 'ACME_TPCH'))")
      case other => fail(s"expected Rewritten, got $other")
    go("SELECT * FROM duckdb_tables()", eff(tenantUser)) match
      case Rewritten(sql) =>
        sql.toUpperCase should include("WHERE FALSE)")
      case other => fail(s"expected Rewritten, got $other")
  }

  it should "keep the caller's alias, defaulting to the function name" in {
    go(
      "SELECT t.table_name FROM duckdb_tables() t",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) match
      case Rewritten(sql) =>
        sql should include(") t")
        sql should include("SELECT t.table_name FROM (")
      case other => fail(s"expected Rewritten, got $other")
    go(
      "SELECT duckdb_tables.table_name FROM duckdb_tables()",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) match
      case Rewritten(sql) => sql should include(") duckdb_tables")
      case other          => fail(s"expected Rewritten, got $other")
  }

  it should "wrap a catalog function nested inside a subquery and a CTE" in {
    go(
      "WITH t AS (SELECT * FROM duckdb_tables()) SELECT * FROM t WHERE schema_name IN " +
        "(SELECT schema_name FROM duckdb_schemas())",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) match
      case Rewritten(sql) =>
        sql should include(
          "FROM duckdb_tables() WHERE schema_oid NOT IN (SELECT oid FROM duckdb_schemas() WHERE parent_schema_oid IS NOT NULL) AND ((lower(database_name) = 'acme_tpch'"
        )
        sql should include(
          "FROM duckdb_schemas() WHERE parent_schema_oid IS NULL AND ((lower(database_name) = 'acme_tpch'"
        )
      case other => fail(s"expected Rewritten, got $other")
  }

  it should "deny the bare spelling that DuckDB resolves to the same function (fail-closed)" in {
    val e = eff(tenantUser, grant("acme_tpch", "*", "*"))
    go("SELECT sql FROM duckdb_tables", e) match
      case Denied(reason) => reason should include("duckdb_tables()")
      case other          => fail(s"expected Denied, got $other")
    go("SELECT * FROM main.duckdb_views", e) shouldBe a[Denied]
    go("SELECT * FROM system.main.duckdb_columns", e) shouldBe a[Denied]
  }

  it should "deny a catalog function called with arguments, qualified, or through ROWS FROM" in {
    val e = eff(tenantUser, grant("acme_tpch", "*", "*"))
    go("SELECT * FROM duckdb_tables('x')", e) shouldBe a[Denied]
    go("SELECT * FROM main.duckdb_tables()", e) shouldBe a[Denied]
    go("SELECT * FROM ROWS FROM (duckdb_tables(), duckdb_views())", e) shouldBe a[Denied]
  }

  it should "deny a catalog function hidden in an ORDER BY subquery" in {
    go(
      "SELECT c_custkey FROM tpch1.customer ORDER BY (SELECT count(*) FROM duckdb_tables())",
      eff(tenantUser, grant("acme_tpch", "*", "*"))
    ) shouldBe a[Denied]
  }

  it should "deny a batch whose write statement reads a catalog function" in {
    go(
      "INSERT INTO tpch1.mine SELECT table_name FROM duckdb_tables()",
      eff(tenantUser, grant("acme_tpch", "*", "*", verb = "RW"))
    ) shouldBe a[Denied]
  }

  it should "deny the function name inside a string literal (accepted over-denial)" in {
    go("SELECT 'duckdb_tables' AS s", eff(tenantUser, grant("acme_tpch", "*", "*"))) shouldBe a[
      Denied
    ]
  }

  it should "pass other table functions through untouched (the validator gates them)" in {
    go(
      "SELECT * FROM read_parquet('/data/x.parquet')",
      eff(tenantUser, grant("acme_tpch", "*", "*"))
    ) shouldBe Passthrough
  }

  it should "pass catalog functions through for superusers and wildcard-ALL principals" in {
    go("SELECT * FROM duckdb_tables()", eff(superuser)) shouldBe Passthrough
    go(
      "SELECT * FROM duckdb_tables()",
      eff(tenantUser, grant("*", "*", "*", "ALL"))
    ) shouldBe Passthrough
  }

  it should "leave unparseable non-SHOW statements untouched" in {
    go("THIS IS NOT SQL", eff(tenantUser)) shouldBe Passthrough
  }

  "a filterable reference inside a MAP literal" should "be refused, not forwarded" in {
    go(
      "SELECT map {'a': (SELECT count(*) FROM information_schema.tables)}",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) match
      case Denied(_) => succeed
      case other     => fail(s"expected Denied, got $other")
  }

  "a TABLE statement in expression position naming a filterable table" should "be denied" in {
    // `ARRAY(TABLE information_schema.tables)` reads every row with no FROM slot to substitute;
    // the ACL gate admits the read implicitly under filtered metadata, so the filter must refuse.
    val e = eff(tenantUser, grant("acme_tpch", "tpch1", "*"))
    go("SELECT ARRAY(TABLE information_schema.tables)", e) shouldBe a[Denied]
    go("SELECT 1 WHERE 'x' = ANY (TABLE information_schema.schemata)", e) shouldBe a[Denied]
  }

  // ---- clauses the replacement cannot keep: denied, never dropped ---------------------------

  /** The replacement `(SELECT * FROM information_schema.tables WHERE ...) <alias>` kept the alias
    * only: a sample, a PIVOT written after the reference or a table-function clause vanished, so
    * the read answered as another statement. Each reason is pinned whole: it names the clause,
    * never a value from the statement.
    */
  private val MetaSampleReason =
    "a filtered system-catalog read cannot carry a sample clause (TABLESAMPLE, USING SAMPLE); " +
      "read it without that clause"
  private val MetaPivotReason =
    "a filtered system-catalog read cannot carry a PIVOT or UNPIVOT clause written after the " +
      "table; read it without that clause"
  private val MetaFunctionReason =
    "a filtered system-catalog read cannot carry a clause on the table function (LATERAL, WITH " +
      "ORDINALITY, WITH OFFSET); read it without that clause"

  /** (statement, the exact reason, values of the statement the reason must not carry). One test per
    * row, so a red run shows every row that was rewritten.
    */
  private val metaUnkeptCases: List[(String, String, List[String])] = List(
    (
      "SELECT table_name FROM information_schema.tables USING SAMPLE 3",
      MetaSampleReason,
      List("3")
    ),
    (
      "SELECT table_name FROM information_schema.tables TABLESAMPLE 10%",
      MetaSampleReason,
      List("10")
    ),
    (
      "SELECT * FROM information_schema.tables PIVOT (count(*) FOR table_schema IN ('a'))",
      MetaPivotReason,
      List("table_schema", "count")
    ),
    ("SELECT table_name FROM duckdb_tables() USING SAMPLE 3", MetaSampleReason, List("3")),
    ("SELECT table_name FROM duckdb_tables() TABLESAMPLE 10%", MetaSampleReason, List("10")),
    (
      "SELECT * FROM duckdb_tables() PIVOT (count(*) FOR schema_name IN ('a'))",
      MetaPivotReason,
      List("schema_name", "count")
    ),
    // No alias: the alias-before form (`duckdb_tables() t WITH ORDINALITY`) is denied by the
    // position rule already, so only this one tells the new rule apart.
    ("SELECT table_name FROM duckdb_tables() WITH ORDINALITY", MetaFunctionReason, Nil)
  )

  metaUnkeptCases.foreach { (sql, reason, values) =>
    s"a filtered system-catalog read as `$sql`" should "be denied with the clause's reason" in {
      val got = go(sql, eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))) match
        case Denied(r) => r
        case other     => fail(s"expected Denied, got $other")
      got shouldBe reason
      (List("information_schema.tables", "duckdb_tables") ++ values).foreach(v =>
        got should not include v
      )
    }
  }

  "a time-travel clause on a filtered system-catalog read" should "stay denied" in {
    // Denied before this rule too: the parser input strips time travel, so it is not exact.
    go(
      "SELECT table_name FROM information_schema.tables AT (TIMESTAMP => '2026-01-01')",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) shouldBe Denied(MetadataFilterRewriter.InexactRefusal)
  }

  "a sample on a table the filter does not narrow" should "pass untouched" in {
    val effSet = eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    go("SELECT * FROM tpch1.customer USING SAMPLE 1", effSet) shouldBe Passthrough
    go("SELECT * FROM tpch1.customer TABLESAMPLE 10%", effSet) shouldBe Passthrough
  }

  "a sample of a subquery over a filtered system-catalog read" should "be rewritten" in {
    // The way out the refusal points to: the sample applies to the derived table, which the
    // filter leaves alone, and the read inside it is narrowed as usual.
    go(
      "SELECT * FROM (SELECT * FROM information_schema.tables) USING SAMPLE 10%",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) match
      case Rewritten(sql) =>
        sql should include("table_schema = 'tpch1' AND table_name = 'customer'")
        sql should endWith("USING SAMPLE 10%")
      case other => fail(s"expected Rewritten, got $other")
  }

  // ---- row-count estimates withheld from row-policy holders -------------------------------
  //
  // `duckdb_tables().estimated_size` is DuckDB's whole-table row estimate: a row policy hides
  // rows, so a principal holding one gets the column NULL, as MCP withholds counts
  // (McpCatalogReach.countsRows). Fail closed like MCP: any row policy, whatever table it names.
  // The other listings a non-superuser may call carry no cardinality (duckdb_columns(),
  // duckdb_schemas(), duckdb_views() and the four information_schema views).

  private def rowPolicy(table: String = "*") =
    ai.starlake.quack.ondemand.state.RoleRowPolicy("rlp-1", "r-1", "*", "*", table, "region = 'EU'")

  private def withRowPolicy(e: EffectiveSet): EffectiveSet = e.copy(rowPolicies = List(rowPolicy()))

  private val WithheldEstimate = "REPLACE(CAST(NULL AS BIGINT) AS estimated_size)"

  "row-count estimates" should "be NULL in a narrowed duckdb_tables() of a row-policy holder" in {
    go(
      "SELECT table_name, estimated_size FROM duckdb_tables()",
      withRowPolicy(eff(tenantUser, grant("acme_tpch", "tpch1", "customer")))
    ) match
      case Rewritten(sql) =>
        sql should include(WithheldEstimate)
        sql should include("schema_name = 'tpch1' AND table_name = 'customer'")
      case other => fail(s"expected Rewritten, got $other")
  }

  it should "stay in the listing of a principal without a row policy" in {
    go(
      "SELECT table_name, estimated_size FROM duckdb_tables()",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) match
      case Rewritten(sql) => sql should not include "REPLACE"
      case other          => fail(s"expected Rewritten, got $other")
  }

  it should "be NULL for a row-policy holder the filter does not narrow (*.*.* ALL)" in {
    val e = withRowPolicy(eff(tenantUser, grant("*", "*", "*", "ALL")))
    rw.narrows(e, ctx) shouldBe true
    go("SELECT table_name, estimated_size FROM duckdb_tables()", e) match
      case Rewritten(sql) =>
        sql should include(WithheldEstimate)
        // Not narrowed to grants: the listing keeps every catalog it had.
        sql should not include "database_name"
        sql should include(") duckdb_tables")
      case other => fail(s"expected Rewritten, got $other")
    // Listings without an estimate are left exactly as written.
    go("SELECT * FROM information_schema.tables", e) shouldBe Passthrough
    go("SELECT * FROM duckdb_views()", e) shouldBe Passthrough
    go("SELECT * FROM duckdb_columns()", e) shouldBe Passthrough
    go("SELECT * FROM tpch1.customer", e) shouldBe Passthrough
    go("SHOW TABLES", e) shouldBe Passthrough
  }

  it should "be NULL for a row-policy holder with an explicit information_schema grant" in {
    val e = withRowPolicy(
      eff(tenantUser, grant("acme_tpch", "information_schema", "*"), grant("acme_tpch", "*", "*"))
    )
    go("SELECT * FROM duckdb_tables() t", e) match
      case Rewritten(sql) =>
        sql should include(WithheldEstimate)
        sql should include(") t")
      case other => fail(s"expected Rewritten, got $other")
    go("SELECT * FROM information_schema.tables", e) shouldBe Passthrough
  }

  it should "be NULL wherever duckdb_tables() sits in a wildcard holder's statement" in {
    val e = withRowPolicy(eff(tenantUser, grant("*", "*", "*", "ALL")))
    go(
      "WITH t AS (SELECT * FROM duckdb_tables()) SELECT (SELECT max(estimated_size) FROM " +
        "duckdb_tables()) AS m FROM t UNION ALL SELECT estimated_size FROM duckdb_tables()",
      e
    ) match
      case Rewritten(sql) =>
        sql.split(java.util.regex.Pattern.quote(WithheldEstimate), -1).length - 1 shouldBe 3
      case other => fail(s"expected Rewritten, got $other")
  }

  it should "refuse a wildcard holder's duckdb_tables it cannot rewrite" in {
    val e = withRowPolicy(eff(tenantUser, grant("*", "*", "*", "ALL")))
    go("SELECT * FROM duckdb_tables", e) shouldBe a[Denied]
    go("SELECT * FROM main.duckdb_tables()", e) shouldBe a[Denied]
    go("SELECT * FROM query('SELECT estimated_size FROM duckdb_tables()')", e) shouldBe a[Denied]
    go(
      "SELECT c_custkey FROM tpch1.customer ORDER BY (SELECT max(estimated_size) FROM " +
        "duckdb_tables())",
      e
    ) shouldBe a[Denied]
    go(
      "CREATE TABLE tpch1.sizes AS SELECT estimated_size FROM duckdb_tables()",
      e
    ) shouldBe a[Denied]
  }

  it should "keep superusers' estimates" in {
    go("SELECT * FROM duckdb_tables()", withRowPolicy(eff(superuser))) shouldBe Passthrough
  }

  it should "leave a wildcard holder's quack ATTACH sync working" in {
    // The quack client's table sync (duckdb-quack's quack_table.cpp GetLoadQuery) is rewritten,
    // its schema sync left alone: neither is denied.
    val e = withRowPolicy(eff(tenantUser, grant("*", "*", "*", "ALL")))
    go(
      "SELECT schema_oid, sql, 'table'\nFROM duckdb_tables()\nUNION ALL\n" +
        "SELECT schema_oid, view_name, 'view'\nFROM duckdb_views()",
      e
    ) match
      case Rewritten(sql) =>
        sql should include(WithheldEstimate)
        sql should include("FROM duckdb_views()")
      case other => fail(s"expected Rewritten, got $other")
    go(
      "WITH RECURSIVE schema_tree AS (SELECT oid, database_name, [schema_name] AS schema_path " +
        "FROM duckdb_schemas() WHERE parent_schema_oid IS NULL UNION ALL SELECT nested.oid, " +
        "nested.database_name, list_append(parent.schema_path, nested.schema_name) FROM " +
        "duckdb_schemas() nested JOIN schema_tree parent ON nested.parent_schema_oid = parent.oid) " +
        "SELECT oid, database_name, schema_path, current_database() FROM schema_tree",
      e
    ) shouldBe Passthrough
  }

  it should "read NULL on DuckDB, every other column kept in place" in {
    val conn = java.sql.DriverManager.getConnection("jdbc:duckdb:")
    try
      val st = conn.createStatement()
      st.execute("ATTACH ':memory:' AS acme_tpch")
      st.execute("CREATE SCHEMA acme_tpch.tpch1")
      st.execute("CREATE TABLE acme_tpch.tpch1.customer AS SELECT range AS id FROM range(10)")
      def columns(sql: String): List[String] =
        val md = st.executeQuery(s"SELECT * FROM ($sql) LIMIT 0").getMetaData
        (1 to md.getColumnCount).map(md.getColumnName).toList
      def estimate(sql: String): Option[Long] =
        val rs = st.executeQuery(sql)
        rs.next() shouldBe true
        val v = rs.getLong("estimated_size")
        Option.unless(rs.wasNull)(v)
      val original =
        "SELECT * FROM duckdb_tables() WHERE table_name = 'customer'"
      estimate(original) shouldBe Some(10L)
      List(
        withRowPolicy(eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))),
        withRowPolicy(eff(tenantUser, grant("*", "*", "*", "ALL")))
      ).foreach { e =>
        go(original, e) match
          case Rewritten(sql) =>
            estimate(sql) shouldBe None
            columns(sql) shouldBe columns(original)
          case other => fail(s"expected Rewritten, got $other")
      }
    finally conn.close()
  }

  // ------------------------------------------------------------------
  // Comments (#494)
  // ------------------------------------------------------------------

  private val rwOpa = new MetadataFilterRewriter(enabled = true, opaTenant = _ == "acme")

  private def mask(table: String, column: String, catalog: String = "*", schema: String = "tpch1") =
    ai.starlake.quack.ondemand.state.RoleColumnPolicy(
      s"rcp-$column",
      "r-1",
      catalog,
      schema,
      table,
      column,
      "mask",
      Some("'***'")
    )

  private def withMasks(e: EffectiveSet, ps: ai.starlake.quack.ondemand.state.RoleColumnPolicy*) =
    e.copy(columnPolicies = ps.toList)

  private val EmailRows =
    "lower(schema_name) = lower('tpch1') AND lower(table_name) = lower('customer') AND " +
      "lower(column_name) = lower('c_email')"

  private val tenantAdmin =
    RbacUser(id = "u-2", tenant = Some("acme"), username = "erin", kind = "admin")

  "comments" should "be NULL for a masked column in a narrowed duckdb_columns()" in {
    go(
      "SELECT column_name, comment FROM duckdb_columns()",
      withMasks(
        eff(tenantUser, grant("acme_tpch", "tpch1", "customer")),
        mask("customer", "c_email")
      )
    ) match
      case Rewritten(sql) =>
        sql should include(s"CASE WHEN ($EmailRows) THEN NULL ELSE comment END AS comment")
        sql should include(s"CASE WHEN ($EmailRows) THEN map() ELSE tags END AS tags")
        sql should include("schema_name = 'tpch1' AND table_name = 'customer'")
      case other => fail(s"expected Rewritten, got $other")
  }

  it should "be NULL for a masked column in information_schema.columns" in {
    go(
      "SELECT column_name, COLUMN_COMMENT FROM information_schema.columns",
      withMasks(
        eff(tenantUser, grant("acme_tpch", "tpch1", "customer")),
        mask("customer", "c_email")
      )
    ) match
      case Rewritten(sql) =>
        sql should include(
          "CASE WHEN (lower(table_schema) = lower('tpch1') AND lower(table_name) = " +
            "lower('customer') AND lower(column_name) = lower('c_email')) THEN NULL ELSE " +
            "COLUMN_COMMENT END AS COLUMN_COMMENT"
        )
      case other => fail(s"expected Rewritten, got $other")
  }

  it should "OR the policies, pin a named catalog and leave a wildcard part out" in {
    val e = withMasks(
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer")),
      mask("customer", "c_email"),
      mask("orders", "o_note", catalog = "acme_tpch", schema = "*")
    )
    go("SELECT * FROM duckdb_columns()", e) match
      case Rewritten(sql) =>
        sql should include(
          s"CASE WHEN ($EmailRows) OR (lower(database_name) = lower('acme_tpch') AND " +
            "lower(table_name) = lower('orders') AND lower(column_name) = lower('o_note')) THEN " +
            "NULL ELSE comment END AS comment"
        )
      case other => fail(s"expected Rewritten, got $other")
  }

  it should "stay whole for a principal with no column policy in a QoD tenant" in {
    go(
      "SELECT * FROM duckdb_columns()",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    ) match
      case Rewritten(sql) => sql should not include "REPLACE"
      case other          => fail(s"expected Rewritten, got $other")
    go("SELECT * FROM duckdb_columns()", eff(tenantUser, grant("*", "*", "*", "ALL"))) shouldBe
      Passthrough
  }

  it should "be NULL for a *.*.* ALL holder's masked column, every other listing left alone" in {
    val e = withMasks(eff(tenantUser, grant("*", "*", "*", "ALL")), mask("customer", "c_email"))
    rw.narrows(e, ctx) shouldBe true
    go("SELECT * FROM duckdb_columns()", e) match
      case Rewritten(sql) =>
        sql should include(s"CASE WHEN ($EmailRows) THEN NULL ELSE comment END AS comment")
        // Not narrowed to grants.
        sql should not include "WHERE"
        sql should include(") duckdb_columns")
      case other => fail(s"expected Rewritten, got $other")
    go("SELECT * FROM information_schema.columns c", e) match
      case Rewritten(sql) =>
        sql should include("ELSE COLUMN_COMMENT END AS COLUMN_COMMENT")
        sql should include(") c")
      case other => fail(s"expected Rewritten, got $other")
    go("SELECT * FROM information_schema.tables", e) shouldBe Passthrough
    go("SELECT * FROM duckdb_tables()", e) shouldBe Passthrough
    go("SELECT * FROM duckdb_views()", e) shouldBe Passthrough
    go("SELECT * FROM tpch1.customer", e) shouldBe Passthrough
    go("SHOW TABLES", e) shouldBe Passthrough
    go("SELECT * FROM system.information_schema.tables", e) shouldBe Passthrough
  }

  it should "refuse a *.*.* ALL holder's column listing it cannot rewrite" in {
    val e = withMasks(eff(tenantUser, grant("*", "*", "*", "ALL")), mask("customer", "c_email"))
    go("SELECT * FROM system.information_schema.columns", e) shouldBe
      Denied(MetadataFilterRewriter.CrossCatalogRefusal)
    go("SELECT * FROM duckdb_columns", e) shouldBe a[Denied]
    go("SELECT * FROM main.duckdb_columns()", e) shouldBe a[Denied]
    go("SELECT * FROM query('SELECT comment FROM duckdb_columns()')", e) shouldBe a[Denied]
    go(
      "SELECT c_custkey FROM tpch1.customer ORDER BY (SELECT max(comment) FROM duckdb_columns())",
      e
    ) shouldBe a[Denied]
    go("CREATE VIEW v AS SELECT * FROM information_schema.columns", e) shouldBe a[Denied]
  }

  it should "be NULL wherever duckdb_columns() sits in a rewritable position" in {
    val e = withMasks(eff(tenantUser, grant("*", "*", "*", "ALL")), mask("customer", "c_email"))
    go(
      "WITH c AS (SELECT * FROM duckdb_columns()) SELECT (SELECT max(comment) FROM " +
        "duckdb_columns()) AS m FROM c UNION ALL SELECT comment FROM duckdb_columns()",
      e
    ) match
      case Rewritten(sql) =>
        sql
          .split(java.util.regex.Pattern.quote("ELSE comment END AS comment"), -1)
          .length - 1 shouldBe
          3
      case other => fail(s"expected Rewritten, got $other")
  }

  it should "all be NULL for a member of an OPA tenant, in every listing that carries one" in {
    val e = eff(tenantUser, grant("*", "*", "*", "ALL"))
    rwOpa.narrows(e, ctx) shouldBe true
    for fn <- List("duckdb_tables", "duckdb_views", "duckdb_schemas", "duckdb_columns") do
      go(s"SELECT * FROM $fn()", e, rwOpa) match
        case Rewritten(sql) =>
          sql should include("CASE WHEN true THEN NULL ELSE comment END AS comment")
          sql should include("CASE WHEN true THEN map() ELSE tags END AS tags")
        case other => fail(s"$fn: expected Rewritten, got $other")
    go("SELECT * FROM information_schema.tables", e, rwOpa) match
      case Rewritten(sql) =>
        sql should include("CASE WHEN true THEN NULL ELSE TABLE_COMMENT END AS TABLE_COMMENT")
      case other => fail(s"expected Rewritten, got $other")
    go("SELECT * FROM information_schema.columns", e, rwOpa) match
      case Rewritten(sql) =>
        sql should include("CASE WHEN true THEN NULL ELSE COLUMN_COMMENT END AS COLUMN_COMMENT")
      case other => fail(s"expected Rewritten, got $other")
    // No comment column: left as written.
    go("SELECT * FROM information_schema.schemata", e, rwOpa) shouldBe Passthrough
    go("SELECT * FROM information_schema.views", e, rwOpa) shouldBe Passthrough
    // The other tenant is not OPA's.
    val globex = eff(tenantUser.copy(tenant = Some("globex")), grant("*", "*", "*", "ALL"))
    go("SELECT * FROM duckdb_tables()", globex, rwOpa) shouldBe Passthrough
  }

  it should "combine with a row-policy holder's withheld estimate" in {
    val e = withRowPolicy(eff(tenantUser, grant("*", "*", "*", "ALL")))
    go("SELECT * FROM duckdb_tables()", e, rwOpa) match
      case Rewritten(sql) =>
        sql should include(
          "REPLACE(CAST(NULL AS BIGINT) AS estimated_size, CASE WHEN true THEN NULL ELSE " +
            "comment END AS comment"
        )
      case other => fail(s"expected Rewritten, got $other")
  }

  it should "keep a narrowed OPA member's listings narrowed, comments NULL" in {
    go(
      "SELECT * FROM information_schema.tables",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer")),
      rwOpa
    ) match
      case Rewritten(sql) =>
        sql should include("ELSE TABLE_COMMENT END AS TABLE_COMMENT")
        sql should include("table_schema = 'tpch1' AND table_name = 'customer'")
      case other => fail(s"expected Rewritten, got $other")
    go(
      "SELECT * FROM information_schema.views",
      eff(tenantUser, grant("acme_tpch", "tpch1", "customer")),
      rwOpa
    ) match
      case Rewritten(sql) => sql should not include "REPLACE"
      case other          => fail(s"expected Rewritten, got $other")
  }

  it should "stay whole for the tenant's admin, OPA tenant or policy alike" in {
    val e = withMasks(eff(tenantAdmin, grant("*", "*", "*", "ALL")), mask("customer", "c_email"))
    go("SELECT * FROM duckdb_columns()", e) shouldBe Passthrough
    go("SELECT * FROM duckdb_columns()", e, rwOpa) shouldBe Passthrough
  }

  it should "not spare an admin's token that drops the admin standing" in {
    val e = withMasks(eff(tenantAdmin, grant("*", "*", "*", "ALL")), mask("customer", "c_email"))
      .copy(restriction =
        Some(ai.starlake.quack.ondemand.auth.TokenRestriction.Unrestricted.copy(dropAdmin = true))
      )
    go("SELECT * FROM duckdb_columns()", e) match
      case Rewritten(sql) => sql should include("ELSE comment END AS comment")
      case other          => fail(s"expected Rewritten, got $other")
  }

  it should "all be NULL for a non-superuser with no tenant (fail closed)" in {
    val e = eff(tenantUser.copy(tenant = None), grant("*", "*", "*", "ALL"))
    go("SELECT * FROM duckdb_columns()", e) match
      case Rewritten(sql) => sql should include("CASE WHEN true THEN NULL ELSE comment END")
      case other          => fail(s"expected Rewritten, got $other")
  }

  it should "leave an OPA member's quack ATTACH sync working" in {
    val e = eff(tenantUser, grant("*", "*", "*", "ALL"))
    go(
      "SELECT schema_oid, sql, 'table'\nFROM duckdb_tables()\nUNION ALL\n" +
        "SELECT schema_oid, view_name, 'view'\nFROM duckdb_views()",
      e,
      rwOpa
    ) shouldBe a[Rewritten]
    go(
      "WITH RECURSIVE schema_tree AS (SELECT oid, database_name, [schema_name] AS schema_path " +
        "FROM duckdb_schemas() WHERE parent_schema_oid IS NULL UNION ALL SELECT nested.oid, " +
        "nested.database_name, list_append(parent.schema_path, nested.schema_name) FROM " +
        "duckdb_schemas() nested JOIN schema_tree parent ON nested.parent_schema_oid = parent.oid) " +
        "SELECT oid, database_name, schema_path, current_database() FROM schema_tree " +
        "WHERE database_name NOT IN ('system', 'temp') ORDER BY (database_name = " +
        "current_database()) DESC, database_name, length(schema_path), schema_path",
      e,
      rwOpa
    ) match
      case Rewritten(sql) =>
        sql
          .split(java.util.regex.Pattern.quote("ELSE comment END AS comment"), -1)
          .length - 1 shouldBe
          2
      case other => fail(s"expected Rewritten, got $other")
  }

  it should "read NULL on DuckDB, every column kept in place with its type" in {
    val conn = java.sql.DriverManager.getConnection("jdbc:duckdb:")
    try
      val st = conn.createStatement()
      st.execute("ATTACH ':memory:' AS acme_tpch")
      st.execute("CREATE SCHEMA acme_tpch.tpch1")
      st.execute("CREATE TABLE acme_tpch.tpch1.customer (c_custkey INTEGER, c_email VARCHAR)")
      st.execute("COMMENT ON TABLE acme_tpch.tpch1.customer IS 'the customers'")
      st.execute("COMMENT ON COLUMN acme_tpch.tpch1.customer.c_email IS 'the email'")
      st.execute("COMMENT ON COLUMN acme_tpch.tpch1.customer.c_custkey IS 'the key'")
      def columns(sql: String): List[(String, String)] =
        val md = st.executeQuery(s"SELECT * FROM ($sql) LIMIT 0").getMetaData
        (1 to md.getColumnCount).map(i => md.getColumnName(i) -> md.getColumnTypeName(i)).toList
      def comments(sql: String, nameCol: String, commentCol: String): Map[String, Option[String]] =
        val rs  = st.executeQuery(sql)
        val out = Map.newBuilder[String, Option[String]]
        while rs.next() do out += rs.getString(nameCol) -> Option(rs.getString(commentCol))
        out.result()
      val masked = withMasks(
        eff(tenantUser, grant("acme_tpch", "tpch1", "customer")),
        mask("customer", "c_email")
      )
      val opa  = eff(tenantUser, grant("*", "*", "*", "ALL"))
      val cols =
        "SELECT * FROM duckdb_columns() WHERE database_name = 'acme_tpch' AND table_name = 'customer'"
      val isCols = "SELECT * FROM information_schema.columns WHERE table_name = 'customer'"
      val tabs   = "SELECT * FROM duckdb_tables() WHERE table_name = 'customer'"
      val isTabs = "SELECT * FROM information_schema.tables WHERE table_name = 'customer'"
      def rewritten(sql: String, e: EffectiveSet, r: MetadataFilterRewriter): String =
        go(sql, e, r) match
          case Rewritten(s) =>
            columns(s) shouldBe columns(sql)
            s
          case other => fail(s"expected Rewritten, got $other")
      comments(rewritten(cols, masked, rw), "column_name", "comment") shouldBe
        Map("c_custkey" -> Some("the key"), "c_email" -> None)
      comments(rewritten(isCols, masked, rw), "column_name", "COLUMN_COMMENT") shouldBe
        Map("c_custkey" -> Some("the key"), "c_email" -> None)
      comments(rewritten(cols, opa, rwOpa), "column_name", "comment") shouldBe
        Map("c_custkey" -> None, "c_email" -> None)
      comments(rewritten(tabs, opa, rwOpa), "table_name", "comment") shouldBe
        Map("customer" -> None)
      comments(rewritten(isTabs, opa, rwOpa), "table_name", "TABLE_COMMENT") shouldBe
        Map("customer" -> None)
    finally conn.close()
  }

  "a nested schema" should "be in no narrowed listing, whatever grant its last name matches" in {
    val dir  = java.nio.file.Files.createTempDirectory("qod-nested-listing")
    val conn = java.sql.DriverManager.getConnection("jdbc:duckdb:")
    try
      val st = conn.createStatement()
      st.execute("INSTALL ducklake")
      st.execute("LOAD ducklake")
      st.execute(s"ATTACH 'ducklake:$dir/meta.db' AS acme_tpch (DATA_PATH '$dir/data/')")
      List(
        "CREATE SCHEMA acme_tpch.tpch1",
        "CREATE SCHEMA acme_tpch.hr",
        "CREATE SCHEMA acme_tpch.hr.tpch1",
        "CREATE SCHEMA acme_tpch.hr.only_nested",
        "CREATE TABLE acme_tpch.tpch1.customer (id INTEGER, shared VARCHAR)",
        "CREATE VIEW acme_tpch.tpch1.v AS SELECT 1 AS shown",
        // A twin of each flat entry, and an entry of its own.
        "CREATE TABLE acme_tpch.hr.tpch1.customer (id INTEGER, shared INTEGER, salary INTEGER)",
        "CREATE VIEW acme_tpch.hr.tpch1.v AS SELECT 2 AS hidden",
        "CREATE TABLE acme_tpch.hr.tpch1.secret (salary INTEGER)",
        "CREATE VIEW acme_tpch.hr.tpch1.secret_view AS SELECT 3 AS hidden",
        "CREATE TABLE acme_tpch.hr.only_nested.deep (salary INTEGER)",
        "USE acme_tpch.tpch1"
      ).foreach(st.execute)
      def rows(sql: String, e: EffectiveSet): List[String] =
        go(sql, e) match
          case Rewritten(filtered) =>
            val rs  = st.executeQuery(filtered)
            val n   = rs.getMetaData.getColumnCount
            val out = List.newBuilder[String]
            while rs.next() do out += (1 to n).map(rs.getString).mkString(".")
            out.result().sorted
          case other => fail(s"expected Rewritten, got $other")
      List(
        grant("acme_tpch", "tpch1", "*"),
        grant("*", "*", "*", "RO")
      ).foreach { g =>
        val e        = eff(tenantUser, g)
        val everyone = g.schemaName == "*"
        val columns  = List("tpch1.customer.id", "tpch1.customer.shared", "tpch1.v.shown")
        rows("SHOW TABLES", e) shouldBe List("customer", "v")
        rows(
          "SELECT table_schema, table_name FROM information_schema.tables " +
            "WHERE table_catalog = 'acme_tpch'",
          e
        ) shouldBe List("tpch1.customer", "tpch1.v")
        rows(
          "SELECT table_schema, table_name, column_name FROM information_schema.columns " +
            "WHERE table_catalog = 'acme_tpch'",
          e
        ) shouldBe columns
        rows(
          "SELECT table_schema, table_name, view_definition FROM information_schema.views " +
            "WHERE table_catalog = 'acme_tpch' AND table_schema = 'tpch1'",
          e
        ) should have size 1
        rows(
          "SELECT schema_name FROM information_schema.schemata WHERE catalog_name = 'acme_tpch'",
          e
        ) shouldBe (if everyone then List("hr", "main", "tpch1") else List("tpch1"))
        rows("SELECT schema_name, table_name FROM duckdb_tables()", e) shouldBe
          List("tpch1.customer")
        rows(
          "SELECT schema_name, view_name FROM duckdb_views() WHERE schema_name = 'tpch1'",
          e
        ) shouldBe List("tpch1.v")
        rows(
          "SELECT schema_name, table_name, column_name FROM duckdb_columns() " +
            "WHERE schema_name = 'tpch1'",
          e
        ) shouldBe columns
        rows(
          "SELECT schema_name FROM duckdb_schemas() WHERE database_name = 'acme_tpch'",
          e
        ) shouldBe (if everyone then List("hr", "main", "tpch1") else List("main", "tpch1"))
      }
    finally conn.close()
  }

  "the information_schema listings" should "answer as DuckDB's own views, in their order" in {
    val conn = java.sql.DriverManager.getConnection("jdbc:duckdb:")
    try
      val st = conn.createStatement()
      List(
        "CREATE SCHEMA s",
        "CREATE TABLE s.t (id INTEGER NOT NULL DEFAULT 7, d DECIMAL(9, 2), g AS (id + 1))",
        "COMMENT ON TABLE s.t IS 'a table'",
        "COMMENT ON COLUMN s.t.d IS 'a column'",
        "CREATE VIEW s.v AS SELECT id FROM s.t",
        "COMMENT ON VIEW s.v IS 'a view'",
        "CREATE TEMP TABLE scratch (i INTEGER)"
      ).foreach(st.execute)
      def read(source: String): (List[(String, String)], List[List[String]]) =
        val rs   = st.executeQuery(s"SELECT * FROM $source")
        val md   = rs.getMetaData
        val n    = md.getColumnCount
        val rows = List.newBuilder[List[String]]
        while rs.next() do rows += (1 to n).map(rs.getString).toList
        ((1 to n).map(i => md.getColumnName(i) -> md.getColumnTypeName(i)).toList, rows.result())
      FilterableTables.foreach { meta =>
        withClue(meta) {
          val theirs = read(s"information_schema.$meta")
          theirs._2 should not be empty
          read(flatRows(meta)) shouldBe theirs
        }
      }
    finally conn.close()
  }

  it should "answer at once on a SHOW TABLES and on dollar signs, however long the text" in {
    val e      = eff(tenantUser, grant("acme_tpch", "tpch1", "customer"))
    val blanks = " " * 300000
    BoundedRun(5.seconds)(go(s"SHOW TABLES${blanks}x", e)) shouldBe a[Denied]
    BoundedRun(5.seconds)(go(s"SHOW TABLES$blanks;$blanks", e)) shouldBe a[Rewritten]

    def literals(text: String) =
      BoundedRun(5.seconds)(MetadataFilterRewriter.Literals.of(text, backslashEscapes = false))
    literals("$1 " * 500000) shouldBe Nil
    literals("$a$x$a$" * 200000) should have size 200000
  }
