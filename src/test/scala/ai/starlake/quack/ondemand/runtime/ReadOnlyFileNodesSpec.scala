package ai.starlake.quack.ondemand.runtime

import ai.starlake.quack.edge.adapter.{HealthProbe, QuackHttpClient}
import ai.starlake.quack.edge.authz.{NodeKeys, NodePrincipal, PolicyVersions, ReadOnlyCatalogs}
import org.apache.arrow.memory.RootAllocator
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Path, StandardCopyOption}
import java.util.Comparator

/** A read-only `duckdb-file` database on real nodes: two of them attach one file with the SQL the
  * spawn script writes for it. Cancelled without a qod-node build.
  */
class ReadOnlyFileNodesSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll:

  private val allocator = new RootAllocator()
  private val client    = new QuackHttpClient(allocator)
  private var dir: Path = null
  private var started   = List.empty[LiveQodNode]

  private def keys(readOnly: ReadOnlyCatalogs) =
    new NodeKeys(
      NodeKeys.randomSecret(),
      "http://127.0.0.1:1",
      readOnlyCatalogs = readOnly,
      versions = PolicyVersions.zero
    )

  /** The SQL a node of a database on `file` runs at start. */
  private def initSql(file: Path, readOnly: Boolean): String =
    val secrets =
      NodeSecretFiles.writePrivateDir(Map(NodeSecretFiles.TokenKey -> "t"), Some(dir))
    val builder =
      new java.lang.ProcessBuilder("bash", "scripts/spawn-quack-node.sh", "21999")
        .redirectError(java.lang.ProcessBuilder.Redirect.INHERIT)
    val env = builder.environment()
    env.keySet.removeIf(k => k.startsWith("QOD_S3_") || k.startsWith("QOD_AZURE_"))
    List(
      "QOD_SPAWN_DRY_RUN"          -> "1",
      "kind"                       -> "duckdb-file",
      "dbName"                     -> "sales",
      "catalogAlias"               -> "sales",
      "schemaName"                 -> "main",
      "dataPath"                   -> file.toString,
      NodeSecretFiles.DirEnv       -> secrets.toString,
      NodeSecretFiles.EphemeralEnv -> "1"
    ).foreach((k, v) => env.put(k, v))
    if readOnly then env.put("readOnly", "true")
    val p   = builder.start()
    val out = new String(p.getInputStream.readAllBytes())
    p.waitFor() shouldBe 0
    out

  private def startNode(
      file: Path,
      readOnly: Boolean = true,
      catalogs: ReadOnlyCatalogs = _ => Set("sales")
  ): LiveQodNode =
    val at = Files.createTempDirectory(dir, "node")
    val n  = LiveQodNode.start(at, initSql(file, readOnly), keys = keys(catalogs))
    started = n :: started
    n

  private def stop(n: LiveQodNode): Unit =
    n.stop()
    started = started.filterNot(_ eq n)

  /** A file with one table, written and closed by a node of its own. */
  private def publish(name: String, value: Int = 1): Path =
    val file = dir.resolve(name)
    val n    = startNode(file, readOnly = false, catalogs = ReadOnlyCatalogs.none)
    n.query(client, s"CREATE TABLE sales.main.t AS SELECT $value AS v").isRight shouldBe true
    n.query(client, "CHECKPOINT sales").isRight shouldBe true
    stop(n)
    file

  private def probe(n: LiveQodNode, schema: String): Either[String, List[String]] =
    val sql = HealthProbe
      .schemaSql(Map("dbName" -> "sales", "schemaName" -> schema, "readOnly" -> "true"))
      .get
    n.query(client, sql, NodePrincipal.System)

  override def beforeAll(): Unit = dir =
    Files.createTempDirectory("qod-read-only-file").toRealPath()

  override def afterAll(): Unit =
    started.foreach(_.stop())
    allocator.close()
    val tree = Files.walk(dir)
    try
      tree.sorted(Comparator.reverseOrder()).forEach { p =>
        p.toFile.setWritable(true, true)
        Files.deleteIfExists(p)
      }
    finally tree.close()

  private def needsNode(): Unit =
    assume(QodNodeTestBinary.path.nonEmpty, "no qod-node binary (QOD_NODE_BIN or a local build)")

  "two nodes" should "read one read-only file at the same time" in {
    needsNode()
    val file  = publish("shared.duckdb")
    val nodes = List(startNode(file), startNode(file))
    nodes.foreach { n =>
      n.query(client, "SELECT v FROM sales.main.t") shouldBe Right(List("1"))
      probe(n, "main").isRight shouldBe true
    }
    nodes.foreach(stop)
  }

  they should "not share a writable one" in {
    needsNode()
    val file   = publish("writable.duckdb")
    val first  = startNode(file, readOnly = false, catalogs = ReadOnlyCatalogs.none)
    val second = startNode(file, readOnly = false, catalogs = ReadOnlyCatalogs.none)
    first.query(client, "SELECT v FROM sales.main.t") shouldBe Right(List("1"))
    second.query(client, "SELECT v FROM sales.main.t").isLeft shouldBe true
    List(first, second).foreach(stop)
  }

  they should "move to a replaced file one at a time" in {
    needsNode()
    val file = publish("current.duckdb")
    val old  = startNode(file)
    Files.move(publish("next.duckdb", value = 2), file, StandardCopyOption.REPLACE_EXISTING)
    val fresh = startNode(file)
    old.query(client, "SELECT v FROM sales.main.t") shouldBe Right(List("1"))
    fresh.query(client, "SELECT v FROM sales.main.t") shouldBe Right(List("2"))
    List(old, fresh).foreach(stop)
  }

  "a read-only file" should "be served from a folder the node cannot write to" in {
    needsNode()
    val folder = Files.createDirectory(dir.resolve("published"))
    val file   = Files.move(publish("locked.duckdb"), folder.resolve("locked.duckdb"))
    file.toFile.setReadOnly()
    folder.toFile.setWritable(false, false)
    val n = startNode(file)
    try
      Files.isWritable(folder) shouldBe false
      n.query(client, "SELECT v FROM sales.main.t") shouldBe Right(List("1"))
      probe(n, "main").isRight shouldBe true
    finally
      stop(n)
      folder.toFile.setWritable(true, true)
  }

  it should "refuse a superuser's writes, and to be detached or attached again" in {
    needsNode()
    val file = publish("published.duckdb")
    val n    = startNode(file)
    List(
      "INSERT INTO sales.main.t VALUES (2)",
      "CREATE TABLE sales.main.x (v INTEGER)",
      "CREATE SCHEMA sales.s",
      "DETACH sales",
      s"ATTACH OR REPLACE '$file' AS sales"
    ).foreach { sql =>
      withClue(s"$sql -> ") {
        n.query(client, sql).left.toOption.getOrElse("ran") should include(
          "QoD: catalog sales is read-only"
        )
      }
    }
    n.query(client, "SELECT count(*) FROM sales.main.t") shouldBe Right(List("1"))
    stop(n)
  }

  it should "fail the health check when its schema or the file is missing, and create neither" in {
    needsNode()
    val n = startNode(publish("no-schema.duckdb"))
    probe(n, "reporting").left.toOption.getOrElse("passed") should include(
      HealthProbe.ReadOnlySchemaMissing
    )
    stop(n)
    val missing = dir.resolve("missing.duckdb")
    val m       = startNode(missing)
    probe(m, "main").left.toOption.getOrElse("passed") should include(
      HealthProbe.ReadOnlyFileNotAttached
    )
    Files.exists(missing) shouldBe false
    stop(m)
  }
