package ai.starlake.quack.it

import ai.starlake.quack.it.authz.AuthzStack
import ai.starlake.quack.ondemand.exports.WeedStore
import ai.starlake.quack.ondemand.runtime.QodNodeTestBinary
import ai.starlake.quack.ondemand.state.testkit.TestPostgres
import io.circe.Json
import io.circe.parser.parse
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.net.{InetSocketAddress, Socket, URI}
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.file.{Files, Path}
import java.sql.DriverManager
import java.time.Duration
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.{Try, Using}

/** Query exports (issue 495) against a real manager booted in-process ([[AuthzStack]]), a live node
  * and a SeaweedFS store: a user under a mask and a row policy exports through a read-only token,
  * and through their session, and downloads exactly what their own SELECT shows, as CSV and as
  * Parquet. A token's row limit, a write, a cancel, a revoked token, a disabled user and a manager
  * that stops publish nothing. Nothing on the way is a test double.
  *
  * Every test CANCELS (never fails) on Windows, without the test Postgres, without a qod-node build
  * (`QOD_NODE_BIN`) or without `weed` (`QOD_DEMO_WEED_BIN` or PATH). A setup step that fails for
  * any other reason fails every test.
  */
class ExportEndToEndSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll:

  private val run    = java.lang.Long.toHexString(System.nanoTime() & 0xffffffL)
  private val Acme   = s"acmeexportx$run"
  private val Pw     = "alice-export-e2e-pw-1"
  private val Bucket = "exports"
  private val Prefix = s"$Acme/alice/"

  /** What alice's grants, mask and row policy leave of `orders`. */
  private val Visible = (1 to 9 by 2).map(i => s"$i,alice,****").toList

  private val Orders = "SELECT o_id, o_owner, o_card FROM orders ORDER BY o_id"

  /** Rows from the first moment, and without end: its export has an upload open and parts on the
    * way until something stops it.
    */
  private val Endless =
    "SELECT a.range + b.range AS s FROM range(10000000) a CROSS JOIN range(10000000) b"

  /** Works for hours before its first row: its export waits for its node and has no upload yet. */
  private val Silent = "SELECT count(*) AS c FROM range(10000000) a CROSS JOIN range(10000000) b"

  /** How long a browser's cookie lasts here without activity, and a read that outlives it. The
    * session itself lasts for hours.
    */
  private val CookieLife = 5.seconds
  private val Outlasting = "SELECT n, CAST(sleep_ms(2000) AS INTEGER) AS s FROM range(5) t(n)"

  /** Within what a stopping manager ends its exports and closes the FlightSQL edge: under the 30 s
    * it gives them, so one that only that bound ended would not pass.
    */
  private val StopBound = 15.seconds

  private lazy val missing: Option[String] =
    if scala.util.Properties.isWin then Some("the bash spawn script")
    else if !TestPostgres.reachable then Some("the test Postgres")
    else if QodNodeTestBinary.path.isEmpty then Some("a qod-node build (QOD_NODE_BIN)")
    else if WeedStore.bin.isEmpty then Some("weed (QOD_DEMO_WEED_BIN or PATH)")
    else None

  // The real path: the node resolves symlinks before judging (macOS /var is /private/var).
  private lazy val work: Path = Files.createTempDirectory("qod-export-e2e").toRealPath()
  private lazy val temp: Path = Files.createDirectories(work.resolve("export-tmp"))
  private val http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()
  private def marker(n: String) = s"/* $n-$run */ "

  private final case class Token(id: String, value: String)

  /** What a link gave, without the link: a response's own text names it. */
  private final case class Fetched(bytes: Array[Byte], disposition: String)

  private var weed: WeedStore.Running         = null
  private var stack: AuthzStack               = null
  private var lakeDb                          = "" // acme's DuckLake database, served by `sales`
  private var sideDb                          = "" // a database of acme that no pool serves
  private var session                         = "" // alice's session, as the login body gives it
  private var token: Token                    = null
  private var setupFailure: Option[Throwable] = None

  override def beforeAll(): Unit =
    if missing.isEmpty then
      try
        weed = WeedStore.start()
        weed.createBucket(Bucket)
        stack = new AuthzStack(
          "export_e2e",
          restPort = 20995, // its verdict listener takes 20996
          flightPort = 31395,
          quackPort = 29499,
          relayPort = 20997,
          minNodePort = 23340,
          maxNodePort = 23349,
          filesRoot = work,
          relayed = false,
          userS3Endpoints = weed.endpoint,
          stackPrefixes = List("acmeexportx"),
          // Two public addresses: the links must name the first.
          extraManagerConfig = s"""sessionBrowserIdleSec = ${CookieLife.toSeconds}
               |publicBaseUrl = "https://qod.example.com"
               |auth.management.publicBaseUrl = "https://sso.example.com"
               |queryExport { enabled = true, maxLinkSec = 900, tempDir = "$temp" }""".stripMargin
        )
        stack.boot()
        provision()
      catch case t: Throwable => setupFailure = Some(t)

  override def afterAll(): Unit =
    try if stack != null then stack.stop()
    finally
      if weed != null then weed.stop()
      if missing.isEmpty then
        Try {
          val tree = Files.walk(work)
          try tree.sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.deleteIfExists(p))
          finally tree.close()
        }

  override def withFixture(test: NoArgTest): org.scalatest.Outcome =
    missing match
      case Some(m) => org.scalatest.Canceled(s"the export end to end spec needs $m")
      case None    =>
        setupFailure match
          case Some(t) => org.scalatest.Failed(s"end-to-end setup failed: $t", t)
          case None    => super.withFixture(test)

  // ---------- fixture ----------

  private def obj(fields: (String, Json)*): String  = Json.obj(fields*).noSpaces
  private def s(v: String): Json                    = Json.fromString(v)
  private def field(j: Json, path: String*): String =
    path
      .foldLeft(j.hcursor: io.circe.ACursor)(_.downField(_))
      .as[String]
      .fold(e => throw e, identity)

  private def admin(sql: String): Unit =
    stack
      .flight(sql, "admin", "admin", Acme, "sales", superuser = true)
      .fold(e => throw new IllegalStateException(e), _ => ())

  private def database(name: String, more: (String, Json)*): String =
    val created =
      stack.post(
        "/api/database/create",
        obj((Seq("tenant" -> s(Acme), "name" -> s(name)) ++ more)*)
      )
    field(created, "name")

  private def mint(name: String, axes: (String, Json)*): Token = mintAs(session, name, axes*)

  private def mintAs(owner: String, name: String, axes: (String, Json)*): Token =
    val made = stack.post(
      "/api/auth/pat/create",
      obj((Seq("name" -> s(s"$name-$run"), "verbCeiling" -> s("RO")) ++ axes)*),
      token = owner
    )
    Token(field(made, "id"), field(made, "token"))

  /** A user of acme's who reads `orders` and connects to every pool, by id. */
  private def user(name: String): String =
    val made = stack.post(
      "/api/user/create",
      obj(
        "tenant"   -> s(Acme),
        "username" -> s(name),
        "password" -> s(Pw),
        "roles"    -> Json.arr(s("reader")),
        "groups"   -> Json.arr(s("qod_all_pools"))
      )
    )
    field(made, "id")

  /** A destination of acme's, the folder `folder` of the bucket. */
  private def destination(name: String, folder: String): Unit =
    val (status, body) = addDestination(name, folder)
    withClue(s"$body: ")(status shouldBe 200)

  private def addDestination(name: String, folder: String): (Int, String) =
    stack.postStatus(
      "/api/tenant/export-destination/add",
      obj(
        "tenant"          -> s(Acme),
        "name"            -> s(name),
        "location"        -> s(s"s3://$Bucket/$folder/"),
        "accessKeyId"     -> s(WeedStore.Key),
        "secretAccessKey" -> s(WeedStore.Secret),
        "endpoint"        -> s(weed.endpoint),
        "region"          -> s("us-east-1"),
        "urlStyle"        -> s("path")
      )
    )

  private def provision(): Unit =
    stack.post(
      "/api/tenant/create",
      obj("id" -> s(Acme), "displayName" -> s(Acme), "metastore" -> Json.obj())
    )
    lakeDb = database("lake", "kind" -> s("ducklake"), "dataPath" -> s(s"${work.resolve("lake")}/"))
    stack.catalogDatabases += lakeDb
    sideDb = database("side", "kind" -> s("memory"))
    stack.post(
      "/api/pool/create",
      s"""{"tenant":"$Acme","tenantDb":"$lakeDb","pool":"sales","size":1,
         |"roleDistribution":{"writeonly":0,"readonly":0,"dual":1}}""".stripMargin
    )
    stack.await("pool sales serving", 120.seconds) {
      stack.flight("SELECT 1", "admin", "admin", Acme, "sales", superuser = true).toOption
    }
    val orders = s""""$lakeDb".main.orders"""
    admin(s"CREATE TABLE $orders (o_id INTEGER, o_owner VARCHAR, o_card VARCHAR)")
    admin(
      s"INSERT INTO $orders SELECT i::INTEGER, CASE WHEN i % 2 = 1 THEN 'alice' ELSE 'bob' END, " +
        "'4111-' || i FROM range(1, 11) t(i)"
    )
    val role =
      field(stack.post("/api/role/create", obj("tenant" -> s(Acme), "name" -> s("reader"))), "id")
    stack.post(
      "/api/role/permission/grant",
      obj(
        "roleId"  -> s(role),
        "catalog" -> s(lakeDb),
        "schema"  -> s("main"),
        "table"   -> s("orders"),
        "verb"    -> s("RO")
      )
    )
    val table = Seq(
      "roleId"      -> s(role),
      "catalogName" -> s(lakeDb),
      "schemaName"  -> s("main"),
      "tableName"   -> s("orders")
    )
    stack.post(
      "/api/role/column-policy/create",
      obj(
        (table ++ Seq(
          "columnName"   -> s("o_card"),
          "action"       -> s("mask"),
          "transformSql" -> s("'****'")
        ))*
      )
    )
    stack.post(
      "/api/role/row-policy/create",
      obj((table ++ Seq("name" -> s("own_rows"), "predicateSql" -> s("o_owner = 'alice'")))*)
    )
    user("alice")
    destination("out", Acme)
    session = stack.login(Some(Acme), "alice", Pw)
    token = mint("export-ro")

  // ---------- exports ----------

  private def start(
      sql: String,
      as: String = token.value,
      database: String = lakeDb,
      format: String = "csv",
      destination: String = "out"
  ): (Int, Json) =
    val (status, body) = stack.postStatus(
      "/api/export/start",
      obj(
        "database"    -> s(database),
        "sql"         -> s(sql),
        "destination" -> s(destination),
        "format"      -> s(format)
      ),
      token = as
    )
    (status, parse(body).getOrElse(Json.Null))

  private def started(
      sql: String,
      as: String = token.value,
      format: String = "csv",
      destination: String = "out"
  ): String =
    val (status, body) = start(sql, as, format = format, destination = destination)
    withClue(s"$body: ")(status shouldBe 200)
    field(body, "job", "id")

  /** Runs `act` while export `id` runs, which it still does after, as credential `as` reads it. */
  private def whileRunning(id: String, as: String = session)(act: => Unit): Unit =
    def status =
      field(stack.post("/api/export/get", obj("id" -> s(id)), token = as), "job", "status")
    status shouldBe "running"
    act
    status shouldBe "running"

  private def awaitEnd(id: String, as: String = session): Json =
    stack.await(s"export $id ended", 120.seconds) {
      stack
        .post("/api/export/get", obj("id" -> s(id)), token = as)
        .hcursor
        .downField("job")
        .focus
        .filter(field(_, "status") != "running")
    }

  /** `sql` exported to its end, as the row it ended with. */
  private def exported(sql: String, as: String = token.value, format: String = "csv"): Json =
    val job = awaitEnd(started(sql, as, format))
    withClue(s"$job: ")(field(job, "status") shouldBe "succeeded")
    job

  private def download(job: Json, as: String = token.value): Array[Byte] =
    fetched(stack.post("/api/export/link", obj("id" -> s(field(job, "id"))), token = as)).bytes

  /** The file behind a link of the store's own, asked for with nothing but that link. */
  private def fetched(link: Json): Fetched =
    // The failure of either call can quote the address, which is as good as the file.
    val request = Try(HttpRequest.newBuilder(URI.create(field(link, "url"))))
      .getOrElse(fail("the link is no web address"))
      .timeout(Duration.ofSeconds(30))
      .build()
    val r = http.send(request, HttpResponse.BodyHandlers.ofByteArray())
    r.statusCode() shouldBe 200
    Fetched(r.body(), r.headers().firstValue("Content-Disposition").orElse(""))

  /** The data lines of a CSV export, its header checked. */
  private def csv(job: Json, as: String = token.value): List[String] = linesOf(download(job, as))

  private def linesOf(file: Array[Byte]): List[String] =
    val text = new String(file, "UTF-8")
    text should endWith("\r\n")
    text.split("\r\n").toList match
      case header :: rows =>
        header shouldBe "o_id,o_owner,o_card"
        rows
      case Nil => fail("an empty file")

  private def published: Int = weed.keys(Bucket, Prefix).size

  /** Nothing new under the user's prefix, and no upload left open there. */
  private def nothingSince(before: Int): Unit =
    published shouldBe before
    weed.uploads(Bucket, Prefix) shouldBe Nil

  private def awaitUpload(): Unit =
    stack.await("the export's upload is open", 60.seconds) {
      weed.uploads(Bucket, Prefix).headOption
    }

  /** Alice's session as her browser holds it: the login's cookie. */
  private def browserSession(): String =
    val r = http.send(
      HttpRequest
        .newBuilder(URI.create(s"http://127.0.0.1:${stack.restPort}/api/auth/login"))
        .timeout(Duration.ofSeconds(20))
        .header("Content-Type", "application/json")
        .POST(
          HttpRequest.BodyPublishers.ofString(
            obj("tenant" -> s(Acme), "username" -> s("alice"), "password" -> s(Pw))
          )
        )
        .build(),
      HttpResponse.BodyHandlers.ofString()
    )
    r.statusCode() shouldBe 200
    val cookie = r
      .headers()
      .allValues("Set-Cookie")
      .asScala
      .find(_.startsWith("qod_session="))
      .getOrElse(fail("the login set no session cookie"))
      .stripPrefix("qod_session=")
      .takeWhile(_ != ';')
    // Its own expiry makes it another token than the one the login's body holds.
    val sameAsBody = parse(r.body()).toOption.map(field(_, "token")).contains(cookie)
    withClue("the cookie is the body's token: ")(sameAsBody shouldBe false)
    cookie

  // ---------- cases ----------

  "an export" should "write what the user's own SELECT shows, masked and filtered, through an RO token" in {
    val job = exported(Orders)
    csv(job) shouldBe Visible
    job.hcursor.get[Long]("rows") shouldBe Right(Visible.size.toLong)
    weed.keys(Bucket, Prefix).map(k => s"s3://$Bucket/$k") shouldBe List(field(job, "location"))
    weed.uploads(Bucket, Prefix) shouldBe Nil
  }

  it should "write the same rows as Parquet, and leave nothing in its temp folder" in {
    val file = work.resolve("alice.parquet")
    Files.write(file, download(exported(Orders, format = "parquet")))
    val rows = Using.Manager { use =>
      val c  = use(DriverManager.getConnection("jdbc:duckdb:"))
      val rs = use(
        use(c.createStatement())
          .executeQuery(s"SELECT o_id, o_owner, o_card, typeof(o_id) FROM read_parquet('$file')")
      )
      Iterator
        .continually(rs)
        .takeWhile(_.next())
        .map(r => (s"${r.getInt(1)},${r.getString(2)},${r.getString(3)}", r.getString(4)))
        .toList
    }.get
    rows shouldBe Visible.map(_ -> "INTEGER")
    Using.resource(Files.list(temp))(
      _.iterator().asScala.map(_.getFileName.toString).toList
    ) shouldBe Nil
  }

  it should "fail past the token's row limit and publish nothing" in {
    val before = published
    val capped = mint("export-capped", "maxRows" -> Json.fromInt(2))
    val job    = awaitEnd(started("SELECT o_id FROM orders", as = capped.value), as = capped.value)
    (field(job, "status"), field(job, "errorCode")) shouldBe (("failed", "too_many_rows"))
    nothingSince(before)
  }

  it should "refuse anything but one SELECT before it runs" in {
    val (status, body) = start("DELETE FROM orders")
    (status, field(body, "error")) shouldBe ((400, "select_required"))
  }

  it should "end cancelled and publish nothing when its owner cancels it" in {
    val before                                       = published
    def cancelled(sql: String)(ready: => Unit): Unit =
      val id = started(sql)
      ready
      stack.post("/api/export/cancel", obj("id" -> s(id)), token = token.value)
      field(awaitEnd(id), "status") shouldBe "cancelled"
      nothingSince(before)
    cancelled(Endless)(awaitUpload())
    cancelled(Silent)(())
  }

  it should "end and publish nothing when its token is revoked while it runs" in {
    val before = published
    val doomed = mint("export-doomed")
    val id     = started(Endless, as = doomed.value)
    awaitUpload()
    stack.post("/api/auth/pat/revoke", obj("id" -> s(doomed.id)), token = session)
    val job = awaitEnd(id)
    withClue(s"$job: ")(List("killed", "failed") should contain(field(job, "status")))
    nothingSince(before)
  }

  it should "run for a session as the browser holds it, past the end of its cookie" in {
    val browser = browserSession()
    val job     = awaitEnd(started(Outlasting, as = browser))
    // Its own answer, first: a cookie still good here would prove nothing.
    stack.postStatus("/api/export/list", "{}", token = browser)._1 shouldBe 401
    // Published, so the last checks passed on the session the cookie stood for.
    withClue(s"$job: ")(field(job, "status") shouldBe "succeeded")
    job.hcursor.get[Long]("rows") shouldBe Right(5L)
  }

  it should "publish nothing once its session was logged out while it ran" in {
    val before = published
    val own    = stack.login(Some(Acme), "alice", Pw)
    val id     = started(Outlasting, as = own)
    whileRunning(id) {
      stack.postStatus("/api/auth/logout", "{}", token = own)._1 shouldBe 200
    }
    val job = awaitEnd(id)
    (field(job, "status"), field(job, "errorCode")) shouldBe (("failed", "credential_ended"))
    nothingSince(before)
  }

  it should "publish nothing once its user was disabled while it ran" in {
    val carol = user("carol")
    // A token: a session would end with its account, and be what the last checks name.
    val own  = mintAs(stack.login(Some(Acme), "carol", Pw), "export-carol")
    val root = stack.login(None, "admin", "admin")
    val id   = started(Outlasting, as = own.value)
    whileRunning(id, as = root) {
      stack.post("/api/user/update", obj("id" -> s(carol), "enabled" -> Json.False))
    }
    val job = awaitEnd(id, as = root)
    (field(job, "status"), field(job, "errorCode")) shouldBe (("failed", "account_disabled"))
    weed.keys(Bucket, s"$Acme/carol/") shouldBe Nil
    weed.uploads(Bucket, s"$Acme/carol/") shouldBe Nil
  }

  it should "publish nothing once its destination was moved while it ran" in {
    val (from, to) = (s"$Acme-from", s"$Acme-to")
    destination("moving", from)
    val id = started(Outlasting, destination = "moving")
    whileRunning(id) {
      stack.post(
        "/api/tenant/export-destination/update",
        obj(
          "tenant"          -> s(Acme),
          "name"            -> s("moving"),
          "location"        -> s(s"s3://$Bucket/$to/"),
          "secretAccessKey" -> s(WeedStore.Secret)
        )
      )
    }
    val job = awaitEnd(id)
    (field(job, "status"), field(job, "errorCode")) shouldBe (("failed", "destination_changed"))
    List(from, to).foreach { folder =>
      withClue(s"$folder: ") {
        weed.keys(Bucket, s"$folder/") shouldBe Nil
        weed.uploads(Bucket, s"$folder/") shouldBe Nil
      }
    }
  }

  "a destination" should "never lie at, under or above a database's data folder" in {
    val held = s"$Acme-held"
    stack.catalogDatabases += database(
      "held",
      "kind"        -> s("ducklake"),
      "dataPath"    -> s(s"s3://$Bucket/$held/data/"),
      "objectStore" -> Json.obj(
        "s3_access_key_id"     -> s(WeedStore.Key),
        "s3_secret_access_key" -> s(WeedStore.Secret),
        "s3_endpoint"          -> s(weed.endpoint),
        "s3_region"            -> s("us-east-1"),
        "s3_url_style"         -> s("path")
      )
    )
    List(s"$held/data", s"$held/data/exports", held).foreach { folder =>
      val (status, body) = addDestination("in-the-way", folder)
      withClue(s"$folder: ") {
        (status, parse(body).toOption.map(field(_, "error"))) shouldBe
          ((409, Some("data_path_taken")))
      }
    }
    // Beside it is no overlap, whatever the names share.
    destination("beside", s"$held/data-exports")
  }

  "an export" should "give no link to a file that was deleted from its bucket" in {
    val job  = exported(Orders)
    val byId = obj("id" -> s(field(job, "id")))
    csv(job) shouldBe Visible
    weed.remove(Bucket, field(job, "location").stripPrefix(s"s3://$Bucket/"))
    val (status, body) = stack.postStatus("/api/export/link", byId, token = token.value)
    (status, parse(body).toOption.map(field(_, "error"))) shouldBe ((409, Some("file_gone")))
  }

  it should "be out of reach of its owner's token of another database" in {
    val job = exported(Orders, as = session)
    csv(job, as = session) shouldBe Visible
    val elsewhere = mint("export-elsewhere", "databases" -> Json.arr(s(sideDb)))
    val byId      = obj("id" -> s(field(job, "id")))
    List("get", "link", "cancel").foreach { route =>
      val (status, body) = stack.postStatus(s"/api/export/$route", byId, token = elsewhere.value)
      withClue(s"$route: ") {
        (status, parse(body).toOption.map(field(_, "error"))) shouldBe
          ((404, Some("export_not_found")))
      }
    }
    stack
      .post("/api/export/list", "{}", token = elsewhere.value)
      .hcursor
      .get[List[Json]]("exports") shouldBe Right(Nil)
  }

  it should "hold a token to its database" in {
    val lakeOnly = mint("export-lake", "databases" -> Json.arr(s(lakeDb)))
    csv(exported(Orders, as = lakeOnly.value), as = lakeOnly.value) shouldBe Visible
    def refused(as: Token): (Int, String) =
      val (status, body) = start(Orders, as = as.value, database = sideDb)
      (status, field(body, "error"))
    refused(lakeOnly) shouldBe ((403, "not_permitted"))
    // The same request under a token that reaches every database: no pool serves this one.
    refused(token) shouldBe ((404, "pool_not_found"))
  }

  it should "stand in history and audit under its token, with no link and no key" in {
    val mark = marker("export-history")
    val job  = exported(mark + Orders)
    download(job)
    val id  = field(job, "id")
    val row = stack.await("the export's history row", 30.seconds) {
      stack
        .get(s"/api/history/statements?tenant=$Acme&pool=sales&q=export-history-$run&limit=50")
        .hcursor
        .get[List[Json]]("statements")
        .toOption
        .flatMap(_.headOption)
    }
    List("username", "status", "patId").map(field(row, _)) shouldBe List("alice", "ok", token.id)

    val audited = stack.await("the export's audit rows", 30.seconds) {
      stack
        .get(s"/api/audit/list?tenant=$Acme&limit=500")
        .hcursor
        .get[List[Json]]("events")
        .toOption
        .map(_.filter(_.hcursor.get[String]("target").contains(id)))
        .filter(_.size >= 2)
    }
    audited.map(field(_, "action")).toSet shouldBe Set("export.start", "export.finish")
    audited.foreach { e =>
      List(field(e, "actor"), field(e, "patId")) shouldBe List("alice", token.id)
      field(e, "detail", "location") shouldBe field(job, "location")
      val text = e.noSpaces
      // Asked one by one, and never printed.
      List(
        "a link"      -> text.contains("X-Amz-"),
        "an address"  -> text.contains(weed.endpoint),
        "a key"       -> text.contains(WeedStore.Key),
        "a secret"    -> text.contains(WeedStore.Secret),
        "the token"   -> text.contains(token.value),
        "a statement" -> text.contains("SELECT")
      ).collect { case (what, true) => what } shouldBe Nil
    }
  }

  it should "be opened by its owner alone when its destination's links need a sign-in" in {
    destination("signed", s"$Acme-signed")
    stack.post(
      "/api/tenant/export-destination/update",
      obj("tenant" -> s(Acme), "name" -> s("signed"), "signedInLinks" -> Json.True)
    )
    val job = awaitEnd(started(Orders, destination = "signed"))
    withClue(s"$job: ")(field(job, "status") shouldBe "succeeded")
    val id   = field(job, "id")
    val byId = obj("id" -> s(id))

    val link = stack.post("/api/export/link", byId, token = token.value)
    link.hcursor.get[Boolean]("signIn") shouldBe Right(true)
    // Asked as a yes or no before the address is compared, which prints it when it differs.
    withClue("a signed link of the store's: ") {
      field(link, "url").contains("X-Amz-") shouldBe false
    }
    field(link, "url") shouldBe s"https://qod.example.com/ui/exports/$id?tenant=$Acme"
    val told = stack.mcpTool(token.value, "get_export", Json.obj("id" -> s(id)))
    told.map(t => (t.contains("linkNeedsSignIn"), t.contains("X-Amz-"))) shouldBe
      Right((true, false))

    // The stack's own session: a superuser reads the export and gets no file of it.
    val (status, refused) = stack.postStatus("/api/export/open", byId)
    (status, parse(refused).toOption.map(field(_, "error"))) shouldBe ((403, Some("owner_only")))

    val opened = stack.post("/api/export/open", byId, token = token.value)
    val file   = fetched(opened)
    linesOf(file.bytes) shouldBe Visible
    // An attachment: the console's page stays when the browser follows the link.
    file.disposition should startWith("attachment")

    val rows = stack.await("the audit row of the opening", 30.seconds) {
      stack
        .get(s"/api/audit/list?tenant=$Acme&limit=500")
        .hcursor
        .get[List[Json]]("events")
        .toOption
        .map(_.filter { e =>
          field(e, "action") == "export.open" && e.hcursor.get[String]("target").contains(id)
        })
        .filter(_.nonEmpty)
    }
    rows.map(e => (field(e, "actor"), field(e, "outcome"), field(e, "patId"))) shouldBe
      List(("alice", "ok", token.id))
    val text = rows.head.noSpaces
    // Asked one by one, and never printed.
    List(
      "a link"     -> text.contains("X-Amz-"),
      "an address" -> text.contains(weed.endpoint)
    ).collect { case (what, true) => what } shouldBe Nil
  }

  it should "be reached over MCP by the same token" in {
    val job    = exported(Orders)
    val listed = stack.mcpTool(token.value, "list_exports", Json.obj())
    listed.map(_.contains(field(job, "id"))) shouldBe Right(true)
  }

  /** How export `id` ended, as its row says, read from the store and not from the manager. */
  private def storedEnd(id: String): Option[(String, String)] =
    Using.Manager { use =>
      val c = use(
        DriverManager.getConnection(
          TestPostgres.dbUrl(stack.dbName),
          TestPostgres.pgUser,
          TestPostgres.pgPass
        )
      )
      val rs = use(
        use(c.createStatement())
          .executeQuery(s"SELECT status, error_code FROM qodstate_export_job WHERE id = '$id'")
      )
      Option.when(rs.next())((rs.getString(1), rs.getString(2))).filter(_._1 != "running")
    }.get

  private def listening(port: Int): Boolean =
    Using(new Socket())(_.connect(new InetSocketAddress("127.0.0.1", port), 1000)).isSuccess

  // Last: it stops the manager.
  it should "end as stopped with its manager, before the nodes stop, and leave no upload" in {
    val before = published
    val id     = started(Endless)
    awaitUpload()
    val from     = System.nanoTime()
    val stopping = new Thread(() => stack.stop())
    stopping.start()
    try
      // Polled closely: the stack drops the store's database once the manager is gone.
      def by[A](what: String)(probe: => Option[A]): A =
        var seen = probe
        while seen.isEmpty && (System.nanoTime() - from).nanos < StopBound do
          Thread.sleep(50)
          seen = probe
        seen.getOrElse(fail(s"$what: not within $StopBound of the stop"))
      by("the export's row ends")(storedEnd(id)) shouldBe (("failed", "manager_stopped"))
      // The edge closes once the drain and the exports' stop have both ended, before the nodes
      // stop. The rest of the stop is REST waiting for this spec's own idle connections.
      by("the FlightSQL edge closes")(Option.when(!listening(stack.flightPort))(()))
      nothingSince(before)
    finally stopping.join(120000)
    stopping.isAlive shouldBe false
  }
