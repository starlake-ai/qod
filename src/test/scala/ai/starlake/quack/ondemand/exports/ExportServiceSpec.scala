package ai.starlake.quack.ondemand.exports

import ai.starlake.quack.ExportConfig
import ai.starlake.quack.edge.adapter.TestArrow
import ai.starlake.quack.edge.{FlightSqlRouter, QueryResult, RouterFailure, StoppableReader}
import ai.starlake.quack.model.PoolKey
import ai.starlake.quack.ondemand.api.ExecCaller
import ai.starlake.quack.ondemand.auth.TokenRestriction
import ai.starlake.quack.ondemand.runtime.testkit.LogCapture
import ai.starlake.quack.ondemand.state.RbacUser
import ai.starlake.quack.route.StatementClassifier
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import cats.effect.unsafe.{IORuntime, IORuntimeConfig, Scheduler}
import ch.qos.logback.classic.Level
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Path}
import java.sql.SQLException
import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.{
  ConcurrentLinkedQueue,
  CountDownLatch,
  Executors,
  LinkedBlockingDeque,
  ThreadPoolExecutor,
  TimeUnit
}
import scala.concurrent.ExecutionContext
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

class ExportServiceSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll:

  /** The writers' folder, one for the spec. */
  private val temp = Files.createTempDirectory("qod-export-service")

  override def afterAll(): Unit =
    val files = Files.walk(temp)
    try files.sorted(java.util.Comparator.reverseOrder[Path]()).forEach(p => Files.delete(p))
    finally files.close()

  private val alice   = RbacUser("u-alice", Some("acme"), "alice", "user")
  private val bob     = RbacUser("u-bob", Some("acme"), "bob", "user")
  private val mallory = RbacUser("u-m", Some("acme"), "mallory", "user")
  private val olga    = RbacUser("u-olga", Some("acme"), "olga", "user")
  private val root    = RbacUser("u-root", None, "admin", "admin")

  private val Now = Instant.parse("2026-12-26T10:00:00Z")

  private def requester(u: RbacUser, r: TokenRestriction = TokenRestriction.Unrestricted) =
    byToken(u, "pat-" + u.username, r)

  private def byToken(
      u: RbacUser,
      token: String,
      r: TokenRestriction = TokenRestriction.Unrestricted
  ) = ExportRequester(u, ExportCredential.ofTokenId(token), r, Some(token))

  private def bySession(u: RbacUser) =
    ExportRequester(u, ExportCredential.Session("jwt"), TokenRestriction.Unrestricted, None)

  private def viewer(u: RbacUser, onlyToken: Option[String] = None) =
    ExportViewer(Some(u.id), superuser = false, _ => false, onlyToken)
  private val tenantAdmin =
    ExportViewer(Some("u-carol"), superuser = false, _ == "acme", onlyToken = None)
  private val anySuperuser =
    ExportViewer(None, superuser = true, _ => false, onlyToken = None)
  private val actor = ExportActor("carol", "tenant", None)

  private def input(name: String = "finance", location: String = "s3://exports/finance/") =
    ExportDestinationRules.Input(name, location, "AKIAEXAMPLE", "s3cr3t")

  /** `sql`'s answer, from an in-process DuckDB. */
  private def rowsOf(sql: String): IO[Either[RouterFailure, QueryResult]] =
    IO(Right(QueryResult(new StoppableReader(TestArrow.readerFor(sql)), () => (), "n1", 1L)))

  private def ended[A](io: IO[A], within: FiniteDuration = 60.seconds)(using IORuntime): A =
    io.unsafeRunTimed(within).getOrElse(fail(s"it did not end within $within"))

  private def await(latch: CountDownLatch, what: String): Unit =
    if !latch.await(20, TimeUnit.SECONDS) then throw new IllegalStateException(s"$what: no signal")

  /** Whether `cond` held within `within`. */
  private def eventually(within: FiniteDuration = 20.seconds)(cond: => Boolean): Boolean =
    val until = System.nanoTime() + within.toNanos
    var held  = cond
    while !held && System.nanoTime() < until do
      Thread.sleep(5)
      held = cond
    held

  private val classifier = new StatementClassifier()

  /** The router's own rule, which the manager gives the service. */
  private def loneRead(sql: String): Boolean =
    FlightSqlRouter.repeatable(classifier.classify(sql), sql)

  /** The one endpoint a [[World]]'s manager allows beside AWS's own. */
  private val Minio = "minio.internal:9000"

  private final class World(
      cfg: ExportConfig = ExportConfig(enabled = true),
      answer: String => IO[Either[RouterFailure, QueryResult]] = rowsOf,
      folders: Either[String, List[String]] = Right(List("s3://lake/acme_sales/")),
      isLoneRead: String => Boolean = loneRead,
      publicAddress: Option[String] = Some("https://qod.example.com")
  ):
    /** Runs as the service opens a destination's store. */
    @volatile var opening: () => Unit   = () => ()
    @volatile var clock: () => Instant  = () => Now
    val store                           = new InMemoryExportStore
    val faults                          = new FaultyStore(store)
    val objects                         = new FakeExportObjectStore
    val parsed                          = new AtomicInteger(0)
    private val ran                     = new ConcurrentLinkedQueue[ExecCaller]()
    def callers: List[ExecCaller]       = ran.asScala.toList
    private val recorded                = new ConcurrentLinkedQueue[ExportAudit.Event]()
    val audit                           = new ExportAudit(e => { recorded.add(e); () })
    def events: List[ExportAudit.Event] = recorded.asScala.toList
    def denials: List[(String, String)] =
      events.filter(_.outcome != "ok").map(e => (e.outcome, e.detail.getOrElse("reason", "")))

    /** The database's pool for exports, which the manager's pick answers first. */
    @volatile var exportsPool: Option[String] = None

    /** The pools that admit everyone but mallory, whom none does. */
    @volatile var open: String => Boolean                  = _ => true
    private def admits(c: ExecCaller, p: PoolKey): Boolean =
      if c.identity == "olga" then
        throw new IllegalStateException("OPA unreachable at opa.internal")
      else c.identity != "mallory" && open(p.pool)
    // The runner writes to the store itself: `faults` fails or holds the service's calls alone.
    private val runner = new ExportRunner(
      store,
      (c, _, sql) => { ran.add(c); answer(sql) },
      _ => objects,
      new ManagerExportWriter(ExportWorkspace.open(temp)),
      new ExportRecheck(_ => true, _ => Some(true), _ => true, _ => true, store.destinationById),
      audit,
      admits,
      _ => (),
      identity,
      heartbeat = 50.millis,
      retryPause = 10.millis
    )
    val service = new ExportService(
      cfg,
      faults,
      runner,
      ExportService.Deps(
        isLoneRead = sql => {
          parsed.incrementAndGet()
          isLoneRead(sql)
        },
        pickPool = (t, db, p) =>
          if db == "sales" && (exportsPool.isDefined || p.forall(_ == "bi")) then
            Right(PoolKey(t, db, exportsPool.getOrElse("bi")))
          else Left(ExportError(ExportError.Kind.NotFound, "pool_not_found", "no such pool")),
        poolAdmits = admits,
        limitFor = (_, _) => Some(60.seconds),
        dataFolders = () => folders,
        objectStore = _ => {
          opening()
          objects
        },
        limits = ExportDestinationRules.Limits(
          List(Minio),
          cfg.maxBytes,
          cfg.maxLinkSec,
          Some("qod-managed"),
          publicAddress
        ),
        audit = audit,
        now = () => clock()
      )
    )
    def add(): ExportDestination =
      ended(service.addDestination(actor, "acme", input())).toOption.get
    def update(
        p: ExportDestinationPatch,
        name: String = "finance"
    ): Either[ExportError, ExportDestination] =
      ended(service.updateDestination(actor, "acme", name, p))
    def stored: ExportDestination = store.destination("acme", "finance").get

    /** The destination as a manager under other settings, or an older one, left it. */
    def rewrite(change: ExportDestination => ExportDestination): Unit =
      val row = stored
      store.updateDestination(
        change(row).copy(updatedAt = row.updatedAt + 1),
        row.updatedAt
      ) shouldBe a[ExportStore.Update.Updated]

    /** The calls `f` makes on the destination's store. */
    def callsOf(f: => Any): List[String] =
      objects.calls.clear()
      f
      objects.calls.toList
    def request(sql: String = "SELECT 1 AS x", destination: String = "finance") =
      ExportRequest("sales", None, sql, destination, "csv", spreadsheet = false)
    def submit(
        u: RbacUser,
        sql: String = "SELECT 1 AS x",
        destination: String = "finance"
    ): Either[ExportError, ExportJob] =
      ended(service.submit(requester(u), request(sql, destination)))
    def submitted(r: ExportRequester, sql: String = "SELECT 1 AS x"): ExportJob =
      ended(service.submit(r, request(sql))).fold(e => fail(e.toString), identity)
    def awaitEnd(id: String): ExportJob =
      if !eventually()(store.job(id).get.status != ExportStatus.Running) then
        fail(s"export $id did not end")
      store.job(id).get

    /** An export of `r` that was published. */
    def published(r: ExportRequester): ExportJob =
      val done = awaitEnd(submitted(r).id)
      done.status shouldBe ExportStatus.Succeeded
      done

    /** Every call the service makes on the control plane fails from now on. */
    def down(): Unit =
      faults.before = _ => throw new SQLException("connection to pg.internal refused", "08006")

  private def code[A](r: Either[ExportError, A]) = r.left.toOption.map(_.code)

  "submit" should "refuse while exports are off" in {
    val w = new World(cfg = ExportConfig())
    w.service.enabled shouldBe false
    code(w.submit(alice)) shouldBe Some("export_disabled")
  }

  it should "refuse a superuser, a write, an unknown destination and a token that does not reach" in {
    val w = new World()
    w.add()
    code(w.submit(root)) shouldBe Some("tenant_user_required")
    List("DELETE FROM t", "SELECT 'a\u0000b'", "EXPLAIN ANALYZE EXPLAIN SELECT 1").foreach(sql =>
      code(w.submit(alice, sql = sql)) shouldBe Some("select_required")
    )
    // A name no destination can hold is looked up nowhere (Postgres refuses the NUL).
    List("other", "o\u0000ther").foreach(n =>
      code(w.submit(alice, destination = n)) shouldBe Some("destination_not_found")
    )
    code(ended(w.service.submit(requester(alice), w.request().copy(format = "xlsx")))) shouldBe
      Some("invalid_format")
    val none = TokenRestriction.Unrestricted
    List(
      none.copy(databases = Some(Set("hr"))),
      none.copy(pools = Some(Set("etl"))),
      none.copy(tools = Some(Set("run_sql")))
    ).foreach(r =>
      code(ended(w.service.submit(requester(alice, r), w.request()))) shouldBe Some("not_permitted")
    )
    val pool = w.request().copy(pool = Some("etl"))
    code(ended(w.service.submit(requester(alice), pool))) shouldBe Some("pool_not_found")
    code(w.submit(mallory)) shouldBe Some("no_pool_access")
    w.store.listJobs(None, None, None, 10) shouldBe Nil
  }

  it should "run on the database's pool for exports, and refuse another one by its name" in {
    val w = new World()
    w.add()
    w.exportsPool = Some("exports")
    def ask(pool: Option[String], u: RbacUser = alice, pools: Option[Set[String]] = None) =
      val r = TokenRestriction.Unrestricted.copy(pools = pools)
      ended(w.service.submit(requester(u, r), w.request().copy(pool = pool)))
    // Left out, or named: it runs there.
    List(None, Some("exports")).foreach { p =>
      val job = ask(p).fold(e => fail(e.toString), identity)
      job.pool shouldBe "exports"
      w.awaitEnd(job.id).status shouldBe ExportStatus.Succeeded
    }
    // Another one, whether it exists or not.
    List("bi", "none").foreach { p =>
      val refused = ask(Some(p)).left.toOption.get
      (refused.kind, refused.code) shouldBe ((ExportError.Kind.BadRequest, "exports_pool_only"))
      refused.message shouldBe
        "exports of database 'sales' run on pool 'exports': leave the pool out, or name that one"
    }
    // Who may not use it reads one refusal, whatever pool they named, and never its name.
    val named   = List(None, Some("exports"), Some("bi"), Some("none"))
    val grants  = named.map(p => ask(p, mallory).left.toOption.get)
    val byToken =
      List(None, Some("bi")).map(p => ask(p, pools = Some(Set("bi"))).left.toOption.get)
    grants.map(e => (e.code, e.message)).distinct.map(_._1) shouldBe List("no_pool_access")
    byToken.map(e => (e.code, e.message)).distinct.map(_._1) shouldBe List("not_permitted")
    (grants ++ byToken).foreach(_.message should not include "exports'")
    w.store.listJobs(None, None, None, 10).map(_.pool).distinct shouldBe List("exports")
  }

  // The recheck asks for the pool of the export's own row.
  it should "let an export end on its pool when the pool for exports changes meanwhile" in {
    val go = new CountDownLatch(1)
    val w  = new World(answer = sql => IO.blocking(await(go, "go")) *> rowsOf(sql))
    w.add()
    w.open = _ == "bi"
    val job = w.submitted(requester(alice))
    w.exportsPool = Some("exports")
    go.countDown()
    val done = w.awaitEnd(job.id)
    (done.status, done.pool) shouldBe ((ExportStatus.Succeeded, "bi"))
    code(w.submit(alice)) shouldBe Some("no_pool_access")
  }

  it should "say that a pool decision is unavailable, never that the pool is refused" in {
    val w = new World()
    w.add()
    val refused = w.submit(olga)
    refused.left.toOption.map(e => (e.kind, e.code)) shouldBe
      Some((ExportError.Kind.Unavailable, "authz_unavailable"))
    refused.left.toOption.get.message should not include "opa.internal"
    w.store.listJobs(None, None, None, 10) shouldBe Nil
  }

  it should "refuse a statement past its limit before it parses it" in {
    val w     = new World()
    val limit = ExportService.MaxSqlChars
    w.add()
    val long = "SELECT 1 AS x".padTo(limit + 1, ' ')
    val r    = w.submit(alice, sql = long)
    code(r) shouldBe Some("sql_too_long")
    r.left.toOption.get.message should include("100000")
    w.parsed.get shouldBe 0
    val job = w.submitted(requester(alice), long.dropRight(1))
    w.awaitEnd(job.id).status shouldBe ExportStatus.Succeeded
  }

  /** `body` on a runtime of its own whose threads have 256 KiB of stack, so that deep recursion
    * overflows on every machine, and so that an overflow the service let escape, which is fatal to
    * its runtime, ends no other test.
    */
  private def onSmallStacks[A](body: IORuntime => A): A =
    val threads = Executors.newCachedThreadPool { r =>
      val t = new Thread(null, r, "small-stack", 256L << 10)
      t.setDaemon(true)
      t
    }
    val ec                         = ExecutionContext.fromExecutor(threads)
    val (scheduler, stopScheduler) = Scheduler.createDefaultScheduler()
    try body(IORuntime(ec, ec, scheduler, () => (), IORuntimeConfig()))
    finally
      stopScheduler()
      threads.shutdownNow()

  // The overflow is fatal to cats-effect: no handler sees it.
  it should "refuse a statement whose analysis overflows the stack, and go on serving" in {
    def deep(n: Int): Int = 1 + deep(n + 1)
    onSmallStacks { small =>
      val overflowed = new AtomicInteger(0)
      // The second export's statement is refused by its pool: DuckDB must not run on such stacks.
      val w = new World(
        answer = _ => IO(Left(RouterFailure.BadRequest("no such table"))),
        isLoneRead = sql =>
          try !sql.contains("deep") || deep(0) > 0
          catch
            case e: StackOverflowError =>
              overflowed.incrementAndGet()
              throw e
      )
      w.add()
      def submit(sql: String) =
        ended(w.service.submit(requester(alice), w.request(sql)), 30.seconds)(using small)
      code(submit("SELECT 'deep'")) shouldBe Some("select_required")
      overflowed.get shouldBe 1
      w.store.listJobs(None, None, None, 10) shouldBe Nil
      val next = submit("SELECT 1 AS x").fold(e => fail(e.toString), identity)
      w.awaitEnd(next.id).errorCode shouldBe Some("failed")
    }
  }

  it should "run an export to its end and record it" in {
    val w = new World()
    w.add()
    val job = w.submitted(requester(alice), "SELECT 7 AS x")
    job.location shouldBe s"s3://exports/finance/alice/20261226T100000Z-${job.id.drop(4).take(8)}.csv"
    val done = w.awaitEnd(job.id)
    (done.status, done.rowCount, done.patId) shouldBe
      (ExportStatus.Succeeded, Some(1L), Some("pat-alice"))
    w.objects.text(done.key) shouldBe "x\r\n7\r\n"
    eventually()(w.events.exists(_.action == "export.finish")) shouldBe true
    w.events.map(_.action).filter(_.startsWith("export.")) shouldBe
      List("export.start", "export.finish")
  }

  it should "hold one running export per user and its replica's slots" in {
    val w = new World(cfg = ExportConfig(enabled = true, maxConcurrent = 1), answer = _ => IO.never)
    w.add()
    val first = w.submitted(requester(alice))
    code(w.submit(bob)) shouldBe Some("too_many_exports")
    ended(w.service.cancel(viewer(alice), first.id)).map(_.cancelRequested) shouldBe Right(true)
    w.awaitEnd(first.id).status shouldBe ExportStatus.Cancelled
    val w2 = new World(answer = _ => IO.never)
    w2.add()
    val a = w2.submitted(requester(alice))
    code(w2.submit(alice)) shouldBe Some("export_running")
    val b = w2.submitted(requester(bob))
    ended(w2.service.stopAll(20.seconds))
    List(a, b).map(j => w2.store.job(j.id).flatMap(_.errorCode)) shouldBe
      List.fill(2)(Some("manager_stopped"))
  }

  // Of a refused export, of one whose row the store would not write, and of one that ended.
  it should "give its slot back" in {
    val w = new World(cfg = ExportConfig(enabled = true, maxConcurrent = 1))
    w.add()
    w.store.insertJob(w.published(requester(bob)).copy(id = ExportJob.newId()))
    eventually()(code(w.submit(bob)).contains("export_running")) shouldBe true
    w.faults.before = n => if n == "insertJob" then throw new SQLException("gone", "08006")
    code(w.submit(alice)) shouldBe Some("store_unavailable")
    w.faults.before = _ => ()
    w.awaitEnd(w.submitted(requester(alice)).id).status shouldBe ExportStatus.Succeeded
  }

  it should "run a job to its end though its request went away while it was written" in {
    // No signal says that a cancel reached a fiber: a request whose own end shows that it came too
    // late is run again, its insert held longer.
    val job = Iterator
      .iterate(50.millis)(_ * 4L)
      .take(5)
      .map { held =>
        val w         = new World(cfg = ExportConfig(enabled = true, maxConcurrent = 1))
        val inserting = new CountDownLatch(1)
        val go        = new CountDownLatch(1)
        w.add()
        w.faults.before = n =>
          if n == "insertJob" then
            inserting.countDown()
            await(go, "the insert")
        val out = ended(
          for
            request <- w.service.submit(requester(alice), w.request()).start
            _       <- IO.blocking(await(inserting, "the job's insert"))
            gone    <- request.cancel.start
            _       <- (IO.sleep(held) >> IO(go.countDown())).start
            out     <- request.join
            _       <- gone.joinWithNever
          yield out
        )
        Option.when(out.isCanceled) {
          val rows = w.store.listJobs(None, None, None, 10)
          rows.size shouldBe 1
          w.awaitEnd(rows.head.id).status shouldBe ExportStatus.Succeeded
          // Its slot is free again.
          eventually()(w.submit(bob).isRight) shouldBe true
        }
      }
      .collectFirst { case Some(checked) => checked }
    job.isDefined shouldBe true
  }

  it should "answer a job that runs though its row cannot be read back" in {
    val w = new World()
    w.add()
    w.faults.before = n => if n == "job" then throw new SQLException("gone", "08006")
    val job = w.submitted(requester(alice))
    (job.status, job.createdAt) shouldBe (ExportStatus.Running, Now.toEpochMilli)
    w.awaitEnd(job.id).status shouldBe ExportStatus.Succeeded
  }

  it should "hold the file to the least of the manager's limit and the destination's" in {
    val w = new World(cfg = ExportConfig(enabled = true, maxBytes = 64))
    val d = w.add()
    // Saved while the manager allowed more.
    val saved = d.copy(maxBytes = Some(1L << 30), updatedAt = d.updatedAt + 1)
    w.store.updateDestination(saved, d.updatedAt)
    val sql  = "SELECT i FROM range(0, 100) t(i)"
    val over = w.awaitEnd(w.submitted(requester(alice), sql).id)
    (over.errorCode, over.error.exists(_.contains("64"))) shouldBe (Some("too_large"), true)
    w.store.updateDestination(
      saved.copy(maxBytes = Some(3), updatedAt = saved.updatedAt + 1),
      saved.updatedAt
    )
    w.awaitEnd(w.submitted(requester(alice)).id).error.exists(_.contains("3 bytes")) shouldBe true
  }

  it should "run a user's exports under one connection id, and no other user's under it" in {
    val w = new World()
    w.add()
    // A session's and a token's alike: the router keeps one session per id until the manager stops.
    List(requester(alice), bySession(alice), requester(bob)).foreach(w.published)
    w.callers.map(_.connectionId) shouldBe
      List(s"export-${alice.id}", s"export-${alice.id}", s"export-${bob.id}")
  }

  it should "refuse a destination the operator would refuse by now" in {
    for (d, why) <- heldBack do
      val w = new World()
      w.store.insertDestination(d) shouldBe ExportStore.Insert.Inserted
      warnedOf(d)(w.callsOf(refusedAs(w.submit(alice), why)) shouldBe Nil)
      w.store.listJobs(Some("acme"), None, None, 10) shouldBe Nil
      // Listed again, or no longer the managed bucket, it works as it is.
      w.store.destination("acme", "finance") shouldBe Some(d)
  }

  "stopAll" should "let no export start once it began" in {
    val w = new World()
    w.add()
    ended(w.service.stopAll(20.seconds))
    val r = w.submit(alice)
    r.left.toOption.map(e => (e.kind, e.code)) shouldBe
      Some((ExportError.Kind.Unavailable, "manager_stopping"))
    w.store.listJobs(None, None, None, 10) shouldBe Nil
  }

  it should "end the export whose submit it raced, and wait for it" in {
    val w         = new World(answer = _ => IO.never)
    val inserting = new CountDownLatch(1)
    val go        = new CountDownLatch(1)
    w.add()
    w.faults.before = n =>
      if n == "insertJob" then
        inserting.countDown()
        await(go, "the insert")
    val job = ended(
      for
        request <- w.service.submit(requester(alice), w.request()).start
        _       <- IO.blocking(await(inserting, "the job's insert"))
        stop    <- w.service.stopAll(10.seconds).start
        // A submit that never gets as far as a slot says when the stop began.
        begun <- IO.blocking(
          eventually()(code(w.submit(bob, destination = "none")).contains("manager_stopping"))
        )
        _   <- IO(go.countDown())
        r   <- request.joinWithNever
        _   <- stop.joinWithNever
        row <- IO(r.toOption.flatMap(j => w.store.job(j.id)))
      yield row.filter(_ => begun)
    )
    job.map(j => (j.status, j.errorCode)) shouldBe
      Some((ExportStatus.Failed, Some("manager_stopped")))
  }

  it should "return within its bound when a run does not end" in {
    val asked = new CountDownLatch(1)
    val go    = new CountDownLatch(1)
    // A node call no cancel interrupts.
    val w = new World(answer =
      sql =>
        IO.blocking {
          asked.countDown()
          await(go, "the node's answer")
        } >> rowsOf(sql)
    )
    w.add()
    val job = w.submitted(requester(alice))
    await(asked, "the statement")
    try
      val (_, lines) = LogCapture.logged(classOf[ExportService].getName)(
        ended(w.service.stopAll(200.millis), 10.seconds)
      )
      lines.exists(_.getFormattedMessage.contains("still ran 200 milliseconds after")) shouldBe true
      w.store.job(job.id).map(_.status) shouldBe Some(ExportStatus.Running)
    finally go.countDown()
    w.awaitEnd(job.id).errorCode shouldBe Some("manager_stopped")
  }

  /** A stored destination whose endpoint the manager allows no more. */
  private def delisted: ExportDestination = ExportDestination(
    id = ExportDestination.newId(),
    tenantId = "acme",
    name = "finance",
    location = "s3://exports/finance/",
    endpoint = Some("gone.internal:9000"),
    region = None,
    urlStyle = Some("path"),
    accessKeyId = "AKIAEXAMPLE",
    secretAccessKey = "s3cr3t",
    maxBytes = None,
    linkSeconds = 900,
    signedInLinks = false,
    createdAt = 1L,
    updatedAt = 1L,
    createdBy = None
  )

  /** [[delisted]], and one whose bucket is the managed one now, with what a refusal says. */
  private def heldBack: List[(ExportDestination, String)] = List(
    delisted -> "QOD_USER_S3_ALLOWED_ENDPOINTS",
    delisted.copy(location = "s3://qod-managed/x/", endpoint = None) -> "managed storage bucket"
  )

  private def refusedAs(answer: Either[ExportError, Any], why: String): Unit =
    val e = answer.left.getOrElse(fail("it was not refused"))
    withClue(s"$e: ") {
      (e.kind, e.code) shouldBe ((ExportError.Kind.Conflict, "destination_not_allowed"))
      e.message should include(why)
      e.message should not include "qod-managed"
    }
    ()

  /** `call`, of which the operator reads one line: the tenant and the destination, by name alone.
    */
  private def warnedOf(d: ExportDestination)(call: => Any): Unit =
    val (_, lines) = LogCapture.logged(classOf[ExportService].getName)(call)
    lines.map(_.getLevel) shouldBe List(Level.WARN)
    val line = lines.head.getFormattedMessage
    line should startWith(s"export destination ${d.name} of tenant ${d.tenantId} is not used: ")
    (d.endpoint.toList ++ List(d.location, "qod-managed", d.accessKeyId))
      .foreach(kept => line should not include kept)

  /** Runs `body` on one thread that takes the newest task first, with a timer that fires a sleep of
    * 0 at once: a race against such a sleep, started last, is lost every time.
    */
  private def onAHastyTimer[A](body: IORuntime => A): A =
    val newestFirst = new LinkedBlockingDeque[Runnable]() {
      override def offer(r: Runnable): Boolean = offerFirst(r)
    }
    val thread = new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS, newestFirst)
    val ec     = ExecutionContext.fromExecutor(thread)
    val (default, stopDefault) = Scheduler.createDefaultScheduler()
    val hasty                  = new Scheduler:
      def sleep(delay: FiniteDuration, task: Runnable): Runnable =
        if delay > Duration.Zero then default.sleep(delay, task)
        else
          task.run()
          () => ()
      def nowMillis(): Long      = default.nowMillis()
      def monotonicNanos(): Long = default.monotonicNanos()
    try body(IORuntime(ec, ec, hasty, () => (), IORuntimeConfig()))
    finally
      stopDefault()
      thread.shutdownNow()

  it should "say nothing when no export runs, whatever its bound" in {
    // What QOD_DRAIN_TIMEOUT_SEC=0 gives it.
    val (_, lines) = LogCapture.logged(classOf[ExportService].getName) {
      onAHastyTimer(hasty => ended(new World().service.stopAll(0.seconds))(using hasty))
    }
    lines.map(_.getFormattedMessage) shouldBe Nil
  }

  "get and list" should "show a job to its owner, the tenant's admins and superusers only" in {
    val w = new World()
    w.add()
    val job = w.published(requester(alice))
    List(viewer(alice), tenantAdmin, anySuperuser).foreach(v =>
      ended(w.service.get(v, job.id)).map(_.id) shouldBe Right(job.id)
    )
    List(job.id -> viewer(bob), "exp-1" -> anySuperuser, ExportJob.newId() -> anySuperuser)
      .foreach((id, v) => code(ended(w.service.get(v, id))) shouldBe Some("export_not_found"))
    def listed(v: ExportViewer, tenant: Option[String] = None) =
      ended(w.service.list(v, tenant, 50)).map(_.map(_.id))
    listed(viewer(alice)) shouldBe Right(List(job.id))
    listed(viewer(bob)) shouldBe Right(Nil)
    // A credential with no row of its own has no exports of its own.
    listed(anySuperuser) shouldBe Right(Nil)
    listed(tenantAdmin, Some("acme")) shouldBe Right(List(job.id))
    listed(anySuperuser, Some("acme")) shouldBe Right(List(job.id))
    code(listed(viewer(bob), Some("acme"))) shouldBe Some("tenant_forbidden")
  }

  "list" should "answer at most MaxList jobs, each with the start of its statement" in {
    val w = new World()
    w.add()
    val sql = "SELECT 1 AS x".padTo(ExportJob.ListedSqlChars + 1, ' ')
    val job = w.awaitEnd(w.submitted(requester(alice), sql).id)
    ended(w.service.list(viewer(alice), None, 0)).map(_.map(j => (j.sql.length, j.sqlCut))) shouldBe
      Right(List((ExportJob.ListedSqlChars, true)))
    ended(w.service.get(viewer(alice), job.id)).map(j => (j.sql, j.sqlCut)) shouldBe
      Right((sql, false))
    var asked = 0
    w.faults.limits = n => asked = n
    ended(w.service.list(viewer(alice), None, 100000))
    asked shouldBe ExportService.MaxList
  }

  "a narrowed token" should "reach only the exports it made" in {
    val w = new World()
    w.add()
    val narrow                          = viewer(alice, onlyToken = Some("pat-narrow"))
    val own                             = w.published(byToken(alice, "pat-narrow"))
    val session                         = w.published(bySession(alice))
    val another                         = w.published(byToken(alice, "oag-" + "c" * 32))
    def listed(v: ExportViewer, n: Int) = ended(w.service.list(v, None, n)).map(_.map(_.id).toSet)
    // The filter comes before the limit: its export is older than the others.
    listed(narrow, 1) shouldBe Right(Set(own.id))
    listed(viewer(alice), 50) shouldBe Right(Set(own.id, session.id, another.id))
    ended(w.service.get(narrow, own.id)).isRight shouldBe true
    ended(w.service.link(narrow, own.id)).isRight shouldBe true
    code(ended(w.service.cancel(narrow, own.id))) shouldBe Some("export_finished")
    List(session, another).foreach { j =>
      code(ended(w.service.get(narrow, j.id))) shouldBe Some("export_not_found")
      code(ended(w.service.link(narrow, j.id))) shouldBe Some("export_not_found")
      code(ended(w.service.cancel(narrow, j.id))) shouldBe Some("export_not_found")
      ended(w.service.link(viewer(alice), j.id)).isRight shouldBe true
    }
    // One that keeps its owner's admin standing (limited on `tools`, over MCP) reads the record of
    // every job of the tenant, and links none it did not make.
    val admin = narrow.copy(manages = _ == "acme")
    ended(w.service.get(admin, session.id)).isRight shouldBe true
    code(ended(w.service.link(admin, session.id))) shouldBe Some("owner_only")
    code(ended(w.service.cancel(admin, session.id))) shouldBe Some("owner_only")
  }

  it should "be one restricted on an axis that narrows what it reads" in {
    val none                      = TokenRestriction.Unrestricted
    def only(r: TokenRestriction) = ExportViewer.onlyTokenOf(r, "pat-1")
    List(
      none.copy(roles = Some(Set("analyst"))),
      none.copy(databases = Some(Set("sales"))),
      none.copy(databases = Some(Set.empty)),
      none.copy(pools = Some(Set("bi"))),
      none.copy(tools = Some(Set("export_query", "get_export"))),
      none.copy(maxRows = Some(10)),
      none.copy(branchOnly = true),
      // Neither covers a read.
      none.copy(verbCeiling = Some("DDL")),
      none.copy(verbCeiling = Some("OWNER"))
    ).foreach(r => withClue(r)(only(r) shouldBe Some("pat-1")))
    List(
      none,
      none.copy(verbCeiling = Some("RO")),
      none.copy(verbCeiling = Some("RW")),
      none.copy(verbCeiling = Some("ALL")),
      none.copy(dropAdmin = true),
      none.copy(stmtTimeoutMs = Some(1000)),
      none.copy(expiresAt = Some(Now))
    ).foreach(r => withClue(r)(only(r) shouldBe None))
  }

  "cancel" should "be the owner's only and refuse an ended job" in {
    val w = new World(answer = _ => IO.never)
    w.add()
    val job = w.submitted(requester(alice))
    code(ended(w.service.cancel(tenantAdmin, job.id))) shouldBe Some("owner_only")
    code(ended(w.service.cancel(viewer(bob), job.id))) shouldBe Some("export_not_found")
    ended(w.service.cancel(viewer(alice), job.id)).isRight shouldBe true
    w.awaitEnd(job.id).status shouldBe ExportStatus.Cancelled
    code(ended(w.service.cancel(viewer(alice), job.id))) shouldBe Some("export_finished")
  }

  it should "say that a job ended while it was asked for, and mark one another replica runs" in {
    val w = new World()
    w.add()
    // Neither job runs here: this replica holds no signal for them.
    def elsewhere(): String =
      val j = w.published(requester(alice)).copy(id = ExportJob.newId())
      w.store.insertJob(j) shouldBe true
      j.id
    val ending = elsewhere()
    w.faults.before =
      n => if n == "requestCancel" then w.store.finishJob(ending, ExportOutcome.published(1, 1))
    code(ended(w.service.cancel(viewer(alice), ending))) shouldBe Some("export_finished")
    w.faults.before = _ => ()
    val running = elsewhere()
    ended(w.service.cancel(viewer(alice), running)).map(j => (j.status, j.cancelRequested)) shouldBe
      Right((ExportStatus.Running, true))
    w.store.heartbeat(running) shouldBe ExportStore.Beat.Running(true)
  }

  "link" should "be minted for the owner of a published export, within the destination's life" in {
    val w = new World()
    w.add()
    val job = w.published(requester(alice))
    val l   = ended(w.service.link(viewer(alice), job.id)).toOption.get
    l.url should include("expires=900")
    l.expiresAt shouldBe Now.plusSeconds(900)
    l.toString should not include l.url
    code(ended(w.service.link(tenantAdmin, job.id))) shouldBe Some("owner_only")
    ended(
      w.service
        .updateDestination(actor, "acme", "finance", ExportDestinationPatch(linkSeconds = Some(0)))
    ).isRight shouldBe true
    code(ended(w.service.link(viewer(alice), job.id))) shouldBe Some("links_off")
    ended(w.service.removeDestination(actor, "acme", "finance")).isRight shouldBe true
    code(ended(w.service.link(viewer(alice), job.id))) shouldBe Some("destination_changed")
  }

  it should "not be made at a destination the operator would refuse by now" in {
    for (d, why) <- heldBack do
      val w = new World()
      w.add()
      val held = d.copy(name = "held")
      w.store.insertDestination(held) shouldBe ExportStore.Insert.Inserted
      // Published there before the manager started with other settings.
      val job = w
        .published(requester(alice))
        .copy(
          id = ExportJob.newId(),
          destinationId = Some(held.id),
          location = s"${held.location}alice/x.csv"
        )
      w.store.insertJob(job) shouldBe true
      w.store.finishJob(job.id, ExportOutcome.published(1, 1)) shouldBe true
      var answer = Option.empty[Either[ExportError, ExportService.Link]]
      warnedOf(held) {
        w.callsOf { answer = Some(ended(w.service.link(viewer(alice), job.id))) } shouldBe Nil
      }
      refusedAs(answer.get, why)
  }

  it should "outlive a rotated key and not a moved destination" in {
    val w = new World()
    w.add()
    val job                               = w.published(requester(alice))
    def update(p: ExportDestinationPatch) =
      ended(w.service.updateDestination(actor, "acme", "finance", p)).isRight shouldBe true
    update(
      ExportDestinationPatch(accessKeyId = Some("AKIAROTATED"), secretAccessKey = Some("n3w"))
    )
    ended(w.service.link(viewer(alice), job.id)).isRight shouldBe true
    update(
      ExportDestinationPatch(
        location = Some("s3://exports/other/"),
        secretAccessKey = Some("n3w")
      )
    )
    code(ended(w.service.link(viewer(alice), job.id))) shouldBe Some("destination_changed")
  }

  it should "close the store's client, whether it signs or fails" in {
    val w = new World()
    w.add()
    val job   = w.published(requester(alice))
    val whole = List("exists", "link", "close")
    w.callsOf(ended(w.service.link(viewer(alice), job.id))) shouldBe whole
    w.objects.failLink = Some(new IllegalStateException("no signer"))
    w.callsOf(ended(w.service.link(viewer(alice), job.id))) shouldBe whole
  }

  it should "look at the file first, with a short bound, and tell its end after the look" in {
    val w = new World()
    w.add()
    val job = w.published(requester(alice))
    w.objects.lookBounds.clear()
    // The clock is read between the look and the signature: a slow look shortens no link.
    w.clock = () => {
      w.objects.calls += "now"
      Now
    }
    val calls = w.callsOf(
      ended(w.service.link(viewer(alice), job.id)).map(_.expiresAt) shouldBe
        Right(Now.plusSeconds(900))
    )
    calls shouldBe List("exists", "now", "link", "close")
    w.objects.lookBounds.toList shouldBe List(10.seconds)
  }

  it should "be made only for a file the destination's keys can read now" in {
    val w = new World()
    w.add()
    val job                                           = w.published(requester(alice))
    def refused(f: Option[StoreFailure]): ExportError =
      w.objects.failExists = f
      var answer = Option.empty[Either[ExportError, ExportService.Link]]
      // Nothing is signed, and the client is closed.
      w.callsOf { answer = Some(ended(w.service.link(viewer(alice), job.id))) } shouldBe
        List("exists", "close")
      answer.flatMap(_.left.toOption).getOrElse(fail("it was not refused"))
    // 403 is also what AWS answers for an absent object to keys that may not list.
    for status <- List(403, 400, 301) do
      val e = refused(Some(StoreFailure(Some(status), transient = false)))
      withClue(s"$e: ") {
        (e.kind, e.code) shouldBe ((ExportError.Kind.Conflict, "file_unreadable"))
        e.message should include(s"HTTP $status")
        e.message should include("or it is gone")
      }
    // The store said nothing of the file: it did not answer, was busy, or the call was cut.
    for f <- List(
        StoreFailure(None, transient = true),
        StoreFailure(Some(503), transient = true),
        StoreFailure(None, transient = false)
      )
    do
      val e = refused(Some(f))
      withClue(s"$e: ") {
        (e.kind, e.code) shouldBe ((ExportError.Kind.Unavailable, "store_failed"))
        e.message should include("did not say whether the file is there")
      }
    w.objects.completed.remove(job.key)
    val gone = refused(None)
    (gone.kind, gone.code) shouldBe ((ExportError.Kind.Conflict, "file_gone"))
    val before = w.events.size
    code(ended(w.service.link(viewer(alice), job.id))) shouldBe Some("file_gone")
    w.events.size shouldBe before
  }

  it should "not look at the file of a destination that gives no links" in {
    val w = new World()
    w.add()
    val job = w.published(requester(alice))
    w.objects.completed.remove(job.key)
    w.update(ExportDestinationPatch(linkSeconds = Some(0))).isRight shouldBe true
    val calls =
      w.callsOf(code(ended(w.service.link(viewer(alice), job.id))) shouldBe Some("links_off"))
    calls shouldBe Nil
  }

  it should "refuse an export that published nothing" in {
    val w = new World(answer = _ => IO(Left(RouterFailure.BadRequest("no such table"))))
    w.add()
    val job = w.awaitEnd(w.submitted(requester(alice)).id)
    code(ended(w.service.link(viewer(alice), job.id))) shouldBe Some("export_not_published")
  }

  /** Alice's published export, at `w`'s destination, whose links need a sign-in since. */
  private def signedInExport(w: World): ExportJob =
    w.add()
    val job = w.published(requester(alice))
    w.rewrite(_.copy(signedInLinks = true, linkSeconds = 0))
    job

  "a link that needs a sign-in" should "lead to the console for 30 days, and sign nothing" in {
    val w                            = new World()
    val job                          = signedInExport(w)
    def linked(): ExportService.Link =
      var l = Option.empty[ExportService.Link]
      // The file is looked at all the same: a page that has none to give is no use.
      w.callsOf { l = ended(w.service.link(viewer(alice), job.id)).toOption } shouldBe
        List("exists", "close")
      l.getOrElse(fail("no link"))
    val l = linked()
    (l.url, l.signIn) shouldBe
      ((s"https://qod.example.com/ui/exports/${job.id}?tenant=acme", true))
    l.toString should not include l.url
    val finished = w.store.job(job.id).flatMap(_.finishedAt).get
    l.expiresAt shouldBe Instant.ofEpochMilli(finished).plusSeconds(30L * 24 * 3600)
    // Whatever life an older manager wrote beside the setting.
    w.rewrite(_.copy(linkSeconds = 900))
    linked().signIn shouldBe true
    w.objects.completed.remove(job.key)
    code(ended(w.service.link(viewer(alice), job.id))) shouldBe Some("file_gone")
    code(ended(w.service.link(tenantAdmin, job.id))) shouldBe Some("owner_only")
    w.events.filter(_.action == "export.open") shouldBe Nil
  }

  "open" should "sign a link of a minute at most, whatever the destination gives" in {
    for (signIn, seconds, most, signed) <- List(
        (true, 0, 3600, 60),
        (true, 900, 3600, 60),
        (true, 0, 20, 20),
        (false, 900, 3600, 60),
        (false, 45, 3600, 45),
        (false, 900, 30, 30)
      )
    do
      val w = new World(cfg = ExportConfig(enabled = true, maxLinkSec = most))
      w.add()
      val job = w.published(requester(alice))
      w.rewrite(_.copy(signedInLinks = signIn, linkSeconds = seconds))
      val l =
        ended(w.service.open(viewer(alice), job.id, None)).fold(e => fail(e.toString), identity)
      withClue(s"signed in $signIn, $seconds s, at most $most s: ") {
        l.url should endWith(s"&expires=$signed")
        (l.expiresAt, l.signIn) shouldBe ((Now.plusSeconds(signed.toLong), false))
      }
  }

  it should "go on without the public address, which only a link needs" in {
    val w   = new World(publicAddress = None)
    val job = signedInExport(w)
    w.callsOf(
      code(ended(w.service.link(viewer(alice), job.id))) shouldBe Some(
        "signed_in_links_unavailable"
      )
    ) shouldBe Nil
    ended(w.service.open(viewer(alice), job.id, None)).isRight shouldBe true
  }

  it should "sign nothing while the operator allows no link, or the destination gives none" in {
    val none = new World(cfg = ExportConfig(enabled = true, maxLinkSec = 0))
    val job  = signedInExport(none)
    none.callsOf {
      val refused = List(
        ended(none.service.link(viewer(alice), job.id)),
        ended(none.service.open(viewer(alice), job.id, None))
      ).map(_.left.toOption.get)
      refused.map(e => (e.kind, e.code)).distinct shouldBe
        List((ExportError.Kind.Conflict, "signed_in_links_unavailable"))
      all(refused.map(_.message)) should include("QOD_EXPORT_MAX_LINK_SEC")
    } shouldBe Nil
    val w = new World()
    w.add()
    val shareable = w.published(requester(alice))
    w.rewrite(_.copy(linkSeconds = 0))
    w.callsOf(
      code(ended(w.service.open(viewer(alice), shareable.id, None))) shouldBe Some("links_off")
    ) shouldBe Nil
  }

  it should "record each link it made, under the token that asked, and no refusal" in {
    val w = new World()
    w.add()
    val job                                                 = w.published(requester(alice))
    def open(v: ExportViewer, token: Option[String] = None) =
      ended(w.service.open(v, job.id, token))
    def rows = w.events.filter(_.action == "export.open")
    code(open(viewer(bob))) shouldBe Some("export_not_found")
    code(open(tenantAdmin)) shouldBe Some("owner_only")
    w.objects.failExists = Some(StoreFailure(Some(403), transient = false))
    code(open(viewer(alice))) shouldBe Some("file_unreadable")
    w.objects.failExists = None
    w.objects.failLink = Some(new IllegalStateException("no signer"))
    code(open(viewer(alice))) shouldBe Some("store_failed")
    w.objects.failLink = None
    rows shouldBe Nil
    // The export was started with pat-alice, which opens nothing here.
    for token <- List(None, Some("pat-other")) do open(viewer(alice), token).isRight shouldBe true
    rows.map(e => (e.family, e.actor, e.realm, e.outcome, e.patId, e.tenant, e.target)) shouldBe
      List(None, Some("pat-other")).map(p =>
        ("data-export", "alice", "tenant", "ok", p, "acme", job.id)
      )
    all(rows.map(_.detail)) should contain allOf (
      "destination" -> "finance",
      "location"    -> job.location
    )
    all(rows.map(_.toString)) should not include "fake.invalid"
  }

  it should "record a link it made though its request went away" in {
    // As for a submit: a cancel that came too late runs again, the store held longer.
    val made = Iterator
      .iterate(50.millis)(_ * 4L)
      .take(5)
      .map { held =>
        val w = new World()
        w.add()
        val job     = w.published(requester(alice))
        val opening = new CountDownLatch(1)
        val go      = new CountDownLatch(1)
        w.opening = () =>
          opening.countDown()
          await(go, "the store")
        val out = ended(
          for
            // As in a request, a step follows: it is where the cancel shows.
            request <- (w.service.open(viewer(alice), job.id, None) <* IO.cede).start
            _       <- IO.blocking(await(opening, "the store's client"))
            gone    <- request.cancel.start
            _       <- (IO.sleep(held) >> IO(go.countDown())).start
            out     <- request.join
            _       <- gone.joinWithNever
          yield out
        )
        Option.when(out.isCanceled)(
          (w.objects.calls.count(_ == "link"), w.events.count(_.action == "export.open"))
        )
      }
      .collectFirst { case Some(counts) => counts }
    made shouldBe Some((1, 1))
  }

  "addDestination" should "check the rules, the data folders and the keys" in {
    val w                                     = new World()
    def add(in: ExportDestinationRules.Input) = ended(w.service.addDestination(actor, "acme", in))
    code(add(input(location = "s3://lake/acme_sales/out/"))) shouldBe Some("data_path_taken")
    code(add(input(location = "s3://lake/"))) shouldBe Some("invalid_location")
    code(add(input(location = "s3://qod-managed/x/"))) shouldBe Some("managed_bucket")
    w.objects.failStart = Some(StoreFailure(Some(403), transient = false))
    val refused = add(input())
    code(refused) shouldBe Some("destination_unreachable")
    refused.left.toOption.get.message should include("the object store answered HTTP 403")
    w.objects.failStart = None
    w.store.listDestinations("acme") shouldBe Nil
    val added = add(input(name = " Finance ")).toOption.get
    (added.name, added.createdBy) shouldBe ("finance", Some("carol"))
    code(add(input())) shouldBe Some("destination_exists")
    w.events.map(e => (e.action, e.outcome, e.tenant, e.target, e.realm)).distinct shouldBe
      List("denied", "ok").map(("tenant.export-destination.add", _, "acme", "finance", "tenant"))
    w.denials shouldBe List(
      "data_path_taken",
      "invalid_location",
      "managed_bucket",
      "destination_unreachable",
      "destination_exists"
    ).map(("denied", _))
  }

  it should "hold a tenant to its number of destinations" in {
    val w = new World()
    (1 to ExportDestination.MaxPerTenant).foreach(i =>
      ended(w.service.addDestination(actor, "acme", input(name = s"d$i"))).isRight shouldBe true
    )
    code(ended(w.service.addDestination(actor, "acme", input()))) shouldBe
      Some("too_many_destinations")
  }

  it should "refuse when the data folders cannot be read" in {
    val w = new World(folders = Left("down"))
    code(ended(w.service.addDestination(actor, "acme", input()))) shouldBe
      Some("deny_set_unavailable")
    w.denials shouldBe List(("error", "deny_set_unavailable"))
  }

  it should "say that the tenant does not exist" in {
    val w = new World()
    val r = ended(w.service.addDestination(actor, "nowhere", input()))
    r.left.toOption.map(e => (e.kind, e.code)) shouldBe
      Some((ExportError.Kind.NotFound, "tenant_not_found"))
    w.denials shouldBe List(("denied", "tenant_not_found"))
  }

  it should "record a superuser's write in the superuser's realm" in {
    val w = new World()
    ended(w.service.addDestination(ExportActor("root", "system", None), "acme", input()))
    w.published(requester(alice))
    eventually()(w.events.size == 3) shouldBe true
    w.events.map(e => (e.actor, e.realm)) shouldBe
      List(("root", "system"), ("alice", "tenant"), ("alice", "tenant"))
  }

  it should "audit a write whose request went away" in {
    // As for a submit: a cancel that came too late runs again, the insert held longer.
    val audited = Iterator
      .iterate(50.millis)(_ * 4L)
      .take(5)
      .map { held =>
        val w         = new World()
        val inserting = new CountDownLatch(1)
        val go        = new CountDownLatch(1)
        w.faults.before = n =>
          if n == "insertDestination" then
            inserting.countDown()
            await(go, "the insert")
        val out = ended(
          for
            // As in a request, a step follows the write: it is where the cancel shows.
            request <- (w.service.addDestination(actor, "acme", input()) <* IO.cede).start
            _       <- IO.blocking(await(inserting, "the destination's insert"))
            gone    <- request.cancel.start
            _       <- (IO.sleep(held) >> IO(go.countDown())).start
            out     <- request.join
            _       <- gone.joinWithNever
          yield out
        )
        Option.when(out.isCanceled)(w.events.map(e => (e.action, e.outcome)))
      }
      .collectFirst { case Some(events) => events }
    audited.getOrElse(Nil) shouldBe List(("tenant.export-destination.add", "ok"))
  }

  "updateDestination" should "ask for the secret again when the keys would move" in {
    val w = new World()
    val d = w.add()
    import w.update
    val move = ExportDestinationPatch(location = Some("s3://exports/other/"))
    List(
      move,
      ExportDestinationPatch(region = Some("eu-west-1")),
      ExportDestinationPatch(urlStyle = Some("path")),
      ExportDestinationPatch(accessKeyId = Some("AKIAOTHER"))
    ).foreach(p => code(update(p)) shouldBe Some("secret_required"))
    // The stored value written another way moves nothing.
    val same = ExportDestinationPatch(
      location = Some("s3://exports/finance"),
      region = Some(" "),
      accessKeyId = Some(" AKIAEXAMPLE ")
    )
    update(same).map(n => (n.location, n.region)) shouldBe Right(("s3://exports/finance/", None))
    update(move.copy(secretAccessKey = Some("another-secret"))).map(_.location) shouldBe
      Right("s3://exports/other/")
    val limited = update(ExportDestinationPatch(maxBytes = Some(1024))).toOption.get
    (limited.maxBytes, limited.secretAccessKey == "another-secret") shouldBe (Some(1024L), true)
    code(update(ExportDestinationPatch(maxBytes = Some(-1)))) shouldBe Some("invalid_max_bytes")
    update(ExportDestinationPatch(maxBytes = Some(0))).map(_.maxBytes) shouldBe Right(None)
    // Every write moves it, within one millisecond too: an export's last check compares it.
    val stamps = List.fill(2)(update(ExportDestinationPatch()).toOption.get.updatedAt)
    (d.updatedAt < stamps.head, stamps.head < stamps.last) shouldBe (true, true)
    code(update(ExportDestinationPatch(), "nope")) shouldBe Some("destination_not_found")
    code(update(ExportDestinationPatch(), "no\u0000pe")) shouldBe Some("destination_not_found")
  }

  // The endpoint is the host that gets what the secret signs.
  it should "ask for the secret again when the endpoint is set, and when it is cleared" in {
    val w = new World()
    w.add()
    val secret = Some("another-secret")
    List(Some(Minio) -> Minio, None -> "").foreach { (endpoint, sent) =>
      val before = w.stored
      val p      = ExportDestinationPatch(endpoint = Some(sent))
      code(w.update(p)) shouldBe Some("secret_required")
      w.stored shouldBe before
      w.update(p.copy(secretAccessKey = secret)).map(_.endpoint) shouldBe Right(endpoint)
      // Sent back as the answer shows it, it moves nothing.
      w.update(ExportDestinationPatch(endpoint = endpoint)).map(_.endpoint) shouldBe Right(endpoint)
    }
    // Another spelling of the stored one moves nothing either; one that is no endpoint is refused.
    w.update(ExportDestinationPatch(endpoint = Some(Minio), secretAccessKey = secret))
    w.update(ExportDestinationPatch(endpoint = Some(s" https://${Minio.toUpperCase}/ ")))
      .map(_.endpoint) shouldBe Right(Some(Minio))
    code(w.update(ExportDestinationPatch(endpoint = Some("minio internal")))) shouldBe
      Some("invalid_endpoint")
  }

  it should "try the keys only when they or their place change, and close the store's client" in {
    val w = new World()
    w.add()
    val rotate = ExportDestinationPatch(secretAccessKey = Some("n3w"))
    w.callsOf(w.update(rotate)) shouldBe List("start", "part", "abort", "close")
    w.objects.failStart = Some(StoreFailure(Some(403), transient = false))
    w.callsOf(w.update(ExportDestinationPatch(linkSeconds = Some(60)))) shouldBe Nil
    w.stored.linkSeconds shouldBe 60
    val refused = w.callsOf {
      code(w.update(rotate.copy(secretAccessKey = Some("newer")))) shouldBe
        Some("destination_unreachable")
    }
    refused shouldBe List("start", "close")
    (w.stored.secretAccessKey == "n3w") shouldBe true
  }

  it should "change the limits of a destination whose place it could not take now" in {
    // The manager allows its endpoint no more, and the data folders cannot be read.
    val w = new World(folders = Left("down"))
    val d = delisted
    w.store.insertDestination(d) shouldBe ExportStore.Insert.Inserted
    val limits = ExportDestinationPatch(maxBytes = Some(1024), linkSeconds = Some(0))
    w.update(limits).map(n => (n.maxBytes, n.linkSeconds)) shouldBe Right((Some(1024L), 0))
    // With the rest sent back as the answer shows it, or spelled another way.
    val shown = ExportDestinationPatch(
      location = Some(d.location),
      accessKeyId = Some(d.accessKeyId),
      region = Some(""),
      endpoint = d.endpoint,
      urlStyle = d.urlStyle,
      linkSeconds = Some(60)
    )
    val spelled = shown.copy(
      location = Some(" s3://exports/finance"),
      endpoint = Some("https://gone.internal:9000"),
      linkSeconds = Some(30)
    )
    List(shown, spelled).map(w.update(_).map(_.linkSeconds)) shouldBe List(Right(60), Right(30))
    w.stored shouldBe d.copy(
      maxBytes = Some(1024),
      linkSeconds = 30,
      updatedAt = w.stored.updatedAt
    )
    // The limits stay within the manager's.
    val most = ExportConfig()
    code(w.update(ExportDestinationPatch(maxBytes = Some(most.maxBytes + 1)))) shouldBe
      Some("invalid_max_bytes")
    code(w.update(ExportDestinationPatch(linkSeconds = Some(most.maxLinkSec + 1)))) shouldBe
      Some("invalid_link_seconds")
    // New keys are held to all of it.
    code(w.update(shown.copy(secretAccessKey = Some("n3w")))) shouldBe Some("endpoint_not_allowed")
    code(
      w.update(ExportDestinationPatch(endpoint = Some(""), secretAccessKey = Some("n3w")))
    ) shouldBe Some("deny_set_unavailable")
    w.objects.calls.toList shouldBe Nil
  }

  it should "turn links that need a sign-in on and off, never beside ones anyone may use" in {
    val w = new World()
    w.add()
    def links(p: ExportDestinationPatch) =
      w.update(p).map(d => (d.signedInLinks, d.linkSeconds))
    val on  = ExportDestinationPatch(signedInLinks = Some(true))
    val off = ExportDestinationPatch(signedInLinks = Some(false))
    // It needs no secret, and no look at the folder.
    w.callsOf(links(on) shouldBe Right((true, 0))) shouldBe Nil
    // Both at once are refused, in one request and over two.
    for p <- List(on.copy(linkSeconds = Some(300)), ExportDestinationPatch(linkSeconds = Some(300)))
    do code(w.update(p)) shouldBe Some("invalid_link_seconds")
    links(ExportDestinationPatch(maxBytes = Some(1024))) shouldBe Right((true, 0))
    links(ExportDestinationPatch(secretAccessKey = Some("n3w"))) shouldBe Right((true, 0))
    // Links anyone may use come back only with a life of their own.
    links(off) shouldBe Right((false, 0))
    links(on) shouldBe Right((true, 0))
    links(off.copy(linkSeconds = Some(300))) shouldBe Right((false, 300))
  }

  it should "bring back no link an older manager wrote beside the setting" in {
    val w = new World()
    w.add()
    w.rewrite(_.copy(signedInLinks = true, linkSeconds = 300))
    w.update(ExportDestinationPatch(maxBytes = Some(1024))).map(_.linkSeconds) shouldBe Right(0)
    w.rewrite(_.copy(linkSeconds = 300))
    w.update(ExportDestinationPatch(signedInLinks = Some(false)))
      .map(d => (d.signedInLinks, d.linkSeconds)) shouldBe Right((false, 0))
  }

  it should "refuse the setting without a public address, and keep it once stored" in {
    val w = new World(publicAddress = None)
    w.add()
    code(w.update(ExportDestinationPatch(signedInLinks = Some(true)))) shouldBe
      Some("signed_in_links_unavailable")
    code(
      ended(
        w.service.addDestination(actor, "acme", input(name = "two").copy(signedInLinks = true))
      )
    ) shouldBe Some("signed_in_links_unavailable")
    w.rewrite(_.copy(signedInLinks = true, linkSeconds = 0))
    // Sent again as the answer shows it, or left out.
    for sent <- List(None, Some(true)) do
      w.update(ExportDestinationPatch(maxBytes = Some(1024), signedInLinks = sent))
        .map(_.signedInLinks) shouldBe Right(true)
    // New keys too, whose change is held to all that a new destination is.
    w.update(ExportDestinationPatch(secretAccessKey = Some("n3w")))
      .map(_.signedInLinks) shouldBe Right(true)
  }

  it should "refuse to move a destination into a data folder" in {
    val w = new World()
    val d = w.add()
    val p = ExportDestinationPatch(
      location = Some("s3://lake/acme_sales/out/"),
      secretAccessKey = Some("n3w")
    )
    w.callsOf(code(w.update(p)) shouldBe Some("data_path_taken")) shouldBe Nil
    w.stored shouldBe d
  }

  it should "undo no change that lands while it tries the keys" in {
    val w = new World()
    w.add()
    // Another admin's write, once, as the new keys are tried.
    def meanwhile(write: => Any): Unit =
      w.opening = () => {
        w.opening = () => ()
        write
        ()
      }
    val rotate = ExportDestinationPatch(
      accessKeyId = Some("AKIAROTATED"),
      secretAccessKey = Some("n3w")
    )
    meanwhile(w.update(ExportDestinationPatch(linkSeconds = Some(0))))
    w.update(rotate).left.toOption shouldBe Some(
      ExportError.conflict(
        "destination_changed",
        "finance changed meanwhile; read it again and retry"
      )
    )
    val other = w.stored
    (other.linkSeconds, other.accessKeyId) shouldBe (0, "AKIAEXAMPLE")
    w.denials shouldBe List(("denied", "destination_changed"))
    val retried = w.update(rotate).toOption.get
    (retried.linkSeconds, retried.accessKeyId) shouldBe (0, "AKIAROTATED")
    retried.updatedAt should be > other.updatedAt
    meanwhile(w.store.deleteDestination("acme", "finance"))
    code(w.update(rotate)) shouldBe Some("destination_not_found")
  }

  "removeDestination" should "answer what it removed, once" in {
    val w = new World()
    w.add()
    def remove() = ended(w.service.removeDestination(actor, "acme", " FINANCE "))
    remove().map(_.name) shouldBe Right("finance")
    code(remove()) shouldBe Some("destination_not_found")
    ended(w.service.destinations("acme")) shouldBe Right(Nil)
    w.events.map(e => (e.action, e.outcome)).drop(1) shouldBe
      List("ok", "denied").map(("tenant.export-destination.remove", _))
  }

  // Its text can name an endpoint or a key id, so neither the answer nor the log holds it.
  "a store client that fails" should "not be answered as the control plane's failure" in {
    val w = new World()
    w.add()
    val job    = w.published(requester(alice))
    val broken = new IllegalArgumentException("no such region for AKIAEXAMPLE at exports.internal")
    val s      = w.service
    val rotate = ExportDestinationPatch(secretAccessKey = Some("n3w"))
    def failed(io: IO[Either[ExportError, Any]]): ExportError =
      ended(io).left.toOption.getOrElse(fail("it was not refused"))
    val (errors, lines) = LogCapture.logged(classOf[ExportService].getName) {
      w.opening = () => throw broken
      val unbuilt = List(
        failed(s.addDestination(actor, "acme", input(name = "two"))),
        failed(s.updateDestination(actor, "acme", "finance", rotate)),
        failed(s.link(viewer(alice), job.id))
      )
      w.opening = () => ()
      w.objects.failLink = Some(broken)
      unbuilt :+ failed(s.link(viewer(alice), job.id))
    }
    errors.map(e => (e.kind, e.code)).distinct shouldBe
      List((ExportError.Kind.Unavailable, "store_failed"))
    errors.map(_.message).distinct.size shouldBe 1
    val texts = errors.map(_.message) ++ lines.map(_.getFormattedMessage)
    all(texts) should (not include "AKIAEXAMPLE" and not include "exports.internal")
    lines.size shouldBe 4
    all(lines.map(_.getFormattedMessage)) should include("java.lang.IllegalArgumentException")
    lines.exists(_.getThrowableProxy != null) shouldBe false
    w.denials shouldBe List.fill(2)(("error", "store_failed"))
    (w.stored.secretAccessKey == "s3cr3t") shouldBe true
  }

  "ExportService" should "answer a control plane that fails as unavailable, naming its class only" in {
    val w = new World()
    w.add()
    val job = w.published(requester(alice))
    w.down()
    val s                                                   = w.service
    val calls: List[(String, IO[Either[ExportError, Any]])] = List(
      "submit"            -> s.submit(requester(alice), w.request()),
      "get"               -> s.get(viewer(alice), job.id),
      "list"              -> s.list(viewer(alice), None, 10),
      "cancel"            -> s.cancel(viewer(alice), job.id),
      "link"              -> s.link(viewer(alice), job.id),
      "open"              -> s.open(viewer(alice), job.id, None),
      "destinations"      -> s.destinations("acme"),
      "addDestination"    -> s.addDestination(actor, "acme", input(name = "two")),
      "updateDestination" -> s
        .updateDestination(actor, "acme", "finance", ExportDestinationPatch()),
      "removeDestination" -> s.removeDestination(actor, "acme", "finance")
    )
    val (answers, lines) = LogCapture.logged(classOf[ExportService].getName)(
      calls.map((what, io) => what -> ended(io).left.getOrElse(fail(s"$what answered")))
    )
    // The commit of a write can be lost after it landed.
    val lookAt = Map(
      "submit"            -> "your exports",
      "addDestination"    -> "the destinations",
      "updateDestination" -> "the destinations",
      "removeDestination" -> "the destinations"
    )
    answers.foreach { (what, e) =>
      withClue(s"$what: $e: ") {
        (e.kind, e.code) shouldBe ((ExportError.Kind.Unavailable, "store_unavailable"))
        lookAt.get(what) match
          case Some(list) => e.message should endWith(s"look at $list before you try again")
          case None       => e.message should endWith("; try again")
        // Only where trying again repeats nothing.
        e.retryable shouldBe !lookAt.contains(what)
      }
    }
    lines.size shouldBe calls.size
    all(lines.map(_.getFormattedMessage)) should (include("java.sql.SQLException") and
      not include "pg.internal")
    lines.exists(_.getThrowableProxy != null) shouldBe false
    w.denials shouldBe List.fill(3)(("error", "store_unavailable"))
  }

/** `inner`, `before` run ahead of each call the service makes, with the call's name: one that
  * throws is the control plane failing the call. `limits` hears each listing's limit.
  */
private final class FaultyStore(inner: InMemoryExportStore) extends ExportStore:
  export inner.{finishJob, heartbeat, nextTry, purgeFinished, reapSilent, startUpload}
  @volatile var before: String => Unit = _ => ()
  @volatile var limits: Int => Unit    = _ => ()

  private def call[A](name: String)(f: => A): A =
    before(name)
    f

  def insertDestination(d: ExportDestination): ExportStore.Insert =
    call("insertDestination")(inner.insertDestination(d))
  def updateDestination(d: ExportDestination, readAt: Long): ExportStore.Update =
    call("updateDestination")(inner.updateDestination(d, readAt))
  def deleteDestination(tenantId: String, name: String): Option[ExportDestination] =
    call("deleteDestination")(inner.deleteDestination(tenantId, name))
  def listDestinations(tenantId: String): List[ExportDestination] =
    call("listDestinations")(inner.listDestinations(tenantId))
  // As Postgres, which takes no NUL in a text parameter.
  def destination(tenantId: String, name: String): Option[ExportDestination] =
    call("destination") {
      if name.indexOf('\u0000') >= 0 then throw new SQLException("invalid byte sequence", "22021")
      inner.destination(tenantId, name)
    }
  def destinationById(id: String): Option[ExportDestination] =
    call("destinationById")(inner.destinationById(id))
  def insertJob(j: ExportJob): Boolean   = call("insertJob")(inner.insertJob(j))
  def job(id: String): Option[ExportJob] = call("job")(inner.job(id))
  def listJobs(
      tenantId: Option[String],
      userId: Option[String],
      tokenId: Option[String],
      limit: Int
  ): List[ExportJob] =
    call("listJobs") {
      limits(limit)
      inner.listJobs(tenantId, userId, tokenId, limit)
    }
  def requestCancel(id: String): Boolean = call("requestCancel")(inner.requestCancel(id))
