package ai.starlake.quack.ondemand.exports

import ai.starlake.quack.ExportConfig
import ai.starlake.quack.edge.adapter.{InterruptsNode, QuackWireError, TestArrow}
import ai.starlake.quack.edge.{
  ActiveStatementRegistry,
  FlightSqlRouter,
  QueryResult,
  RouterFailure,
  StatementStopped,
  StoppableReader
}
import ai.starlake.quack.model.{PoolKey, TenantDb}
import ai.starlake.quack.ondemand.api.ExecCaller
import ai.starlake.quack.ondemand.auth.TokenRestriction
import ai.starlake.quack.ondemand.runtime.testkit.LogCapture
import ai.starlake.quack.ondemand.telemetry.{AuditActions, AuditRecorder}
import ai.starlake.quack.ondemand.telemetry.testkit.RecordingTelemetryStore
import cats.effect.unsafe.implicits.global
import cats.effect.{Deferred, IO}
import ch.qos.logback.classic.Level
import ch.qos.logback.classic.spi.ILoggingEvent
import org.apache.arrow.vector.ipc.ArrowReader
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.Files
import java.time.Instant
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import java.util.concurrent.{CountDownLatch, TimeUnit}
import scala.collection.mutable
import scala.concurrent.duration.*

class ExportRunnerSpec extends AnyFlatSpec with Matchers:

  private val dest = ExportDestination(
    ExportDestination.newId(),
    "acme",
    "finance",
    "s3://exports/finance/",
    None,
    None,
    None,
    "AKIA",
    "s",
    None,
    900,
    false,
    0L,
    0L,
    None
  )

  /** The manager's own metastore, whose server a tenant's user is not shown. */
  private val Defaults =
    Map("pgHost" -> "pg.qod.internal", "pgPort" -> "5432", "pgUser" -> "qod")

  /** An answer the executor hands out once: `ends` records what the runner did with it at its end,
    * in order (`left`, unless `leaves` says that nothing was left to record, then `close`, after
    * `closing`).
    */
  private final class Served(
      reader: ArrowReader,
      leaves: () => Boolean = () => true,
      closing: () => Unit = () => ()
  ):
    val rows                         = new StoppableReader(reader)
    private val recorded             = mutable.ListBuffer.empty[String]
    private def say(s: String): Unit = recorded.synchronized { recorded += s; () }
    def ends: List[String]           = recorded.synchronized(recorded.toList)
    val result: QueryResult          = QueryResult(
      rows,
      () => { closing(); say("close"); reader.close() },
      "n1",
      1L,
      () => if leaves() then say("left")
    )
    def io: IO[Either[RouterFailure, QueryResult]] = IO(Right(result))

  /** An answer registered and stopped as the router does it (`FlightSqlRouter.attachAnswerStop`): a
    * kill and the deadline's sweep go through a real registry, and the answer's close ends its
    * registration.
    */
  private final class Registered(reader: ArrowReader):
    private val registry = new ActiveStatementRegistry()
    private val deadline = Instant.now().plusSeconds(3600)
    private val id       =
      registry.register("alice", "acme", "bi", "n1", "SELECT 1", deadline = Some(deadline))
    val answer = new Served(
      reader,
      leaves = () => registry.leave(id).isDefined,
      closing = () => registry.deregister(id)
    )
    registry.attachCancel(
      id,
      () => StoppableReader.interruptAndCloseUnread(answer.rows, () => ()),
      fence = () =>
        answer.rows.fence(
          if registry.timedOut(id) then
            RouterFailure.TimedOut(FlightSqlRouter.timedOutReason(Some(1.hour)))
          else RouterFailure.AccessDenied(FlightSqlRouter.KilledReason)
        )
    )

    /** An admin's kill; false when there was no statement left to kill. */
    def kill(): Boolean = registry.kill(id).isDefined

    /** The sweep, once the statement's deadline passed; false when it had no statement left. */
    def expire(): Boolean = registry.expire(deadline).nonEmpty

  private final class World(
      answers: List[IO[Either[RouterFailure, QueryResult]]],
      patLive: Option[Boolean] = Some(true),
      heartbeat: FiniteDuration = 50.millis,
      admits: () => Boolean = () => true,
      checkBound: FiniteDuration = 20.seconds,
      writer: Option[ExportWriter] = None,
      retryPause: FiniteDuration = 10.millis,
      stopBound: FiniteDuration = 50.seconds,
      endBound: FiniteDuration = 50.seconds,
      touch: PoolKey => Unit = _ => (),
      opened: ExportObjectStore => ExportObjectStore = identity,
      shownToTenant: String => String = TenantDb.textShownToTenant(_, Defaults),
      auditBound: FiniteDuration = 50.seconds
  ):
    /** Runs as an audit row is written, before it is. */
    @volatile var onAudit: ExportAudit.Event => Unit = _ => ()

    val store         = new InMemoryExportStore
    val stored        = new HookedStore(store)
    val objects       = new FakeExportObjectStore
    val hooks         = new HookedObjects(objects)
    val events        = mutable.ArrayBuffer.empty[ExportAudit.Event]
    val calls         = new AtomicInteger(0)
    private val queue = mutable.Queue.from(answers)
    store.insertDestination(dest)
    val job = ExportJob(
      ExportJob.newId(),
      "acme",
      "u-alice",
      "alice",
      Some("pat-1"),
      Some(dest.id),
      dest.name,
      "sales",
      "bi",
      "SELECT 1",
      ExportFormat.Csv,
      false,
      ExportStatus.Running,
      1,
      "s3://exports/finance/alice/x.csv",
      None,
      None,
      None,
      None,
      None,
      false,
      0L,
      0L,
      None
    )
    store.insertJob(job)
    private val recheck =
      new ExportRecheck(_ => true, _ => patLive, _ => true, _ => true, store.destinationById)
    val runner = new ExportRunner(
      store = stored,
      // Not deferred here: with no answer left it throws in the runner's own call.
      execute = (_, _, _) => { calls.incrementAndGet(); queue.dequeue() },
      objectStore = _ => opened(hooks),
      writer = writer.getOrElse(
        new ManagerExportWriter(ExportWorkspace.open(Files.createTempDirectory("qod-runner")))
      ),
      recheck = recheck,
      audit = new ExportAudit(e => { onAudit(e); events.synchronized { events += e; () } }),
      poolAdmits = (_, _) => admits(),
      touch = touch,
      shownToTenant = shownToTenant,
      heartbeat = heartbeat,
      retryPause = retryPause,
      checkBound = checkBound,
      stopBound = stopBound,
      endBound = endBound,
      auditBound = auditBound
    )
    def task(
        limit: Option[FiniteDuration] = None,
        format: ExportFormat = ExportFormat.Csv,
        maxBytes: Long = 1L << 30,
        maxRows: Option[Long] = None
    ) = ExportTask(
      job,
      dest,
      ExecCaller(
        "export-" + job.id,
        "alice",
        TokenRestriction.Unrestricted,
        superuserAdmissible = false
      ),
      PoolKey("acme", "sales", "bi"),
      ExportCredential.Pat("pat-1"),
      ExportWriter.Plan(format, false, maxBytes, maxRows),
      limit
    )
    def row: ExportJob        = store.job(job.id).get
    def audited: List[String] = events.synchronized(events.map(_.action).toList)

    /** The ends audited; the start of every run comes before them (`audited`). */
    def actions: List[String]     = audited.filterNot(_ == AuditActions.ExportStart)
    def order: List[String]       = objects.synchronized(objects.calls.toList)
    def called(name: String): Int = order.count(_ == name)

    /** Opens once the runner took the local stop signal of [[stoppedBy]]. */
    val stopTaken    = new CountDownLatch(1)
    def reap(): Unit =
      store.age(job.id, 120000)
      store.reapSilent(60)
      ()

    /** The task run to its end. A run that hangs fails the test. */
    def run(t: ExportTask = task(), stop: IO[ExportOutcome] = IO.never): ExportOutcome =
      ended(runner.run(t, stop))

    /** The task run to its end, `during` running beside it with its local stop signal. */
    def stoppedBy(t: ExportTask = task(), within: FiniteDuration = 60.seconds)(
        during: Deferred[IO, ExportOutcome] => IO[Unit]
    ): ExportOutcome =
      ended(
        for
          stop  <- Deferred[IO, ExportOutcome]
          fiber <- runner.run(t, stop.get.flatTap(_ => IO(stopTaken.countDown()))).start
          _     <- during(stop)
          out   <- fiber.joinWithNever
        yield out,
        within
      )

  private def ended[A](io: IO[A], within: FiniteDuration = 60.seconds): A =
    io.unsafeRunTimed(within).getOrElse(fail(s"the run did not end within $within"))

  private def await(
      latch: CountDownLatch,
      what: String,
      within: FiniteDuration = 20.seconds
  ): Unit =
    if !latch.await(within.toMillis, TimeUnit.MILLISECONDS) then
      throw new IllegalStateException(s"$what: no signal")

  private def awaiting(latch: CountDownLatch, what: String): IO[Unit] =
    IO.blocking(await(latch, what))

  /** Whether `cond` held within `within`. */
  private def eventually(within: FiniteDuration)(cond: => Boolean): Boolean =
    val until = System.nanoTime() + within.toNanos
    var held  = cond
    while !held && System.nanoTime() < until do
      Thread.sleep(5)
      held = cond
    held

  /** `scenario` with a longer and longer duration (its time limit, or how long one of its steps is
    * held) until it answers. None says that the run did not meet the order the test is about, which
    * no signal can tell in advance: a cancel that has reached a fiber shows only in what that fiber
    * does next.
    */
  private def growing[A](from: FiniteDuration)(scenario: FiniteDuration => Option[A]): A =
    Iterator
      .iterate(from)(_ * 4L)
      .take(6)
      .map(scenario)
      .collectFirst { case Some(a) => a }
      .getOrElse(fail("no run met the order this test is about"))

  private def errorsOf(lines: List[ILoggingEvent]): List[String] =
    lines.filter(_.getLevel == Level.ERROR).map(_.getFormattedMessage)

  private def served(sql: String) = new Served(TestArrow.readerFor(sql))

  private def rows(sql: String) = IO.defer(served(sql).io)

  /** An answer whose first batch arrives and whose next read fails as a cut node stream. */
  private def cut(sql: String): Served =
    new Served(
      new FailingReader(TestArrow.readerFor(sql), QuackWireError.Transient("connection reset"))
    )

  /** An answer that never ends: a batch every 50 ms until it is stopped. `reading` opens once the
    * second batch is asked for.
    */
  private def endless(reading: CountDownLatch = new CountDownLatch(1)): Served =
    new Served(new SlowReader(TestArrow.readerFor("SELECT 1 AS x"), reading))

  private def refused(f: RouterFailure): IO[Either[RouterFailure, QueryResult]] = IO(Left(f))

  private val NoNode = RouterFailure.Unavailable("no routable node")

  "run" should "publish the whole result and record it" in {
    val answer = served("SELECT i FROM range(0, 3) t(i)")
    val w      = new World(List(answer.io))
    w.run() shouldBe ExportOutcome.published(3, 12)
    w.objects.text(w.job.key) shouldBe "i\r\n0\r\n1\r\n2\r\n"
    (w.row.status, w.row.rowCount, w.row.byteCount) shouldBe
      (ExportStatus.Succeeded, Some(3L), Some(12L))
    w.actions shouldBe List("export.finish")
    w.called("abort") shouldBe 0
    answer.ends shouldBe List("close")
  }

  it should "publish nothing when the last check fails, and abort the upload" in {
    val answer = served("SELECT 1 AS x")
    val w      = new World(List(answer.io), patLive = Some(false))
    w.run().errorCode shouldBe Some("credential_ended")
    w.objects.completed shouldBe empty
    w.objects.aborted.size shouldBe 1
    w.actions shouldBe List("export.fail")
    answer.ends shouldBe List("close")
  }

  it should "answer a router refusal without a retry" in {
    val w = new World(List(refused(RouterFailure.AccessDenied("access denied: QoD: no grant"))))
    val o = w.run()
    (o.status, o.errorCode) shouldBe (ExportStatus.Failed, Some("refused"))
    w.calls.get shouldBe 1
    w.objects.started shouldBe empty
  }

  // P1: what the job's row keeps of a failure's reason, decided once, as the export ends.

  /** The outcome of an export refused with `reason`, which its row holds too, and what was logged
    * at ERROR.
    */
  private def refusedWith(reason: String): (ExportOutcome, List[String]) =
    val w          = new World(List(refused(RouterFailure.BadRequest(reason))))
    val (o, lines) = logged(w.run())
    (w.row.errorCode, w.row.error) shouldBe ((Some("failed"), o.error))
    (o, errorsOf(lines).map(_.replace(w.job.id, "<id>")))

  it should "keep a reason as it was, without the statement's excerpt or a NUL" in {
    val node = "Binder Error: no column\u0000 a\n\nLINE 1: SELECT a FROM t\n               ^"
    refusedWith(node) shouldBe ((ExportOutcome.failed("failed", "Binder Error: no column a"), Nil))
    val spaced = "no   column\t\ta,     b"
    refusedWith(spaced) shouldBe ((ExportOutcome.failed("failed", spaced), Nil))
  }

  it should "keep no more of a reason than its row holds" in {
    val (o, lines) = refusedWith("x" * 5000)
    o.error shouldBe Some("x" * 2000)
    lines shouldBe Nil
  }

  it should "withhold a reason that names the manager's own Postgres server, and log it once" in {
    val ends = List(
      "IO Error: connection to server at \"pg.qod.internal\", port 5432 failed",
      "IO Error: connection to  server  at \"pg.qod.internal\" failed",
      "IO Error: host =\t \tpg.qod.internal"
    )
    ends.foreach { reason =>
      val (o, lines) = refusedWith(reason)
      o shouldBe ExportOutcome.failed("failed", TenantDb.ServerTextWithheld)
      lines shouldBe
        List(
          s"export <id>: its error is withheld from its row: ${reason.replace("\t", "\\u0009")}"
        )
    }
    // Across the end of what the row keeps.
    val across = "x" * 1980 + " host=pg.qod.internal"
    refusedWith(across)._1.error shouldBe Some(TenantDb.ServerTextWithheld)
  }

  it should "decide on the reason of the try that ended the export, and on no other" in {
    val named                         = RouterFailure.Unavailable("host=pg.qod.internal is down")
    def ending(tries: RouterFailure*) =
      val (o, lines) = logged(new World(tries.toList.map(refused)).run())
      (o, errorsOf(lines).size)
    ending(named, NoNode) shouldBe ((ExportOutcome.failed("unavailable", NoNode.reason), 0))
    ending(NoNode, named) shouldBe
      ((ExportOutcome.failed("unavailable", TenantDb.ServerTextWithheld), 1))
  }

  it should "judge a reason on a thread that may block" in {
    val judging = new AtomicReference("")
    val w       = new World(
      List(refused(RouterFailure.BadRequest("no"))),
      shownToTenant = t => { judging.set(Thread.currentThread.getName); t }
    )
    w.run().error shouldBe Some("no")
    judging.get should include("blocker")
  }

  it should "read no more of a reason than its start" in {
    val judged = new AtomicInteger(0)
    val w      = new World(
      List(refused(RouterFailure.BadRequest("x" * 100000))),
      shownToTenant = t => { judged.set(t.length); t }
    )
    w.run().error shouldBe Some("x" * 2000)
    judged.get shouldBe 4000
    // The row's part is cut before the excerpt goes, so what follows does not take its place.
    val excerpt = "\nLINE 1: SELECT " + "a" * 500 + "\n               ^"
    val kept = refusedWith("Binder Error: no column a" + excerpt + "\n" + "z" * 5000)._1.error.get
    kept should startWith("Binder Error: no column a")
    kept should not include "LINE"
    kept.length should be <= 2000 - 500
  }

  it should "run once more after a cut stream, then publish" in {
    val answer = cut("SELECT i FROM range(0, 5000) t(i)")
    val w      = new World(List(answer.io, rows("SELECT 1 AS x")))
    w.run().status shouldBe ExportStatus.Succeeded
    w.calls.get shouldBe 2
    w.row.tries shouldBe 2
    w.objects.aborted.size shouldBe 1
    w.objects.text(w.job.key) shouldBe "x\r\n1\r\n"
    // The node broke: the statement failed on its own, and nobody left it.
    answer.ends shouldBe List("close")
  }

  it should "fail after a second transient failure" in {
    val w = new World(List(refused(NoNode), refused(NoNode)))
    val o = w.run()
    (o.status, o.errorCode) shouldBe (ExportStatus.Failed, Some("unavailable"))
    w.calls.get shouldBe 2
  }

  it should "end killed when the statement was killed before it answered" in {
    val w = new World(List(refused(RouterFailure.AccessDenied(FlightSqlRouter.KilledReason))))
    w.run().status shouldBe ExportStatus.Killed
    w.calls.get shouldBe 1
  }

  it should "end killed when the statement is killed while its answer is read" in {
    val reading = new CountDownLatch(1)
    val answer  = endless(reading)
    val w       = new World(List(answer.io))
    w.stoppedBy()(_ =>
      awaiting(reading, "the first batch") >> IO.blocking {
        answer.rows.stop(RouterFailure.AccessDenied(FlightSqlRouter.KilledReason))
        ()
      }
    ).status shouldBe ExportStatus.Killed
    w.calls.get shouldBe 1
    w.objects.aborted.size shouldBe 1
  }

  // F1: a kill and the statement's deadline stop the export also once its answer was read.

  /** A run whose statement `stop` ends through its registry while the first of two parts is in
    * flight, the answer already read to its end; `stop`'s answer comes last.
    */
  private def stoppedAfterItsEnd(
      stop: Registered => Boolean,
      failPart: Option[StoreFailure] = None
  ): (World, Registered, ExportOutcome, Boolean) =
    val statement = new Registered(TestArrow.readerFor("SELECT 1 AS x"))
    val w         = new World(
      List(statement.answer.io, rows("SELECT 1 AS x")),
      writer = Some(new CopyingWriter(parts = 2))
    )
    val stopped = new AtomicReference(Option.empty[Boolean])
    w.objects.failPart = failPart
    w.hooks.onPart = () => if stopped.get.isEmpty then stopped.set(Some(stop(statement)))
    val o = w.run()
    (w, statement, o, stopped.get.contains(true))

  it should "end killed when its statement is killed once the answer was read" in {
    val (w, statement, o, killed) = stoppedAfterItsEnd(_.kill())
    killed shouldBe true
    o shouldBe ExportOutcome.Killed
    w.row.status shouldBe ExportStatus.Killed
    w.called("complete") shouldBe 0
    w.objects.completed shouldBe empty
    w.objects.aborted.size shouldBe 1
    w.calls.get shouldBe 1
    // The kill wrote the statement's second row: the runner adds none.
    statement.answer.ends shouldBe List("close")
  }

  it should "end timed out when the sweep stops its statement once the answer was read" in {
    val (w, statement, o, expired) = stoppedAfterItsEnd(_.expire())
    expired shouldBe true
    o.errorCode shouldBe Some("timeout")
    w.called("complete") shouldBe 0
    w.objects.aborted.size shouldBe 1
    w.calls.get shouldBe 1
    statement.answer.ends shouldBe List("close")
  }

  it should "not run a killed export once more when a part then fails" in {
    val failing         = Some(StoreFailure(Some(503), transient = true))
    val (w, _, o, took) = stoppedAfterItsEnd(_.kill(), failPart = failing)
    (took, o, w.calls.get) shouldBe (true, ExportOutcome.Killed, 1)

    // The same with rows still to come, which the failed part leaves unread.
    val statement =
      new Registered(TestArrow.readerFor("SELECT repeat('x', 1000) AS x FROM range(0, 20000)"))
    val mid = new World(List(statement.answer.io, rows("SELECT 1 AS x")))
    mid.objects.failPart = failing
    mid.hooks.onPart = () => { statement.kill(); () }
    mid.run() shouldBe ExportOutcome.Killed
    mid.calls.get shouldBe 1
    mid.objects.aborted.size shouldBe 1
  }

  it should "end as its statement was stopped when the upload's start then fails" in {
    val stops = List[(Registered => Boolean, String)](
      (_.kill(), "killed"),
      (_.expire(), "timeout")
    )
    // A failure that may not repeat, and one that would: the stop came first either way.
    val failures =
      List(StoreFailure(Some(503), transient = true), StoreFailure(Some(403), transient = false))
    for (stop, code) <- stops; failure <- failures do
      val statement = new Registered(TestArrow.readerFor("SELECT 1 AS x"))
      val w         = new World(List(statement.answer.io, rows("SELECT 1 AS x")))
      val stopped   = new AtomicInteger(0)
      w.objects.failStart = Some(failure)
      // The second try, were there one, would find a store that answers.
      w.hooks.onStarted = () => {
        if stop(statement) then stopped.incrementAndGet()
        w.objects.failStart = None
      }
      w.run().errorCode shouldBe Some(code)
      stopped.get shouldBe 1
      w.row.errorCode shouldBe Some(code)
      w.calls.get shouldBe 1
      w.order shouldBe List("start", "close")
      w.objects.completed shouldBe empty
      statement.answer.ends shouldBe List("close")
  }

  it should "leave no statement to kill once it may publish" in {
    val statement      = new Registered(TestArrow.readerFor("SELECT 1 AS x"))
    @volatile var late = Option.empty[Boolean]
    val w              = new World(
      List(statement.answer.io),
      admits = () => { late = Some(statement.kill()); true }
    )
    w.run().status shouldBe ExportStatus.Succeeded
    late shouldBe Some(false)
  }

  it should "stop at the time limit, abort the upload and not retry" in {
    val answer = endless()
    val w      = new World(List(answer.io))
    w.run(w.task(limit = Some(300.millis))).errorCode shouldBe Some("timeout")
    w.calls.get shouldBe 1
    w.objects.completed shouldBe empty
    w.objects.aborted.size shouldBe 1
    answer.ends shouldBe List("left", "close")
  }

  it should "end cancelled on the local stop signal" in {
    val reading = new CountDownLatch(1)
    val answer  = endless(reading)
    val w       = new World(List(answer.io))
    w.stoppedBy()(stop =>
      awaiting(reading, "the first batch") >> stop.complete(ExportOutcome.Cancelled).void
    ) shouldBe ExportOutcome.Cancelled
    w.row.status shouldBe ExportStatus.Cancelled
    w.objects.aborted.size shouldBe 1
    w.actions shouldBe List("export.fail")
    answer.ends shouldBe List("left", "close")
  }

  it should "end cancelled when another replica asks, through the heartbeat" in {
    val reading = new CountDownLatch(1)
    val w       = new World(List(endless(reading).io))
    w.stoppedBy()(_ =>
      awaiting(reading, "the first batch") >> IO { w.store.requestCancel(w.job.id); () }
    ).status shouldBe ExportStatus.Cancelled
    w.objects.aborted.size shouldBe 1
  }

  it should "stop when the sweep reaped the job, and leave its audit to the sweep" in {
    val reading = new CountDownLatch(1)
    val w       = new World(List(endless(reading).io))
    w.stoppedBy()(_ => awaiting(reading, "the first batch") >> IO(w.reap())).errorCode shouldBe
      Some("replica_lost")
    w.row.errorCode shouldBe Some("replica_lost")
    w.objects.aborted.size shouldBe 1
    w.actions shouldBe empty
  }

  it should "answer a store refusal of a part without a retry" in {
    val answer = served("SELECT 1 AS x")
    val w      = new World(List(answer.io))
    w.objects.failPart = Some(StoreFailure(Some(403), transient = false))
    val o = w.run()
    (o.errorCode, o.error.exists(_.contains("403"))) shouldBe (Some("store_failed"), true)
    w.calls.get shouldBe 1
    w.objects.aborted.size shouldBe 1
    answer.ends shouldBe List("close")
  }

  it should "fail over the size limit without a retry" in {
    val answer = served("SELECT i FROM range(0, 100000) t(i)")
    val w      = new World(List(answer.io))
    w.run(w.task(maxBytes = 1024)).errorCode shouldBe Some("too_large")
    w.calls.get shouldBe 1
    w.objects.completed shouldBe empty
    answer.ends shouldBe List("left", "close")
  }

  it should "name the size limit when the Parquet writer stops the answer for it" in {
    val answer = served("SELECT i, md5(i::VARCHAR) AS h FROM range(0, 200000) t(i)")
    val w      = new World(List(answer.io))
    val o      = w.run(w.task(format = ExportFormat.Parquet, maxBytes = 1024))
    o.errorCode shouldBe Some("too_large")
    w.calls.get shouldBe 1
    w.objects.completed shouldBe empty
  }

  // C1: a stop once the answer was read to its end, the upload still running.

  /** A run of a writer that reads the whole answer, then uploads three full parts, the first of
    * which waits until the sink was stopped (3 s past the limit at most, so that a sink nothing
    * stops shows as parts uploaded). `stopping` gets the signal that this part is in flight.
    */
  private def stoppedDuringUpload(limit: Option[FiniteDuration])(
      stopping: (CountDownLatch, Deferred[IO, ExportOutcome]) => IO[Unit]
  ): (World, Served, ExportOutcome) =
    val writer = new CopyingWriter(parts = 3)
    val answer = served("SELECT 1 AS x")
    val w      = new World(List(answer.io), writer = Some(writer))
    val inPart = new CountDownLatch(1)
    w.hooks.onPart = () =>
      if inPart.getCount > 0 then
        inPart.countDown()
        eventually(limit.fold(3.seconds)(_ + 3.seconds))(writer.sink.stoppedWith.isDefined)
        ()
    val o = w.stoppedBy(w.task(limit = limit))(stopping(inPart, _))
    (w, answer, o)

  it should "stop an upload after the part in flight when it is cancelled" in {
    val (w, answer, o) = stoppedDuringUpload(None)((inPart, stop) =>
      awaiting(inPart, "the first part") >> stop.complete(ExportOutcome.Cancelled).void
    )
    o shouldBe ExportOutcome.Cancelled
    w.called("part") shouldBe 1
    w.called("complete") shouldBe 0
    w.objects.aborted.size shouldBe 1
    answer.ends shouldBe List("close")
  }

  it should "stop an upload after the part in flight at the time limit" in {
    // A limit that passes before the first part began proves nothing about a part in flight.
    val (w, o) = growing(250.millis) { limit =>
      val (w, _, o) = stoppedDuringUpload(Some(limit))((_, _) => IO.unit)
      Option.when(w.called("part") > 0)((w, o))
    }
    o.errorCode shouldBe Some("timeout")
    w.called("part") shouldBe 1
    w.called("complete") shouldBe 0
    w.objects.aborted.size shouldBe 1
  }

  /** A run asked to stop by `stopping` during its only part, and whether its heartbeat went on
    * until that part was over.
    */
  private def beatsDuringStop(
      stopping: (World, Deferred[IO, ExportOutcome]) => IO[Unit]
  ): (Boolean, ExportOutcome) =
    val w            = new World(List(rows("SELECT 1 AS x")), heartbeat = 10.millis)
    val inPart       = new CountDownLatch(1)
    val go           = new CountDownLatch(1)
    @volatile var on = false
    w.hooks.onPart = () => { inPart.countDown(); await(go, "the part's release") }
    val o = w.stoppedBy() { stop =>
      for
        _ <- awaiting(inPart, "the part")
        _ <- stopping(w, stop)
        // Past the stop by far: the heartbeat has ended if it ends with it.
        _    <- IO.sleep(200.millis)
        from <- IO(w.stored.beats.get)
        _    <- IO.blocking { on = eventually(5.seconds)(w.stored.beats.get >= from + 3) }
        _    <- IO(go.countDown())
      yield ()
    }
    (on, o)

  it should "keep the job's heartbeat while a local stop waits for the part in flight" in {
    beatsDuringStop((_, stop) => stop.complete(ExportOutcome.Cancelled).void) shouldBe
      (true, ExportOutcome.Cancelled)
  }

  it should "keep the job's heartbeat while another replica's cancel waits for that part" in {
    beatsDuringStop((w, _) => IO { w.store.requestCancel(w.job.id); () }) shouldBe
      (true, ExportOutcome.Cancelled)
  }

  // C2: every open answer is closed.

  it should "close the answer a cancel meets as it is handed over" in {
    // The cancel is asked for and reaches the attempt while the executor's last step still runs, so
    // it takes effect right after the answer was handed over. One thunk: a cancel seen before it
    // would end the attempt with no answer at all. The upload was not started: the cancel had come.
    val (answer, o) = growing(5.millis) { hold =>
      val answer = served("SELECT 1 AS x")
      val stop   = Deferred.unsafe[IO, ExportOutcome]
      val w      = new World(List(IO.blocking {
        stop.complete(ExportOutcome.Cancelled).unsafeRunSync()
        Thread.sleep(hold.toMillis)
        Right(answer.result)
      }))
      val o = w.run(stop = stop.get)
      Option.when(w.called("start") == 0)((answer, o))
    }
    o shouldBe ExportOutcome.Cancelled
    answer.ends shouldBe List("left", "close")
  }

  it should "abort an upload a cancel meets as the store starts it, and close the answer" in {
    // No part was uploaded: the cancel had come before the start ended.
    val (w, answer, o) = growing(5.millis) { hold =>
      val answer  = served("SELECT 1 AS x")
      val w       = new World(List(answer.io))
      val started = new CountDownLatch(1)
      w.hooks.onStarted = () => {
        started.countDown()
        await(w.stopTaken, "the stop")
        Thread.sleep(hold.toMillis)
      }
      val o = w.stoppedBy()(stop =>
        awaiting(started, "the upload's start") >> stop.complete(ExportOutcome.Cancelled).void
      )
      Option.when(w.called("part") == 0)((w, answer, o))
    }
    o shouldBe ExportOutcome.Cancelled
    w.objects.aborted.size shouldBe 1
    answer.ends shouldBe List("left", "close")
  }

  // C3: an answer left before its end has a row of its own in history.

  it should "record an answer the store's refusal left unread, and close it" in {
    val answer = served("SELECT 1 AS x")
    val w      = new World(List(answer.io))
    w.objects.failStart = Some(StoreFailure(Some(403), transient = false))
    w.run().errorCode shouldBe Some("store_failed")
    w.called("abort") shouldBe 0
    answer.ends shouldBe List("left", "close")
  }

  it should "record an answer the row limit left, and close it" in {
    val answer = served("SELECT i FROM range(0, 5000) t(i)")
    val w      = new World(List(answer.io))
    w.run(w.task(maxRows = Some(10L))).errorCode shouldBe Some("too_many_rows")
    answer.ends shouldBe List("left", "close")
  }

  it should "close an answer whose end cannot be recorded in history" in {
    val answer  = served("SELECT i FROM range(0, 5000) t(i)")
    val failing = answer.result.copy(left = () => throw new IllegalStateException("down"))
    val w       = new World(List(IO(Right(failing))))
    val (o, _)  = logged(w.run(w.task(maxRows = Some(10L))))
    o.errorCode shouldBe Some("too_many_rows")
    answer.ends shouldBe List("close")
  }

  // C4: nothing is published for a job that no longer runs, or that someone asked to cancel.
  // The heartbeat is an hour apart, so only the publish step's own beat can see it.

  it should "publish nothing for a job the sweep reaped since the last heartbeat" in {
    val w = new World(List(rows("SELECT 1 AS x")), heartbeat = 1.hour)
    w.hooks.onPart = () => w.reap()
    w.run().errorCode shouldBe Some("replica_lost")
    w.called("complete") shouldBe 0
    w.objects.aborted.size shouldBe 1
    w.actions shouldBe empty
  }

  it should "publish nothing for a job asked to cancel since the last heartbeat" in {
    val w = new World(List(rows("SELECT 1 AS x")), heartbeat = 1.hour)
    w.hooks.onPart = () => { w.store.requestCancel(w.job.id); () }
    w.run() shouldBe ExportOutcome.Cancelled
    w.called("complete") shouldBe 0
    w.objects.aborted.size shouldBe 1
    w.row.status shouldBe ExportStatus.Cancelled
  }

  it should "publish nothing when that last heartbeat cannot be read" in {
    val w = new World(List(rows("SELECT 1 AS x")), heartbeat = 1.hour)
    w.stored.onHeartbeat = () => throw new IllegalStateException("control plane down")
    val (o, _) = logged(w.run())
    o shouldBe ExportRecheck.Unavailable
    w.called("complete") shouldBe 0
    w.objects.aborted.size shouldBe 1
  }

  it should "go no further when the job ended before its upload was recorded" in {
    val answer = served("SELECT 1 AS x")
    val w      = new World(List(answer.io), heartbeat = 1.hour)
    w.hooks.onStarted = () => w.reap()
    w.run().errorCode shouldBe Some("replica_lost")
    w.called("part") shouldBe 0
    w.objects.aborted.size shouldBe 1
    answer.ends shouldBe List("left", "close")
  }

  it should "fail, abort and close when its upload cannot be recorded" in {
    val answer = served("SELECT 1 AS x")
    val w      = new World(List(answer.io, rows("SELECT 1 AS x")), heartbeat = 1.hour)
    w.stored.onStartUpload = () => throw new IllegalStateException("control plane down")
    val (o, _) = logged(w.run())
    (o.status, o.errorCode) shouldBe (ExportStatus.Failed, Some("failed"))
    w.row.errorCode shouldBe Some("failed")
    w.order shouldBe List("start", "abort", "close")
    w.calls.get shouldBe 1
    answer.ends shouldBe List("left", "close")
  }

  it should "fail when running its statement throws, and not run it once more" in
    // Thrown by the call itself (no answer is queued), then raised by what it returned.
    List(Nil, List(IO.raiseError(new IllegalStateException("router")))).foreach { answers =>
      val w      = new World(answers)
      val (o, _) = logged(w.run())
      (o.status, o.errorCode) shouldBe (ExportStatus.Failed, Some("failed"))
      w.row.errorCode shouldBe Some("failed")
      w.calls.get shouldBe 1
      w.order shouldBe Nil
      w.actions shouldBe List("export.fail")
    }

  it should "fail and close its answer when its store's client cannot be made" in {
    val answer = served("SELECT 1 AS x")
    val w      = new World(
      List(answer.io, rows("SELECT 1 AS x")),
      opened = _ => throw new IllegalStateException("client")
    )
    val (o, _) = logged(w.run())
    (o.status, o.errorCode) shouldBe (ExportStatus.Failed, Some("failed"))
    w.row.errorCode shouldBe Some("failed")
    w.calls.get shouldBe 1
    w.order shouldBe Nil
    answer.ends shouldBe List("left", "close")
    w.actions shouldBe List("export.fail")
  }

  it should "fail when its second try cannot be recorded, and not run it" in {
    val w = new World(List(refused(NoNode), rows("SELECT 1 AS x")), heartbeat = 1.hour)
    w.stored.onNextTry = () => throw new IllegalStateException("control plane down")
    val (o, _) = logged(w.run())
    (o.status, o.errorCode) shouldBe (ExportStatus.Failed, Some("failed"))
    w.row.errorCode shouldBe Some("failed")
    w.calls.get shouldBe 1
    w.order shouldBe Nil
  }

  it should "close the store's client after its last call, on every try" in {
    val w = new World(List(cut("SELECT i FROM range(0, 5000) t(i)").io, rows("SELECT 1 AS x")))
    w.run().status shouldBe ExportStatus.Succeeded
    w.order shouldBe
      List("start", "abort", "close", "start", "part", "complete", "close")
  }

  it should "go on over heartbeats that fail, and still see a cancel after them" in {
    val reading = new CountDownLatch(1)
    val w       = new World(List(endless(reading).io), heartbeat = 10.millis)
    w.stored.onHeartbeat = () => if w.stored.beats.get <= 3 then throw new IllegalStateException("")
    val (o, lines) = logged(
      w.stoppedBy()(_ =>
        awaiting(reading, "the first batch") >>
          IO.blocking(eventually(20.seconds)(w.stored.beats.get > 4)) >>
          IO { w.store.requestCancel(w.job.id); () }
      )
    )
    o shouldBe ExportOutcome.Cancelled
    lines.count(_.getLevel == Level.WARN) shouldBe 3
    w.objects.aborted.size shouldBe 1
  }

  it should "end at once when it is cancelled during the pause before its second try" in {
    val w =
      new World(List(refused(NoNode), rows("SELECT 1 AS x")), retryPause = 1.hour)
    // Whether the first try has fully ended or not, the second is an hour away.
    w.stoppedBy(within = 20.seconds)(stop =>
      IO.blocking(eventually(20.seconds)(w.calls.get == 1)) >>
        stop.complete(ExportOutcome.Cancelled).void
    ) shouldBe ExportOutcome.Cancelled
    (w.calls.get, w.row.tries, w.row.status) shouldBe (1, 1, ExportStatus.Cancelled)
  }

  it should "end cancelled during its second try" in {
    val reading = new CountDownLatch(1)
    val answer  = endless(reading)
    val w       = new World(List(refused(NoNode), answer.io))
    w.stoppedBy()(stop =>
      awaiting(reading, "the second try's first batch") >>
        stop.complete(ExportOutcome.Cancelled).void
    ) shouldBe ExportOutcome.Cancelled
    (w.calls.get, w.row.tries) shouldBe (2, 2)
    w.called("start") shouldBe 1
    w.objects.aborted.size shouldBe 1
    answer.ends shouldBe List("left", "close")
  }

  // F5: the wait for the writer after a stop is bounded.

  /** A run stopped by `stopping`, or by `limit`, whose writer goes on until `go` opens, once the
    * run ended; `answer` is what it still holds then.
    */
  private def endsWithoutItsWriter(
      answer: Served,
      writer: Option[ExportWriter],
      go: CountDownLatch,
      limit: Option[FiniteDuration] = None,
      format: ExportFormat = ExportFormat.Csv
  )(stopping: Deferred[IO, ExportOutcome] => IO[Unit]): ExportOutcome =
    val w = new World(List(answer.io), writer = writer, stopBound = 200.millis)
    try
      val (o, lines) =
        logged(w.stoppedBy(w.task(limit = limit, format = format), within = 10.seconds)(stopping))
      w.row.status shouldBe o.status
      w.objects.aborted.size shouldBe 1
      val told = errorsOf(lines).filter(_.contains(w.job.id))
      told.size shouldBe 1
      // What the writer keeps meanwhile, and no path.
      told.head should include("its node slot")
      told.head.contains("temporary folder") shouldBe (format == ExportFormat.Parquet)
      told.head should not include "/"
      // The writer still reads the answer, and may still use the store's client.
      answer.ends shouldBe Nil
      w.called("close") shouldBe 0
      go.countDown()
      eventually(20.seconds)(w.called("close") > 0) shouldBe true
      answer.ends shouldBe List("left", "close")
      w.order.last shouldBe "close"
      w.called("close") shouldBe 1
      w.called("abort") shouldBe 1
      o
    finally go.countDown()

  it should "end without a writer that ignores a cancel, which alone closes the answer" in {
    val writing = new CountDownLatch(1)
    val go      = new CountDownLatch(1)
    val writer  = new DeafWriter(writing, go)
    endsWithoutItsWriter(served("SELECT 1 AS x"), Some(writer), go)(stop =>
      awaiting(writing, "the writer") >> stop.complete(ExportOutcome.Cancelled).void
    ) shouldBe ExportOutcome.Cancelled
  }

  it should "end without a writer that ignores the time limit, which alone closes the answer" in {
    val go     = new CountDownLatch(1)
    val writer = new DeafWriter(new CountDownLatch(1), go)
    endsWithoutItsWriter(served("SELECT 1 AS x"), Some(writer), go, Some(200.millis))(_ =>
      IO.unit
    ).errorCode shouldBe Some("timeout")
  }

  it should "end without a node that answers neither its read nor its interrupt" in {
    val reading = new CountDownLatch(1)
    val go      = new CountDownLatch(1)
    val answer  = new Served(new VanishedNode(TestArrow.readerFor("SELECT 1 AS x"), reading, go))
    endsWithoutItsWriter(answer, None, go)(stop =>
      awaiting(reading, "the read") >> stop.complete(ExportOutcome.Cancelled).void
    ) shouldBe ExportOutcome.Cancelled
  }

  it should "say that a Parquet writer it ends without keeps its temporary folder" in {
    val reading = new CountDownLatch(1)
    val go      = new CountDownLatch(1)
    val root    = Files.createTempDirectory("qod-runner")
    val answer  = new Served(new VanishedNode(TestArrow.readerFor("SELECT 1 AS x"), reading, go))
    val writer  = Some(new ManagerExportWriter(ExportWorkspace.open(root)))
    var held    = 0
    endsWithoutItsWriter(answer, writer, go, format = ExportFormat.Parquet)(stop =>
      awaiting(reading, "the read") >> IO { held = root.toFile.list().length } >>
        stop.complete(ExportOutcome.Cancelled).void
    ) shouldBe ExportOutcome.Cancelled
    held shouldBe 1
    root.toFile.list().length shouldBe 0
  }

  it should "not run once more when the job ended meanwhile" in {
    lazy val w: World = new World(
      List(IO { w.reap(); Left(NoNode) }, rows("SELECT 1 AS x")),
      heartbeat = 1.hour
    )
    w.run().errorCode shouldBe Some("replica_lost")
    w.calls.get shouldBe 1
    w.objects.started shouldBe empty
  }

  it should "say that its query failed on its node, and log none of the node's text" in {
    val value = "4111-1111-1111-1111"
    val node  = s"Conversion Error: Could not convert string '$value' to INT32"
    ExportFormat.values.foreach { format =>
      val answer =
        new Served(
          new FailingReader(TestArrow.readerFor("SELECT 1 AS x"), QuackWireError.Permanent(node))
        )
      val w          = new World(List(answer.io))
      val (o, lines) = logged(w.run(w.task(format = format)))
      o shouldBe ExportOutcome.failed(
        "failed",
        "the query failed on its node while its rows were read; the statement's row in history " +
          "has the reason"
      )
      w.calls.get shouldBe 1
      w.objects.aborted.size shouldBe 1
      answer.ends shouldBe List("close")
      val told = lines.map(_.getFormattedMessage)
      told.exists(_.contains(value)) shouldBe false
      lines.exists(_.getThrowableProxy != null) shouldBe false
      told.count(l => l.contains(w.job.id) && l.contains("QuackWireError$Permanent")) shouldBe 1
    }
  }

  it should "log what its writer threw, and tell the caller none of it" in {
    val failing = new ExportWriter:
      def write(
          plan: ExportWriter.Plan,
          reader: ArrowReader,
          sink: MultipartSink
      ): ExportWriter.Written = throw new java.io.IOException("/tmp/qod-export-1/x: disk full")
    val w          = new World(List(rows("SELECT 1 AS x")), writer = Some(failing))
    val (o, lines) = logged(w.run())
    o.errorCode shouldBe Some("failed")
    o.error.exists(_.contains("disk")) shouldBe false
    w.calls.get shouldBe 1
    w.objects.aborted.size shouldBe 1
    val errors = lines.filter(_.getLevel == Level.ERROR)
    errors.map(e =>
      (e.getFormattedMessage.contains(w.job.id), e.getThrowableProxy.getMessage)
    ) shouldBe
      List((true, "/tmp/qod-export-1/x: disk full"))
  }

  // A completion the store did not confirm (F2): one abort, then a look at the object.

  private val Lost    = StoreFailure(None, transient = true)
  private val Gone    = StoreFailure(Some(404), transient = false)
  private val Refused = StoreFailure(Some(403), transient = false)

  private val Unknown =
    "the object store did not confirm the export's last step; the file may be at its destination"

  /** The calls of an export's end on its store, in order. */
  private def ending(w: World): List[String] =
    w.order.filter(Set("complete", "abort", "exists"))

  it should "publish an export whose completion landed though its answer was lost" in
    // The store takes the abort of an upload that is gone, or answers that it is.
    List(None, Some(Gone)).foreach { abort =>
      val w = new World(List(rows("SELECT i FROM range(0, 3) t(i)")))
      w.objects.loseComplete = Some(Lost)
      w.objects.failAbort = abort
      w.run() shouldBe ExportOutcome.published(3, 12)
      ending(w) shouldBe List("complete", "abort", "exists")
      // As long as any call of a run on its store.
      w.objects.lookBounds.toList shouldBe List(5.minutes)
      w.objects.text(w.job.key) shouldBe "i\r\n0\r\n1\r\n2\r\n"
      (w.row.status, w.row.rowCount, w.row.byteCount) shouldBe
        (ExportStatus.Succeeded, Some(3L), Some(12L))
      w.calls.get shouldBe 1
      w.actions shouldBe List("export.finish")
    }

  it should "publish it on the second try too" in {
    val w = new World(List(refused(NoNode), rows("SELECT 1 AS x")))
    w.objects.loseComplete = Some(Lost)
    w.run() shouldBe ExportOutcome.published(1, 6)
    (w.calls.get, w.row.tries) shouldBe (2, 2)
    ending(w) shouldBe List("complete", "abort", "exists")
  }

  it should "run once more when the completion failed and no object is there" in
    List(None, Some(Gone)).foreach { abort =>
      val w = new World(List(rows("SELECT 1 AS x"), rows("SELECT 2 AS x")))
      w.objects.failComplete = Some(StoreFailure(Some(503), transient = true))
      w.objects.failAbort = abort
      w.hooks.onAbort = () => w.objects.failComplete = None
      w.run().status shouldBe ExportStatus.Succeeded
      w.calls.get shouldBe 2
      ending(w) shouldBe List("complete", "abort", "exists", "complete")
      w.objects.text(w.job.key) shouldBe "x\r\n2\r\n"
    }

  it should "fail when the completion fails on both tries and no object is there" in {
    val w = new World(List(rows("SELECT 1 AS x"), rows("SELECT 1 AS x")))
    w.objects.failComplete = Some(StoreFailure(Some(503), transient = true))
    w.run().errorCode shouldBe Some("unavailable")
    w.calls.get shouldBe 2
    ending(w) shouldBe List.fill(2)(List("complete", "abort", "exists")).flatten
  }

  it should "fail when the store refused the completion and no object is there" in
    List(None, Some(Gone)).foreach { abort =>
      val w = new World(List(rows("SELECT 1 AS x")))
      w.objects.failComplete = Some(Refused)
      w.objects.failAbort = abort
      w.run().errorCode shouldBe Some("store_failed")
      w.calls.get shouldBe 1
      ending(w) shouldBe List("complete", "abort", "exists")
    }

  it should "say it does not know when nothing proves that the file is absent" in {
    // No object yet and an abort the store did not take: the completion may still land. Or the
    // keys may not look.
    val ways = List[World => Unit](
      w => w.objects.failAbort = Some(Lost),
      w => w.objects.failAbort = Some(Refused),
      w => w.objects.failExists = Some(Refused),
      w => w.objects.failExists = Some(Lost)
    )
    // On the first try, then on the second.
    for way <- ways; before <- List(Nil, List(refused(NoNode))) do
      val w = new World(before ::: List(rows("SELECT 1 AS x"), rows("SELECT 1 AS x")))
      w.objects.failComplete = Some(Lost)
      way(w)
      val (o, _) = logged(w.run())
      (o.status, o.errorCode, o.error) shouldBe
        (ExportStatus.Failed, Some("publish_unknown"), Some(Unknown))
      w.calls.get shouldBe before.size + 1
      ending(w) shouldBe List("complete", "abort", "exists")
      w.row.errorCode shouldBe Some("publish_unknown")
      w.actions shouldBe List("export.fail")
  }

  /** A run cancelled while the store completes its upload: the completion goes on only once the
    * runner took the stop.
    */
  private def cancelledDuringCompletion(w: World): ExportOutcome =
    val completing = new CountDownLatch(1)
    w.hooks.onComplete = () => { completing.countDown(); await(w.stopTaken, "the stop") }
    w.stoppedBy()(stop =>
      awaiting(completing, "the completion") >> stop.complete(ExportOutcome.Cancelled).void
    )

  it should "never say that nothing was published when a cancel meets an unknown end" in {
    val w = new World(List(rows("SELECT 1 AS x")))
    w.objects.failComplete = Some(Lost)
    w.objects.failAbort = Some(Lost)
    val (o, _) = logged(cancelledDuringCompletion(w))
    o.errorCode shouldBe Some("publish_unknown")
    w.row.errorCode shouldBe Some("publish_unknown")
    w.called("abort") shouldBe 1
  }

  it should "record an export its look found published whatever came meanwhile" in {
    val w = new World(List(rows("SELECT 1 AS x")))
    w.objects.loseComplete = Some(Lost)
    cancelledDuringCompletion(w) shouldBe ExportOutcome.published(1, 6)
    w.row.status shouldBe ExportStatus.Succeeded
    w.actions shouldBe List("export.finish")
  }

  it should "record a published export whatever came while the store completed it" in {
    val w = new World(List(rows("SELECT 1 AS x")))
    cancelledDuringCompletion(w).status shouldBe ExportStatus.Succeeded
    w.row.status shouldBe ExportStatus.Succeeded
    w.actions shouldBe List("export.finish")
    w.called("abort") shouldBe 0
  }

  // C7: the end is recorded over a short outage, and audited by whoever recorded it.

  private def logged[A](body: => A) = LogCapture.logged(classOf[ExportRunner].getName)(body)

  it should "record the end over an outage of the control plane, saying so once" in {
    val w     = new World(List(rows("SELECT 1 AS x")), retryPause = 2.millis)
    val tries = new AtomicInteger(0)
    w.stored.onFinish =
      () => if tries.incrementAndGet() < 12 then throw new IllegalStateException("down")
    val (o, lines) = logged(w.run())
    o.status shouldBe ExportStatus.Succeeded
    tries.get shouldBe 12
    w.row.status shouldBe ExportStatus.Succeeded
    w.actions shouldBe List("export.finish")
    errorsOf(lines) shouldBe Nil
    lines
      .filter(_.getLevel == Level.WARN)
      .count(_.getFormattedMessage.contains(w.job.id)) shouldBe 1
  }

  it should "beat on while its end is not recorded" in {
    val w     = new World(List(rows("SELECT 1 AS x")), heartbeat = 5.millis)
    val beats = new AtomicInteger(-1)
    w.stored.onFinish = () => {
      if beats.get < 0 then beats.set(w.stored.beats.get)
      if w.stored.beats.get < beats.get + 5 then throw new IllegalStateException("down")
    }
    logged(w.run())._1.status shouldBe ExportStatus.Succeeded
    w.row.status shouldBe ExportStatus.Succeeded
  }

  /** Makes the first write of `w`'s end fail for its writer, `before` it lands or after. */
  private def failFirstEnd(w: World, before: => Unit = ()): AtomicInteger =
    val writes = new AtomicInteger(0)
    w.stored.onFinish = () => if writes.incrementAndGet() == 1 then before
    w.stored.onFinished = () =>
      if writes.get == 1 then throw new IllegalStateException("the answer was lost")
    writes

  it should "audit an end whose write landed though its answer was lost" in {
    val published = new World(List(rows("SELECT 1 AS x")))
    val writes    = failFirstEnd(published)
    val (o, ls)   = logged(published.run())
    o shouldBe ExportOutcome.published(1, 6)
    writes.get shouldBe 2
    published.row.status shouldBe ExportStatus.Succeeded
    published.actions shouldBe List("export.finish")
    errorsOf(ls) shouldBe Nil

    val failed = new World(List(refused(RouterFailure.BadRequest("no"))))
    failFirstEnd(failed)
    logged(failed.run())._1.errorCode shouldBe Some("failed")
    failed.actions shouldBe List("export.fail")
  }

  it should "audit once the end of a run whose user or tenant was deleted, as such" in {
    // Told by the last checks' own beat: whoever deleted the row, no replica was lost.
    val told = new World(List(rows("SELECT 1 AS x")), heartbeat = 1.hour)
    told.hooks.onPart = () => told.store.drop(told.job.id)
    logged(told.run())._1 shouldBe ExportRecheck.AccountDisabled
    told.actions shouldBe List("export.fail")
    told.events.last.detail("reason") shouldBe "account_disabled"
    told.objects.completed shouldBe empty

    // Deleted while the store completes the upload: the file is there, and the audit says so.
    val late = new World(List(rows("SELECT 1 AS x")), heartbeat = 1.hour)
    late.hooks.onComplete = () => late.store.drop(late.job.id)
    logged(late.run())._1 shouldBe ExportOutcome.published(1, 6)
    late.actions shouldBe List("export.finish")
  }

  it should "not audit an end the sweep wrote after a write that failed" in {
    // Published, its first write lost before it landed: the sweep then ended the job.
    val published = new World(List(rows("SELECT 1 AS x")), heartbeat = 1.hour)
    failFirstEnd(published, before = { published.reap(); throw new IllegalStateException("down") })
    val (_, ls) = logged(published.run())
    published.row.errorCode shouldBe Some("replica_lost")
    published.actions shouldBe empty
    errorsOf(ls).count(_.contains(published.job.id)) shouldBe 1

    // Reaped before its upload was recorded: the row reads as this run's own end, and is not.
    val reaped = new World(List(rows("SELECT 1 AS x")), heartbeat = 1.hour)
    reaped.hooks.onStarted = () => reaped.reap()
    failFirstEnd(reaped, before = throw new IllegalStateException("down"))
    logged(reaped.run())._1.errorCode shouldBe Some("replica_lost")
    reaped.actions shouldBe empty

    // No write of this run failed, so the end the row holds is another's, whatever it reads.
    val taken = new World(List(rows("SELECT 1 AS x")))
    taken.stored.onFinish = () => {
      taken.store.finishJob(taken.job.id, ExportOutcome.published(1, 6)); ()
    }
    logged(taken.run())._1 shouldBe ExportOutcome.published(1, 6)
    taken.actions shouldBe empty
  }

  it should "say in the log that a published export's end could not be recorded" in {
    val w     = new World(List(rows("SELECT 1 AS x")), endBound = 500.millis)
    val tries = new AtomicInteger(0)
    w.stored.onFinish = () => { tries.incrementAndGet(); throw new IllegalStateException("down") }
    val (o, lines) = logged(ended(w.runner.run(w.task(), IO.never), within = 20.seconds))
    o.status shouldBe ExportStatus.Succeeded
    tries.get should be > 5
    val errors = errorsOf(lines)
    errors.size shouldBe 1
    errors.head should include(w.job.id)
    errors.head should include("was published")
    w.actions shouldBe empty
  }

  it should "leave the audit to the sweep that ended the job, and say it was published" in {
    val w = new World(List(rows("SELECT 1 AS x")), heartbeat = 1.hour)
    w.hooks.onComplete = () => w.reap()
    val (o, lines) = logged(w.run())
    o.status shouldBe ExportStatus.Succeeded
    w.row.errorCode shouldBe Some("replica_lost")
    w.actions shouldBe empty
    val errors = lines.filter(_.getLevel == Level.ERROR).map(_.getFormattedMessage)
    errors.size shouldBe 1
    errors.head should include(w.job.id)
  }

  it should "log a failure of its own by its class, never its text" in {
    val w          = new World(Nil)
    val (o, lines) = logged(w.run())
    val line       = lines.filter(_.getLevel == Level.ERROR).head
    o.errorCode shouldBe Some("failed")
    line.getFormattedMessage shouldBe
      s"export ${w.job.id} failed: java.util.NoSuchElementException"
    line.getThrowableProxy shouldBe null
  }

  // A2, A5: what a run does beside its statement.

  it should "keep its pool in use while it reads, whatever the control plane answers" in {
    val touched = new java.util.concurrent.ConcurrentLinkedQueue[PoolKey]()
    val reading = new CountDownLatch(1)
    val w       = new World(
      List(endless(reading).io),
      heartbeat = 10.millis,
      // One that fails is no end of the export either.
      touch = k => { touched.add(k); throw new IllegalStateException("no") }
    )
    w.stored.onHeartbeat = () => throw new IllegalStateException("down")
    val (o, _) = logged(
      w.stoppedBy()(stop =>
        awaiting(reading, "the first batch") >>
          IO.blocking(eventually(20.seconds)(touched.size >= 3)) >>
          stop.complete(ExportOutcome.Cancelled).void
      )
    )
    o shouldBe ExportOutcome.Cancelled
    touched.size should be >= 3
    touched.toArray.toSet shouldBe Set(PoolKey("acme", "sales", "bi"))
  }

  it should "beat while its start is audited, and audit it before its statement and its end" in {
    val w              = new World(List(rows("SELECT 1 AS x")), heartbeat = 5.millis)
    @volatile var seen = (0, 0)
    w.onAudit = e =>
      if e.action == "export.start" then
        eventually(20.seconds)(w.stored.beats.get >= 3)
        seen = (w.stored.beats.get, w.calls.get)
    w.run().status shouldBe ExportStatus.Succeeded
    seen._1 should be >= 3
    seen._2 shouldBe 0
    w.audited shouldBe List("export.start", "export.finish")
  }

  it should "run all the same when its start cannot be audited" in {
    val w = new World(List(rows("SELECT 1 AS x")))
    w.onAudit =
      e => if e.action == "export.start" then throw new IllegalStateException("audit down")
    logged(w.run())._1.status shouldBe ExportStatus.Succeeded
    w.audited shouldBe List("export.finish")
  }

  it should "hold neither its statement nor its end for an audit write that never ends" in {
    val never  = new CountDownLatch(1)
    val w      = new World(List(rows("SELECT 1 AS x")), auditBound = 100.millis)
    val writes = new AtomicInteger(0)
    w.onAudit = _ => { writes.incrementAndGet(); never.await() }
    try
      val (o, lines) = logged(w.run())
      o.status shouldBe ExportStatus.Succeeded
      w.row.status shouldBe ExportStatus.Succeeded
      eventually(20.seconds)(writes.get == 2) shouldBe true
      w.audited shouldBe Nil
      errorsOf(lines) shouldBe
        List("start", "end").map(what => s"export ${w.job.id}: its $what is not audited yet")
    finally never.countDown()
    // Each write ends by itself.
    eventually(20.seconds)(w.audited.size == 2) shouldBe true
  }

  it should "end cancelled while the audit of its start never ends" in {
    val never   = new CountDownLatch(1)
    val reading = new CountDownLatch(1)
    val w       = new World(List(endless(reading).io), auditBound = 100.millis)
    w.onAudit = e => if e.action == "export.start" then never.await()
    try
      val (o, _) = logged(
        w.stoppedBy()(stop =>
          awaiting(reading, "the first batch") >> stop.complete(ExportOutcome.Cancelled).void
        )
      )
      o shouldBe ExportOutcome.Cancelled
      w.actions shouldBe List("export.fail")
    finally never.countDown()
  }

  // A4: whoever closes the answer.

  it should "close by itself the answer it writes, however long it works between two reads" in {
    val statement = new Registered(TestArrow.readerFor("SELECT 1 AS x"))
    val w         = new World(List(statement.answer.io))
    val closes    = new AtomicInteger(0)
    val taken     = new AtomicReference(Option.empty[Boolean])
    w.hooks.onPart = () => {
      statement.kill()
      val closed =
        statement.answer.rows.closeIfIdle(Duration.Zero, () => { closes.incrementAndGet(); () })
      taken.set(Some(closed))
    }
    logged(w.run())._1 shouldBe ExportOutcome.Killed
    taken.get shouldBe Some(false)
    closes.get shouldBe 0
    statement.answer.ends shouldBe List("close")
  }

  // C9, C10, C12: the last checks.

  it should "publish nothing when a last check is interrupted, and abort" in {
    val w = new World(
      List(rows("SELECT 1 AS x")),
      admits = () => throw new InterruptedException("interrupted")
    )
    val (o, _) = logged(w.run())
    o shouldBe ExportRecheck.Unavailable
    w.called("complete") shouldBe 0
    w.objects.aborted.size shouldBe 1
  }

  it should "abort with a clear interrupt flag, whatever the last checks left" in {
    @volatile var flagged = false
    val w                 = new World(
      List(rows("SELECT 1 AS x")),
      admits = () => {
        Thread.currentThread().interrupt()
        throw new IllegalStateException("the call was interrupted")
      }
    )
    w.hooks.onAbort = () => flagged = Thread.currentThread().isInterrupted
    w.run() shouldBe ExportRecheck.Unavailable
    w.objects.aborted.size shouldBe 1
    flagged shouldBe false
  }

  it should "abort with a clear interrupt flag after a completion that left it set" in {
    @volatile var flagged = false
    val w                 = new World(List(rows("SELECT 1 AS x")))
    w.objects.failComplete = Some(StoreFailure(None, transient = false))
    // The abort follows on the same thread, so the flag is still set unless the runner clears it.
    w.hooks.onComplete = () => Thread.currentThread().interrupt()
    w.hooks.onAbort = () => flagged = Thread.currentThread().isInterrupted
    w.run().errorCode shouldBe Some("store_failed")
    w.objects.aborted.size shouldBe 1
    flagged shouldBe false
  }

  /** `w`'s run while a last check waits for `go`, which opens once the run ended, or after 10 s:
    * the check itself waits far longer, so only a bound of the runner's own ends the run before.
    */
  private def endedBefore(go: CountDownLatch)(w: World): ExportOutcome =
    try ended(w.runner.run(w.task(), IO.never), within = 10.seconds)
    finally go.countDown()

  it should "give up on last checks that do not answer, and never publish on a late answer" in {
    val go   = new CountDownLatch(1)
    val late = new CountDownLatch(1)
    val w    = new World(
      List(rows("SELECT 1 AS x")),
      admits = () => { await(go, "the late answer", 60.seconds); late.countDown(); true },
      checkBound = 200.millis
    )
    endedBefore(go)(w) shouldBe ExportRecheck.Unavailable
    w.objects.aborted.size shouldBe 1
    w.row.errorCode shouldBe Some("check_unavailable")
    await(late, "the check's end")
    eventually(300.millis)(w.called("complete") > 0) shouldBe false
    w.called("abort") shouldBe 1
  }

  it should "give up on a last heartbeat that does not answer" in {
    val go = new CountDownLatch(1)
    val w  = new World(
      List(rows("SELECT 1 AS x")),
      heartbeat = 1.hour,
      checkBound = 200.millis
    )
    w.stored.onHeartbeat = () => await(go, "the late answer", 60.seconds)
    endedBefore(go)(w) shouldBe ExportRecheck.Unavailable
    eventually(300.millis)(w.called("complete") > 0) shouldBe false
    w.objects.aborted.size shouldBe 1
  }

  it should "record the job's end when the run itself is cancelled" in {
    val reading = new CountDownLatch(1)
    val answer  = endless(reading)
    val w       = new World(List(answer.io))
    ended(
      w.runner
        .run(w.task(), IO.never)
        .start
        .flatMap(f => awaiting(reading, "the first batch") >> f.cancel)
    )
    w.row.errorCode shouldBe Some("manager_stopped")
    w.objects.aborted.size shouldBe 1
    answer.ends shouldBe List("left", "close")
  }

  // Failure classes.

  private def code(t: TryOutcome): Option[String] = t match
    case TryOutcome.Ended(o)        => o.errorCode
    case TryOutcome.Failed(c, _)    => Some(c)
    case TryOutcome.Retry(_)        => Some("retry")
    case TryOutcome.Published(_, _) => None

  private def text(t: TryOutcome): String = t match
    case TryOutcome.Ended(o)        => o.error.getOrElse("")
    case TryOutcome.Failed(_, r)    => r
    case TryOutcome.Retry(r)        => r
    case TryOutcome.Published(_, _) => ""

  "ExportFailures" should "retry only a node or store failure that may not repeat" in {
    import ExportFailures.*
    code(ofRouter(NoNode)) shouldBe Some("retry")
    code(ofRouter(RouterFailure.Unavailable("authorization service unavailable: x"))) shouldBe
      Some("unavailable")
    code(ofRouter(RouterFailure.TimedOut("x"))) shouldBe Some("timeout")
    code(ofRouter(RouterFailure.AccessDenied("no", Some("{}")))) shouldBe Some("refused")
    code(ofRouter(RouterFailure.BadRequest("no"))) shouldBe Some("failed")
    code(ofStore(StoreFailure(Some(503), transient = true))) shouldBe Some("retry")
    code(ofStore(StoreFailure(Some(403), transient = false))) shouldBe Some("store_failed")
    code(ofThrown(new RuntimeException(QuackWireError.Transient("cut")))) shouldBe Some("retry")
    code(ofThrown(new java.io.IOException("No space left on device"))) shouldBe Some("failed")
    // The node's own error, whatever wraps it; what the router read as a refusal stays one.
    val node = QuackWireError.Permanent("Out of Range Error: 4111")
    ofThrown(node) shouldBe NodeFailed
    ofThrown(new RuntimeException(node)) shouldBe NodeFailed
    code(ofThrown(new RuntimeException("COPY failed", StatementStopped(NoNode, node)))) shouldBe
      Some("retry")
    code(ofThrown(StatementStopped(RouterFailure.TimedOut("x")))) shouldBe Some("timeout")
    code(ofThrown(ExportLimitExceeded.tooLarge(1))) shouldBe Some("too_large")
  }

  it should "quote nothing of what a writer threw" in {
    text(ExportFailures.ofThrown(new RuntimeException("/tmp/qod-export-1/x: disk full"))) should
      not include "tmp"
  }

  // The audit.

  "ExportAudit" should "record an end under its credential's id, a grant's too, in known words" in {
    val telemetry = new RecordingTelemetryStore
    val audit     = ExportAudit.over(new AuditRecorder(telemetry, _ => None))
    val w         = new World(Nil)
    val grant     = "oag-" + "a" * 32
    audit.started(w.job)
    audit.finished(w.job.copy(patId = Some(grant)), ExportOutcome.published(3, 12))
    audit.finished(w.job, ExportOutcome.Cancelled)
    telemetry.events.map(e => (e.family, e.action, e.outcome, e.patId)).toList shouldBe List(
      ("data-export", "export.start", "ok", Some("pat-1")),
      ("data-export", "export.finish", "ok", Some(grant)),
      ("data-export", "export.fail", "error", Some("pat-1"))
    )
    // Only tenant users export.
    telemetry.events.map(_.actorRealm).toSet shouldBe Set("tenant")
    val finished = telemetry.events(1)
    (finished.actor, finished.tenant, finished.target) shouldBe
      ("alice", Some("acme"), Some(w.job.id))
    finished.detail shouldBe Map(
      "export"      -> w.job.id,
      "destination" -> "finance",
      "location"    -> w.job.location,
      "format"      -> "csv",
      "database"    -> "sales",
      "pool"        -> "bi",
      "status"      -> "succeeded",
      "rows"        -> "3",
      "bytes"       -> "12"
    )
    val cancelled = telemetry.events(2).detail
    (cancelled("status"), cancelled("reason")) shouldBe ("cancelled", "cancelled")
  }

  it should "record a destination's change as every other tenant setting, in its actor's realm" in {
    val telemetry = new RecordingTelemetryStore
    val audit     = ExportAudit.over(new AuditRecorder(telemetry, _ => None))
    val pat       = Some("pat-1")
    List(ExportActor("root", "system", None), ExportActor("carol", "tenant", pat)).foreach(
      audit.destination(_, "tenant.export-destination.add", "ok", "acme", "finance")
    )
    telemetry.events.map(e => (e.family, e.action, e.target)).toList shouldBe
      List.fill(2)(("control-plane", "tenant.export-destination.add", Some("finance")))
    telemetry.events.map(e => (e.actor, e.actorRealm, e.patId)).toList shouldBe
      List(("root", "system", None), ("carol", "tenant", pat))
  }

/** Reads the answer to its end, then uploads `parts` full parts, as the Parquet writer copies its
  * finished file.
  */
private final class CopyingWriter(parts: Int) extends ExportWriter:
  @volatile var sink: MultipartSink = null
  def write(
      plan: ExportWriter.Plan,
      reader: ArrowReader,
      into: MultipartSink
  ): ExportWriter.Written =
    sink = into
    while reader.loadNextBatch() do ()
    val part = new Array[Byte](ExportConfig.PartBytes)
    (1 to parts).foreach(_ => into.write(part))
    val uploaded = into.finish()
    ExportWriter.Written(1, into.bytes, uploaded)

/** Writes nothing, and ends only once `go` opens, whatever stops it. */
private final class DeafWriter(writing: CountDownLatch, go: CountDownLatch) extends ExportWriter:
  def write(
      plan: ExportWriter.Plan,
      reader: ArrowReader,
      into: MultipartSink
  ): ExportWriter.Written =
    writing.countDown()
    if !go.await(60, TimeUnit.SECONDS) then throw new IllegalStateException("never released")
    ExportWriter.Written(0, 0, Nil)

/** `inner` with a hook run by the calls a job's end depends on, before each (a hook that throws is
  * the control plane failing the call), and a count of the heartbeats.
  */
private final class HookedStore(inner: InMemoryExportStore) extends ExportStore:
  export inner.{finishJob as _, heartbeat as _, nextTry as _, startUpload as _, *}
  @volatile var onHeartbeat: () => Unit   = () => ()
  @volatile var onStartUpload: () => Unit = () => ()
  @volatile var onNextTry: () => Unit     = () => ()
  @volatile var onFinish: () => Unit      = () => ()

  /** Run once the end was written: one that throws is a write whose answer was lost. */
  @volatile var onFinished: () => Unit        = () => ()
  val beats                                   = new AtomicInteger(0)
  def heartbeat(id: String): ExportStore.Beat =
    beats.incrementAndGet()
    onHeartbeat()
    inner.heartbeat(id)
  def startUpload(id: String, uploadId: String): Boolean =
    onStartUpload()
    inner.startUpload(id, uploadId)
  def nextTry(id: String): Boolean =
    onNextTry()
    inner.nextTry(id)
  def finishJob(id: String, outcome: ExportOutcome): Boolean =
    onFinish()
    val written = inner.finishJob(id, outcome)
    onFinished()
    written

/** `inner` with a hook run after an upload is started and before each other call of it. */
private final class HookedObjects(inner: FakeExportObjectStore) extends ExportObjectStore:
  @volatile var onStarted: () => Unit                  = () => ()
  @volatile var onPart: () => Unit                     = () => ()
  @volatile var onComplete: () => Unit                 = () => ()
  @volatile var onAbort: () => Unit                    = () => ()
  def start(key: String): Either[StoreFailure, String] =
    val r = inner.start(key)
    onStarted()
    r
  def part(
      key: String,
      uploadId: String,
      number: Int,
      bytes: Array[Byte],
      length: Int
  ): Either[StoreFailure, UploadedPart] =
    onPart()
    inner.part(key, uploadId, number, bytes, length)
  def complete(
      key: String,
      uploadId: String,
      parts: List[UploadedPart]
  ): Either[StoreFailure, Unit] =
    onComplete()
    inner.complete(key, uploadId, parts)
  def abort(key: String, uploadId: String): Either[StoreFailure, Unit] =
    onAbort()
    inner.abort(key, uploadId)
  def exists(key: String, within: FiniteDuration): Either[StoreFailure, Boolean] =
    inner.exists(key, within)
  def link(key: String, seconds: Int): String = inner.link(key, seconds)
  def close(): Unit                           = inner.close()

/** Serves `inner`'s first batch again every 50 ms, without end, as a slow node stream does.
  * `reading` opens once a second batch is asked for.
  */
private final class SlowReader(inner: ArrowReader, reading: CountDownLatch)
    extends ArrowReader(new org.apache.arrow.memory.RootAllocator(0L)):
  private var loaded                    = false
  override def loadNextBatch(): Boolean =
    if loaded then
      reading.countDown()
      Thread.sleep(50)
    else loaded = inner.loadNextBatch()
    true
  override def getVectorSchemaRoot               = inner.getVectorSchemaRoot
  override def getDictionaryVectors              = inner.getDictionaryVectors
  override def lookup(id: Long)                  = inner.lookup(id)
  override def getDictionaryIds                  = inner.getDictionaryIds
  override def bytesRead(): Long                 = 0L
  override protected def closeReadSource(): Unit = inner.close()
  override protected def readSchema()            = inner.getVectorSchemaRoot.getSchema

/** Serves `inner`'s first batch, then, as a node whose host vanished, answers neither the next read
  * nor an interrupt until `go` opens. `reading` opens once that next batch is asked for.
  */
private final class VanishedNode(
    inner: ArrowReader,
    reading: CountDownLatch,
    go: CountDownLatch
) extends ArrowReader(new org.apache.arrow.memory.RootAllocator(0L))
    with InterruptsNode:
  private var served                    = false
  private def hang(): Unit              = { go.await(60, TimeUnit.SECONDS); () }
  def interruptNode(): Unit             = hang()
  override def loadNextBatch(): Boolean =
    if served then
      reading.countDown()
      hang()
      throw QuackWireError.Transient("connection reset")
    served = true
    inner.loadNextBatch()
  override def getVectorSchemaRoot               = inner.getVectorSchemaRoot
  override def getDictionaryVectors              = inner.getDictionaryVectors
  override def lookup(id: Long)                  = inner.lookup(id)
  override def getDictionaryIds                  = inner.getDictionaryIds
  override def bytesRead(): Long                 = 0L
  override protected def closeReadSource(): Unit = inner.close()
  override protected def readSchema()            = inner.getVectorSchemaRoot.getSchema

/** Serves `inner`'s first batch, then throws `failure`, as a node stream cut short does. */
private final class FailingReader(inner: ArrowReader, failure: Throwable)
    extends ArrowReader(new org.apache.arrow.memory.RootAllocator(0L)):
  private var served                    = false
  override def loadNextBatch(): Boolean =
    if served then throw failure
    served = true
    inner.loadNextBatch()
  override def getVectorSchemaRoot               = inner.getVectorSchemaRoot
  override def getDictionaryVectors              = inner.getDictionaryVectors
  override def lookup(id: Long)                  = inner.lookup(id)
  override def getDictionaryIds                  = inner.getDictionaryIds
  override def bytesRead(): Long                 = 0L
  override protected def closeReadSource(): Unit = inner.close()
  override protected def readSchema()            = inner.getVectorSchemaRoot.getSchema
