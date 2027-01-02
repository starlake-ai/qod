package ai.starlake.quack.ondemand.exports

import ai.starlake.quack.ondemand.runtime.testkit.LogCapture
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import ch.qos.logback.classic.Level
import ch.qos.logback.classic.spi.ILoggingEvent
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicLong}
import java.util.concurrent.{CountDownLatch, TimeUnit}
import scala.collection.mutable
import scala.concurrent.duration.*

class ExportSweepSpec extends AnyFlatSpec with Matchers:

  /** What a failure's own text holds, which no log line may repeat. */
  private val Quoted = "bucket policy of AKIA-quoted"

  private def broken(): Nothing = throw new IllegalStateException(Quoted)

  /** A destination's client: `onAbort` runs before the abort of the store behind it, `onClose`
    * after the close.
    */
  private final class Client extends ExportObjectStore:
    val objects                       = new FakeExportObjectStore
    val opened                        = new AtomicInteger(0)
    @volatile var onAbort: () => Unit = () => ()
    @volatile var onClose: () => Unit = () => ()
    export objects.{complete, exists, link, part, start}
    def abort(key: String, uploadId: String): Either[StoreFailure, Unit] =
      onAbort()
      objects.abort(key, uploadId)
    def close(): Unit =
      objects.close()
      onClose()
    def calls: List[String] = objects.synchronized(objects.calls.toList)

  /** A store call that hangs until `go` opens. As a read on a socket, it does not heed an
    * interrupt, which `interrupted` records.
    */
  private final class Hang(callers: Int = 1):
    val reached              = new CountDownLatch(callers)
    val interrupted          = new CountDownLatch(1)
    val go                   = new CountDownLatch(1)
    val running, most, calls = new AtomicInteger(0)
    def apply(): Unit        =
      calls.incrementAndGet()
      val now = running.incrementAndGet()
      most.updateAndGet(math.max(_, now))
      reached.countDown()
      val until = System.nanoTime() + 60.seconds.toNanos
      while go.getCount > 0 && System.nanoTime() < until do
        try go.await(1, TimeUnit.SECONDS)
        catch case _: InterruptedException => interrupted.countDown()
      running.decrementAndGet()

  /** A turn of the loop: `after` the one before by the clock, on the leader or not, once `before`
    * ran.
    */
  private final case class Turn(
      after: FiniteDuration = 30.seconds,
      leads: Boolean = true,
      before: () => Unit = () => ()
  )

  /** A control plane holding one silent export per name of `silent`, each of its own user, at its
    * own destination, with an upload started.
    */
  private final class World(silent: String*):
    val rows                                         = new InMemoryExportStore
    val reaped, purged                               = mutable.ListBuffer.empty[Int]
    val events                                       = mutable.ListBuffer.empty[ExportAudit.Event]
    val clients                                      = silent.map(_ -> new Client).toMap
    @volatile var down: Boolean                      = false
    @volatile var onPurge: () => Unit                = () => ()
    @volatile var onDestination: String => Unit      = _ => ()
    @volatile var onOpen: String => Unit             = _ => ()
    @volatile var onAudit: ExportAudit.Event => Unit = _ => ()

    private val store: ExportStore = new ExportStore:
      export rows.{age as _, destinationById as _, purgeFinished as _, reapSilent as _, *}
      def reapSilent(silentSec: Int): List[ExportJob] =
        reaped.synchronized(reaped += silentSec)
        if down then broken()
        rows.reapSilent(silentSec)
      def purgeFinished(keepDays: Int): Int =
        purged.synchronized(purged += keepDays)
        if down then broken()
        onPurge()
        rows.purgeFinished(keepDays)
      def destinationById(id: String): Option[ExportDestination] =
        val d = rows.destinationById(id)
        d.foreach(x => onDestination(x.name))
        d

    val destinations: Map[String, ExportDestination] = silent.map { name =>
      val d = ExportDestination(
        ExportDestination.newId(),
        "acme",
        name,
        s"s3://exports/$name/",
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
      rows.insertDestination(d) shouldBe ExportStore.Insert.Inserted
      name -> d
    }.toMap

    val jobs: Map[String, ExportJob] = silent.map { name =>
      name -> silentRun(name, name)
    }.toMap

    /** An export of `user` that runs, at `destination`, with no upload yet. */
    def running(user: String, destination: String): ExportJob =
      val d = destinations(destination)
      val j = ExportJob(
        ExportJob.newId(),
        "acme",
        s"u-$user",
        user,
        None,
        Some(d.id),
        d.name,
        "sales",
        "bi",
        "SELECT 1",
        ExportFormat.Csv,
        false,
        ExportStatus.Running,
        1,
        s"${d.location}$user/x.csv",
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
      rows.insertJob(j) shouldBe true
      j

    /** A user's export that runs and whose manager stopped answering. */
    def silentRun(user: String, destination: String): ExportJob =
      val j = running(user, destination)
      rows.startUpload(j.id, s"up-$user")
      rows.age(j.id, 120000)
      j

    /** Why a destination may not be used now. */
    @volatile var heldBack: ExportDestination => Option[String] = _ => None

    private val objectStore = (d: ExportDestination) =>
      onOpen(d.name)
      clients(d.name).opened.incrementAndGet()
      clients(d.name)

    private val audit = new ExportAudit(e =>
      onAudit(e)
      events.synchronized { events += e; () }
    )

    /** A pass that ends silent jobs, its aborts to their end within it. */
    def once(
        abortBound: FiniteDuration = 30.seconds,
        batchBound: FiniteDuration = 2.minutes
    ): IO[Unit] =
      ExportSweep.once(
        store,
        objectStore,
        heldBack(_),
        audit,
        abortBound = abortBound,
        batchBound = batchBound
      )(reap = true, apart = identity)

    /** The loop's wall clock, moved by the turns of a script and by nothing else. */
    val clock = new AtomicLong(1000000000L)

    /** Runs the loop through `script`, cancels it, and answers which turns looked for silent jobs.
      */
    def turns(auditBound: FiniteDuration = 10.seconds)(script: Turn*): List[Boolean] =
      val left  = script.iterator
      val looks = mutable.ListBuffer.empty[Int]
      val over  = new CountDownLatch(1)
      // Asked once a turn, first: the turn before is over by then.
      val leads = () =>
        if over.getCount > 0 then looks += reaped.synchronized(reaped.size)
        if left.hasNext then
          val t = left.next()
          clock.addAndGet(t.after.toMillis)
          t.before()
          t.leads
        else
          over.countDown()
          false
      val fiber = ExportSweep
        .loop(
          leads,
          ExportSweep.once(store, objectStore, heldBack(_), audit, auditBound),
          every = 1.milli,
          clock = IO(clock.get.millis)
        )
        .start
        .unsafeRunSync()
      try await(over, "the script's turns")
      finally ended(fiber.cancel, within = 10.seconds)
      looks.toList.zip(looks.toList.drop(1)).map((before, after) => after > before)

    def status(j: ExportJob): Option[ExportStatus] = rows.job(j.id).map(_.status)

    /** The exports audited as failed because their replica was lost, by name, each once. */
    def audited: Set[String] =
      val names = events
        .synchronized(events.toList)
        .filter(e => e.action == "export.fail" && e.detail.get("reason").contains("replica_lost"))
        .map(_.actor)
      names.distinct shouldBe names
      names.toSet

    /** The exports whose upload the store aborted, by name. */
    def aborted: Set[String] = clients.collect {
      case (name, c) if c.objects.aborted.toList == List((jobs(name).key, s"up-$name")) => name
    }.toSet

  private def ended[A](io: IO[A], within: FiniteDuration = 30.seconds): A =
    io.unsafeRunTimed(within).getOrElse(fail(s"it did not end within $within"))

  private def logged[A](body: => A): (A, List[ILoggingEvent]) =
    LogCapture.logged("ai.starlake.quack.ondemand.exports.ExportSweep")(body)

  private def await(latch: CountDownLatch, what: String): Unit =
    withClue(s"$what: ")(latch.await(20, TimeUnit.SECONDS) shouldBe true)

  private def eventually(what: String)(holds: => Boolean): Unit =
    val until = System.nanoTime() + 20.seconds.toNanos
    while !holds && System.nanoTime() < until do Thread.sleep(5)
    withClue(s"$what: ")(holds shouldBe true)

  /** The one WARN about `j`, and no other line about it. */
  private def warned(lines: List[ILoggingEvent], j: ExportJob): String =
    val about = lines.filter(_.getFormattedMessage.contains(j.id))
    about.map(_.getLevel) shouldBe List(Level.WARN)
    about.head.getFormattedMessage

  /** No line repeats a failure's own text, nor says where an export went or with which key. */
  private def sayNothingOfTheStore(lines: List[ILoggingEvent]): Unit =
    lines.foreach { l =>
      val text = l.getFormattedMessage
      Option(l.getThrowableProxy) shouldBe None
      List(Quoted, "s3://", "exports/", "AKIA", "up-").foreach(text should not include _)
    }

  "once" should "fail silent jobs, abort their uploads and audit them" in {
    val w          = new World("ann")
    val alive      = w.running("bob", "ann")
    val (_, lines) = logged(ended(w.once()))
    w.rows.job(w.jobs("ann").id).map(_.errorCode) shouldBe Some(Some("replica_lost"))
    w.status(alive) shouldBe Some(ExportStatus.Running)
    w.aborted shouldBe Set("ann")
    w.clients("ann").calls shouldBe List("abort", "close")
    w.events.map(e => (e.action, e.target, e.detail("status"))).toList shouldBe
      List(("export.fail", w.jobs("ann").id, "failed"))
    w.reaped.toList shouldBe List(60)
    w.purged.toList shouldBe List(30)
    lines shouldBe empty
  }

  it should "open no store for a job that had started no upload" in {
    val w = new World("ann")
    ended(w.once())
    val early = w.running("bob", "ann")
    w.rows.age(early.id, 120000)
    val (_, lines) = logged(ended(w.once()))
    w.status(early) shouldBe Some(ExportStatus.Failed)
    w.audited shouldBe Set("ann", "bob")
    w.clients("ann").opened.get shouldBe 1
    lines shouldBe empty
  }

  // W1: every job is handled by itself.

  it should "audit and abort every other job when one fails" in {
    val w =
      new World("unread", "unopened", "unaborted", "unclosed", "unaudited", "ann", "bob", "cid")
    w.onDestination = name => if name == "unread" then broken()
    w.onOpen = name => if name == "unopened" then broken()
    w.clients("unaborted").onAbort = () => broken()
    w.clients("unclosed").onClose = () => broken()
    w.onAudit = e => if e.actor == "unaudited" then broken()
    val (_, lines) = logged(ended(w.once()))
    w.jobs.values.map(w.status).toSet shouldBe Set(Some(ExportStatus.Failed))
    w.audited shouldBe w.jobs.keySet - "unaudited"
    w.aborted shouldBe Set("unclosed", "unaudited", "ann", "bob", "cid")
    w.purged.toList shouldBe List(30)
    // Every client that was opened is closed, after its last call.
    w.clients.values.map(_.calls).toSet shouldBe Set(Nil, List("close"), List("abort", "close"))
    w.clients.collect { case (n, c) if c.calls.isEmpty => n }.toSet shouldBe
      Set("unread", "unopened")
    w.clients("unaborted").calls shouldBe List("close")
    List("unread", "unopened", "unaborted").foreach { name =>
      warned(lines, w.jobs(name)) should include("java.lang.IllegalStateException")
    }
    lines.filter(_.getLevel == Level.ERROR).map(_.getFormattedMessage) match
      case List(one) =>
        one should (include(w.jobs("unaudited").id) and include("IllegalStateException"))
      case other => fail(s"${other.size} errors")
    lines should have size 4
    sayNothingOfTheStore(lines)
  }

  // W2: what costs nothing first, then the aborts, a few at a time.

  it should "audit every job and delete old records while the aborts hang" in {
    val w    = new World("ann", "bob", "cid", "dan", "eve", "fay")
    val hang = new Hang(callers = 4)
    w.clients.values.foreach(_.onAbort = () => hang())
    val fifth = new CountDownLatch(5)
    w.onOpen = _ => fifth.countDown()
    val pass = w.once().start.unsafeRunSync()
    try
      await(hang.reached, "four aborts")
      w.audited shouldBe w.jobs.keySet
      w.purged.toList shouldBe List(30)
      w.aborted shouldBe empty
      // A fifth one would come at once.
      fifth.await(500, TimeUnit.MILLISECONDS) shouldBe false
    finally hang.go.countDown()
    ended(pass.joinWithNever)
    w.aborted shouldBe w.jobs.keySet
    hang.most.get shouldBe 4
  }

  it should "abort the uploads though the old records could not be deleted" in {
    val w = new World("ann", "bob")
    w.onPurge = () => broken()
    // The pass fails, and the loop says so: it did not reach the store.
    ended(w.once().attempt).isLeft shouldBe true
    w.purged.toList shouldBe List(30)
    w.audited shouldBe w.jobs.keySet
    w.aborted shouldBe w.jobs.keySet
  }

  // W3: an abort only where the upload is.

  it should "leave an upload whose destination is gone or names another folder" in {
    val w = new World("gone", "moved", "ann")
    w.rows.deleteDestination("acme", "gone").isDefined shouldBe true
    val d = w.destinations("moved")
    w.rows.updateDestination(
      d.copy(location = "s3://exports/elsewhere/", updatedAt = 1L),
      d.updatedAt
    ) shouldBe a[ExportStore.Update.Updated]
    val (_, lines) = logged(ended(w.once()))
    w.audited shouldBe w.jobs.keySet
    w.aborted shouldBe Set("ann")
    w.clients.map((n, c) => n -> c.opened.get) shouldBe Map("gone" -> 0, "moved" -> 0, "ann" -> 1)
    warned(lines, w.jobs("gone")) should include("its destination is gone")
    warned(lines, w.jobs("moved")) should include("its destination names another folder now")
    lines should have size 2
    sayNothingOfTheStore(lines)
  }

  it should "leave an upload whose destination the operator would refuse by now" in {
    val w = new World("ann", "delisted")
    w.heldBack = d => Option.when(d.name == "delisted")("its endpoint is not allowed")
    val (_, lines) = logged(ended(w.once()))
    w.audited shouldBe w.jobs.keySet
    w.aborted shouldBe Set("ann")
    w.clients("delisted").opened.get shouldBe 0
    lines should have size 1
    warned(lines, w.jobs("delisted")) should endWith(
      "its upload was not aborted: its endpoint is not allowed"
    )
  }

  it should "say what a store answered that refused an abort, by its status only" in {
    val w = new World("refused", "silent", "vanished", "ann")
    w.clients("refused").objects.failAbort = Some(StoreFailure(Some(403), transient = false))
    w.clients("silent").objects.failAbort = Some(StoreFailure(None, transient = true))
    // The upload is gone already: nothing to say.
    w.clients("vanished").objects.failAbort = Some(StoreFailure(Some(404), transient = false))
    val (_, lines) = logged(ended(w.once()))
    w.audited shouldBe w.jobs.keySet
    w.aborted shouldBe Set("ann")
    warned(lines, w.jobs("refused")) should endWith("the object store answered HTTP 403")
    warned(lines, w.jobs("silent")) should endWith("the object store did not answer")
    w.clients.values.map(_.calls).toSet shouldBe Set(List("abort", "close"))
    lines should have size 2
    sayNothingOfTheStore(lines)
  }

  // W5: a store that hangs is waited for only so long.

  it should "interrupt an abort past its bound, and go on without waiting for it" in {
    val w    = new World("hung", "ann")
    val hang = new Hang
    w.clients("hung").onAbort = () => hang()
    try
      val (_, lines) = logged(ended(w.once(abortBound = 5.seconds)))
      w.audited shouldBe w.jobs.keySet
      w.aborted shouldBe Set("ann")
      warned(lines, w.jobs("hung"))
      lines should have size 1
      sayNothingOfTheStore(lines)
      await(hang.interrupted, "the interrupt")
      // The call still runs: its client is closed after it, not under it.
      hang.running.get shouldBe 1
      w.clients("hung").calls shouldBe empty
    finally hang.go.countDown()
    eventually("closed after its last call")(w.clients("hung").calls == List("abort", "close"))
  }

  it should "close the client of an abort that its interrupt ended" in {
    val w       = new World("hung")
    val reached = new CountDownLatch(1)
    w.clients("hung").onAbort = () =>
      reached.countDown()
      new CountDownLatch(1).await(60, TimeUnit.SECONDS)
      ()
    val (_, lines) = logged(ended(w.once(abortBound = 5.seconds)))
    await(reached, "the abort")
    warned(lines, w.jobs("hung"))
    eventually("closed")(w.clients("hung").calls == List("close"))
  }

  it should "end a batch at its own bound, and name each upload it did not abort" in {
    val w    = new World("ann", "bob", "cid", "dan", "eve", "fay")
    val hang = new Hang(callers = 4)
    w.clients.values.foreach(_.onAbort = () => hang())
    try
      val (_, lines) = logged(ended(w.once(abortBound = 60.seconds, batchBound = 5.seconds)))
      w.audited shouldBe w.jobs.keySet
      w.jobs.values.foreach(warned(lines, _))
      lines should have size 6
      sayNothingOfTheStore(lines)
      await(hang.reached, "four aborts")
      // The last two were never begun: the time was up when their turn came.
      hang.calls.get shouldBe 4
      w.clients.values.map(_.opened.get).sum shouldBe 4
    finally hang.go.countDown()
    eventually("closed")(w.clients.values.count(_.calls == List("abort", "close")) == 4)
  }

  "loop" should "run only on the leader" in {
    val runs   = new AtomicInteger(0)
    val leader = new AtomicBoolean(false)
    val asked  = new CountDownLatch(3)
    val ran    = new CountDownLatch(2)
    val pass   = IO { runs.incrementAndGet(); ran.countDown() }
    val fiber  = ExportSweep
      .loop(() => { asked.countDown(); leader.get }, (_, _) => pass, every = 10.millis)
      .start
      .unsafeRunSync()
    try
      await(asked, "three turns as a follower")
      runs.get shouldBe 0
      leader.set(true)
      await(ran, "two passes as the leader")
    finally ended(fiber.cancel)
  }

  it should "go on after a pass, or a look at who leads, that failed" in {
    val asks       = new AtomicInteger(0)
    val ran        = new CountDownLatch(3)
    val (_, lines) = logged {
      val fiber = ExportSweep
        .loop(
          () => if asks.incrementAndGet() == 1 then broken() else true,
          (_, _) => IO { ran.countDown(); if ran.getCount == 2 then broken() },
          every = 10.millis
        )
        .start
        .unsafeRunSync()
      try await(ran, "passes after the failures")
      finally ended(fiber.cancel)
    }
    lines.map(_.getLevel) shouldBe List(Level.ERROR, Level.ERROR)
    lines.foreach(_.getFormattedMessage should include("IllegalStateException"))
    sayNothingOfTheStore(lines)
  }

  // J1: silent jobs are ended only after a minute of unbroken lead.

  private val Waits = List(false, false, true)

  it should "end silent jobs on every pass of an uninterrupted leader, after a minute's wait" in {
    val w = new World("ann")
    w.turns()(List.fill(6)(Turn())*) shouldBe Waits ++ List(true, true, true)
    w.audited shouldBe Set("ann")
    // Every pass deletes old records, those that wait too: that is how they reach the store.
    w.purged should have size 6
  }

  it should "leave live jobs the time to beat after the store was out of reach" in {
    val w = new World("ann")
    ended(w.once())
    val live = w.running("live", "ann")
    val dead = w.running("dead", "ann")
    val back = () =>
      w.down = false
      List(live, dead).foreach(j => w.rows.age(j.id, 120000))
    val (looked, lines) = logged(
      w.turns()(
        Turn(),
        Turn(),
        Turn(),
        Turn(before = () => w.down = true), // fails as it looks for silent jobs
        Turn(),                             // fails as it deletes old records
        Turn(before = back),
        Turn(before = () => { w.status(live) shouldBe Some(ExportStatus.Running); beat(w, live) }),
        Turn(before = () => w.status(dead) shouldBe Some(ExportStatus.Running))
      )
    )
    looked shouldBe Waits ++ List(true) ++ List(false) ++ Waits
    w.status(live) shouldBe Some(ExportStatus.Running)
    w.status(dead) shouldBe Some(ExportStatus.Failed)
    lines.map(_.getLevel) shouldBe List(Level.ERROR, Level.ERROR)
    sayNothingOfTheStore(lines)
  }

  private def beat(w: World, j: ExportJob): Unit =
    w.rows.heartbeat(j.id) shouldBe ExportStore.Beat.Running(false)

  it should "wait again after a pass that could not delete old records" in {
    val w    = new World()
    val fail = () => w.onPurge = () => { w.onPurge = () => (); broken() }
    w.turns()(Turn(), Turn(before = fail), Turn(), Turn(), Turn(before = fail), Turn()) shouldBe
      List(false, false) ++ Waits ++ List(false)
  }

  it should "wait again for a lead it gained, or lost and regained" in {
    val led    = List.fill(3)(Turn())
    val follow = Turn(leads = false)
    new World().turns()((follow :: led) ++ (follow :: led)*) shouldBe
      (false :: Waits) ++ (false :: Waits)
  }

  it should "wait again after a jump of the clock, either way" in {
    val led = List.fill(3)(Turn())
    new World().turns()(
      led ++ (Turn(46.seconds) :: led.tail) ++ (Turn(-1.second) :: led.tail)*
    ) shouldBe
      Waits ++ Waits ++ Waits
    // A pass that waited its whole 10 s for audits is inside: 40 s.
    new World().turns()(led :+ Turn(45.seconds)*) shouldBe Waits :+ true
  }

  it should "count a pass that the store held, or the machine slept through" in {
    val w     = new World()
    val stall = (d: FiniteDuration) =>
      () =>
        w.onPurge = () => {
          w.clock.addAndGet(d.toMillis)
          w.onPurge = () => ()
        }
    // The first pass reached the store as it ended, not as it began.
    w.turns()(Turn(before = stall(35.seconds)), Turn(), Turn()) shouldBe Waits
    w.turns()(Turn(), Turn(), Turn(before = stall(10.minutes)), Turn(), Turn(), Turn()) shouldBe
      Waits ++ Waits
  }

  // J2, J3: neither a store nor an audit that hangs holds the passes.

  it should "go on ending jobs, and stop at once, while a store hangs" in {
    val w    = new World("hung", "ann")
    val hang = new Hang
    w.clients("hung").onAbort = () => hang()
    try
      val next = () =>
        await(hang.reached, "the abort")
        w.silentRun("bob", "ann")
        ()
      w.turns()(Turn(), Turn(), Turn(), Turn(before = next)) shouldBe Waits :+ true
      w.audited shouldBe Set("hung", "ann", "bob")
      // The loop was cancelled, and with it the abort.
      await(hang.interrupted, "the interrupt")
      hang.running.get shouldBe 1
      w.clients("hung").calls shouldBe empty
    finally hang.go.countDown()
    eventually("closed")(w.clients("hung").calls == List("abort", "close"))
  }

  it should "say nothing of audits when none is left at their bound" in {
    val (_, lines) =
      logged(new World().turns(auditBound = Duration.Zero)(List.fill(50)(Turn())*))
    lines shouldBe empty
  }

  it should "go on, and name the exports not audited yet, while an audit hangs" in {
    val w    = new World("ann", "bob", "cid")
    val hang = new Hang
    w.onAudit = e => if e.actor == "bob" then hang()
    try
      val next = () =>
        eventually("the aborts")(w.aborted == w.jobs.keySet)
        w.silentRun("dan", "ann")
        ()
      val (looked, lines) = logged(
        w.turns(auditBound = 5.seconds)(Turn(), Turn(), Turn(), Turn(before = next))
      )
      looked shouldBe Waits :+ true
      w.purged should have size 4
      w.audited shouldBe Set("ann", "dan")
      lines.map(_.getLevel) shouldBe List(Level.ERROR)
      val line = lines.head.getFormattedMessage
      List("ann", "bob", "cid").filter(n => line.contains(w.jobs(n).id)) shouldBe List("bob", "cid")
      sayNothingOfTheStore(lines)
    finally hang.go.countDown()
    eventually("the audits left")(w.audited == Set("ann", "bob", "cid", "dan"))
    // One at a time, in the order the jobs were ended.
    w.events.synchronized(w.events.map(_.actor).toList).filter(_ != "dan") shouldBe
      List("ann", "bob", "cid")
  }
