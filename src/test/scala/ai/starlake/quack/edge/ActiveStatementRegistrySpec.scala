package ai.starlake.quack.edge

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.{CountDownLatch, TimeUnit}

class ActiveStatementRegistrySpec extends AnyFlatSpec with Matchers:

  "register/list" should "expose entries newest first and truncate long SQL" in:
    val r  = new ActiveStatementRegistry(sqlPreviewChars = 10)
    val t0 = Instant.parse("2026-07-03T10:00:00Z")
    r.register("u1", "acme", "bi", "n1", "SELECT 1", now = t0)
    r.register("u2", "acme", "bi", "n2", "x" * 50, now = t0.plusSeconds(5))
    val listed = r.list()
    listed.map(_.nodeId) shouldBe List("n2", "n1")
    listed.head.sql.length shouldBe 11 // 10 chars + ellipsis

  "kill" should "invoke the cancel handle exactly once and remove the entry" in:
    val r     = new ActiveStatementRegistry()
    val calls = new AtomicInteger(0)
    val id    = r.register("u1", "acme", "bi", "n1", "SELECT 1")
    r.attachCancel(id, () => { calls.incrementAndGet(); () })
    r.kill(id).map(_.user) shouldBe Some("u1")
    calls.get() shouldBe 1
    r.kill(id) shouldBe None
    r.list() shouldBe Nil

  it should "swallow exceptions thrown by the cancel handle" in:
    val r  = new ActiveStatementRegistry()
    val id = r.register("u1", "acme", "bi", "n1", "SELECT 1")
    r.attachCancel(id, () => throw new IllegalStateException("already closed"))
    r.kill(id).isDefined shouldBe true

  "deregister" should "be a no-op for unknown ids and drop known ones" in:
    val r  = new ActiveStatementRegistry()
    val id = r.register("u1", "acme", "bi", "n1", "SELECT 1")
    r.deregister("unknown")
    r.deregister(id)
    r.list() shouldBe Nil

  "killByPats" should "kill only statements whose patId is in the set" in:
    val r       = new ActiveStatementRegistry()
    val hit     = new java.util.concurrent.atomic.AtomicInteger(0)
    val idAgent =
      r.register("alice", "acme", "bi", "n1", "SELECT 1", patId = Some("pat-a"))
    r.attachCancel(idAgent, () => { hit.incrementAndGet(); () })
    val idOtherPat =
      r.register("alice", "acme", "bi", "n1", "SELECT 2", patId = Some("pat-b"))
    val idSession = r.register("alice", "acme", "bi", "n1", "SELECT 3")
    val killed    = r.killByPats(Set("pat-a", "pat-unused"))
    killed.map(_.id) shouldBe List(idAgent)
    hit.get() shouldBe 1
    r.list().map(_.id).toSet shouldBe Set(idOtherPat, idSession)

  it should "return Nil when nothing matches and survive a throwing cancel handle" in:
    val r  = new ActiveStatementRegistry()
    val id = r.register("alice", "acme", "bi", "n1", "SELECT 1", patId = Some("pat-x"))
    r.attachCancel(id, () => throw new RuntimeException("boom"))
    r.killByPats(Set.empty) shouldBe Nil
    r.killByPats(Set("pat-x")).map(_.id) shouldBe List(id)
    r.list() shouldBe Nil

  "register" should "carry the patId into the listed entry" in:
    val r = new ActiveStatementRegistry()
    r.register("alice", "acme", "bi", "n1", "SELECT 1", patId = Some("pat-7"))
    r.list().map(_.patId) shouldBe List(Some("pat-7"))

  // GHSA-5px6-7m8w-p99q: a statement's deadline is held by its entry, so the one sweep reaches it
  // whatever phase it is in (its decision, its run, its node call, its stream).
  "takeOverdue" should "record and remove the overdue entries without running their handles" in:
    val r     = new ActiveStatementRegistry()
    val t0    = Instant.parse("2026-12-17T10:00:00Z")
    val ran   = new java.util.concurrent.atomic.AtomicInteger(0)
    val due   = r.register("alice", "acme", "bi", "n1", "SELECT 1", deadline = Some(t0))
    val later =
      r.register("bob", "acme", "bi", "n1", "SELECT 2", deadline = Some(t0.plusSeconds(9)))
    r.attachCancel(due, () => { ran.incrementAndGet(); () })
    val taken = r.takeOverdue(t0)
    taken.map(_._1.id) shouldBe List(due)
    ran.get shouldBe 0
    r.timedOut(due) shouldBe true
    r.isRegistered(due) shouldBe false
    r.isRegistered(later) shouldBe true
    taken.foreach((_, stop) => stop())
    ran.get shouldBe 1

  "expireIfOverdue" should "expire only a statement past its deadline, once" in:
    val r   = new ActiveStatementRegistry()
    val t0  = Instant.parse("2026-12-17T10:00:00Z")
    val ran = new java.util.concurrent.atomic.AtomicInteger(0)
    val id  = r.register("alice", "acme", "bi", "n1", "SELECT 1", deadline = Some(t0))
    r.attachCancel(id, () => { ran.incrementAndGet(); () })
    r.expireIfOverdue(id, t0.minusMillis(1)) shouldBe false
    r.isRegistered(id) shouldBe true
    r.expireIfOverdue(id, t0) shouldBe true
    r.expireIfOverdue(id, t0) shouldBe false
    ran.get shouldBe 1
    r.timedOut(id) shouldBe true
    val none = r.register("bob", "acme", "bi", "n1", "SELECT 2")
    r.expireIfOverdue(none, t0.plusSeconds(3600)) shouldBe false

  it should "not mark a killed statement timed out" in:
    val r  = new ActiveStatementRegistry()
    val t0 = Instant.parse("2026-12-17T10:00:00Z")
    val id = r.register("alice", "acme", "bi", "n1", "SELECT 1", deadline = Some(t0))
    r.kill(id) shouldBe defined
    r.expireIfOverdue(id, t0) shouldBe false
    r.timedOut(id) shouldBe false

  "expire" should "kill only the entries past their deadline, running their cancel handles" in:
    val r     = new ActiveStatementRegistry()
    val t0    = Instant.parse("2026-12-17T10:00:00Z")
    val calls = new AtomicInteger(0)
    val due   = r.register("u1", "acme", "bi", "n1", "SELECT 1", now = t0, deadline = Some(t0))
    val later =
      r.register(
        "u2",
        "acme",
        "bi",
        "n1",
        "SELECT 2",
        now = t0,
        deadline = Some(t0.plusSeconds(60))
      )
    val never = r.register("u3", "acme", "bi", "n1", "SELECT 3", now = t0)
    r.attachCancel(due, () => { calls.incrementAndGet(); () })
    r.attachCancel(later, () => { calls.incrementAndGet(); () })
    r.expire(t0.plusSeconds(1)).map(_.id) shouldBe List(due)
    calls.get() shouldBe 1
    r.isRegistered(due) shouldBe false
    r.timedOut(due) shouldBe true
    r.list().map(_.id).toSet shouldBe Set(later, never)
    r.expire(t0.plusSeconds(3600)).map(_.id) shouldBe List(later)
    r.isRegistered(never) shouldBe true

  it should "tell a timed-out entry from a killed or a deregistered one" in:
    val r      = new ActiveStatementRegistry()
    val t0     = Instant.parse("2026-12-17T10:00:00Z")
    val killed = r.register("u1", "acme", "bi", "n1", "SELECT 1", now = t0, deadline = Some(t0))
    val done   = r.register("u1", "acme", "bi", "n1", "SELECT 2", now = t0, deadline = Some(t0))
    r.kill(killed)
    r.deregister(done)
    r.expire(t0.plusSeconds(1)) shouldBe Nil
    r.timedOut(killed) shouldBe false
    r.timedOut(done) shouldBe false
    r.timedOut("unknown") shouldBe false

  it should "forget a timed-out entry once its statement deregisters it" in:
    val r  = new ActiveStatementRegistry()
    val t0 = Instant.parse("2026-12-17T10:00:00Z")
    val id = r.register("u1", "acme", "bi", "n1", "SELECT 1", now = t0, deadline = Some(t0))
    r.expire(t0)
    r.timedOut(id) shouldBe true
    r.deregister(id)
    r.timedOut(id) shouldBe false

  it should "forget timed-out entries nobody deregistered after an hour" in:
    val r  = new ActiveStatementRegistry()
    val t0 = Instant.parse("2026-12-17T10:00:00Z")
    val id = r.register("u1", "acme", "bi", "n1", "SELECT 1", now = t0, deadline = Some(t0))
    r.expire(t0)
    r.expire(t0.plusSeconds(3599))
    r.timedOut(id) shouldBe true
    r.expire(t0.plusSeconds(3601))
    r.timedOut(id) shouldBe false

  "an unlisted entry" should "stay out of the list but be killable, expirable and revocable" in:
    val r     = new ActiveStatementRegistry()
    val t0    = Instant.parse("2026-12-17T10:00:00Z")
    val probe =
      r.register(
        "u1",
        "acme",
        "bi",
        "n1",
        "SELECT 1",
        now = t0,
        deadline = Some(t0),
        listed = false
      )
    val revoked =
      r.register("u1", "acme", "bi", "n1", "SELECT 2", patId = Some("pat-a"), listed = false)
    r.list() shouldBe Nil
    r.isRegistered(probe) shouldBe true
    r.expire(t0).map(_.id) shouldBe List(probe)
    r.killByPats(Set("pat-a")).map(_.id) shouldBe List(revoked)

  "a fence that refuses" should "leave the statement neither killed nor timed out" in:
    val r  = new ActiveStatementRegistry()
    val t0 = Instant.parse("2026-01-01T00:00:00Z")
    val id = r.register("u1", "t", "p", "n1", "INSERT", patId = Some("pat-a"), deadline = Some(t0))
    val calls = new AtomicInteger(0)
    r.attachCancel(id, () => { calls.incrementAndGet(); () }, fence = () => false)
    r.kill(id) shouldBe None
    r.killByPats(Set("pat-a")) shouldBe Nil
    r.takeOverdue(t0) shouldBe Nil
    r.expireIfOverdue(id, t0) shouldBe false
    r.timedOut(id) shouldBe false
    r.isRegistered(id) shouldBe true
    calls.get() shouldBe 0

  "kill" should "fence before it returns, whenever the cancel handle runs" in:
    val r      = new ActiveStatementRegistry()
    val id     = r.register("u1", "t", "p", "n1", "INSERT")
    val fenced = new AtomicInteger(0)
    val ran    = new AtomicInteger(0)
    r.attachCancel(
      id,
      () => { ran.incrementAndGet(); () },
      fence = () => { fenced.incrementAndGet(); true }
    )
    val held = scala.collection.mutable.ListBuffer.empty[() => Unit]
    r.kill(id, (stop: () => Unit) => { held += stop; () }) shouldBe defined
    fenced.get() shouldBe 1
    ran.get() shouldBe 0
    r.kill(id) shouldBe None
    fenced.get() shouldBe 1
    held.foreach(_())
    ran.get() shouldBe 1

  "attachCancel" should "not swap the handle between a kill's fence and its removal" in:
    val r        = new ActiveStatementRegistry()
    val id       = r.register("u1", "t", "p", "n1", "INSERT")
    val fencing  = new CountDownLatch(1)
    val attached = new CountDownLatch(1)
    r.attachCancel(
      id,
      () => (),
      // Gives the attach below time to run in the middle of the kill, if anything lets it.
      fence = () => { fencing.countDown(); attached.await(500, TimeUnit.MILLISECONDS); true }
    )
    val killing = new Thread(() => { r.kill(id); () })
    killing.start()
    fencing.await(5, TimeUnit.SECONDS) shouldBe true
    r.attachCancel(id, () => ())
    val registeredAfterAttach = r.isRegistered(id)
    attached.countDown()
    killing.join(5000)
    registeredAfterAttach shouldBe false

  "deregister" should "not take a statement from the stop that fenced it" in:
    val now = Instant.parse("2026-01-01T00:00:00Z")
    // Each fence gives a client that ends the statement at that moment time to do so.
    def fencedAsItEnds(end: (ActiveStatementRegistry, String) => Unit) =
      val r  = new ActiveStatementRegistry()
      val id = r.register("u1", "t", "p", "n1", "INSERT", deadline = Some(now))
      r.attachCancel(
        id,
        () => (),
        fence = () => {
          val client = new Thread(() => end(r, id))
          client.start()
          client.join(300)
          true
        }
      )
      (r, id)
    val (killed, killedId) = fencedAsItEnds(_.deregister(_))
    killed.kill(killedId).map(_.id) shouldBe Some(killedId)
    val (expired, _) = fencedAsItEnds(_.deregister(_))
    expired.takeOverdue(now) should have size 1
    val (left, leftId) = fencedAsItEnds { (r, id) => r.leave(id); () }
    left.kill(leftId).map(_.id) shouldBe Some(leftId)

  "isCommitting" should "be true only while a taken COMMIT has not succeeded" in:
    val r = new ActiveStatementRegistry()
    r.isCommitting("unknown") shouldBe false
    val id        = r.register("alice", "acme", "bi", "n1", "INSERT INTO t VALUES (1)")
    var committed = false
    r.attachCancel(id, () => (), fence = () => false, committed = () => committed)
    r.kill(id) shouldBe None
    r.isCommitting(id) shouldBe true
    committed = true
    r.kill(id) shouldBe None
    r.isCommitting(id) shouldBe false

  "a guard" should "hold whatever handle is attached, and fence and record as one step" in:
    val r              = new ActiveStatementRegistry()
    var allow          = false
    var ending: Thread = null
    val id             = r.register(
      "u1",
      "t",
      "p",
      "n1",
      "INSERT",
      guard = id => {
        // The statement ending by itself as it is stopped.
        if allow then
          ending = new Thread(() => r.deregister(id))
          ending.start()
          ending.join(200)
        allow
      }
    )
    r.attachCancel(id, () => ())
    r.kill(id) shouldBe None
    r.isRegistered(id) shouldBe true
    allow = true
    r.kill(id) shouldBe defined
    ending.join(5000)
