package ai.starlake.quack.ondemand.exports

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration.*
import scala.concurrent.{Await, Future}

/** What both stores must do alike: [[PostgresExportStoreSpec]] and [[InMemoryExportStoreSpec]] run
  * it, so the in-memory store the other specs use behaves as the real one.
  */
trait ExportStoreContract extends AnyFlatSpec with Matchers:

  /** A fresh store holding tenants `acme` and `globex` and users `u-alice` (acme), `u-bob` (acme)
    * and `u-carol` (globex).
    */
  def withStore(test: ExportStore => Unit): Unit

  def dest(name: String, tenant: String = "acme", id: String = ExportDestination.newId()) =
    ExportDestination(
      id = id,
      tenantId = tenant,
      name = name,
      location = s"s3://exports/$tenant/$name/",
      endpoint = Some("http://127.0.0.1:9000"),
      region = Some("us-east-1"),
      urlStyle = Some("path"),
      accessKeyId = "AKIAEXAMPLE",
      secretAccessKey = "s3cr3t",
      maxBytes = None,
      linkSeconds = 900,
      signedInLinks = false,
      createdAt = 1766700000000L,
      updatedAt = 1766700000000L,
      createdBy = Some("admin")
    )

  /** The token of [[job]] unless a test names another. */
  val Token: String = "pat-" + "a" * 32

  def job(
      user: String = "u-alice",
      tenant: String = "acme",
      d: Option[ExportDestination] = None,
      token: Option[String] = Some(Token),
      sql: String = "SELECT 1"
  ) =
    val id = ExportJob.newId()
    ExportJob(
      id = id,
      tenantId = tenant,
      userId = user,
      username = user.stripPrefix("u-"),
      patId = token,
      destinationId = d.map(_.id),
      destinationName = d.fold("out")(_.name),
      tenantDb = "sales",
      pool = "bi",
      sql = sql,
      format = ExportFormat.Csv,
      spreadsheet = false,
      status = ExportStatus.Running,
      tries = 1,
      location = s"s3://exports/$tenant/out/x/$id.csv",
      uploadId = None,
      rowCount = None,
      byteCount = None,
      errorCode = None,
      error = None,
      cancelRequested = false,
      createdAt = 0L,
      heartbeatAt = 0L,
      finishedAt = None
    )

  "insertDestination" should "store a destination, once per name and tenant" in withStore { s =>
    val d = dest("finance")
    d.toString should not include "s3cr3t"
    s.insertDestination(d) shouldBe ExportStore.Insert.Inserted
    s.insertDestination(dest("finance")) shouldBe ExportStore.Insert.NameTaken
    s.insertDestination(dest("finance", tenant = "globex")) shouldBe ExportStore.Insert.Inserted
    s.destination("acme", "finance").map(_.secretAccessKey) shouldBe Some("s3cr3t")
    s.destinationById(d.id).map(_.name) shouldBe Some("finance")
    s.listDestinations("acme").map(_.name) shouldBe List("finance")
  }

  it should "hold at most 16 destinations per tenant" in withStore { s =>
    (1 to 16).foreach(i =>
      s.insertDestination(dest(f"d$i%02d")) shouldBe ExportStore.Insert.Inserted
    )
    s.insertDestination(dest("d17")) shouldBe ExportStore.Insert.TooMany
    s.insertDestination(dest("d01")) shouldBe ExportStore.Insert.TooMany
    s.insertDestination(dest("d17", tenant = "globex")) shouldBe ExportStore.Insert.Inserted
  }

  it should "say that a tenant does not exist, and write nothing" in withStore { s =>
    s.insertDestination(dest("finance", tenant = "nowhere")) shouldBe ExportStore.Insert.NoTenant
    s.listDestinations("nowhere") shouldBe Nil
  }

  it should "store a name lowercase and find it by name in any case" in withStore { s =>
    val d = dest("Finance")
    s.insertDestination(d) shouldBe ExportStore.Insert.Inserted
    s.insertDestination(dest("FINANCE")) shouldBe ExportStore.Insert.NameTaken
    s.destinationById(d.id).map(_.name) shouldBe Some("finance")
    s.listDestinations("acme").map(_.name) shouldBe List("finance")
    s.destination("acme", "fInAnCe").map(_.id) shouldBe Some(d.id)
    s.deleteDestination("acme", "FINANCE").map(_.id) shouldBe Some(d.id)
    s.destination("acme", "finance") shouldBe None
  }

  "listDestinations" should "list by name in code point order, as both stores sort" in withStore {
    s =>
      List("a_1", "a1", "a-2").foreach(n => s.insertDestination(dest(n)))
      s.listDestinations("acme").map(_.name) shouldBe List("a-2", "a1", "a_1")
  }

  "updateDestination" should "replace a destination of its own tenant only" in withStore { s =>
    val d = dest("finance")
    s.insertDestination(d)
    val moved = d.copy(
      location = "s3://exports/acme/other/",
      linkSeconds = 0,
      signedInLinks = true,
      updatedAt = d.updatedAt + 1
    )
    s.updateDestination(moved, d.updatedAt) shouldBe ExportStore.Update.Updated(moved)
    s.updateDestination(moved.copy(tenantId = "globex"), moved.updatedAt) shouldBe
      ExportStore.Update.Missing
    s.destination("acme", "finance") shouldBe Some(moved)
  }

  it should "keep whether links need a sign-in from the insert on" in withStore { s =>
    val d = dest("finance").copy(linkSeconds = 0, signedInLinks = true)
    s.insertDestination(d) shouldBe ExportStore.Insert.Inserted
    s.destinationById(d.id) shouldBe Some(d)
    s.listDestinations("acme").map(_.signedInLinks) shouldBe List(true)
  }

  it should "write nothing over a change that was not read" in withStore { s =>
    val d = dest("finance")
    s.insertDestination(d)
    val first = d.copy(linkSeconds = 0, updatedAt = d.updatedAt + 1)
    val late  = d.copy(location = "s3://exports/acme/other/", updatedAt = d.updatedAt + 2)
    s.updateDestination(first, d.updatedAt) shouldBe ExportStore.Update.Updated(first)
    s.updateDestination(late, d.updatedAt) shouldBe ExportStore.Update.Changed
    s.destinationById(d.id) shouldBe Some(first)
    s.updateDestination(late, first.updatedAt) shouldBe ExportStore.Update.Updated(late)
    s.deleteDestination("acme", "finance")
    s.updateDestination(late, late.updatedAt) shouldBe ExportStore.Update.Missing
  }

  it should "let one of the writers that read the same row win" in withStore { s =>
    val d = dest("finance")
    s.insertDestination(d)
    val writers = (1 to 8).toList.map(n =>
      Future(
        s.updateDestination(d.copy(linkSeconds = n, updatedAt = d.updatedAt + n), d.updatedAt)
      )
    )
    val answers = Await.result(Future.sequence(writers), 60.seconds)
    val won     = answers.collect { case ExportStore.Update.Updated(row) => row }
    won.size shouldBe 1
    answers.count(_ == ExportStore.Update.Changed) shouldBe 7
    s.destinationById(d.id) shouldBe won.headOption
  }

  it should "keep the name, the creation time and the creator" in withStore { s =>
    val d = dest("finance")
    s.insertDestination(d)
    val other = d.copy(name = "renamed", createdAt = 1L, createdBy = None, linkSeconds = 60)
    s.updateDestination(other.copy(updatedAt = d.updatedAt + 1), d.updatedAt) shouldBe
      ExportStore.Update.Updated(d.copy(linkSeconds = 60, updatedAt = d.updatedAt + 1))
    s.destination("acme", "renamed") shouldBe None
  }

  "deleteDestination" should "delete by name within the tenant and keep the jobs" in withStore {
    s =>
      val d = dest("finance")
      s.insertDestination(d)
      val j = job(d = Some(d))
      s.insertJob(j) shouldBe true
      s.deleteDestination("globex", "finance") shouldBe None
      s.deleteDestination("acme", "finance").map(_.id) shouldBe Some(d.id)
      s.job(j.id).map(_.destinationId) shouldBe Some(None)
      s.job(j.id).map(_.destinationName) shouldBe Some("finance")
  }

  "insertJob" should "allow one running job per user" in withStore { s =>
    val first = job()
    s.insertJob(first) shouldBe true
    s.insertJob(job()) shouldBe false
    s.insertJob(job(user = "u-bob")) shouldBe true
    s.finishJob(first.id, ExportOutcome.published(3, 10)) shouldBe true
    s.insertJob(job()) shouldBe true
  }

  it should "refuse a job naming a destination the store does not hold" in withStore { s =>
    an[Exception] should be thrownBy s.insertJob(job(d = Some(dest("gone"))))
    s.listJobs(None, Some("u-alice"), None, 10) shouldBe Nil
    s.insertJob(job()) shouldBe true
  }

  "finishJob" should "end a running job once" in withStore { s =>
    val j = job()
    s.insertJob(j)
    s.startUpload(j.id, "up-1") shouldBe true
    s.finishJob(j.id, ExportOutcome.published(3, 10)) shouldBe true
    s.finishJob(j.id, ExportOutcome.Cancelled) shouldBe false
    val done = s.job(j.id).get
    (done.status, done.rowCount, done.byteCount, done.uploadId) shouldBe
      (ExportStatus.Succeeded, Some(3L), Some(10L), None)
    done.finishedAt.isDefined shouldBe true
    s.startUpload(j.id, "up-2") shouldBe false
  }

  "nextTry" should "count a try and forget the upload" in withStore { s =>
    val j = job()
    s.insertJob(j)
    s.startUpload(j.id, "up-1")
    s.nextTry(j.id) shouldBe true
    s.job(j.id).map(x => (x.tries, x.uploadId)) shouldBe Some((2, None))
  }

  "heartbeat" should "read the cancel flag of a running job and Gone after its end" in withStore {
    s =>
      val j = job()
      s.insertJob(j)
      s.heartbeat(j.id) shouldBe ExportStore.Beat.Running(false)
      s.requestCancel(j.id) shouldBe true
      s.heartbeat(j.id) shouldBe ExportStore.Beat.Running(true)
      s.finishJob(j.id, ExportOutcome.Cancelled)
      s.heartbeat(j.id) shouldBe ExportStore.Beat.Gone
      s.requestCancel(j.id) shouldBe false
      s.heartbeat(ExportJob.newId()) shouldBe ExportStore.Beat.Gone
  }

  it should "keep a running job alive past the silence the sweep reaps" in withStore { s =>
    val j = job()
    s.insertJob(j)
    Thread.sleep(1100)
    s.heartbeat(j.id) shouldBe ExportStore.Beat.Running(false)
    s.reapSilent(1) shouldBe Nil
    s.job(j.id).map(_.status) shouldBe Some(ExportStatus.Running)
  }

  "listJobs" should "filter by tenant and user, newest first" in withStore { s =>
    val a1 = job()
    s.insertJob(a1)
    s.finishJob(a1.id, ExportOutcome.Cancelled)
    Thread.sleep(5)
    val a2 = job()
    s.insertJob(a2)
    val b = job(user = "u-bob")
    s.insertJob(b)
    val c = job(user = "u-carol", tenant = "globex")
    s.insertJob(c)
    s.listJobs(None, Some("u-alice"), None, 10).map(_.id) shouldBe List(a2.id, a1.id)
    s.listJobs(Some("acme"), None, None, 10).map(_.id).toSet shouldBe Set(a1.id, a2.id, b.id)
    val all = s.listJobs(Some("acme"), None, None, 10)
    val top = s.listJobs(Some("acme"), None, None, 1)
    top.map(_.id) shouldBe all.take(1).map(_.id)
    top.map(_.createdAt) shouldBe List(all.map(_.createdAt).max)
    s.listJobs(Some("globex"), Some("u-alice"), None, 10) shouldBe Nil
  }

  it should "filter by the token a job was made with, before its limit" in withStore { s =>
    val grant   = "oag-" + "b" * 32
    val byToken = job()
    s.insertJob(byToken)
    s.finishJob(byToken.id, ExportOutcome.Cancelled)
    // Later jobs of the same user, made by another token and by a session: a limit applied before
    // the filter would answer one of these.
    List(Some(grant), None).foreach { token =>
      Thread.sleep(5)
      val j = job(token = token)
      s.insertJob(j) shouldBe true
      s.finishJob(j.id, ExportOutcome.Cancelled)
    }
    s.listJobs(None, Some("u-alice"), Some(Token), 1).map(_.id) shouldBe List(byToken.id)
    s.listJobs(None, Some("u-alice"), Some(grant), 10).map(_.patId) shouldBe List(Some(grant))
    s.listJobs(None, Some("u-alice"), None, 10).size shouldBe 3
    s.listJobs(None, Some("u-bob"), Some(Token), 10) shouldBe Nil
    s.listJobs(None, None, Some("pat-other"), 10) shouldBe Nil
  }

  it should "answer the start of a long statement, and job the whole of it" in withStore { s =>
    // The 500th character is one of two UTF-16 units, which a cut by units would halve.
    val start = "SELECT '" + "x" * 491 + "\uD83D\uDE00"
    val long  = job(sql = start + "tail' AS x")
    s.insertJob(long)
    val listed = s.listJobs(None, Some("u-alice"), None, 10)
    listed.map(j => (j.sql, j.sqlCut)) shouldBe List((start, true))
    s.job(long.id).map(j => (j.sql, j.sqlCut)) shouldBe Some((long.sql, false))
    val whole = job(user = "u-bob", sql = start)
    s.insertJob(whole)
    s.listJobs(None, Some("u-bob"), None, 10).map(j => (j.sql, j.sqlCut)) shouldBe
      List((start, false))
  }

  it should "leave an error's text out beside a cut statement, and keep its code" in withStore {
    s =>
      val text                                      = "cannot read 's3://a-bucket/x.parquet'"
      def failed(user: String, sql: String): String =
        val j = job(user = user, sql = sql)
        s.insertJob(j) shouldBe true
        s.finishJob(j.id, ExportOutcome.failed("refused", text)) shouldBe true
        j.id
      def listed(user: String) =
        s.listJobs(None, Some(user), None, 10).map(j => (j.id, j.sqlCut, j.errorCode, j.error))
      val fits  = "SELECT 1 --".padTo(ExportJob.ListedSqlChars, 'x')
      val short = failed("u-bob", fits)
      val long  = failed("u-alice", fits + "x")
      listed("u-alice") shouldBe List((long, true, Some("refused"), None))
      listed("u-bob") shouldBe List((short, false, Some("refused"), Some(text)))
      s.job(long).map(j => (j.sql, j.sqlCut, j.errorCode, j.error)) shouldBe
        Some((fits + "x", false, Some("refused"), Some(text)))
  }

  "reapSilent" should "fail silent running jobs and answer their uploads" in withStore { s =>
    val j = job()
    s.insertJob(j)
    s.startUpload(j.id, "up-1")
    s.reapSilent(3600) shouldBe Nil
    Thread.sleep(1100)
    s.reapSilent(1).map(r => (r.id, r.uploadId)) shouldBe List((j.id, Some("up-1")))
    val reaped = s.job(j.id).get
    (reaped.status, reaped.errorCode) shouldBe (ExportStatus.Failed, Some(ExportStore.ReplicaLost))
    // The replica may have died after the upload's completion: the text claims neither.
    reaped.error shouldBe Some(
      "the manager replica running the export stopped answering before it recorded the export's " +
        "end; the file may be at its destination"
    )
    s.reapSilent(1) shouldBe Nil
  }

  "purgeFinished" should "delete ended jobs past their keep, never a running one" in withStore {
    s =>
      val ended = job()
      s.insertJob(ended)
      s.finishJob(ended.id, ExportOutcome.Cancelled)
      val running = job(user = "u-bob")
      s.insertJob(running)
      s.purgeFinished(30) shouldBe 0
      Thread.sleep(5)
      s.purgeFinished(0) shouldBe 1
      s.job(ended.id) shouldBe None
      s.job(running.id).isDefined shouldBe true
  }
