package ai.starlake.quack.ondemand.exports

import ai.starlake.quack.ExportConfig
import ai.starlake.quack.edge.adapter.TestArrow
import ai.starlake.quack.edge.{QueryResult, RouterFailure, StoppableReader}
import ai.starlake.quack.model.PoolKey
import ai.starlake.quack.ondemand.api.ExecCaller
import cats.effect.IO

import java.nio.file.{Files, Path}
import java.util.concurrent.ConcurrentLinkedQueue
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** An [[ExportService]] for the specs of what calls it: the control plane and the bucket in memory,
  * answers from an in-process DuckDB, one pool `bi` on every database. A statement that says
  * [[TestExports.Held]] answers only once its export ends. `close` removes the writers' folder.
  */
final class TestExports(
    audit: ExportAudit,
    cfg: ExportConfig = ExportConfig(enabled = true),
    /** The store the service and the runner are given, over `store`: one that counts its calls. */
    seenAs: ExportStore => ExportStore = identity,
    publicAddress: Option[String] = Some("https://qod.example.com")
):
  private val temp = Files.createTempDirectory("qod-test-exports")

  val store   = new InMemoryExportStore
  val objects = new FakeExportObjectStore

  private val served = seenAs(store)

  /** Runs as a pool is picked: one that throws is the control plane failing the read. */
  @volatile var picking: () => Unit = () => ()

  /** Runs as the client of a destination's store is built. */
  @volatile var opening: () => Unit = () => ()

  /** The pool's handshake decision; one that throws is a decision that is unavailable. */
  @volatile var admits: ExecCaller => Boolean = _ => true

  /** Whether an OAuth grant is still live when it is read again before a file is published. */
  @volatile var grantLive: String => Boolean = _ => true

  private val rechecked = new ConcurrentLinkedQueue[String]()

  /** The session tokens read again before a file was published. */
  def sessionsRechecked: List[String] = rechecked.asScala.toList

  val service = new ExportService(
    cfg,
    served,
    new ExportRunner(
      served,
      (_, _, sql) => if sql.contains(TestExports.Held) then IO.never else TestExports.rowsOf(sql),
      _ => objects,
      new ManagerExportWriter(ExportWorkspace.open(temp)),
      new ExportRecheck(
        t => rechecked.add(t),
        _ => Some(true),
        id => grantLive(id),
        _ => true,
        served.destinationById
      ),
      audit,
      (c, _) => admits(c),
      _ => (),
      identity,
      heartbeat = 50.millis,
      retryPause = 10.millis
    ),
    ExportService.Deps(
      isLoneRead = _.trim.toUpperCase.startsWith("SELECT"),
      pickPool = (t, db, _) => {
        picking()
        Right(PoolKey(t, db, "bi"))
      },
      poolAdmits = (c, _) => admits(c),
      limitFor = (_, _) => None,
      dataFolders = () => Right(List("s3://lake/acme_sales/")),
      objectStore = _ => {
        opening()
        objects
      },
      limits =
        ExportDestinationRules.Limits(Nil, cfg.maxBytes, cfg.maxLinkSec, None, publicAddress),
      audit = audit
    )
  )

  /** A running export of `sql`, else like `id`, that another replica runs: nothing here ends it. */
  def elsewhere(id: String, sql: String): String =
    val j = store
      .job(id)
      .getOrElse(throw new NoSuchElementException(s"no export $id"))
      .copy(id = ExportJob.newId(), sql = sql)
    if !store.insertJob(j) then throw new IllegalStateException(s"${j.username} runs an export")
    j.id

  /** An export of `sql`, else like `id`, that failed with `code` and `error`. */
  def failedLike(id: String, sql: String, code: String, error: String): String =
    val failed = elsewhere(id, sql)
    store.finishJob(failed, ExportOutcome.failed(code, error))
    failed

  /** Export `id` once it ended, failing after 20 s. */
  def awaitEnd(id: String): ExportJob =
    val until = System.nanoTime() + 20.seconds.toNanos
    def now   = store.job(id).getOrElse(throw new NoSuchElementException(s"no export $id"))
    while now.status == ExportStatus.Running && System.nanoTime() < until do Thread.sleep(5)
    if now.status == ExportStatus.Running then
      throw new IllegalStateException(s"export $id did not end")
    now

  def close(): Unit =
    val files = Files.walk(temp)
    try files.sorted(java.util.Comparator.reverseOrder[Path]()).forEach(p => Files.delete(p))
    finally files.close()

object TestExports:
  val Held: String = "'held'"

  private def rowsOf(sql: String): IO[Either[RouterFailure, QueryResult]] =
    IO(Right(QueryResult(new StoppableReader(TestArrow.readerFor(sql)), () => (), "n1", 1L)))
