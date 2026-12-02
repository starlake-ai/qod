package ai.starlake.quack.edge.adapter

import ai.starlake.quack.edge.authz.{NodeHandles, NodeKeys, NodePrincipal, NodeTask}
import ai.starlake.quack.model.{PoolKey, Role, RunningNode}
import cats.effect.{Deferred, IO}
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant
import scala.concurrent.duration.*

/** [[QuackHttpAdapter.planningCall]] over a stubbed client: which handles it mints, how it reads
  * each answer, and its bound.
  */
class QuackHttpAdapterPlanningSpec extends AnyFlatSpec with Matchers:

  private val keys = NodeKeys.ephemeral()
  private val node = RunningNode(
    "quack--acme--lake--bi--0",
    PoolKey("acme", "acme_lake", "bi"),
    Role.Dual,
    "127.0.0.1",
    21900,
    "tok",
    None,
    None,
    Instant.EPOCH
  )
  private val Prefix = "CALL system.main.qod_session('"

  /** The task of the handle a prelude carries, as the node reads it. */
  private def taskOf(prelude: String): Option[NodeTask] =
    Option
      .when(prelude.startsWith(Prefix) && prelude.endsWith("')"))(
        prelude.stripPrefix(Prefix).stripSuffix("')")
      )
      .flatMap(h =>
        NodeHandles
          .verify(h, keys.key(node.nodeId), node.nodeId, System.currentTimeMillis())
          .toOption
      )
      .map(_.task)

  private final class Stub(answer: IO[QuackResponse])
      extends QuackHttpClient(TestArrow.sharedAllocator):
    @volatile var sentSetup: List[(String, Option[NodeTask])]  = Nil
    @volatile var sentPlan: Option[(String, Option[NodeTask])] = None
    override def queryPlan(
        endpoint: String,
        token: String,
        setup: List[(String, () => String)],
        sql: String,
        authorize: () => String,
        within: FiniteDuration
    ): IO[QuackResponse] =
      IO {
        sentSetup = setup.map((statement, mint) => statement -> taskOf(mint()))
        sentPlan = Some(sql -> taskOf(authorize()))
      } *> answer

  private def rows(sql: String): IO[QuackResponse] = IO {
    val reader = TestArrow.readerFor(sql)
    QuackResponse.Ok(reader, 3L, () => reader.close())
  }

  private def call(
      stub: Stub,
      use: Option[String] = Some("USE lake.main"),
      within: FiniteDuration = 5.seconds
  ): PlanningAnswer =
    new QuackHttpAdapter(stub, new NodeLoadTracker, keys)
      .planningCall(node, use, "SELECT 1", NodePrincipal.System, within)
      .unsafeRunSync()

  "planningCall" should "answer the analysis, the USE under a statement handle and the statement under a plan handle" in {
    val stub = new Stub(rows("""SELECT '{"v":1}' AS plan"""))
    call(stub) shouldBe PlanningAnswer.Answered("""{"v":1}""")
    stub.sentSetup shouldBe List("USE lake.main" -> Some(NodeTask.Statement))
    stub.sentPlan shouldBe Some("SELECT 1" -> Some(NodeTask.Plan))
  }

  it should "send no setup for a pool with no session path" in {
    val stub = new Stub(rows("""SELECT '{"v":1}' AS plan"""))
    call(stub, use = None) shouldBe PlanningAnswer.Answered("""{"v":1}""")
    stub.sentSetup shouldBe Nil
  }

  it should "read the node's refusal as Refused and any other failure as Failed" in {
    call(
      new Stub(IO.pure(QuackResponse.Failed(QuackError.Permanent("Permission Error: QoD: no"), 1L)))
    ) shouldBe
      PlanningAnswer.Refused
    call(new Stub(IO.pure(QuackResponse.Failed(QuackError.Transient("down"), 1L)))) shouldBe
      PlanningAnswer.Failed
    call(new Stub(IO.raiseError(new RuntimeException("boom")))) shouldBe PlanningAnswer.Failed
  }

  it should "read an answer that is not one cell as Failed" in {
    call(new Stub(rows("SELECT 1 AS a, 2 AS b"))) shouldBe PlanningAnswer.Failed
    call(new Stub(rows("SELECT 'x' AS plan WHERE false"))) shouldBe PlanningAnswer.Failed
  }

  it should "give up past its bound, cancelling the call" in {
    val start   = System.nanoTime()
    val program = for
      cancelled <- Deferred[IO, Unit]
      stub = new Stub(IO.never[QuackResponse].onCancel(cancelled.complete(()).void))
      answer <- new QuackHttpAdapter(stub, new NodeLoadTracker, keys)
        .planningCall(node, Some("USE lake.main"), "SELECT 1", NodePrincipal.System, 100.millis)
      seen <- cancelled.get.timeout(2.seconds).attempt
    yield (answer, seen)
    val (answer, seen) = program.unsafeRunSync()
    answer shouldBe PlanningAnswer.TimedOut
    seen shouldBe Right(())
    (System.nanoTime() - start).nanos should be < 5.seconds
  }

  it should "cancel the call when its caller is cancelled" in {
    val program = for
      cancelled <- Deferred[IO, Unit]
      stub = new Stub(IO.never[QuackResponse].onCancel(cancelled.complete(()).void))
      outcome <- new QuackHttpAdapter(stub, new NodeLoadTracker, keys)
        .planningCall(node, Some("USE lake.main"), "SELECT 1", NodePrincipal.System, 5.seconds)
        .timeout(50.millis)
        .attempt
      seen <- cancelled.get.timeout(2.seconds).attempt
    yield (outcome, seen)
    val (outcome, seen) = program.unsafeRunSync()
    outcome.left.toOption.exists(
      _.isInstanceOf[java.util.concurrent.TimeoutException]
    ) shouldBe true
    seen shouldBe Right(())
  }
