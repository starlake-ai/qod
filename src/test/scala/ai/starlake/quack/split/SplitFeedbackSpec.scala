package ai.starlake.quack.split

import ai.starlake.quack.SplitConfig
import ai.starlake.quack.model.PoolKey
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** What a distributed run teaches the shape statistics (spec: "Feedback"), on a fixed clock. */
class SplitFeedbackSpec extends AnyFlatSpec with Matchers:

  private val Key   = PoolKey("acme", "acme_lake", "bi")
  private val Gib   = ShapeStats.Gib.toLong
  private var now   = 1000000L
  private def fresh = new ShapeStats(clock = () => now)
  private val Cfg   = SplitConfig(minGain = 1.5, cooldownMin = 60, defaultSecPerGib = 2.0)

  "baseline" should "predict a one-node run from the shape's rate before the run teaches it" in {
    val fb = new SplitFeedback(fresh, Cfg, () => now)
    fb.baseline(Key, Some("s"), 4 * Gib) shouldBe Some(8.0)
    fb.baseline(Key, Some("s"), 0L) shouldBe None
  }

  "completed" should "answer the gain, teach the fragments' rate and leave a profitable shape alone" in {
    val stats = fresh
    val fb    = new SplitFeedback(stats, Cfg, () => now)
    fb.completed(
      Key,
      Some("s"),
      2000L,
      Some(8.0),
      fragmentMs = 8000L,
      fragmentBytes = 4 * Gib
    ) shouldBe
      Some(4.0)
    stats.rate(Key, Some("s"), 99.0).secPerGib shouldBe 2.0 +- 1e-9
    stats.rate(Key, Some("s"), 99.0).basis shouldBe RateBasis.Shape
    stats.coolingDown(Key, "s") shouldBe false
  }

  it should "cool a shape down for QOD_SPLIT_COOLDOWN_MIN when the gain is under QOD_SPLIT_MIN_GAIN" in {
    val stats = fresh
    val fb    = new SplitFeedback(stats, Cfg, () => now)
    fb.completed(Key, Some("s"), 6000L, Some(8.0), 8000L, 4 * Gib) shouldBe Some(8.0 / 6.0)
    stats.coolingDown(Key, "s") shouldBe true
    now += 60L * 60000L
    stats.coolingDown(Key, "s") shouldBe false
  }

  it should "teach the rate but judge no gain without a baseline" in {
    val stats = fresh
    val fb    = new SplitFeedback(stats, Cfg, () => now)
    fb.completed(Key, Some("s"), 6000L, None, 8000L, 4 * Gib) shouldBe None
    stats.coolingDown(Key, "s") shouldBe false
    stats.rate(Key, Some("s"), 99.0).basis shouldBe RateBasis.Shape
  }

  "ended" should "cool a shape down on a failure, the cap or a writer refusal, never on a refusal of the caller" in {
    for reason <- List(
        SplitRun.TaskFailed,
        SplitRun.TooManyGroups,
        SplitDecider.PlanRefused,
        SplitDecider.PlanFailed,
        SplitDecider.Timeout
      )
    do
      val stats = fresh
      new SplitFeedback(stats, Cfg, () => now).ended(Key, Some("s"), reason)
      withClue(reason)(stats.coolingDown(Key, "s") shouldBe true)
    for reason <- List(
        SplitRun.TaskRefused,
        SplitRun.TimeTravelRefused,
        SplitDecider.NodesBusy,
        SplitDecider.CallerBusy
      )
    do
      val stats = fresh
      new SplitFeedback(stats, Cfg, () => now).ended(Key, Some("s"), reason)
      withClue(reason)(stats.coolingDown(Key, "s") shouldBe false)
  }

  it should "do nothing for a statement with no shape, or with no cool-down configured" in {
    val stats = fresh
    new SplitFeedback(stats, Cfg, () => now).ended(Key, None, SplitRun.TaskFailed)
    new SplitFeedback(stats, Cfg.copy(cooldownMin = 0), () => now)
      .ended(Key, Some("s"), SplitRun.TaskFailed)
    stats.coolingDown(Key, "s") shouldBe false
  }

  "SplitRun.writerMember" should "name the spec member a writer refusal names, else other" in {
    SplitRun.writerMember(
      "Invalid Input Error: QoD: qod_split_write: cuts[0].ref: out of range"
    ) shouldBe "cuts"
    SplitRun.writerMember("Invalid Input Error: QoD: qod_split_write: v: not 2") shouldBe "v"
    SplitRun.writerMember(
      "Invalid Input Error: QoD: qod_split_write: combine: the run combine reads more"
    ) shouldBe "combine"
    SplitRun.writerMember("Invalid Input Error: QoD: qod_split_write: secret: x") shouldBe "other"
    SplitRun.writerMember("Binder Error: no such function") shouldBe "other"
  }

  "SplitRun.newRunId" should "be 32 lowercase hex digits, fresh each time" in {
    val a = SplitRun.newRunId()
    a should fullyMatch regex "[0-9a-f]{32}"
    SplitRun.newRunId() should not be a
    SplitRun.streamOf(a, 3) shouldBe s"p_${a}_3"
  }
