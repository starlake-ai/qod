package ai.starlake.quack.split

import ai.starlake.quack.SplitConfig
import ai.starlake.quack.model.PoolKey

/** What a distributed run teaches this replica's [[ShapeStats]] (spec: "Feedback"). A completed run
  * teaches its fragments' work rate (their durations summed over the bytes they read, as a one-node
  * run's would be), and its gain over the shape's baseline judges it: under `QOD_SPLIT_MIN_GAIN`
  * the shape runs on one node for `QOD_SPLIT_COOLDOWN_MIN`. A run that failed, hit the partial-row
  * cap (no shuffle before plan G, decision 5) or whose spec the writer refused cools the shape down
  * too; a refusal of the caller (a task or the time-travel check) and busy nodes or caller do not.
  */
final class SplitFeedback(
    stats: ShapeStats,
    cfg: SplitConfig,
    clock: () => Long = () => System.currentTimeMillis()
):

  /** The predicted one-node seconds of a statement reading `bytesRead`, from the shape's rate as it
    * stands before the run; None when nothing was measured.
    */
  def baseline(pool: PoolKey, shape: Option[String], bytesRead: Long): Option[Double] =
    Option.when(bytesRead > 0)(
      stats.rate(pool, shape, cfg.defaultSecPerGib).secPerGib * bytesRead / ShapeStats.Gib
    )

  /** A run whose combine answered `runMs` after the run started: the gain over `baselineSec`, when
    * there is one. Teaches the shape the fragments' rate; cools it down under the minimum gain.
    */
  def completed(
      pool: PoolKey,
      shape: Option[String],
      runMs: Long,
      baselineSec: Option[Double],
      fragmentMs: Long,
      fragmentBytes: Long
  ): Option[Double] =
    val gain = baselineSec.filter(_ > 0).map(b => b * 1000.0 / math.max(runMs, 1L).toDouble)
    shape.foreach { s =>
      stats.learn(pool, s, fragmentMs, fragmentBytes)
      if gain.exists(_ < cfg.minGain) then coolDown(pool, s)
    }
    gain

  /** A run that ended before the result's first byte, or never launched, for `reason`. */
  def ended(pool: PoolKey, shape: Option[String], reason: String): Unit =
    if SplitFeedback.CoolingReasons.contains(reason) then shape.foreach(coolDown(pool, _))

  private def coolDown(pool: PoolKey, shape: String): Unit =
    if cfg.cooldownMin > 0 then stats.coolDown(pool, shape, clock() + cfg.cooldownMin * 60000L)

object SplitFeedback:

  /** The reasons that cool a shape down: failures, the cap (until plan G), the writer's refusal. */
  val CoolingReasons: Set[String] = Set(
    SplitRun.TaskFailed,
    SplitRun.TooManyGroups,
    SplitDecider.PlanRefused,
    SplitDecider.PlanFailed,
    SplitDecider.Timeout
  )
