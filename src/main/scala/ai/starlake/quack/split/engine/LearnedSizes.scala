package ai.starlake.quack.split.engine

import ai.starlake.quack.model.PoolKey

import java.util.concurrent.ConcurrentHashMap

/** What runs measured of each statement shape's operators (design: Phase 5, D5): by pool, then
  * shape (at most [[LearnedSizes.MaxShapesPerPool]] per pool, the least recently used forgotten
  * first), then [[OperatorSignature]], each figure of an operator's [[Correction]] its latest
  * measurement. In memory and per replica, as [[ai.starlake.quack.split.ShapeStats]]: a restart
  * forgets it, and a replica learns only from the runs it ran. Always on: `QOD_SPLIT_LEARN` does
  * not gate it (owner decision 6). Thread-safe.
  */
final class LearnedSizes extends LearnedSizes.Store:
  import LearnedSizes.Shapes

  private val pools = new ConcurrentHashMap[PoolKey, Shapes]()

  private def shapes(pool: PoolKey): Shapes = pools.computeIfAbsent(pool, _ => new Shapes)

  /** What runs of `shape` in `pool` measured of `facts`' operators, by operator id: none when no
    * run of the shape taught anything. Two operators of `facts` with one signature read the same.
    */
  def of(pool: PoolKey, shape: String, facts: PlanFacts): Map[Int, Correction] =
    shapes(pool).get(shape) match
      case None              => Map.empty
      case Some(bySignature) =>
        OperatorSignature
          .of(facts)
          .zipWithIndex
          .collect { case (s, id) if bySignature.contains(s) => id -> bySignature(s) }
          .toMap

  /** Learns `measured`, by operator id of `facts`, for `shape` in `pool`: each figure replaces the
    * one before ([[Correction.merge]]). A figure of no operator of `facts` is dropped; when none
    * remains, nothing is stored and no shape's use moves, so a run that teaches nothing never takes
    * a slot nor forgets a shape that taught something.
    */
  def learn(pool: PoolKey, shape: String, facts: PlanFacts, measured: Map[Int, Correction]): Unit =
    if measured.nonEmpty then
      val signs       = OperatorSignature.of(facts)
      val bySignature = measured.collect {
        case (id, c) if id >= 0 && id < signs.size => signs(id) -> c
      }
      if bySignature.nonEmpty then
        shapes(pool).update(shape, before => Correction.merge(before, bySignature))

object LearnedSizes:

  /** What the decider reads and every run teaches: [[LearnedSizes]], or a store a test fails or
    * records with.
    */
  trait Store:
    def of(pool: PoolKey, shape: String, facts: PlanFacts): Map[Int, Correction]
    def learn(pool: PoolKey, shape: String, facts: PlanFacts, measured: Map[Int, Correction]): Unit

  /** The most shapes one pool keeps, as [[ai.starlake.quack.split.ShapeStats]]. */
  val MaxShapesPerPool: Int = 1000

  /** One pool's shapes, in order of use, the least recently used first. */
  private final class Shapes:
    private val byShape =
      new java.util.LinkedHashMap[String, Map[String, Correction]](16, 0.75f, true)

    def get(shape: String): Option[Map[String, Correction]] =
      synchronized(Option(byShape.get(shape)))

    def update(shape: String, f: Map[String, Correction] => Map[String, Correction]): Unit =
      synchronized {
        byShape.put(shape, f(Option(byShape.get(shape)).getOrElse(Map.empty)))
        if byShape.size > MaxShapesPerPool then
          val eldest = byShape.keySet.iterator
          eldest.next()
          eldest.remove()
      }
