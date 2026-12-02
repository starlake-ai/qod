package ai.starlake.quack.edge.adapter

import ai.starlake.quack.route.{NodeLoad, NodeUnhealthy}

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}
import scala.jdk.CollectionConverters.*

/** Per-node load (in-flight, EWMA latency, served count, health, draining and quarantine flags) and
  * latency ring, per replica.
  *
  * Every write stamps the node's entry with the next value of a per-tracker write sequence, so
  * [[retain]] can tell a node written since a [[mark]] from one that was not. Writes and the trim
  * of one node are atomic with each other (`ConcurrentHashMap.compute` / `computeIfPresent` on the
  * same key), so a trim never drops a write that raced it. Reads create no entry.
  */
final class NodeLoadTracker(alpha: Double = 0.3, latencyWindow: Int = 256):

  import NodeLoadTracker.Entry

  private val writes      = new AtomicLong(0L)
  private val state       = new ConcurrentHashMap[String, Entry]()
  private val percentiles = new ConcurrentHashMap[String, LatencyRing]()

  private def update(nodeId: String)(f: NodeLoad => NodeLoad): Unit =
    state.compute(
      nodeId,
      (_, cur) =>
        Entry(f(if cur == null then NodeLoad.empty else cur.load), writes.incrementAndGet())
    )
    ()

  def onStart(nodeId: String): Unit =
    update(nodeId)(l => l.copy(inFlight = l.inFlight + 1))

  /** Check admission and reserve the slot atomically with respect to setDraining. A route can have
    * been selected before the supervisor marked the node as draining. A refusal writes nothing.
    */
  def tryStart(nodeId: String): Boolean =
    admit(nodeId)(l => l.copy(inFlight = l.inFlight + 1))

  /** Admit a node connection the native front door opens for a client statement, as [[tryStart]]
    * admits a call: None when the node is draining, else a [[NodeHold]] that counts in the node's
    * `held` until it is released. Admission and the count are one atomic update.
    */
  def tryHold(nodeId: String): Option[NodeHold] =
    Option.when(admit(nodeId)(l => l.copy(held = l.held + 1)))(
      new NodeHold(() => releaseHold(nodeId))
    )

  /** Claim `nodeId` for one fragment of a distributed query (plan E): only a node that is routable
    * and idle (nothing in flight, nothing held) is claimed, and the claim counts in its `held`
    * until released, so the next split decision counts it busy and a non-force drain waits for it.
    * The check and the count are one update. Routing ignores `held`, so a one-node statement may
    * still land on a claimed node (decision 21).
    */
  def tryClaimIdle(nodeId: String): Option[NodeHold] =
    var claimed = false
    state.compute(
      nodeId,
      (_, cur) =>
        val load = if cur == null then NodeLoad.empty else cur.load
        if load.routable && load.idle then
          claimed = true
          Entry(load.copy(held = load.held + 1), writes.incrementAndGet())
        else cur
    )
    Option.when(claimed)(new NodeHold(() => releaseHold(nodeId)))

  /** Reserve a statement's slot on `nodeId` at its pick, before anything is sent (plan E): one
    * in-flight count, admitted as [[tryStart]] admits a call (None when the node is draining), so
    * the next pick and the next split decision see the node busy while the statement is decided.
    * The [[NodeSlot]] gives it back.
    */
  def tryReserve(nodeId: String): Option[NodeSlot] =
    Option.when(tryStart(nodeId))(new NodeSlot(nodeId, this))

  /** Apply `f` to the node's load unless it is draining, in one update; whether it was applied. */
  private def admit(nodeId: String)(f: NodeLoad => NodeLoad): Boolean =
    var admitted = false
    state.compute(
      nodeId,
      (_, cur) =>
        val load = if cur == null then NodeLoad.empty else cur.load
        if load.draining then cur
        else
          admitted = true
          Entry(f(load), writes.incrementAndGet())
    )
    admitted

  /** Give back one [[tryHold]] slot. A node already forgotten ([[remove]]: a drain that timed out,
    * a forced stop) gets no entry back.
    */
  private def releaseHold(nodeId: String): Unit =
    state.computeIfPresent(
      nodeId,
      (_, e) => Entry(e.load.copy(held = math.max(0, e.load.held - 1)), writes.incrementAndGet())
    )
    ()

  /** A request that ended without an outcome (cancelled or raised): release its in-flight slot
    * without a latency sample and without counting it as served.
    */
  def onAbort(nodeId: String): Unit =
    update(nodeId)(l => l.copy(inFlight = math.max(0, l.inFlight - 1)))

  def onFinish(nodeId: String, latencyMs: Long): Unit =
    // The load first: a trim that runs between the two writes then finds the node written since
    // its mark and keeps the ring this call records next.
    update(nodeId) { l =>
      val nextEwma =
        if l.ewmaMs == 0.0 then latencyMs.toDouble
        else (1 - alpha) * l.ewmaMs + alpha * latencyMs
      l.copy(
        inFlight = math.max(0, l.inFlight - 1),
        ewmaMs = nextEwma,
        totalServed = l.totalServed + 1
      )
    }
    percentiles.computeIfAbsent(nodeId, _ => new LatencyRing(latencyWindow)).record(latencyMs)

  /** Snapshot of (p50, p95, p99) for the node. (0,0,0) when no samples have been recorded yet.
    */
  def latencyPercentiles(nodeId: String): (Double, Double, Double) =
    Option(percentiles.get(nodeId)).map(_.percentiles()).getOrElse((0.0, 0.0, 0.0))

  /** Healthy clears why it was not; unhealthy with no cause keeps the one already recorded. A
    * failure with a known cause goes through [[setUnhealthy]] instead.
    */
  def setHealthy(nodeId: String, healthy: Boolean): Unit =
    update(nodeId)(l =>
      l.copy(healthy = healthy, unhealthy = if healthy then None else l.unhealthy)
    )

  /** Unhealthy for `cause`, at `nowMs`. A node already unhealthy keeps the start of its run of
    * failures and takes the latest cause.
    */
  def setUnhealthy(nodeId: String, cause: NodeUnhealthy.Cause, nowMs: Long): Unit =
    update(nodeId) { l =>
      val since = l.unhealthy.filter(_ => !l.healthy).fold(nowMs)(_.sinceMs)
      l.copy(healthy = false, unhealthy = Some(NodeUnhealthy(cause.code, cause.detail, since)))
    }

  /** The health probe answered for this node at `nowMs`. */
  def setProbedAt(nodeId: String, nowMs: Long): Unit =
    update(nodeId)(_.copy(lastProbeAtMs = Some(nowMs)))

  /** The health probe's hold on a node that did not show local files off, or None to lift it. */
  def setLocalFilesNotOff(nodeId: String, reason: Option[String]): Unit =
    update(nodeId)(_.copy(localFilesNotOff = reason))

  def setDraining(nodeId: String, draining: Boolean): Unit =
    update(nodeId)(_.copy(draining = draining))

  def setQuarantined(nodeId: String, quarantined: Boolean): Unit =
    update(nodeId)(_.copy(quarantined = quarantined))

  /** Forget the node: its load and its latency ring. */
  def remove(nodeId: String): Unit =
    state.remove(nodeId)
    percentiles.remove(nodeId)
    ()

  /** The write sequence now: every later write stamps its node above it. Taken by `restore()`
    * BEFORE it reads the snapshot it trims to.
    */
  def mark(): Long = writes.get()

  /** Forget every node that is not in `live`, has nothing in flight or held and was not written
    * after `since` (a [[mark]]), with its latency ring. `restore()` calls it on every replica with
    * the node rows of the snapshot it rebuilt from, so the nodes another replica removed go here
    * too. A node written after the mark (a respawn that re-applied an operator quarantine after the
    * snapshot was read, a node whose first probe or statement came meanwhile) is kept: the snapshot
    * could not list it. The next trim, whose mark is later, judges it again.
    */
  def retain(live: Set[String], since: Long): Unit =
    state.keySet().asScala.toList.filterNot(live.contains).foreach { id =>
      state.computeIfPresent(
        id,
        (_, e) => if e.touched > since || !e.load.idle then e else null
      )
    }
    // A ring whose node holds no entry any more (dropped above, or by a racing remove); its
    // node's next onFinish writes the load before the ring, so it never lands here mid-write.
    percentiles.keySet().asScala.toList.filterNot(live.contains).foreach { id =>
      if !state.containsKey(id) then percentiles.remove(id)
    }

  /** Visible for tests: every node id either map still holds. */
  private[adapter] def trackedNodes: Set[String] =
    state.keySet().asScala.toSet ++ percentiles.keySet().asScala

  def snapshot(nodeId: String): NodeLoad =
    Option(state.get(nodeId)).fold(NodeLoad.empty)(_.load)

  def snapshotAll: Map[String, NodeLoad] =
    state.asScala.iterator.map { case (k, v) => k -> v.load }.toMap

object NodeLoadTracker:

  /** A node's load and the write sequence value of its latest write. */
  private final case class Entry(load: NodeLoad, touched: Long)

/** A node connection the native front door holds open on a node, from its admission
  * ([[NodeLoadTracker.tryHold]]) until the connection closes: a client statement whose result is
  * still read, or an open client transaction. A non-force drain waits for every hold on its node,
  * up to its timeout. Released once, whoever calls first.
  */
final class NodeHold private[adapter] (onRelease: () => Unit):
  private val released = new AtomicBoolean(false)

  def release(): Unit = if released.compareAndSet(false, true) then onRelease()

object NodeHold:

  /** A hold on nothing, for a node connection that runs no client statement: the handshake's
    * version probe.
    */
  def none: NodeHold = new NodeHold(() => ())

/** A statement's in-flight slot on a node (plan E), from its pick ([[NodeLoadTracker.tryReserve]])
  * to the outcome of the call that answers it: one count in the node's `inFlight`. Released once,
  * by the outcome booked on it ([[finish]], as a finished call) or by [[abort]] (nothing sent, a
  * cancel, an error), whichever comes first.
  */
final class NodeSlot private[adapter] (val nodeId: String, tracker: NodeLoadTracker):
  private val released = new AtomicBoolean(false)

  /** Whether the slot is still held. */
  def open: Boolean = !released.get()

  /** Release the slot as a finished call, with its latency ([[NodeLoadTracker.onFinish]]); whether
    * this call released it.
    */
  def finish(latencyMs: Long): Boolean =
    val first = released.compareAndSet(false, true)
    if first then tracker.onFinish(nodeId, latencyMs)
    first

  /** Release the slot with no outcome ([[NodeLoadTracker.onAbort]]); a no-op once released. */
  def abort(): Unit = if released.compareAndSet(false, true) then tracker.onAbort(nodeId)

  /** Whether the slot is held and its node, as it stands now, is routable and runs nothing besides
    * it: what a split run asks of the node it would coordinate, the statement's own slot not
    * counting. An open slot always counts 1, so any other count means the tracker lost the node: it
    * fails closed.
    */
  def idleBesides: Boolean =
    val load = tracker.snapshot(nodeId)
    open && load.routable && load.inFlight == 1 && load.held == 0
