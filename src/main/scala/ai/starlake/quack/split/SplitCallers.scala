package ai.starlake.quack.split

import java.util.concurrent.ConcurrentHashMap

/** The callers running a distributed query on this replica (spec, step 2: one run per caller). The
  * gate asks [[busy]]; plan E acquires before it runs fragments and releases when the run ends.
  * Plan C acquires nothing.
  */
final class SplitCallers:
  private val running = ConcurrentHashMap.newKeySet[(String, String)]()

  def busy(tenant: String, user: String): Boolean = running.contains((tenant, user))

  /** False when the caller already runs one. */
  def acquire(tenant: String, user: String): Boolean = running.add((tenant, user))

  def release(tenant: String, user: String): Unit = running.remove((tenant, user)): Unit
