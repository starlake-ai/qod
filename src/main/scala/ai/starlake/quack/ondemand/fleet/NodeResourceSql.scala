package ai.starlake.quack.ondemand.fleet

import io.fabric8.kubernetes.api.model.Quantity
import scala.util.Try

/** Engine-enforced cpu / memory for fleet and local nodes: the pool's Kubernetes quantities become
  * DuckDB SETs, which the spawn script runs before the tenant-db's initSql (a later operator SET
  * still wins). A fleet node gets them as the assignment's `resourceSql`, a local node as the spawn
  * environment variable of that name (decision D6). Kernel limits are a v1 non-goal.
  */
object NodeResourceSql:
  /** The spawn environment variable, and the fleet assignment's field, the SETs travel in. */
  val EnvVar = "resourceSql"

  /** DuckDB's `async_threads` per thread. They only wait for storage. DuckDB starts 4 per core of
    * the host, which is slow over s3 where the host is small and far too many where it is shared.
    * scripts/spawn-quack-node.sh uses the same numbers for a pod.
    */
  private val AsyncPerThread = 8L

  /** DuckDB's own limit for its default. */
  private val MaxAsyncThreads = 256L

  private val MiB = BigDecimal(1024L * 1024L)

  // The exact conversions sit inside the Try: an absurd quantity (cpu "1e10") throws and is
  // skipped like an unparsable one, instead of wrapping around to an arbitrary SET value.
  private def threads(cpu: String): Option[Int] =
    Try {
      val v = BigDecimal(Quantity.getAmountInBytes(new Quantity(cpu)))
      v.setScale(0, BigDecimal.RoundingMode.CEILING).toIntExact.max(1)
    }.toOption

  private def memoryMiB(memory: String): Option[Long] =
    Try {
      val bytes = BigDecimal(Quantity.getAmountInBytes(new Quantity(memory)))
      (bytes / MiB).setScale(0, BigDecimal.RoundingMode.FLOOR).toLongExact.max(64L)
    }.toOption

  /** DuckDB SET statements for a pool's Kubernetes-style cpu / memory quantities, one per line,
    * empty string when neither is set. Floors: 1 thread, 64 MiB.
    */
  def render(cpu: Option[String], memory: Option[String]): String =
    val t = cpu
      .filter(_.nonEmpty)
      .flatMap(threads)
      .map { n =>
        val async = (n * AsyncPerThread).min(MaxAsyncThreads)
        s"SET threads = $n;\nSET async_threads = $async;\n"
      }
      .getOrElse("")
    val m = memory
      .filter(_.nonEmpty)
      .flatMap(memoryMiB)
      .map(n => s"SET memory_limit = '${n}MiB';\n")
      .getOrElse("")
    t + m
