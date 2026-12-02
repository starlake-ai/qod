package ai.starlake.quack.model

/** A pool's distributed-query settings (spec: QoD distributed queries, "Configuration and
  * metrics"): `enabled` lets the pool's qualifying queries run on several nodes (off runs every
  * statement on one node, as before), `copartition` allows co-partitioned joins and `shuffle` one
  * shuffle between nodes, both only once `enabled` is on. They live on the pool's row, so every
  * replica reads the same values.
  */
final case class SplitSettings(
    enabled: Boolean = false,
    copartition: Boolean = true,
    shuffle: Boolean = true
)

object SplitSettings:
  val Default: SplitSettings = SplitSettings()
