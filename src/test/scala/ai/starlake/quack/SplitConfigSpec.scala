package ai.starlake.quack

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import pureconfig.ConfigSource

/** Pins the defaults, the camelCase hint and the bounds of the distributed-query block. */
class SplitConfigSpec extends AnyFlatSpec with Matchers:
  import Main.given

  "SplitConfig" should "load the spec's defaults from application.conf" in:
    val cfg = ConfigSource.default.at("quack-on-demand").loadOrThrow[ManagerConfig]
    cfg.split shouldBe SplitConfig()
    cfg.split.enabled shouldBe true
    cfg.split.minBytes shouldBe 2147483648L
    cfg.split.minSeconds shouldBe 5.0
    cfg.split.defaultSecPerGib shouldBe 2.5
    cfg.split.maxOverlap shouldBe 1.5
    cfg.split.minGain shouldBe 1.5
    cfg.split.cooldownMin shouldBe 60
    cfg.split.bytesPerFragment shouldBe 1073741824L
    cfg.split.maxFragments shouldBe 8
    cfg.split.smallTableBytes shouldBe 1073741824L
    cfg.split.maxSmallTables shouldBe 6
    cfg.split.maxPartialRows shouldBe 1000000L
    cfg.split.planTimeoutMs shouldBe 500

  it should "honor camelCase overlays" in:
    val cfg = ConfigSource
      .string(
        """quack-on-demand { split { enabled = false, maxFragments = 4, minSeconds = 2.5 } }"""
      )
      .withFallback(ConfigSource.default)
      .at("quack-on-demand")
      .loadOrThrow[ManagerConfig]
    cfg.split.enabled shouldBe false
    cfg.split.maxFragments shouldBe 4
    cfg.split.minSeconds shouldBe 2.5

  it should "refuse values the planner cannot use" in:
    an[IllegalArgumentException] should be thrownBy SplitConfig(maxFragments = 1)
    an[IllegalArgumentException] should be thrownBy SplitConfig(smallTableBytes = 0)
    an[IllegalArgumentException] should be thrownBy SplitConfig(maxFragments = 257)
    an[IllegalArgumentException] should be thrownBy SplitConfig(maxOverlap = 0.5)
    an[IllegalArgumentException] should be thrownBy SplitConfig(minGain = 0.9)
    an[IllegalArgumentException] should be thrownBy SplitConfig(bytesPerFragment = 0)
    an[IllegalArgumentException] should be thrownBy SplitConfig(defaultSecPerGib = 0)
    an[IllegalArgumentException] should be thrownBy SplitConfig(planTimeoutMs = 0)
    an[IllegalArgumentException] should be thrownBy SplitConfig(maxPartialRows = 0)
    an[IllegalArgumentException] should be thrownBy SplitConfig(
      maxPartialRows = 1000000000001L
    )
    SplitConfig(maxPartialRows = 1000000000000L).maxPartialRows shouldBe 1000000000000L

  "EngineConfig" should "load its defaults from application.conf" in:
    val cfg = ConfigSource.default.at("quack-on-demand").loadOrThrow[ManagerConfig]
    cfg.engine shouldBe EngineConfig()
    cfg.engine.maxStages shouldBe 32
    cfg.engine.maxWorkers shouldBe 256
    cfg.engine.broadcastMaxBytes shouldBe 1073741824L
    cfg.engine.targetPartitionBytes shouldBe 536870912L

  it should "honor camelCase overlays" in:
    val cfg = ConfigSource
      .string("""quack-on-demand { engine { maxStages = 8, broadcastMaxBytes = 1024 } }""")
      .withFallback(ConfigSource.default)
      .at("quack-on-demand")
      .loadOrThrow[ManagerConfig]
    cfg.engine.maxStages shouldBe 8
    cfg.engine.broadcastMaxBytes shouldBe 1024L

  it should "refuse values the planner cannot use" in:
    an[IllegalArgumentException] should be thrownBy EngineConfig(maxStages = 1)
    an[IllegalArgumentException] should be thrownBy EngineConfig(maxWorkers = 1)
    an[IllegalArgumentException] should be thrownBy EngineConfig(maxWorkers = 257)
    an[IllegalArgumentException] should be thrownBy EngineConfig(broadcastMaxBytes = -1)
    an[IllegalArgumentException] should be thrownBy EngineConfig(targetPartitionBytes = 0)
