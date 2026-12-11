package ai.starlake.quack.split.engine

import ai.starlake.quack.EngineConfig
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Paths}

/** qod-node keeps a run's entries, the task reports of a run it only claimed included, until
  * `kMaxRunMs` past the latest handle expiry it saw (native/qod-node/src/exchange_store.hpp). A
  * run's close may come as late as the run's limit, at most [[EngineConfig.MaxRunTimeoutSec]]: a
  * keep shorter than that would drop reports before their close, losing figures.
  */
class ExchangeStoreKeepSpec extends AnyFlatSpec with Matchers:

  "qod-node's keep of a run's entries" should "last at least the longest run timeout" in {
    val header = Files.readString(Paths.get("native/qod-node/src/exchange_store.hpp"))
    val found  = """constexpr int64_t kMaxRunMs = ([0-9LL* ]+);""".r
      .findFirstMatchIn(header)
      .map(_.group(1).split('*').map(_.trim.stripSuffix("LL").toLong).product)
    found.isDefined shouldBe true
    found.get should be >= EngineConfig.MaxRunTimeoutSec * 1000L
  }
