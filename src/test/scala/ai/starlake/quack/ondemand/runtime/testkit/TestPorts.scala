package ai.starlake.quack.ondemand.runtime.testkit

object TestPorts:

  /** The port a test backend gives node `nodeId`: `base` for its first slot, one more per slot,
    * `base` for an id that ends with no slot number. A pool's nodes start side by side, so a count
    * of the nodes started so far could give two of them one port.
    */
  def ofSlot(base: Int, nodeId: String): Int =
    val digits = nodeId.reverse.takeWhile(_.isDigit).reverse
    if digits.isEmpty then base else base + digits.toInt - 1
