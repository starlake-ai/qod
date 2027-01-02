package ai.starlake.quack.ondemand.runtime

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class PortAllocatorSpec extends AnyFlatSpec with Matchers:

  private def listening(port: Int): Boolean =
    val s = new java.net.Socket()
    try
      s.connect(new java.net.InetSocketAddress("127.0.0.1", port), 200)
      true
    catch case _: java.io.IOException => false
    finally s.close()

  /** The first of `n` consecutive ports nothing listens on: the allocator skips one that answers,
    * so what a case expects it to lease must be free on this host, whatever else runs here.
    */
  private def freePorts(n: Int): Int =
    Iterator
      .from(23300, n)
      .find(first => (first until first + n).forall(!listening(_)))
      .get

  "PortAllocator" should "lease and release ports in the configured range" in:
    val first = freePorts(3)
    val a     = new PortAllocator(min = first, max = first + 2)
    a.lease() shouldBe Some(first)
    a.lease() shouldBe Some(first + 1)
    a.lease() shouldBe Some(first + 2)
    a.lease() shouldBe None
    a.release(first + 1)
    a.lease() shouldBe Some(first + 1)

  it should "ignore release of out-of-range or unleased ports" in:
    val a = new PortAllocator(22000, 22001)
    noException should be thrownBy a.release(99999)
    noException should be thrownBy a.release(22000)

  it should "skip a port something listens on, as a node a dead manager left behind does" in:
    val first    = freePorts(2)
    val a        = new PortAllocator(first, first + 1)
    val leftover = new java.net.ServerSocket(first)
    try
      a.lease() shouldBe Some(first + 1)
      a.lease() shouldBe None
    finally leftover.close()
    a.lease() shouldBe Some(first)

  "a node serving the exchange" should "lease its port and the one above it together" in:
    val first = freePorts(5)
    val a     = new PortAllocator(min = first, max = first + 4, width = 2)
    a.lease() shouldBe Some(first)
    a.lease() shouldBe Some(first + 2)
    // first + 4 alone is no pair: its exchange port would be past the range.
    a.lease() shouldBe None
    a.release(first)
    a.lease() shouldBe Some(first)

  it should "skip a pair whose exchange port something listens on" in:
    val first    = freePorts(4)
    val a        = new PortAllocator(first, first + 3, width = 2)
    val leftover = new java.net.ServerSocket(first + 1)
    try a.lease() shouldBe Some(first + 2)
    finally leftover.close()

  // A node that has just stopped can still answer on its own port. The pair must not start on its
  // exchange port then: on Linux a port one node served SQL on refuses another node's exchange for
  // up to a minute, and that node exits at start.
  it should "never lease a pair that turns an exchange port into a node's own port" in:
    val first    = freePorts(6)
    val a        = new PortAllocator(first, first + 5, width = 2)
    val stopping = new java.net.ServerSocket(first)
    try
      a.lease() shouldBe Some(first + 2)
      a.lease() shouldBe Some(first + 4)
      a.lease() shouldBe None
    finally stopping.close()
    a.lease() shouldBe Some(first)

  it should "adopt a node's pair and refuse one overlapping a leased pair" in:
    val a = new PortAllocator(22000, 22009, width = 2)
    a.tryLease(22004) shouldBe true
    a.tryLease(22005) shouldBe false
    a.tryLease(22003) shouldBe false
    a.tryLease(22009) shouldBe false
    a.markLeased(22000)
    a.tryLease(22001) shouldBe false
    a.release(22004)
    a.tryLease(22003) shouldBe true

  // Pools are repaired side by side: one adopts a node, marking its port, while another leases a
  // port for a new node. A lease holds the allocator while it checks and probes, so a mark or a
  // release made meanwhile waits for it, and the lease never takes a port marked in between.
  "a port mark" should "wait for a lease in progress" in:
    val first = freePorts(2)
    val a     = new PortAllocator(first, first + 1)
    val done  = new java.util.concurrent.CountDownLatch(1)
    val mark  = new Thread(() => { a.markLeased(first); done.countDown() })
    a.synchronized {
      mark.start()
      done.await(300, java.util.concurrent.TimeUnit.MILLISECONDS) shouldBe false
    }
    done.await(5, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
    a.lease() shouldBe Some(first + 1)

  "a port release" should "wait for a lease in progress" in:
    val first = freePorts(2)
    val a     = new PortAllocator(first, first + 1)
    a.lease() shouldBe Some(first)
    val done    = new java.util.concurrent.CountDownLatch(1)
    val release = new Thread(() => { a.release(first); done.countDown() })
    a.synchronized {
      release.start()
      done.await(300, java.util.concurrent.TimeUnit.MILLISECONDS) shouldBe false
    }
    done.await(5, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
    a.lease() shouldBe Some(first)

  "ExchangePort" should "be the port above the node's" in:
    ExchangePort.of(21900) shouldBe 21901
    ExchangePort.EnvVar shouldBe "QOD_EXCHANGE_PORT"
