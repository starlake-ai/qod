package ai.starlake.quack.edge.adapter

import cats.effect.unsafe.implicits.global
import com.sun.net.httpserver.{HttpExchange, HttpServer}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.net.{InetSocketAddress, URI}
import java.net.http.HttpClient
import java.util.concurrent.{CountDownLatch, Executors, TimeUnit, TimeoutException}
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.duration.*

/** `JdkHttpTransport.send` (plan E, decisions 10 and 28): a body sent as a head and a slice of a
  * blob, never joined in memory, and a request that ends when its caller is cancelled, so a kill
  * never waits for a node that does not answer. Against a local HTTP server, no node.
  */
class JdkHttpTransportSendSpec extends AnyFlatSpec with Matchers:

  private val transport = new QuackProtocol.JdkHttpTransport(HttpClient.newHttpClient())

  private def serving(handle: HttpExchange => Unit)(test: URI => Unit): Unit =
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext("/", e => handle(e))
    server.setExecutor(Executors.newCachedThreadPool())
    server.start()
    try test(URI.create(s"http://127.0.0.1:${server.getAddress.getPort}/quack"))
    finally server.stop(0)

  private def answer(e: HttpExchange, status: Int, body: Array[Byte]): Unit =
    e.sendResponseHeaders(status, body.length.toLong)
    e.getResponseBody.write(body)
    e.close()

  "send" should "post the head and the blob's slice as one body" in:
    val got = new AtomicReference[Array[Byte]]()
    serving { e =>
      got.set(e.getRequestBody.readAllBytes())
      answer(e, 200, Array[Byte](7, 8))
    } { uri =>
      transport
        .send(uri, Array[Byte](1, 2), Array[Byte](9, 9, 3, 4, 5), 2)
        .unsafeRunSync()
        .toSeq shouldBe
        Seq[Byte](7, 8)
      got.get().toSeq shouldBe Seq[Byte](1, 2, 3, 4, 5)
    }

  it should "end the request when its caller is cancelled, whatever the node does" in:
    val release = new CountDownLatch(1)
    serving { e =>
      release.await(30, TimeUnit.SECONDS)
      e.close()
    } { uri =>
      val started = System.nanoTime()
      val out     = transport
        .send(uri, Array[Byte](1), Array.emptyByteArray, 0)
        .timeout(1.second)
        .attempt
        .unsafeRunSync()
      val took = (System.nanoTime() - started).nanos
      release.countDown()
      out.left.toOption.get shouldBe a[TimeoutException]
      took should be < 5.seconds
    }

  it should "read a 5xx as Transient and a 4xx as Permanent, as post does" in:
    serving(e =>
      answer(e, if e.getRequestURI.getPath.endsWith("5") then 503 else 400, Array.emptyByteArray)
    ) { uri =>
      val five = URI.create(uri.toString + "5")
      transport
        .send(five, Array[Byte](1), Array.emptyByteArray, 0)
        .attempt
        .unsafeRunSync()
        .left
        .toOption
        .get shouldBe
        a[QuackWireError.Transient]
      transport
        .send(uri, Array[Byte](1), Array.emptyByteArray, 0)
        .attempt
        .unsafeRunSync()
        .left
        .toOption
        .get shouldBe
        a[QuackWireError.Permanent]
    }
