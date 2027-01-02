package ai.starlake.quack.edge.quack

import ai.starlake.quack.QuackNativeConfig
import ai.starlake.quack.edge.{BoundedBody, CertGen, ConnectionBudget}
import cats.effect.{IO, Resource}
import cats.effect.unsafe.implicits.global
import com.comcast.ip4s.{Host, Port}
import com.typesafe.scalalogging.LazyLogging
import fs2.io.net.{Network, ReadDeadline, SocketOption}
import fs2.io.net.tls.{TLSContext, TLSParameters}
import org.http4s.{Header, HttpRoutes, MediaType, Request, Response, Status}
import org.http4s.dsl.io.*
import org.http4s.ember.server.EmberServerBuilder
import org.http4s.headers.{`Content-Type`, Connection}
import org.typelevel.ci.CIStringSyntax

import java.io.IOException
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.security.{KeyFactory, KeyStore, PrivateKey}
import java.security.cert.{Certificate, CertificateFactory}
import java.security.spec.PKCS8EncodedKeySpec
import java.time.Instant
import java.util.Base64
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicReference
import javax.net.ssl.SSLException
import scala.concurrent.duration.*

/** The HTTP shell of the native Quack front door: `POST /quack` carries protocol messages, `GET /`
  * and `OPTIONS /quack` answer what a node answers (the Wasm client needs the CORS preamble).
  * Protocol outcomes are always HTTP 200; only an unreadable or oversized body is a 400, a body
  * that misses its deadline is a 408, and chunked framing a 411.
  *
  * A dedicated Ember listener rather than a route on the REST port: the data plane keeps its own
  * port, TLS and lifecycle, as the Flight edge does.
  */
final class QuackFrontDoorServer(
    cfg: QuackNativeConfig,
    // A protocol message and the host it came from, for the audit row of a refused handshake.
    handle: (Array[Byte], Option[String]) => IO[Array[Byte]],
    // Whether a connection id names a live session: decides how much of a message's body is read.
    isLive: String => Boolean,
    sweep: Instant => IO[Unit],
    closeAll: IO[Unit],
    sweepEvery: FiniteDuration = 30.seconds,
    // How long a read on a TLS listener's socket may wait for the client, handshake included.
    tlsReadDeadline: FiniteDuration = QuackFrontDoorServer.TlsReadDeadline
) extends LazyLogging:

  private val wireType = `Content-Type`(new MediaType("application", "vnd.duckdb"))
  private val cors     = Header.Raw(ci"Access-Control-Allow-Origin", "*")

  private val banner =
    "This is a DuckDB Quack RPC endpoint served by Quack on Demand. Use ATTACH 'quack:...' " +
      "(TYPE quack, TOKEN 'tenant=...&pool=...&user=...&password=...') to connect here.\n"

  private def answer(req: Request[IO], body: Array[Byte]): IO[Response[IO]] =
    handle(body, req.remote.map(_.host.toString)).map { bytes =>
      Response[IO](Status.Ok).withEntity(bytes).withContentType(wireType).putHeaders(cors)
    }

  val routes: HttpRoutes[IO] = HttpRoutes.of[IO] {
    case req @ POST -> Root / "quack" =>
      // No credential has been checked, and no DuckDB client sends chunked: see
      // BoundedBody.asksChunked.
      if BoundedBody.asksChunked(req) then
        IO.pure(Response[IO](Status.LengthRequired).putHeaders(Connection.close))
      else
        QuackBodyRead(req, cfg, isLive).flatMap {
          case QuackBodyRead.Outcome.Admitted(body)      => answer(req, body)
          case QuackBodyRead.Outcome.NotAdmitted(prefix) =>
            answer(req, prefix).map(_.putHeaders(Connection.close))
          case QuackBodyRead.Outcome.TooLarge(limit) =>
            BadRequest(s"request body exceeds $limit bytes").map(_.putHeaders(Connection.close))
          case QuackBodyRead.Outcome.TimedOut =>
            IO.pure(Response[IO](Status.RequestTimeout).putHeaders(Connection.close))
        }
    case OPTIONS -> Root / "quack" =>
      IO.pure(
        Response[IO](Status.NoContent).putHeaders(
          cors,
          Header.Raw(ci"Access-Control-Allow-Methods", "GET, POST, OPTIONS"),
          Header.Raw(ci"Access-Control-Allow-Headers", "*")
        )
      )
    case GET -> Root => Ok(banner)
  }

  private def tlsContext: IO[Option[TLSContext[IO]]] =
    if !cfg.tlsEnabled then IO.pure(None)
    else
      IO.blocking {
        CertGen.ensureCertFiles(cfg.tlsCertChain, cfg.tlsPrivateKey)
        PemKeyStore.load(cfg.tlsCertChain, cfg.tlsPrivateKey, QuackFrontDoorServer.StorePass)
      }.flatMap(ks =>
        Network[IO].tlsContext.fromKeyStore(ks, QuackFrontDoorServer.StorePass).map(Some(_))
      )

  /** Every read on a TLS listener's connection is bounded. Ember starts its header and idle
    * timeouts once the TLS handshake is over, and the handshake has none: a connection that never
    * speaks would hold its slot for ever, and `maxConnections` of them would lock every client out
    * with no traffic at all.
    *
    * What it leaves open: the deadline is per read, not over the handshake, so a client that sends
    * one byte just inside it, again and again, keeps its slot (spec section 12). A deadline over
    * the whole handshake would have to lean on fs2 internals, since `TLSContext` is sealed: a
    * listener with TLS on needs a proxy or firewall in front that limits this.
    */
  private def network: Network[IO] =
    if cfg.tlsEnabled then ReadDeadline.network(tlsReadDeadline) else Network[IO]

  /** The listener plus its session sweeper, as one resource. */
  def resource: Resource[IO, org.http4s.server.Server] =
    for
      tls <- Resource.eval(tlsContext)
      base = EmberServerBuilder
        .default[IO](using IO.asyncForIO, network)
        .withHost(Host.fromString(cfg.host).getOrElse(Host.fromString("0.0.0.0").get))
        .withPort(Port.fromInt(cfg.port).getOrElse(Port.fromInt(9494).get))
        .withHttpApp(routes.orNotFound)
        .withMaxConnections(
          ConnectionBudget.slots(
            "The Quack front door",
            "QOD_QUACK_MAX_CONNECTIONS",
            cfg.maxConnections,
            ConnectionBudget.heldBytes(cfg.maxHeaderBytes, cfg.maxConnectBodyBytes, cfg.tlsEnabled)
          )
        )
        .withReceiveBufferSize(BoundedBody.ReadBufferBytes)
        .withAdditionalSocketOptions(
          List(SocketOption.backlog(QuackFrontDoorServer.ListenBacklog))
        )
        .withMaxHeaderSize(cfg.maxHeaderBytes)
        .withMaxHeaderSizeErrorHandler(_ => IO.pure(BoundedBody.headersTooLarge))
        .withShutdownTimeout(1.second)
      built = tls.fold(base)(ctx =>
        base
          .withTLS(ctx, TLSParameters.Default)
          // Ember logs a connection error as an error with its stack. A client needs no credential
          // to cause one: it goes silent or drops. A failed handshake does not come here: Ember
          // warns about it, and logback.xml holds that logger at ERROR.
          .withConnectionErrorHandler {
            case _: TimeoutException =>
              IO(logger.debug("Quack front door: closed a TLS connection that went silent"))
            case e @ (_: SSLException | _: IOException) =>
              // Text, not the exception: an exception argument would put its stack in the event.
              IO(logger.debug(s"Quack front door: a TLS connection failed: ${e.toString}"))
          }
      )
      server <- built.build
      // The clock is read per tick, and `sweep` builds its IO per tick: a sweep constructed once
      // at listener start would only ever see the sessions that existed then.
      tick = IO.sleep(sweepEvery) *> IO.realTimeInstant.flatMap(sweep).attempt.void
      _ <- tick.foreverM.background
    yield server

  private val release = new AtomicReference[Option[IO[Unit]]](None)

  /** Bind the listener and keep it up until [[stop]]. */
  def start(): IO[Unit] =
    resource.allocated.flatMap { case (_, rel) =>
      IO {
        release.set(Some(rel))
        logger.info(
          s"Quack front door listening on ${cfg.host}:${cfg.port} (TLS=${cfg.tlsEnabled}); " +
            s"DuckDB clients: ATTACH 'quack:<host>:${cfg.port}' AS qod (TYPE quack, TOKEN '...')"
        )
      }
    }

  /** Close every client session's node connection, then unbind. Idempotent. */
  def stop(): Unit =
    release.getAndSet(None) match
      case Some(rel) =>
        try (closeAll.attempt.void *> rel).unsafeRunSync()
        catch case t: Throwable => logger.warn(s"Quack front door stop: ${t.getMessage}")
      case None => ()

object QuackFrontDoorServer:
  private val StorePass: Array[Char] = "qod-quack-tls".toCharArray

  /** How many connections may wait to be accepted; the system caps it (`kern.ipc.somaxconn` on
    * macOS, 128; `net.core.somaxconn` on Linux). Java's default is 50, and a DuckDB client fetching
    * a large result on 16 cores opened 53 at once: on macOS 14.5 some failed, and the query with
    * them (#615).
    */
  val ListenBacklog: Int = 1024

  /** Ember's own idle timeout, so the deadline changes nothing for a client in use. */
  val TlsReadDeadline: FiniteDuration = 60.seconds

/** In-memory PKCS12 keystore from a PEM certificate chain and a PKCS8 private key: what fs2's
  * `TLSContext` wants, from the files `CertGen` writes (and what operators supply for the Flight
  * edge). A PKCS1 `RSA PRIVATE KEY` is refused with a conversion hint.
  */
object PemKeyStore:

  def load(certPath: String, keyPath: String, password: Array[Char]): KeyStore =
    val chain = certificates(Files.readString(Path.of(certPath), UTF_8))
    val key   = privateKey(Files.readString(Path.of(keyPath), UTF_8))
    val ks    = KeyStore.getInstance("PKCS12")
    ks.load(null, null)
    ks.setKeyEntry("qod", key, password, chain)
    ks

  private def pemBlocks(pem: String, header: String): List[Array[Byte]] =
    val marker = s"-----BEGIN $header-----"
    val end    = s"-----END $header-----"
    pem
      .split(java.util.regex.Pattern.quote(marker))
      .toList
      .drop(1)
      .map(_.split(java.util.regex.Pattern.quote(end)).head)
      .map(b64 => Base64.getMimeDecoder.decode(b64.replaceAll("\\s", "")))

  private def certificates(pem: String): Array[Certificate] =
    val cf    = CertificateFactory.getInstance("X.509")
    val certs = pemBlocks(pem, "CERTIFICATE").map(der =>
      cf.generateCertificate(new java.io.ByteArrayInputStream(der))
    )
    if certs.isEmpty then
      throw new IllegalArgumentException("no CERTIFICATE block in the PEM chain")
    else certs.toArray

  private def privateKey(pem: String): PrivateKey =
    pemBlocks(pem, "PRIVATE KEY").headOption match
      case None =>
        if pem.contains("RSA PRIVATE KEY") then
          throw new IllegalArgumentException(
            "the private key is PKCS1 (RSA PRIVATE KEY); convert it with " +
              "`openssl pkcs8 -topk8 -nocrypt -in key.pem -out key-pkcs8.pem`"
          )
        else throw new IllegalArgumentException("no PRIVATE KEY block in the key PEM")
      case Some(der) =>
        val spec = new PKCS8EncodedKeySpec(der)
        List("RSA", "EC", "EdDSA").iterator
          .map(alg => scala.util.Try(KeyFactory.getInstance(alg).generatePrivate(spec)))
          .collectFirst { case scala.util.Success(k) => k }
          .getOrElse(throw new IllegalArgumentException("unsupported private key algorithm"))
