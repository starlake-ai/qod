package ai.starlake.quack.ondemand.exports

import software.amazon.awssdk.auth.credentials.{AwsBasicCredentials, StaticCredentialsProvider}
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.s3.S3Client
import software.amazon.awssdk.services.s3.model.{
  CreateBucketRequest,
  DeleteObjectRequest,
  ListMultipartUploadsRequest,
  ListObjectsV2Request,
  ListPartsRequest
}

import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.net.{InetAddress, ServerSocket, URI}
import java.nio.file.{Files, Path, Paths}
import java.time.Duration
import java.util.concurrent.TimeUnit
import scala.annotation.tailrec
import scala.jdk.CollectionConverters.*
import scala.util.Try
import scala.util.control.NonFatal

/** A SeaweedFS S3 store on loopback for the specs that need a real one (the export specs,
  * `DemoS3Spec`): `QOD_DEMO_WEED_BIN`, else `weed` on PATH. Specs cancel without it
  * ([[WeedStore.bin]] is None); a cancel is not a pass.
  *
  * Every port is a free loopback port, `-ip` and `-ip.bind` keep it off the LAN, the `=0` flags
  * turn off the listeners that would take fixed ports, and `-logdir` keeps its logs in its own
  * folder, as `qod_cli.demo_s3.weed_command` does. It is stopped with a hard kill, as weed can take
  * many seconds to honor SIGTERM.
  */
object WeedStore:
  val Key    = "weed-spec-key"
  val Secret = "weed-spec-secret-value-0123456789"

  lazy val bin: Option[String] =
    sys.env
      .get("QOD_DEMO_WEED_BIN")
      .filter(_.trim.nonEmpty)
      .orElse(
        sys.env
          .getOrElse("PATH", "")
          .split(java.io.File.pathSeparator)
          .map(d => Paths.get(d, "weed"))
          .find(Files.isExecutable)
          .map(_.toString)
      )

  /** Probed on loopback: on macOS a wildcard bind can succeed while a loopback socket holds the
    * port.
    */
  private def freePorts(n: Int): List[Int] =
    val sockets = List.fill(n)(new ServerSocket(0, 50, InetAddress.getLoopbackAddress))
    try sockets.map(_.getLocalPort)
    finally sockets.foreach(_.close())

  private def delete(dir: Path): Unit =
    Try {
      val tree = Files.walk(dir)
      try tree.sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.deleteIfExists(p))
      finally tree.close()
    }

  private def kill(proc: Process, dir: Path): Unit =
    try
      proc.destroyForcibly()
      proc.waitFor(10, TimeUnit.SECONDS)
    finally delete(dir)

  final class Running(proc: Process, dir: Path, val port: Int):
    def endpoint: String = s"http://127.0.0.1:$port"

    /** A path-style client with the store's keys. The caller closes it. */
    def client(): S3Client =
      S3Client
        .builder()
        .region(Region.US_EAST_1)
        .credentialsProvider(
          StaticCredentialsProvider.create(AwsBasicCredentials.create(Key, Secret))
        )
        .forcePathStyle(true)
        .endpointOverride(URI.create(endpoint))
        .build()

    def createBucket(bucket: String): Unit =
      val c = client()
      try c.createBucket(CreateBucketRequest.builder().bucket(bucket).build())
      finally c.close()

    def keys(bucket: String, prefix: String): List[String] =
      val c = client()
      try
        c.listObjectsV2(ListObjectsV2Request.builder().bucket(bucket).prefix(prefix).build())
          .contents()
          .asScala
          .map(_.key())
          .toList
      finally c.close()

    def remove(bucket: String, key: String): Unit =
      val c = client()
      try
        c.deleteObject(DeleteObjectRequest.builder().bucket(bucket).key(key).build())
        ()
      finally c.close()

    /** The ids of the multipart uploads under `prefix` that are neither completed nor aborted: an
      * unfinished upload is never listed as an object, so only this shows whether one was aborted.
      */
    def uploads(bucket: String, prefix: String): List[String] =
      val c = client()
      try
        c.listMultipartUploads(
          ListMultipartUploadsRequest.builder().bucket(bucket).prefix(prefix).build()
        ).uploads()
          .asScala
          .map(_.uploadId())
          .toList
      finally c.close()

    /** The parts an unfinished upload holds: each one's number and size. */
    def parts(bucket: String, key: String, uploadId: String): List[(Int, Long)] =
      val c = client()
      try
        c.listParts(
          ListPartsRequest.builder().bucket(bucket).key(key).uploadId(uploadId).build()
        ).parts()
          .asScala
          .map(p => (p.partNumber().intValue, p.size().longValue))
          .toList
      finally c.close()

    def destination(bucket: String, folder: String, secret: String = Secret): ExportDestination =
      ExportDestination(
        id = ExportDestination.newId(),
        tenantId = "acme",
        name = "spec",
        location = s"s3://$bucket/$folder",
        endpoint = Some(endpoint),
        region = Some("us-east-1"),
        urlStyle = Some("path"),
        accessKeyId = Key,
        secretAccessKey = secret,
        maxBytes = None,
        linkSeconds = 900,
        signedInLinks = false,
        createdAt = 0L,
        updatedAt = 0L,
        createdBy = None
      )

    def stop(): Unit = kill(proc, dir)

  /** `autoCreateBuckets` is SeaweedFS's default for an admin identity, unlike AWS: a store started
    * with it creates a bucket on the first write. Off by default, so a missing bucket stays
    * missing.
    */
  def start(autoCreateBuckets: Boolean = false): Running =
    val dir                        = Files.createTempDirectory("qod-weed-spec")
    val (s3, proc): (Int, Process) =
      try
        Files.createDirectories(dir.resolve("data"))
        Files.createDirectories(dir.resolve("logs"))
        Files.writeString(
          dir.resolve("s3.json"),
          s"""{"identities":[{"name":"spec","credentials":[{"accessKey":"$Key","secretKey":"$Secret"}],
             |"actions":["Admin","Read","Write","List","Tagging"]}]}""".stripMargin
        )
        val List(s3, s3g, m, mg, v, vg, f, fg) = freePorts(8): @unchecked
        val proc                               = new ProcessBuilder(
          bin.getOrElse(throw new IllegalStateException("no weed binary")),
          s"-logdir=${dir.resolve("logs")}",
          "server",
          s"-dir=${dir.resolve("data")}",
          "-ip=127.0.0.1",
          "-ip.bind=127.0.0.1",
          s"-master.port=$m",
          s"-master.port.grpc=$mg",
          s"-volume.port=$v",
          s"-volume.port.grpc=$vg",
          s"-filer.port=$f",
          s"-filer.port.grpc=$fg",
          "-s3",
          s"-s3.port=$s3",
          s"-s3.port.grpc=$s3g",
          s"-s3.config=${dir.resolve("s3.json")}",
          "-s3.port.iceberg=0",
          "-s3.port.lance=0",
          s"-s3.autoCreateBucket=$autoCreateBuckets",
          "-master.volumeSizeLimitMB=1024"
        ).redirectErrorStream(true).redirectOutput(dir.resolve("logs/weed.out").toFile).start()
        (s3, proc)
      catch
        case NonFatal(e) =>
          delete(dir)
          throw e
    val ready =
      try
        val http    = HttpClient.newHttpClient()
        val request = HttpRequest
          .newBuilder(URI.create(s"http://127.0.0.1:$s3/"))
          .timeout(Duration.ofSeconds(2))
          .build()
        val deadline = System.nanoTime() + 60L * 1000 * 1000 * 1000
        @tailrec
        def poll(): Boolean =
          if !proc.isAlive || System.nanoTime() >= deadline then false
          else if Try(
              http.send(request, HttpResponse.BodyHandlers.discarding()).statusCode()
            ).toOption
              .contains(403)
          then true
          else
            Thread.sleep(100)
            poll()
        poll()
      catch
        case e: Throwable =>
          kill(proc, dir)
          throw e
    if !ready then
      kill(proc, dir)
      throw new IllegalStateException("weed did not answer within 60 s")
    new Running(proc, dir, s3)
