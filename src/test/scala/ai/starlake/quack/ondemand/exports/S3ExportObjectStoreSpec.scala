package ai.starlake.quack.ondemand.exports

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.{BeforeAndAfterAll, Tag}
import software.amazon.awssdk.awscore.exception.AwsErrorDetails
import software.amazon.awssdk.services.s3.model.S3Exception

import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.net.{InetAddress, ServerSocket, URI}
import scala.concurrent.duration.*

/** The tests tagged [[S3ExportObjectStoreSpec.Weed]] run against a real SeaweedFS store and cancel
  * without one; the others need no store.
  */
class S3ExportObjectStoreSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll:
  import S3ExportObjectStoreSpec.Weed

  private var weed: WeedStore.Running = null

  override def beforeAll(): Unit =
    if WeedStore.bin.isDefined then
      weed = WeedStore.start()
      weed.createBucket("exports")

  override def afterAll(): Unit = if weed != null then weed.stop()

  override def withFixture(test: NoArgTest): org.scalatest.Outcome =
    if test.tags.contains(Weed.name) && WeedStore.bin.isEmpty then
      org.scalatest.Canceled("no weed: set QOD_DEMO_WEED_BIN or put one on PATH")
    else super.withFixture(test)

  /** A bound no look here reaches. */
  private val Look = 30.seconds

  private def bytes(n: Int, fill: Char) = Array.fill(n)(fill.toByte)

  /** A destination on AWS itself: no endpoint, virtual-hosted, keys that are never used. */
  private def onAws(region: Option[String]) =
    ExportDestination(
      id = ExportDestination.newId(),
      tenantId = "acme",
      name = "aws",
      location = "s3://exports/a/",
      endpoint = None,
      region = region,
      urlStyle = None,
      accessKeyId = "AKIDEXAMPLE",
      secretAccessKey = "spec-secret-never-sent",
      maxBytes = None,
      linkSeconds = 900,
      signedInLinks = false,
      createdAt = 0L,
      updatedAt = 0L,
      createdBy = None
    )

  /** A destination on a store of this host that is not there. */
  private val missing =
    onAws(None).copy(endpoint = Some("http://127.0.0.1:1"), urlStyle = Some("path"))

  "S3ExportObjectStore" should "publish an upload of two parts, readable through its link" taggedAs Weed in {
    val s = new S3ExportObjectStore(weed.destination("exports", "a/"))
    try
      val key = "a/x.csv"
      val id  = s.start(key).toOption.get
      val p1  = s.part(key, id, 1, bytes(5 * 1024 * 1024, 'a'), 5 * 1024 * 1024).toOption.get
      val p2  = s.part(key, id, 2, bytes(10, 'b'), 3).toOption.get
      weed.keys("exports", "a/") shouldBe Nil
      s.complete(key, id, List(p1, p2)) shouldBe Right(())
      weed.keys("exports", "a/") shouldBe List(key)
      weed.uploads("exports", "a/") shouldBe Nil
      val link = s.link(key, 60)
      link should include("X-Amz-Expires=60")
      URI.create(link).getPath should endWith("/exports/a/x.csv")
      val got = HttpClient
        .newHttpClient()
        .send(
          HttpRequest.newBuilder(URI.create(link)).build(),
          HttpResponse.BodyHandlers.ofByteArray()
        )
      got.statusCode() shouldBe 200
      got.body().length shouldBe 5 * 1024 * 1024 + 3
      got.body().takeRight(3).map(_.toChar).mkString shouldBe "bbb"
      // A browser saves the file under its name instead of showing it.
      got.headers().firstValue("Content-Disposition").orElse("") shouldBe
        "attachment; filename=\"x.csv\""
    finally s.close()
  }

  it should "tell whether an object is there" taggedAs Weed in {
    val s   = new S3ExportObjectStore(weed.destination("exports", "f/"))
    val bad = new S3ExportObjectStore(weed.destination("exports", "f/", secret = "wrong-secret"))
    try
      val key = "f/x.csv"
      s.exists(key, Look) shouldBe Right(false)
      val id = s.start(key).toOption.get
      val p  = s.part(key, id, 1, bytes(10, 'a'), 10).toOption.get
      // An upload that is not completed is no object.
      s.exists(key, Look) shouldBe Right(false)
      s.complete(key, id, List(p)) shouldBe Right(())
      s.exists(key, Look) shouldBe Right(true)
      s.exists("f/x", Look) shouldBe Right(false)
      weed.remove("exports", key)
      s.exists(key, Look) shouldBe Right(false)
      // Keys the store refuses learn nothing of either.
      bad.exists(key, Look) shouldBe Left(StoreFailure(Some(403), transient = false))
      bad.exists("f/x", Look) shouldBe Left(StoreFailure(Some(403), transient = false))
    finally
      s.close()
      bad.close()
  }

  it should "end a look at the bound it is given, with its thread, on a store that never answers" in {
    val silent = new ServerSocket(0, 50, InetAddress.getLoopbackAddress)
    val s      = new S3ExportObjectStore(
      onAws(None).copy(
        endpoint = Some(s"http://127.0.0.1:${silent.getLocalPort}"),
        urlStyle = Some("path")
      )
    )
    try
      val began = System.nanoTime()
      val r     = s.exists("a/x.csv", 1.second)
      val took  = (System.nanoTime() - began).nanos
      // The client ends its own call by an interrupt, which is not left on the thread.
      val stillSet = Thread.interrupted()
      r shouldBe Left(StoreFailure(None, transient = true))
      took should (be >= 900.millis and be < 10.seconds)
      stillSet shouldBe false
    finally
      s.close()
      silent.close()
  }

  it should "leave no upload after an abort" taggedAs Weed in {
    val s = new S3ExportObjectStore(weed.destination("exports", "b/"))
    try
      val id = s.start("b/y.csv").toOption.get
      s.part("b/y.csv", id, 1, bytes(10, 'a'), 10).isRight shouldBe true
      weed.uploads("exports", "b/") shouldBe List(id)
      s.abort("b/y.csv", id) shouldBe Right(())
      weed.uploads("exports", "b/") shouldBe Nil
      weed.keys("exports", "b/") shouldBe Nil
    finally s.close()
  }

  /** `s`, reading the store through `seen` with an upload's key and id right before its abort. */
  private def beforeAbort(s: ExportObjectStore)(seen: (String, String) => Unit) =
    new ExportObjectStore:
      def start(key: String): Either[StoreFailure, String] = s.start(key)
      def part(
          key: String,
          uploadId: String,
          number: Int,
          bytes: Array[Byte],
          length: Int
      ): Either[StoreFailure, UploadedPart] = s.part(key, uploadId, number, bytes, length)
      def complete(
          key: String,
          uploadId: String,
          parts: List[UploadedPart]
      ): Either[StoreFailure, Unit] = s.complete(key, uploadId, parts)
      def abort(key: String, uploadId: String): Either[StoreFailure, Unit] =
        seen(key, uploadId)
        s.abort(key, uploadId)
      def exists(key: String, within: FiniteDuration): Either[StoreFailure, Boolean] =
        s.exists(key, within)
      def link(key: String, seconds: Int): String = s.link(key, seconds)
      def close(): Unit                           = s.close()

  it should "prove good keys, leaving nothing, and answer a refusal with its status only" taggedAs Weed in {
    val good = new S3ExportObjectStore(weed.destination("exports", "c/"))
    val bad  = new S3ExportObjectStore(weed.destination("exports", "c/", secret = "wrong-secret"))
    try
      var before = Option.empty[(String, String, List[String], List[(Int, Long)])]
      val probed = ExportObjectStore.probe(
        beforeAbort(good) { (key, id) =>
          before = Some((key, id, weed.uploads("exports", "c/"), weed.parts("exports", key, id)))
        },
        "c/"
      )
      probed shouldBe Right(())
      val (key, id, open, parts) = before.getOrElse(fail("the probe sent no abort"))
      key should startWith("c/.qod-probe-")
      // Before the abort the upload is open and holds the one part of one byte.
      open shouldBe List(id)
      parts shouldBe List((1, 1L))
      weed.uploads("exports", "c/") shouldBe Nil
      weed.keys("exports", "c/") shouldBe Nil
      val refused = ExportObjectStore.probe(bad, "c/")
      refused shouldBe Left(StoreFailure(Some(403), transient = false))
      refused.left.map(_.text) shouldBe Left("the object store answered HTTP 403")
      weed.uploads("exports", "c/") shouldBe Nil
    finally
      good.close()
      bad.close()
  }

  it should "call a missing store transient" in {
    val s = new S3ExportObjectStore(missing)
    try s.start("a/z.csv").left.map(_.transient) shouldBe Left(true)
    finally s.close()
  }

  it should "answer an interrupted call as not transient, the thread still interrupted" in {
    val s = new S3ExportObjectStore(missing)
    try
      Thread.currentThread().interrupt()
      val r        = s.start("a/z.csv")
      val stillSet = Thread.interrupted()
      r.left.map(_.transient) shouldBe Left(false)
      stillSet shouldBe true
    finally
      Thread.interrupted()
      s.close()
  }

  it should "sign a link for AWS's own endpoint whatever the environment names" in {
    val property = "aws.endpointUrl"
    val before   = Option(System.getProperty(property))
    System.setProperty(property, "http://127.0.0.1:1")
    try
      val us = new S3ExportObjectStore(onAws(None))
      val cn = new S3ExportObjectStore(onAws(Some("cn-north-1")))
      try
        val usLink = URI.create(us.link("a/x.csv", 60))
        usLink.getScheme shouldBe "https"
        usLink.getHost should startWith("exports.s3.")
        usLink.getHost should endWith(".amazonaws.com")
        usLink.getPath shouldBe "/a/x.csv"
        val cnLink = URI.create(cn.link("a/x.csv", 60))
        cnLink.getHost should startWith("exports.s3.")
        cnLink.getHost should endWith(".amazonaws.com.cn")
      finally
        us.close()
        cn.close()
    finally before.fold(System.clearProperty(property))(System.setProperty(property, _))
  }

  private def refusal(status: Int, code: Option[String]) =
    val b = S3Exception.builder().statusCode(status).message("spec-store-message")
    S3ExportObjectStore.failureOf(
      code.fold(b)(c => b.awsErrorDetails(AwsErrorDetails.builder().errorCode(c).build())).build()
    )

  it should "read a store's answer by its status and error code" in {
    refusal(503, Some("ServiceUnavailable")) shouldBe StoreFailure(Some(503), transient = true)
    refusal(429, None) shouldBe StoreFailure(Some(429), transient = true)
    refusal(400, Some("SlowDown")) shouldBe StoreFailure(Some(400), transient = true)
    refusal(400, Some("RequestTimeout")) shouldBe StoreFailure(Some(400), transient = true)
    refusal(403, Some("AccessDenied")) shouldBe StoreFailure(Some(403), transient = false)
    refusal(403, Some("AccessDenied")).text shouldBe "the object store answered HTTP 403"
    refusal(0, None) shouldBe StoreFailure(None, transient = true)
    refusal(200, Some("InternalError")) shouldBe StoreFailure(None, transient = true)
    refusal(200, Some("AccessDenied")) shouldBe StoreFailure(None, transient = false)
    refusal(200, Some("InternalError")).text shouldBe "the object store did not answer"
  }

  it should "read an endpoint as UserS3CredentialRules stores it" in {
    S3ExportObjectStore.endpointUri("host:9000") shouldBe URI.create("https://host:9000")
    S3ExportObjectStore.endpointUri("http://h:9000") shouldBe URI.create("http://h:9000")
    S3ExportObjectStore.endpointUri("https://h") shouldBe URI.create("https://h")
  }

object S3ExportObjectStoreSpec:
  object Weed extends Tag("ai.starlake.quack.ondemand.exports.Weed")
