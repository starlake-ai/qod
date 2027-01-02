package ai.starlake.quack.ondemand.exports

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.Instant

class ExportDestinationRulesSpec extends AnyFlatSpec with Matchers:
  import ExportDestinationRules.*

  private val limits = Limits(
    allowedEndpoints = List("http://127.0.0.1:9000"),
    maxBytes = 536870912L,
    maxLinkSec = 3600,
    managedBucket = Some("qod-managed"),
    publicAddress = Some("https://qod.example.com")
  )

  /** A new destination's: nothing was stored before it. */
  private def validate(in: Input, limits: Limits) =
    ExportDestinationRules.validate(in, limits, signedInBefore = false)

  private def in(
      name: String = "Finance",
      location: String = "s3://exports/finance",
      endpoint: Option[String] = None,
      maxBytes: Option[Long] = None,
      linkSeconds: Option[Int] = None
  ) = Input(name, location, "AKIAEXAMPLE", "s3cr3t", None, endpoint, None, maxBytes, linkSeconds)

  private def destinationOf(a: Accepted) = ExportDestination(
    id = ExportDestination.newId(),
    tenantId = "acme",
    name = a.name,
    location = a.location,
    endpoint = a.endpoint,
    region = a.region,
    urlStyle = a.urlStyle,
    accessKeyId = a.accessKeyId,
    secretAccessKey = a.secretAccessKey,
    maxBytes = a.maxBytes,
    linkSeconds = a.linkSeconds,
    signedInLinks = a.signedInLinks,
    createdAt = 1L,
    updatedAt = 1L,
    createdBy = None
  )

  "validate" should "normalize the name and the folder, with 900 s links by default" in {
    val a = validate(in(), limits).toOption.get
    (a.name, a.location, a.linkSeconds, a.maxBytes) shouldBe
      ("finance", "s3://exports/finance/", 900, None)
  }

  it should "refuse a bucket's root, a glob, a dot segment and an alias" in
    List(
      "s3://exports/",
      "s3://exports",
      "s3://exports/a*/",
      "s3://exports/a/../b/",
      "https://exports/a/",
      "s3://Exports/a/",
      "s3://exports-s3alias/a/"
    ).foreach(l =>
      validate(in(location = l), limits).left.map(_._1) shouldBe Left("invalid_location")
    )

  it should "refuse a folder too long for an export's key to fit under it" in {
    // The longest key: the folder, the most a user's folder takes, and the file's name.
    def keyUnder(folder: String): String =
      val a = validate(in(location = s"s3://exports/$folder/"), limits).toOption.get
      val d = destinationOf(a)
      ExportNaming
        .location(d, "u" * 2000, Instant.EPOCH, ExportJob.newId(), ExportFormat.Parquet)
        .stripPrefix("s3://exports/")
    def bytes(s: String) = s.getBytes("UTF-8").length
    bytes(keyUnder("x")) should be < 1024
    // S3 counts bytes: two per letter here.
    val longest = "é" * ((1024 - bytes(keyUnder("x")) + 1) / 2)
    bytes(keyUnder(longest)) should (be <= 1024 and be >= 1023)
    val refused = validate(in(location = s"s3://exports/${longest}é/"), limits)
    refused.left.map(_._1) shouldBe Left("invalid_location")
    refused.left.toOption.get._2 should include("bytes")
  }

  it should "refuse the managed storage bucket" in {
    validate(in(location = "s3://qod-managed/exports/"), limits).left.map(_._1) shouldBe
      Left("managed_bucket")
  }

  it should "refuse an endpoint the operator does not list" in {
    validate(in(endpoint = Some("http://10.0.0.5:9000")), limits).left.map(_._1) shouldBe
      Left("endpoint_not_allowed")
    validate(in(endpoint = Some("http://127.0.0.1:9000")), limits).isRight shouldBe true
  }

  "notAllowed" should "hold back a destination the operator would refuse by now" in {
    val a = validate(in(endpoint = Some("http://127.0.0.1:9000")), limits).toOption.get
    val d = destinationOf(a)
    notAllowed(d, limits) shouldBe None
    // AWS's own endpoint needs no listing.
    notAllowed(d.copy(endpoint = None), limits.copy(allowedEndpoints = Nil)) shouldBe None
    notAllowed(d, limits.copy(allowedEndpoints = List("minio.internal:9000"))).getOrElse("") should
      include("QOD_USER_S3_ALLOWED_ENDPOINTS")
    val managed = notAllowed(d, limits.copy(managedBucket = Some("exports")))
    managed.getOrElse("") should include("managed storage bucket")
    managed.getOrElse("") should not include "exports"
  }

  "validate" should "refuse a bad name" in
    List("", "-x", "a b", "a/b", "x" * 64).foreach { n =>
      validate(in(name = n), limits).left.map(_._1) shouldBe Left("invalid_name")
    }

  it should "hold the size and link limits to the manager's" in {
    validate(in(maxBytes = Some(0)), limits).left.map(_._1) shouldBe Left("invalid_max_bytes")
    validate(in(maxBytes = Some(536870913L)), limits).left.map(_._1) shouldBe
      Left("invalid_max_bytes")
    validate(in(maxBytes = Some(1024L)), limits).map(_.maxBytes) shouldBe Right(Some(1024L))
    validate(in(linkSeconds = Some(3601)), limits).left.map(_._1) shouldBe
      Left("invalid_link_seconds")
    validate(in(linkSeconds = Some(0)), limits).map(_.linkSeconds) shouldBe Right(0)
    validate(in(), limits.copy(maxLinkSec = 60)).map(_.linkSeconds) shouldBe Right(60)
  }

  it should "never print the secret" in {
    in().toString should not include "s3cr3t"
    validate(in(), limits).toOption.get.toString should not include "s3cr3t"
  }

  private def signedIn(linkSeconds: Option[Int] = None) =
    in(linkSeconds = linkSeconds).copy(signedInLinks = true)

  "links that need a sign-in" should "take the place of links anyone may use" in {
    for sent <- List(None, Some(0)) do
      validate(signedIn(sent), limits).map(a => (a.signedInLinks, a.linkSeconds)) shouldBe
        Right((true, 0))
    for sent <- List(-1, 1, 900, 3601) do
      validate(signedIn(Some(sent)), limits).left.map(_._1) shouldBe Left("invalid_link_seconds")
    validate(in(), limits).map(a => (a.signedInLinks, a.linkSeconds)) shouldBe Right((false, 900))
  }

  it should "be refused, with the setting to change, while none could be opened" in {
    def refused(l: Limits): String =
      val (code, why) = validate(signedIn(), l).left.toOption.get
      code shouldBe "signed_in_links_unavailable"
      why
    refused(limits.copy(publicAddress = None)) should
      (include("QOD_PUBLIC_BASE_URL") and include("QOD_MGMT_PUBLIC_BASE_URL"))
    refused(limits.copy(maxLinkSec = 0)) should include("QOD_EXPORT_MAX_LINK_SEC")
  }

  // The operator's setting went away since: a change of the size alone is no reason to refuse.
  it should "stay as stored whatever became of the operator's settings" in
    List(limits.copy(publicAddress = None), limits.copy(maxLinkSec = 0)).foreach { l =>
      ownLimits(signedIn().copy(maxBytes = Some(1024L)), l, signedInBefore = true) shouldBe
        Right(OwnLimits(Some(1024L), 0, signedInLinks = true))
    }

  "publicAddress" should "be QOD_PUBLIC_BASE_URL, and the sign-in's own when that one is empty" in {
    val (own, signIn) = ("https://qod.example.com", "https://sso.example.com")
    publicAddress(own, signIn) shouldBe Some(own)
    publicAddress(s" $own/ ", "") shouldBe Some(own)
    publicAddress("  ", s"$signIn/") shouldBe Some(signIn)
    publicAddress("", "http://localhost:20900") shouldBe Some("http://localhost:20900")
    publicAddress("", "") shouldBe None
  }

  it should "be an http(s) URL with a host, or none" in
    List("qod.example.com", "qod.example.com:20900", "/ui", "ftp://qod.example.com", "https://")
      .foreach(bad => publicAddress(bad, "https://sso.example.com") shouldBe None)

  "consoleLink" should "name the export and its tenant" in {
    consoleLink("https://qod.example.com", "exp-1", "acme") shouldBe
      "https://qod.example.com/ui/exports/exp-1?tenant=acme"
    // An id an old manifest brought can hold more than letters and digits.
    consoleLink("https://qod.example.com", "exp-1", "a&b=c") shouldBe
      "https://qod.example.com/ui/exports/exp-1?tenant=a%26b%3Dc"
  }

  "an opened file's link" should "live a minute at most, and less where a limit is lower" in {
    val shareable = destinationOf(validate(in(), limits).toOption.get)
    val signIn    = shareable.copy(linkSeconds = 0, signedInLinks = true)
    openSecondsNow(shareable, limits) shouldBe 60
    openSecondsNow(shareable.copy(linkSeconds = 45), limits) shouldBe 45
    openSecondsNow(shareable.copy(linkSeconds = 0), limits) shouldBe 0
    openSecondsNow(signIn, limits) shouldBe 60
    openSecondsNow(signIn, limits.copy(maxLinkSec = 20)) shouldBe 20
    openSecondsNow(signIn, limits.copy(maxLinkSec = 0)) shouldBe 0
    // Written beside the setting by an older manager: no link anyone may use comes of it.
    linkSecondsNow(signIn.copy(linkSeconds = 900), limits) shouldBe 0
    openSecondsNow(signIn.copy(linkSeconds = 5), limits) shouldBe 60
  }

  "normalizeName" should "read a name as the store keeps it" in {
    List("Finance", "  FINANCE ", "finance", "Fin_Ance-2").foreach { raw =>
      normalizeName(raw) shouldBe ExportDestination.storedName(raw.trim)
    }
    normalizeName("  FINANCE ") shouldBe "finance"
  }
