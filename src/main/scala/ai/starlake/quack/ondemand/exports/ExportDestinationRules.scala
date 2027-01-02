package ai.starlake.quack.ondemand.exports

import ai.starlake.quack.model.{FederatedSecret, UserS3CredentialRules}

import java.net.{URI, URLEncoder}
import java.nio.charset.StandardCharsets
import scala.util.Try

/** What a tenant's export destination may be (issue 495, decision 6), checked on every write.
  * Location, keys, region, URL style and the endpoint allowlist are a user S3 credential's rules
  * ([[UserS3CredentialRules]]); a destination is also never a bucket's root, never QoD's managed
  * storage bucket, and its limits stay within the manager's. Whether it lies in a database's data
  * folder needs the live data paths: the service checks that. No refusal quotes a key.
  */
object ExportDestinationRules:

  val DefaultLinkSeconds: Int = 900

  /** The longest an opened file's link lives: enough to start a download, not to hand it on. */
  val OpenSeconds: Int = 60

  /** Why no signed-in link can be opened under `QOD_EXPORT_MAX_LINK_SEC=0`. */
  val NoSignedUrl: String =
    "a download needs a link that lives up to 60 seconds, and the operator allows none: " +
      "QOD_EXPORT_MAX_LINK_SEC is 0"

  private val NoAddress =
    "a link needs the manager's public address: the operator sets QOD_PUBLIC_BASE_URL, or " +
      "QOD_MGMT_PUBLIC_BASE_URL, to the http(s):// address where users open the console"

  private val NameRe = "^[a-z0-9][a-z0-9_-]{0,62}$".r

  private val LocationRefusal =
    "invalid_location" -> ("a destination is s3://<bucket>/<folder>/: a lowercase bucket, whole " +
      "path segments, no empty, '.' or '..' segment, and no '%', '?', '#', '\\' or glob character")

  /** The longest folder under which every key an export can make fits the 1024 bytes S3 takes. */
  private val MaxFolderBytes = 1024 - ExportNaming.MaxKeyUnderFolder

  private def utf8Length(s: String): Int = s.getBytes(StandardCharsets.UTF_8).length

  final case class Input(
      name: String,
      location: String,
      accessKeyId: String,
      secretAccessKey: String,
      region: Option[String] = None,
      endpoint: Option[String] = None,
      urlStyle: Option[String] = None,
      maxBytes: Option[Long] = None,
      linkSeconds: Option[Int] = None,
      signedInLinks: Boolean = false
  ):
    override def toString: String =
      s"Input(name=$name,location=$location,accessKeyId=$accessKeyId," +
        s"secretAccessKey=${FederatedSecret.RedactedMarker},region=$region,endpoint=$endpoint," +
        s"urlStyle=$urlStyle,maxBytes=$maxBytes,linkSeconds=$linkSeconds," +
        s"signedInLinks=$signedInLinks)"

  final case class Accepted(
      name: String,
      location: String,
      accessKeyId: String,
      secretAccessKey: String,
      region: Option[String],
      endpoint: Option[String],
      urlStyle: Option[String],
      maxBytes: Option[Long],
      linkSeconds: Int,
      signedInLinks: Boolean
  ):
    override def toString: String =
      s"Accepted(name=$name,location=$location,accessKeyId=$accessKeyId," +
        s"secretAccessKey=${FederatedSecret.RedactedMarker},region=$region,endpoint=$endpoint," +
        s"urlStyle=$urlStyle,maxBytes=$maxBytes,linkSeconds=$linkSeconds," +
        s"signedInLinks=$signedInLinks)"

  /** The manager's side: `QOD_USER_S3_ALLOWED_ENDPOINTS` (normalized), `QOD_EXPORT_MAX_BYTES`,
    * `QOD_EXPORT_MAX_LINK_SEC`, the managed storage bucket when managed storage is on, and
    * [[publicAddress]].
    */
  final case class Limits(
      allowedEndpoints: List[String],
      maxBytes: Long,
      maxLinkSec: Int,
      managedBucket: Option[String],
      publicAddress: Option[String]
  )

  /** Where users open the console, as a signed-in link names it: `QOD_PUBLIC_BASE_URL`, or
    * `QOD_MGMT_PUBLIC_BASE_URL` when that one is empty, without a last `/`. None when neither is
    * set, or when the one that counts is no `http(s)://` URL with a host.
    */
  def publicAddress(publicBaseUrl: String, managementBaseUrl: String): Option[String] =
    List(publicBaseUrl, managementBaseUrl)
      .map(_.trim.stripSuffix("/"))
      .find(_.nonEmpty)
      .filter { address =>
        Try(new URI(address)).toOption.exists { u =>
          u.getHost != null &&
          Option(u.getScheme).exists(s => s.equalsIgnoreCase("https") || s.equalsIgnoreCase("http"))
        }
      }

  /** The address of a signed-in link, or why none can be given now, with the setting to change. */
  def signedInAddress(limits: Limits): Either[String, String] =
    if limits.maxLinkSec == 0 then Left(NoSignedUrl) else limits.publicAddress.toRight(NoAddress)

  /** The console's page of an export. It names the tenant, whose own sign-in the page starts. */
  def consoleLink(address: String, exportId: String, tenant: String): String =
    s"$address/ui/exports/$exportId?tenant=${URLEncoder.encode(tenant, StandardCharsets.UTF_8)}"

  /** A destination name as a request carries it, read as the store keeps it: trimmed, then
    * [[ExportDestination.storedName]], the one lowercasing rule, so an insert and a lookup by name
    * never read one name two ways.
    */
  def normalizeName(raw: String): String = ExportDestination.storedName(raw.trim)

  /** [[normalizeName]] of `raw`, or None when no destination can hold that name. */
  def nameOf(raw: String): Option[String] = Some(normalizeName(raw)).filter(NameRe.matches)

  def bucketOf(location: String): String = location.stripPrefix("s3://").takeWhile(_ != '/')

  /** `in` as stored, or why it may not be a destination. `signedInBefore`: whether the stored one
    * gives signed-in links already, false for a new one ([[ownLimits]]).
    */
  def validate(
      in: Input,
      limits: Limits,
      signedInBefore: Boolean
  ): Either[(String, String), Accepted] =
    val name = normalizeName(in.name)
    for
      _ <- Either.cond(
        NameRe.matches(name),
        (),
        "invalid_name" -> ("a destination name is 1 to 63 lowercase letters, digits, '_' or " +
          "'-', starting with a letter or a digit")
      )
      s3 <- UserS3CredentialRules
        .validate(
          UserS3CredentialRules.Input(
            in.location,
            in.accessKeyId,
            in.secretAccessKey,
            None,
            in.region,
            in.endpoint,
            in.urlStyle
          ),
          limits.allowedEndpoints
        )
        .left
        .map((code, msg) => if code == "invalid_scope" then LocationRefusal else (code, msg))
      _ <- Either.cond(
        s3.scope.stripPrefix("s3://").count(_ == '/') >= 2,
        (),
        "invalid_location" -> ("a destination is a folder of a bucket, never the bucket's root: " +
          "s3://<bucket>/<folder>/")
      )
      _ <- Either.cond(
        utf8Length(s3.scope.stripPrefix("s3://").dropWhile(_ != '/').drop(1)) <= MaxFolderBytes,
        (),
        "invalid_location" -> (s"a destination's folder holds at most $MaxFolderBytes bytes: " +
          "with an export's own folder and file name, S3 takes no longer key")
      )
      _ <- Either.cond(
        !inManagedBucket(s3.scope, limits),
        (),
        "managed_bucket" -> "a destination never lies in QoD's managed storage bucket"
      )
      own <- ownLimits(in, limits, signedInBefore)
    yield Accepted(
      name,
      s3.scope,
      s3.accessKeyId,
      s3.secretAccessKey,
      s3.region,
      s3.endpoint,
      s3.urlStyle,
      own.maxBytes,
      own.linkSeconds,
      own.signedInLinks
    )

  private def inManagedBucket(location: String, limits: Limits): Boolean =
    limits.managedBucket.contains(bucketOf(location))

  /** Why `d`, accepted once, is not used now: the operator allows its endpoint no more, or its
    * bucket is QoD's managed one by now. Both settings are read at boot, so this holds until the
    * manager restarts. `d` stays stored, and works again under settings that allow it.
    */
  def notAllowed(d: ExportDestination, limits: Limits): Option[String] =
    if d.endpoint.exists(!limits.allowedEndpoints.contains(_)) then
      Some(
        "the operator no longer allows the destination's endpoint (QOD_USER_S3_ALLOWED_ENDPOINTS)"
      )
    else
      Option.when(inManagedBucket(d.location, limits))(
        "the destination lies in QoD's managed storage bucket"
      )

  /** The largest file an export may write to `d` now: its own limit, or the manager's when lower.
    */
  def maxBytesNow(d: ExportDestination, limits: Limits): Long =
    d.maxBytes.fold(limits.maxBytes)(math.min(_, limits.maxBytes))

  /** How long a link that anyone may use lives now, for a file of `d`: 0 for none, as when its
    * links need a sign-in, whatever life an older manager stored beside that.
    */
  def linkSecondsNow(d: ExportDestination, limits: Limits): Int =
    if d.signedInLinks then 0 else math.min(d.linkSeconds, limits.maxLinkSec)

  /** How long the link lives that an owner opens a file of `d` with now, 0 for none. */
  def openSecondsNow(d: ExportDestination, limits: Limits): Int =
    math.min(
      OpenSeconds,
      if d.signedInLinks then limits.maxLinkSec else linkSecondsNow(d, limits)
    )

  /** A destination's own limits: its files' size (None: the manager's), the life of the links that
    * anyone may use, and whether its links need a sign-in instead.
    */
  final case class OwnLimits(maxBytes: Option[Long], linkSeconds: Int, signedInLinks: Boolean)

  /** `in`'s own limits, within the manager's: the part of [[validate]] that a change of nothing
    * else is held to. Links that need a sign-in store no life beside them. They are refused while
    * the manager could not give one, but not to a destination that has them already: the operator's
    * setting may have gone away since, and that is no fault of this change.
    */
  def ownLimits(
      in: Input,
      limits: Limits,
      signedInBefore: Boolean
  ): Either[(String, String), OwnLimits] =
    for
      maxBytes <- in.maxBytes match
        case Some(b) if b < 1 || b > limits.maxBytes =>
          Left(
            "invalid_max_bytes" -> s"maxBytes is 1 to ${limits.maxBytes} (QOD_EXPORT_MAX_BYTES)"
          )
        case other => Right(other)
      link <-
        if in.signedInLinks then noLifeBeside(in, limits, signedInBefore)
        else
          in.linkSeconds.getOrElse(math.min(DefaultLinkSeconds, limits.maxLinkSec)) match
            case s if s < 0 || s > limits.maxLinkSec =>
              Left(
                "invalid_link_seconds" -> (s"linkSeconds is 0 (no links) to ${limits.maxLinkSec} " +
                  "(QOD_EXPORT_MAX_LINK_SEC)")
              )
            case s => Right(s)
    yield OwnLimits(maxBytes, link, in.signedInLinks)

  private def noLifeBeside(
      in: Input,
      limits: Limits,
      signedInBefore: Boolean
  ): Either[(String, String), Int] =
    if in.linkSeconds.exists(_ != 0) then
      Left(
        "invalid_link_seconds" -> ("a destination gives links that anyone may use, or links that " +
          "need the owner's sign-in, never both: send linkSeconds 0, or signedInLinks false")
      )
    else if signedInBefore then Right(0)
    else signedInAddress(limits).left.map("signed_in_links_unavailable" -> _).map(_ => 0)

  /** Whether `in` names the place and the key id that `d` holds, as stored or in another spelling
    * that [[validate]] stores alike. It checks no rule: what `d` holds may be refused by now.
    */
  def keepsPlace(in: Input, d: ExportDestination): Boolean =
    def sent(v: Option[String]) = v.map(_.trim).filter(_.nonEmpty)
    def sameLocation            = in.location == d.location ||
      UserS3CredentialRules.normalizeScope(in.location).contains(d.location)
    def sameEndpoint = sent(in.endpoint) match
      case None    => d.endpoint.isEmpty
      case Some(e) =>
        d.endpoint.exists(held =>
          e == held || UserS3CredentialRules.normalizeEndpoint(e).contains(held)
        )
    sameLocation && sameEndpoint && sent(in.region) == d.region &&
    sent(in.urlStyle) == d.urlStyle && in.accessKeyId.trim == d.accessKeyId
