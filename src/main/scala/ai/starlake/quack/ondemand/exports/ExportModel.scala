package ai.starlake.quack.ondemand.exports

import ai.starlake.quack.model.FederatedSecret

import java.time.format.DateTimeFormatter
import java.time.{Instant, ZoneOffset}
import java.util.{Locale, UUID}

/** A tenant's export destination (issue 495, decisions 5 and 6): an object-store folder
  * `s3://<bucket>/<prefix>/` and the keys QoD writes there with. The secret is write-only: no
  * answer carries it, and `toString` hides it.
  */
final case class ExportDestination(
    id: String,
    tenantId: String,
    name: String,
    location: String,
    endpoint: Option[String],
    region: Option[String],
    urlStyle: Option[String],
    accessKeyId: String,
    secretAccessKey: String,
    maxBytes: Option[Long],
    linkSeconds: Int,
    /** Whether its links lead to the console, for the user who ran the export alone, in place of
      * links that anyone may use. `linkSeconds` counts for nothing while it holds.
      */
    signedInLinks: Boolean,
    createdAt: Long,
    updatedAt: Long,
    createdBy: Option[String]
):
  /** The bucket of [[location]]. */
  def bucket: String = location.stripPrefix("s3://").takeWhile(_ != '/')

  /** The key prefix of [[location]], ending in `/`. */
  def prefix: String = location.stripPrefix("s3://").dropWhile(_ != '/').drop(1)

  override def toString: String =
    s"ExportDestination(id=$id,tenantId=$tenantId,name=$name,location=$location," +
      s"endpoint=$endpoint,region=$region,urlStyle=$urlStyle,accessKeyId=$accessKeyId," +
      s"secretAccessKey=${FederatedSecret.RedactedMarker},maxBytes=$maxBytes," +
      s"linkSeconds=$linkSeconds,signedInLinks=$signedInLinks,createdAt=$createdAt," +
      s"updatedAt=$updatedAt,createdBy=$createdBy)"

object ExportDestination:
  /** At most this many destinations per tenant (decision 5). */
  val MaxPerTenant: Int = 16

  def newId(): String = UUID.randomUUID().toString.replace("-", "")

  /** A destination's name as stored. Names are stored lowercase, and the table refuses any other,
    * so every store lowercases a name before each insert and each lookup by name.
    */
  def storedName(name: String): String = name.toLowerCase(Locale.ROOT)

enum ExportFormat(val wire: String, val extension: String):
  case Csv     extends ExportFormat("csv", "csv")
  case Parquet extends ExportFormat("parquet", "parquet")

object ExportFormat:
  def parse(s: String): Option[ExportFormat] =
    values.find(_.wire == s.trim.toLowerCase(Locale.ROOT))

enum ExportStatus(val wire: String):
  case Running   extends ExportStatus("running")
  case Succeeded extends ExportStatus("succeeded")
  case Failed    extends ExportStatus("failed")
  case Cancelled extends ExportStatus("cancelled")
  case Killed    extends ExportStatus("killed")

object ExportStatus:
  def parse(s: String): ExportStatus =
    values.find(_.wire == s).getOrElse(throw new IllegalStateException(s"export status $s"))

/** One export (decision 1). `location` is the object's `s3://` URL, fixed when the job is created,
  * so every try writes the same name and nothing is overwritten. `sqlCut` says that `sql` is only
  * the start of the statement and that `error` is left out, as a listing carries a job whose
  * statement is long ([[ExportJob.listed]]).
  */
final case class ExportJob(
    id: String,
    tenantId: String,
    userId: String,
    username: String,
    patId: Option[String],
    destinationId: Option[String],
    destinationName: String,
    tenantDb: String,
    pool: String,
    sql: String,
    format: ExportFormat,
    spreadsheet: Boolean,
    status: ExportStatus,
    tries: Int,
    location: String,
    uploadId: Option[String],
    rowCount: Option[Long],
    byteCount: Option[Long],
    errorCode: Option[String],
    error: Option[String],
    cancelRequested: Boolean,
    createdAt: Long,
    heartbeatAt: Long,
    finishedAt: Option[Long],
    sqlCut: Boolean = false
):
  /** The object key of [[location]] in its bucket. */
  def key: String = location.stripPrefix("s3://").dropWhile(_ != '/').drop(1)

object ExportJob:
  /** How much of its statement a listed job carries, in characters (code points, which is what
    * Postgres counts).
    */
  val ListedSqlChars: Int = 500

  private val IdRe = "^exp-[0-9a-f]{32}$".r

  def newId(): String = "exp-" + UUID.randomUUID().toString.replace("-", "")

  def isId(id: String): Boolean = IdRe.matches(id)

  /** The first [[ListedSqlChars]] characters of `sql`, for an answer that also carries `error`, or
    * None when the statement goes whole: it holds no more than that, or there is an error.
    *
    * An answer never carries an error's text beside a cut statement: the managed bucket's mask
    * (`ManagedBucketMask`) judges the locations of an error against the statement beside it, so it
    * needs the whole of that statement.
    */
  def cutSql(sql: String, error: Option[String]): Option[String] =
    Option.when(error.isEmpty && sql.codePointCount(0, sql.length) > ListedSqlChars)(
      sql.take(sql.offsetByCodePoints(0, ListedSqlChars))
    )

  /** `j` as a listing carries it: the start of its statement, so that a page of jobs never holds a
    * page of whole statements, and then no error text ([[cutSql]]). `errorCode` stays.
    */
  def listed(j: ExportJob): ExportJob =
    cutSql(j.sql, error = None).fold(j)(s => j.copy(sql = s, sqlCut = true, error = None))

/** How a job ended, as its row records it. */
final case class ExportOutcome(
    status: ExportStatus,
    rowCount: Option[Long],
    byteCount: Option[Long],
    errorCode: Option[String],
    error: Option[String]
)

object ExportOutcome:
  /** The most characters of its error that a job's row keeps. */
  val MaxError: Int = 2000

  def published(rows: Long, bytes: Long): ExportOutcome =
    ExportOutcome(ExportStatus.Succeeded, Some(rows), Some(bytes), None, None)

  def failed(code: String, message: String): ExportOutcome =
    ExportOutcome(ExportStatus.Failed, None, None, Some(code), Some(message.take(MaxError)))

  val Cancelled: ExportOutcome = ExportOutcome(
    ExportStatus.Cancelled,
    None,
    None,
    Some("cancelled"),
    Some("the export was cancelled; nothing was published")
  )

  val Killed: ExportOutcome = ExportOutcome(
    ExportStatus.Killed,
    None,
    None,
    Some("killed"),
    Some("the export's statement was killed; nothing was published")
  )

  val ManagerStopped: ExportOutcome =
    failed("manager_stopped", "the manager stopped while the export ran; nothing was published")

  /** What the sweep writes on a job whose replica stopped answering ([[ExportStore.reapSilent]]).
    */
  val ReplicaLost: ExportOutcome =
    failed(ExportStore.ReplicaLost, ExportStore.ReplicaLostText)

/** Object names (decision 8): `<prefix><user>/<UTC time>-<id8>.<extension>`. The caller never
  * chooses the key. A user name keeps ASCII letters, digits, `.`, `_`, `@` and `-`; anything else
  * reads `_`, a name that would read as `.` or `..` is `_`, and a longer one than `MaxUserSegment`
  * is cut: a user name has no limit of its own, and a key has.
  */
object ExportNaming:
  private val Stamp =
    DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC)

  private val MaxUserSegment = 255

  /** The most characters, ASCII all of them, that a key holds after its destination's folder. */
  val MaxKeyUnderFolder: Int =
    MaxUserSegment + "/20260101T000000Z-01234567.".length +
      ExportFormat.values.map(_.extension.length).max

  def userSegment(username: String): String =
    val kept = username.take(MaxUserSegment).map { c =>
      if (c < 128 && c.isLetterOrDigit) || "._@-".indexOf(c) >= 0 then c else '_'
    }
    if kept.isEmpty || kept == "." || kept == ".." then "_" else kept

  def location(
      d: ExportDestination,
      username: String,
      at: Instant,
      jobId: String,
      format: ExportFormat
  ): String =
    s"s3://${d.bucket}/${d.prefix}${userSegment(username)}/${Stamp.format(at)}-" +
      s"${jobId.stripPrefix("exp-").take(8)}.${format.extension}"
