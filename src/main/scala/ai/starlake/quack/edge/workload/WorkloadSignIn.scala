package ai.starlake.quack.edge.workload

import ai.starlake.quack.edge.BoundedHttp
import ai.starlake.quack.edge.config.WorkloadIdentityConfig
import ai.starlake.quack.model.{WorkloadIssuer, WorkloadKind, WorkloadMapping}
import ai.starlake.quack.ondemand.state.RbacUser
import ai.starlake.quack.ondemand.telemetry.{HandshakeAudit, WorkloadAudit}
import com.typesafe.scalalogging.LazyLogging

import java.util.concurrent.ConcurrentHashMap

/** A verified workload: its issuer, the stored subject, the caller as its cloud named it, and the
  * mapping and user it signs in as.
  */
final case class WorkloadIdentity(
    issuer: WorkloadIssuer,
    subject: String,
    caller: String,
    mapping: WorkloadMapping,
    user: RbacUser
)

/** Why a sign-in did not happen. A `Request` refusal names what the request lacks; a `Credential`
  * one is answered with [[WorkloadSignIn.Refused]] alone, its category logged at DEBUG;
  * `Unavailable` is the cloud's outage, retryable.
  */
enum WorkloadRefusal:
  case Request(message: String, auditReason: String)
  case Credential(category: String)
  case Unavailable(message: String)

/** What `POST /api/tenant/workload/check` answers: a category when the proof would not sign in, and
  * whatever the check learned on the way.
  */
final case class WorkloadCheck(
    category: Option[String],
    issuer: Option[String],
    subject: Option[String],
    caller: Option[String],
    user: Option[String],
    mappingId: Option[String]
):
  def ok: Boolean = category.isEmpty

/** Workload sign-in on the Flight SQL edge (spec section 6): the request first (on, TLS, no
  * superuser, a tenant and a pool), then the proof (AWS or JWT), then the tenant's issuer for it,
  * an effective audience, then the cloud (STS, or the issuer's published keys), then the mapping to
  * a user of the issuer's tenant. The pool gate is the caller's (EdgeHandshake), as for every
  * credential: it also refuses a disabled user. Nothing here logs or answers the proof.
  */
final class WorkloadSignIn(
    config: WorkloadIdentityConfig,
    directory: WorkloadDirectory,
    aws: AwsWorkloadVerifier,
    jwt: JwtWorkloadVerifier,
    tlsEnabled: Boolean,
    audit: WorkloadAudit
) extends LazyLogging:
  import WorkloadSignIn.*

  private val warnedNoAudience = ConcurrentHashMap.newKeySet[String]()

  def signIn(
      proof: String,
      tenantHdr: Option[String],
      poolHdr: Option[String],
      superuser: Boolean
  ): Either[WorkloadRefusal, (WorkloadIdentity, String)] =
    val tenant = tenantHdr.map(_.trim).filter(_.nonEmpty)
    val pool   = poolHdr.map(_.trim).filter(_.nonEmpty)
    if !config.enabled then
      Left(WorkloadRefusal.Request(DisabledMessage, HandshakeAudit.InvalidCredentials))
    else if !tlsEnabled then
      Left(WorkloadRefusal.Request(NeedsTls, HandshakeAudit.InvalidCredentials))
    else if superuser then
      Left(WorkloadRefusal.Request(NotForSuperusers, HandshakeAudit.InvalidCredentials))
    else if tenant.isEmpty then
      Left(WorkloadRefusal.Request(NoTenant, HandshakeAudit.UnknownTarget))
    else if pool.isEmpty then Left(WorkloadRefusal.Request(NoPool, HandshakeAudit.UnknownTarget))
    else
      resolve(tenant.get, proof) match
        case Right(id)                                     => Right((id, pool.get))
        case Left(Failure.Unavailable(category, cause, _)) =>
          logUnavailable(category, "workload identity", cause)
          Left(WorkloadRefusal.Unavailable(UnavailableMessage))
        case Left(Failure.Refused(category, issuer, _, _)) =>
          logger.debug(
            s"workload identity: refused ($category) for tenant '${shown(tenant.get)}'" +
              issuer.fold("")(i => s", issuer '$i'")
          )
          Left(WorkloadRefusal.Credential(category))

  /** What a tenant admin's dry run of `proof` for tenant `tenant` learns; no session opens. */
  def check(tenant: String, proof: String): WorkloadCheck =
    val bare = proof.trim.stripPrefix("Bearer ").trim
    if !config.enabled then
      WorkloadCheck(Some(WorkloadCategory.Disabled), None, None, None, None, None)
    else
      resolve(tenant.trim, bare) match
        case Left(Failure.Refused(category, issuer, subject, caller)) =>
          WorkloadCheck(Some(category), issuer, subject, caller, None, None)
        case Left(Failure.Unavailable(category, cause, issuer)) =>
          logUnavailable(category, "workload identity check", cause)
          WorkloadCheck(Some(category), Some(issuer), None, None, None, None)
        case Right(id) =>
          WorkloadCheck(
            Option.when(!id.user.enabled)(WorkloadCategory.UserDisabled),
            Some(id.issuer.name),
            Some(id.subject),
            Some(id.caller),
            Some(id.user.username),
            Some(id.mapping.id)
          )

  /** Whether an open session's mapping still exists and still names its user. */
  def stillMaps(mappingId: String, userId: String): Boolean =
    directory.mappingLive(mappingId, userId)

  /** The audit row of a session `id` opened on `pool`. */
  def opened(edge: String, id: WorkloadIdentity, pool: String, client: Option[String]): Unit =
    audit.opened(
      edge,
      id.issuer.tenantId,
      pool,
      id.user.username,
      id.issuer.kind.wire,
      id.issuer.name,
      id.subject,
      id.caller,
      client
    )

  /** An outage at WARN with its cause, except two at DEBUG: a full exchange pool
    * ([[BoundedHttp.Busy]]), the cheapest answer an anonymous caller can ask for, so a WARN for
    * each would be a log flood; and an issuer's keys not fetched, which the key retriever already
    * logged with its cause (at most twice per issuer per 30 s, Nimbus' refetch limit). The cause
    * never holds the proof.
    */
  private def logUnavailable(category: String, what: String, cause: String): Unit =
    val line = s"$what: the cloud did not answer: $cause"
    if cause == BoundedHttp.Busy || category == WorkloadCategory.KeysUnavailable then
      logger.debug(line)
    else logger.warn(line)

  /** The issuer's own audience, else the deployment's; a blank one is none. */
  private def effectiveAudience(issuer: WorkloadIssuer): Option[String] =
    val audience =
      issuer.audience.map(_.trim).filter(_.nonEmpty).orElse(config.deploymentAudience)
    if audience.isEmpty && warnedNoAudience.add(issuer.id) then
      logger.warn(
        s"workload identity: issuer '${issuer.name}' of tenant '${issuer.tenantId}' has no " +
          "audience and the deployment sets none (QOD_WORKLOAD_AUDIENCE): every sign-in through " +
          "it is refused until one is set"
      )
    audience

  private def refused(category: String, issuer: Option[WorkloadIssuer] = None): Failure =
    Failure.Refused(category, issuer.map(_.name), None, None)

  private def resolve(tenant: String, proof: String): Either[Failure, WorkloadIdentity] =
    if proof.startsWith(AwsWorkloadVerifier.Prefix) then resolveAws(tenant, proof)
    else if proof.startsWith(JwtWorkloadVerifier.Prefix) then resolveJwt(tenant, proof)
    else Left(refused(WorkloadCategory.MalformedProof))

  private def resolveAws(tenant: String, proof: String): Either[Failure, WorkloadIdentity] =
    for
      p      <- aws.readProof(proof).left.map(refused(_))
      tid    <- directory.tenantId(tenant).toRight(refused(WorkloadCategory.UnknownIssuer))
      issuer <- directory
        .issuers(tid)
        .find(i =>
          i.tenantId == tid && i.kind == WorkloadKind.Aws &&
            i.issuerKey == s"aws:${p.partition.id}"
        )
        .toRight(refused(WorkloadCategory.UnknownIssuer))
      // The issuer's own regions only: readProof admits any region a partition's pattern holds
      // (us-zz-9), which would become an STS host name to look up. An issuer whose config
      // cannot be read lists none, so it accepts none.
      _ <- Either.cond(
        issuer.awsRegions.contains(p.region),
        (),
        refused(WorkloadCategory.RegionNotAllowed, Some(issuer))
      )
      audience <- effectiveAudience(issuer)
        .toRight(refused(WorkloadCategory.NoAudience, Some(issuer)))
      caller <- aws.verify(p, audience).left.map {
        case AwsFailure.Refused(category)  => refused(category, Some(issuer))
        case AwsFailure.Unavailable(cause) =>
          Failure.Unavailable(WorkloadCategory.StsUnavailable, cause, issuer.name)
      }
      id <- mapped(tid, issuer, caller.subject, caller.callerArn)
    yield id

  /** A JWT proof: its issuer named by its unverified `iss` (no key fetched for a tenant with no
    * such issuer), then the signature, time, audience and kind claims ([[JwtWorkloadVerifier]]).
    */
  private def resolveJwt(tenant: String, proof: String): Either[Failure, WorkloadIdentity] =
    for
      p      <- jwt.readProof(proof).left.map(refused(_))
      tid    <- directory.tenantId(tenant).toRight(refused(WorkloadCategory.UnknownIssuer))
      issuer <- directory
        .issuers(tid)
        .find(i => i.tenantId == tid && i.kind == p.kind.kind && i.issuerKey == p.issuerKey)
        .toRight(refused(WorkloadCategory.UnknownIssuer))
      audience <- effectiveAudience(issuer)
        .toRight(refused(WorkloadCategory.NoAudience, Some(issuer)))
      caller <- jwt.verify(p, issuer, audience).left.map {
        case JwtFailure.Refused(category)  => refused(category, Some(issuer))
        case JwtFailure.Unavailable(cause) =>
          Failure.Unavailable(WorkloadCategory.KeysUnavailable, cause, issuer.name)
      }
      id <- mapped(tid, issuer, caller.subject, caller.caller)
    yield id

  /** The mapping of `subject` under `issuer`, to a user of the issuer's own tenant `tid`: the
    * schema does not hold a mapping to another tenant's user, so one to such a user or to a
    * tenant-less row (superuser, staff) is none.
    */
  private def mapped(
      tid: String,
      issuer: WorkloadIssuer,
      subject: String,
      caller: String
  ): Either[Failure, WorkloadIdentity] =
    val unmapped =
      Failure.Refused(WorkloadCategory.NoMapping, Some(issuer.name), Some(subject), Some(caller))
    for
      mapping <- directory.mapping(issuer.id, subject).toRight(unmapped)
      user    <- directory.user(mapping.userId).filter(_.tenant.contains(tid)).toRight(unmapped)
    yield WorkloadIdentity(issuer, subject, caller, mapping, user)

object WorkloadSignIn:
  /** Every workload proof starts so; the kind follows (`aws_`, `jwt_`). */
  val ProofPrefix = "qod_wi_v1_"

  val Refused            = "invalid, expired or unmapped workload identity proof"
  val DisabledMessage    = "workload identity sign-in is turned off on this server"
  val NeedsTls           = "workload identity sign-in needs Flight SQL over TLS"
  val NotForSuperusers   = "workload identity signs in tenant users only: drop the superuser header"
  val NoTenant           = "no tenant named: send the tenant header"
  val NoPool             = "no pool named: send the pool header"
  val UnavailableMessage = "the workload identity proof could not be verified right now; retry"

  enum Failure:
    case Refused(
        category: String,
        issuer: Option[String],
        subject: Option[String],
        caller: Option[String]
    )

    /** The cloud did not answer; `category` is `sts_unavailable` or `keys_unavailable`, and
      * `issuer` the name of the issuer found before the cloud was asked.
      */
    case Unavailable(category: String, cause: String, issuer: String)

  /** The most characters of a client's header a log line quotes. */
  private val MaxShownChars = 256

  /** `text` as a log line quotes it: cut, its control characters shown as `?`, so a header cannot
    * write a line of its own.
    */
  private def shown(text: String): String =
    text.take(MaxShownChars).map(c => if c.isControl then '?' else c)
