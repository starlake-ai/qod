package ai.starlake.quack.edge.workload

import ai.starlake.quack.model.{WorkloadIssuer, WorkloadKind, WorkloadRules}

/** Microsoft Entra access tokens (spec section 4): a managed identity's or a service principal's
  * token for the resource app the issuer's audience names. Both token versions sign with the keys
  * of the tenant's v2 key set, the only URL the manager fetches for an issuer, whatever a token
  * says.
  */
object AzureIssuers extends JwtKind:
  import JwtKind.text

  val kind: WorkloadKind = WorkloadKind.Azure

  val soleAudience: Boolean = false

  private val Host = "https://login.microsoftonline.com"
  private val V2   = s"https://login\\.microsoftonline\\.com/(${WorkloadRules.GuidText})/v2\\.0".r
  private val V1   = s"https://sts\\.windows\\.net/(${WorkloadRules.GuidText})/".r

  def v2Issuer(tid: String): String = s"$Host/$tid/v2.0"
  def v1Issuer(tid: String): String = s"https://sts.windows.net/$tid/"

  def issuerKeyOf(iss: String): Option[String] = iss match
    case V2(tid) => Some(WorkloadRules.azureIssuerKey(tid))
    case V1(tid) => Some(WorkloadRules.azureIssuerKey(tid))
    case _       => None

  /** The Entra tenant id an azure issuer trusts, from its key. */
  def tenantOf(issuer: WorkloadIssuer): String =
    issuer.issuerKey.stripPrefix(WorkloadRules.AzureKeyPrefix)

  /** The key pins the Entra tenant; both token versions name it. */
  def issuerMatches(issuer: WorkloadIssuer, iss: String): Boolean = true

  def keysAt(issuer: WorkloadIssuer): KeysAt =
    KeysAt.Fixed(s"$Host/${tenantOf(issuer)}/discovery/v2.0/keys")

  /** The object id (`oid`) as the subject, once the token's tenant (`tid`) is the issuer's; the
    * caller is the client application (`azp` in v2, `appid` in v1), else the object id.
    */
  def caller(issuer: WorkloadIssuer, claims: JwtKind.Signed): Either[String, JwtCaller] =
    (text(claims, "tid"), text(claims, "oid").flatMap(WorkloadRules.guid)) match
      case (Some(tid), Some(oid)) =>
        if !WorkloadRules.guid(tid).contains(tenantOf(issuer)) then
          Left(WorkloadCategory.TenantMismatch)
        else Right(JwtCaller(oid, text(claims, "azp").orElse(text(claims, "appid")).getOrElse(oid)))
      case _ => Left(WorkloadCategory.MissingClaim)
