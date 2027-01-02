package ai.starlake.quack.edge.workload

import ai.starlake.quack.model.{WorkloadIssuer, WorkloadKind, WorkloadRules}

/** Tokens of an OpenID Connect issuer a tenant names by its URL (spec section 4), Kubernetes
  * service accounts first: a projected token (`serviceAccountToken`, its audience the deployment's)
  * whose `iss` is the cluster's issuer URL and whose `sub` is
  * `system:serviceaccount:<namespace>:<name>`. Its keys come from the issuer's discovery document,
  * or from the issuer's config when the manager cannot reach that document. Offered a token's `iss`
  * after the kinds whose issuers are fixed: [[WorkloadRules.oidcIssuerKey]] refuses their hosts.
  */
object OidcIssuers extends JwtKind:
  import JwtKind.text

  val kind: WorkloadKind = WorkloadKind.Oidc

  /** An oidc issuer mints a token for as many audiences as it is asked (`kubectl create token` with
    * `--audience` repeated).
    */
  val soleAudience: Boolean = true

  def issuerKeyOf(iss: String): Option[String] = WorkloadRules.oidcIssuerKey(iss).toOption

  /** The key reads the host's case and a trailing '/' as one issuer; a token's `iss` is the URL
    * exactly (RFC 7519 compares it as a string).
    */
  def issuerMatches(issuer: WorkloadIssuer, iss: String): Boolean = iss == issuer.oidcIssuerUrl

  def keysAt(issuer: WorkloadIssuer): KeysAt =
    issuer.oidcJwks.fold(KeysAt.Discovered(issuer.oidcIssuerUrl))(KeysAt.Inline(_))

  /** `sub` exactly as signed, the subject and the caller both. */
  def caller(issuer: WorkloadIssuer, claims: JwtKind.Signed): Either[String, JwtCaller] =
    text(claims, "sub").filter(WorkloadRules.isOidcSubject) match
      case Some(sub) => Right(JwtCaller(sub, sub))
      case None      => Left(WorkloadCategory.MissingClaim)
