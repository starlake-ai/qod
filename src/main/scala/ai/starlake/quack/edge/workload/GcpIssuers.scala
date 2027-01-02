package ai.starlake.quack.edge.workload

import ai.starlake.quack.model.{WorkloadIssuer, WorkloadKind, WorkloadRules}

/** Google-signed ID tokens (spec section 4): a service account's token for the audience it asked
  * for, from the metadata server (Compute Engine, Cloud Run, Cloud Functions, GKE workload identity
  * with a bound service account), a key file or IAM `generateIdToken`. Google signs every such
  * token with one key set, the only URL the manager fetches for a gcp issuer, whatever a token
  * says.
  */
object GcpIssuers extends JwtKind:
  import JwtKind.text

  val kind: WorkloadKind = WorkloadKind.Gcp

  val soleAudience: Boolean = false

  /** The `iss` Google writes, and the form without a scheme its documentation says a token may
    * carry. Matched exactly.
    */
  val Issuers: Set[String] = Set("https://accounts.google.com", "accounts.google.com")

  /** Google's published signing keys (`jwks_uri` of `https://accounts.google.com`'s discovery). */
  val KeysUrl = "https://www.googleapis.com/oauth2/v3/certs"

  def issuerKeyOf(iss: String): Option[String] =
    Option.when(Issuers(iss))(WorkloadRules.GcpIssuerKey)

  /** Both forms Google writes are its issuer. */
  def issuerMatches(issuer: WorkloadIssuer, iss: String): Boolean = true

  def keysAt(issuer: WorkloadIssuer): KeysAt = KeysAt.Fixed(KeysUrl)

  /** The service account's unique id (`sub`, digits) as the subject, never its email; the caller is
    * the email when the token carries one (the metadata server's `format=full`), else the id. The
    * claim is matched exactly as signed: a JSON string, never trimmed, so neither `" 123\n"` nor
    * the number `123` reads as `123`.
    */
  def caller(issuer: WorkloadIssuer, claims: JwtKind.Signed): Either[String, JwtCaller] =
    text(claims, "sub").filter(WorkloadRules.isGcpUniqueId) match
      case Some(id) => Right(JwtCaller(id, text(claims, "email").getOrElse(id)))
      case None     => Left(WorkloadCategory.MissingClaim)
