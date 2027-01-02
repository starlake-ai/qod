package ai.starlake.quack.model

import io.circe.Json

/** The kinds of issuer a tenant can register (Liquibase 0068's CHECK). */
enum WorkloadKind(val wire: String):
  case Aws   extends WorkloadKind("aws")
  case Azure extends WorkloadKind("azure")
  case Gcp   extends WorkloadKind("gcp")
  case Oidc  extends WorkloadKind("oidc")

object WorkloadKind:
  def parse(s: String): Option[WorkloadKind] = values.find(_.wire == s)

/** An issuer a tenant trusts for workload sign-in (Liquibase 0068). `config` holds the kind's own
  * settings ([[WorkloadRules]]); `issuerKey` is what an identity resolves through, unique per
  * tenant, so one identity never reaches two issuers of a tenant; `audience` None means the
  * deployment's (`QOD_WORKLOAD_AUDIENCE`). Times are epoch milliseconds.
  */
final case class WorkloadIssuer(
    id: String,
    tenantId: String,
    name: String,
    kind: WorkloadKind,
    config: Json,
    issuerKey: String,
    audience: Option[String],
    createdAt: Long,
    updatedAt: Long
):
  /** An `aws` issuer's regions, as stored (validated, sorted). */
  def awsRegions: List[String] =
    config.hcursor.downField("regions").as[List[String]].getOrElse(Nil)

  /** An `oidc` issuer's URL, exactly as its tokens carry it (`iss`). */
  def oidcIssuerUrl: String =
    config.hcursor.downField("issuerUrl").as[String].getOrElse("")

  /** The key set an `oidc` issuer's config holds, or None when its keys come from its discovery
    * document.
    */
  def oidcJwks: Option[Json] = config.hcursor.downField("jwks").focus

/** One identity of an issuer, signed in as one user of the issuer's tenant. `subject` is normalized
  * per kind ([[WorkloadRules.subject]]).
  */
final case class WorkloadMapping(
    id: String,
    issuerId: String,
    userId: String,
    subject: String,
    createdAt: Long
)

/** A mapping as listed: its issuer's name and its user's name beside it. */
final case class WorkloadMappingView(mapping: WorkloadMapping, issuerName: String, username: String)
