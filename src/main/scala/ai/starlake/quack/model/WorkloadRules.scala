package ai.starlake.quack.model

import ai.starlake.sql.TooDeep
import com.nimbusds.jose.jwk.{Curve, ECKey, JWK, JWKSet, KeyUse, RSAKey}
import io.circe.{parser, Json}

import java.net.URI
import java.util.Locale
import scala.jdk.CollectionConverters.*
import scala.util.Try

/** The checks every writer of workload issuers and mappings goes through (the supervisor, the
  * manifest importer, the config's presets). A refusal reads `<code>: <text>`; a text quotes only
  * what the caller sent.
  */
object WorkloadRules:
  private val NamePattern     = "[A-Za-z][A-Za-z0-9_-]{0,62}".r
  private val AudiencePattern = "[A-Za-z0-9._:/-]{1,255}".r
  private val RegionPattern   = "[a-z0-9-]{1,32}".r
  val MaxRegions              = 32

  /** A GUID as Microsoft Entra writes it: 8-4-4-4-12 lowercase hex digits. */
  val GuidText       = "[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"
  private val Guid   = GuidText.r
  val AzureKeyPrefix = "azure:"

  /** `raw` trimmed and lowercased when it is a GUID. */
  def guid(raw: String): Option[String] =
    Some(raw.trim.toLowerCase(Locale.ROOT)).filter(Guid.matches)

  /** The issuer key of an `azure` issuer trusting Entra tenant `tid` (a lowercase GUID). */
  def azureIssuerKey(tid: String): String = AzureKeyPrefix + tid

  /** The issuer key of a `gcp` issuer: Google signs every service account's ID tokens with one key
    * set, so a tenant holds at most one.
    */
  val GcpIssuerKey = "gcp"

  // A service account's unique id as Google writes it: decimal digits (21 today), ASCII only.
  private val GcpUniqueId = "[0-9]{1,32}".r

  /** Whether `s`, exactly as given, is a service account's unique id. */
  def isGcpUniqueId(s: String): Boolean = GcpUniqueId.matches(s)

  /** `raw` trimmed when it is a service account's unique id: for an operator's input only, as a
    * signed `sub` is read exactly as signed ([[isGcpUniqueId]]).
    */
  def gcpUniqueId(raw: String): Option[String] = Some(raw.trim).filter(isGcpUniqueId)

  // A role ARN, its path dropped, and the assumed-role ARN STS answers with (which never holds
  // the path). IAM names: up to 64 of [A-Za-z0-9_+=,.@-]; role names are unique ignoring case.
  private val RoleArn =
    """arn:([a-z][a-z-]*):iam::([0-9]{12}):role/(?:[A-Za-z0-9_+=,.@-]+/)*([A-Za-z0-9_+=,.@-]{1,64})""".r
  private val AssumedRoleArn =
    """arn:([a-z][a-z-]*):sts::([0-9]{12}):assumed-role/([A-Za-z0-9_+=,.@-]{1,64})/[^/]+""".r

  def name(raw: String): Either[String, String] =
    val n = raw.trim
    if NamePattern.matches(n) then Right(n)
    else
      Left(
        "invalid_name: an issuer name is 1 to 63 letters, digits, '_' or '-', starting with a letter"
      )

  def kind(raw: String): Either[String, WorkloadKind] =
    WorkloadKind
      .parse(raw.trim.toLowerCase(Locale.ROOT))
      .toRight(
        s"invalid_kind: the kind is one of ${WorkloadKind.values.map(_.wire).mkString(", ")}"
      )

  /** An audience as given; blank is None, the deployment's. */
  def audience(raw: Option[String]): Either[String, Option[String]] =
    raw.map(_.trim).filter(_.nonEmpty) match
      case None                                  => Right(None)
      case Some(a) if AudiencePattern.matches(a) => Right(Some(a))
      case Some(_)                               =>
        Left("invalid_audience: an audience is 1 to 255 letters, digits or . _ : / -")

  /** `config` checked for `kind`: the config to store and the issuer key. */
  def config(kind: WorkloadKind, config: Json): Either[String, (Json, String)] = kind match
    case WorkloadKind.Aws   => awsConfig(config)
    case WorkloadKind.Azure => azureConfig(config)
    case WorkloadKind.Gcp   => gcpConfig(config)
    case WorkloadKind.Oidc  => oidcConfig(config)

  /** An `aws` issuer's config: `{"regions": [...]}` and nothing else, 1 to [[MaxRegions]] regions
    * of one partition. Stored sorted and distinct; the key is `aws:<partition>`.
    */
  def awsConfig(config: Json): Either[String, (Json, String)] =
    val Shape = "invalid_config: an aws issuer's config is {\"regions\": [\"<region>\", ...]}"
    config.asObject match
      case None                                      => Left(Shape)
      case Some(o) if o.keys.toSet != Set("regions") => Left(Shape)
      case Some(o)                                   =>
        o("regions").flatMap(_.asArray).map(_.toList.map(_.asString)) match
          case None                               => Left(Shape)
          case Some(raw) if raw.exists(_.isEmpty) => Left(Shape)
          case Some(raw)                          =>
            val regions = raw.flatten.map(_.trim).distinct.sorted
            if regions.isEmpty || regions.size > MaxRegions then
              Left(s"invalid_config: an aws issuer names 1 to $MaxRegions regions")
            else
              regions.find(r =>
                !RegionPattern.matches(r) || AwsPartitions.forRegion(r).isEmpty
              ) match
                case Some(bad) =>
                  Left(
                    s"invalid_config: '${bad.take(32)}' is not a region of a supported AWS partition"
                  )
                case None =>
                  regions.flatMap(AwsPartitions.forRegion).map(_.id).distinct match
                    case List(partition) =>
                      Right(
                        (
                          Json.obj("regions" -> Json.fromValues(regions.map(Json.fromString))),
                          s"aws:$partition"
                        )
                      )
                    case several =>
                      Left(
                        s"invalid_config: the regions span partitions ${several.mkString(", ")}; " +
                          "register one issuer per partition"
                      )

  /** An `azure` issuer's config: `{"entraTenantId": "<GUID>"}` and nothing else, the directory
    * (tenant) id whose tokens it accepts. Stored lowercase; the key is `azure:<tid>`.
    */
  def azureConfig(config: Json): Either[String, (Json, String)] =
    val Shape =
      "invalid_config: an azure issuer's config is {\"entraTenantId\": \"<directory (tenant) id, " +
        "a GUID>\"}"
    config.asObject match
      case Some(o) if o.keys.toSet == Set("entraTenantId") =>
        o("entraTenantId").flatMap(_.asString).flatMap(guid) match
          case Some(tid) =>
            Right((Json.obj("entraTenantId" -> Json.fromString(tid)), azureIssuerKey(tid)))
          case None => Left(Shape)
      case _ => Left(Shape)

  /** A `gcp` issuer's config: `{}`, as Google's tokens name no project or tenant an issuer could
    * pin; the key is `gcp`.
    */
  def gcpConfig(config: Json): Either[String, (Json, String)] =
    if config.asObject.exists(_.isEmpty) then Right((Json.obj(), GcpIssuerKey))
    else
      Left(
        "invalid_config: a gcp issuer's config is {} (Google signs every service account's ID " +
          "tokens with one key set; the mappings say which accounts sign in)"
      )

  /** The issuer key prefix of an `oidc` issuer; its URL, normalized, follows. */
  val OidcKeyPrefix = "oidc:"

  /** The longest issuer URL (`OidcDiscovery.MaxIssuerUrlChars`). */
  val MaxOidcIssuerUrlChars = 2048

  /** The largest stored key set, printed compact (`BoundedHttp.MaxJwksBytes`). */
  val MaxOidcJwksChars = 50 * 1024

  /** The longest oidc subject. */
  val MaxOidcSubjectChars = 1024

  // Hosts whose tokens another kind verifies, with keys pinned to a fixed URL there.
  private val OtherKindHosts: Map[String, String] = Map(
    "login.microsoftonline.com" -> "azure",
    "sts.windows.net"           -> "azure",
    "accounts.google.com"       -> "gcp"
  )

  private val OidcCurves: Set[Curve] = Set(Curve.P_256, Curve.P_384, Curve.P_521)

  /** The issuer key of an `oidc` issuer at `url`, read exactly as given (a token's `iss` is never
    * trimmed): `oidc:https://<authority, lowercased><path, one trailing '/' dropped>`, so that
    * `https://Host/x/` and `https://host/x` are one issuer of a tenant. The URL is https, with a
    * host and no user info, query or fragment, at most [[MaxOidcIssuerUrlChars]] characters, and
    * not a host whose tokens another kind verifies.
    */
  def oidcIssuerKey(url: String): Either[String, String] =
    val Shape =
      "invalid_config: an oidc issuer URL is https://<host>[:<port>][/<path>], with no user, " +
        s"query or fragment, at most $MaxOidcIssuerUrlChars characters"
    if url.isEmpty || url.length > MaxOidcIssuerUrlChars ||
      url.exists(c => c.isWhitespace || c.isControl)
    then Left(Shape)
    else
      Try(new URI(url)).toOption.filter(u =>
        u.getScheme == "https" && !u.isOpaque && u.getHost != null && u.getRawUserInfo == null &&
          u.getRawQuery == null && u.getRawFragment == null
      ) match
        case None    => Left(Shape)
        case Some(u) =>
          // One trailing '.' names the same host (`accounts.google.com.`); the key keeps it.
          val host = u.getHost.toLowerCase(Locale.ROOT).stripSuffix(".")
          OtherKindHosts.get(host) match
            case Some(other) =>
              Left(
                s"invalid_config: tokens of $host are verified by the $other kind: register an " +
                  s"issuer of that kind"
              )
            case None =>
              val path = Option(u.getRawPath).getOrElse("").stripSuffix("/")
              Right(OidcKeyPrefix + "https://" + u.getRawAuthority.toLowerCase(Locale.ROOT) + path)

  /** An `oidc` issuer's config: `{"issuerUrl": "<https URL>"}`, its keys read from the URL's
    * discovery document, or with `"jwks": {"keys": [...]}`, the issuer's public signing keys (a
    * cluster whose discovery the manager cannot reach). The URL is stored trimmed, exactly as its
    * tokens must carry it; the key is [[oidcIssuerKey]].
    */
  def oidcConfig(config: Json): Either[String, (Json, String)] =
    val Shape =
      "invalid_config: an oidc issuer's config is {\"issuerUrl\": \"https://...\"}, optionally " +
        "with \"jwks\": {\"keys\": [...]}, the issuer's public signing keys"
    config.asObject match
      case Some(o)
          if o.keys.toSet == Set("issuerUrl") || o.keys.toSet == Set("issuerUrl", "jwks") =>
        o("issuerUrl").flatMap(_.asString).map(_.trim) match
          case None      => Left(Shape)
          case Some(url) =>
            for
              key  <- oidcIssuerKey(url)
              jwks <- o("jwks").fold[Either[String, Option[Json]]](Right(None))(j =>
                oidcJwks(j).map(Some(_))
              )
            yield (
              Json.fromFields(
                ("issuerUrl" -> Json.fromString(url)) :: jwks.map("jwks" -> _).toList
              ),
              key
            )
      case _ => Left(Shape)

  /** A stored key set: a JWKS object of 1 or more RSA keys of 2048 bits or more, or EC keys on
    * P-256, P-384 or P-521, public, `use` `sig` or absent, at most [[MaxOidcJwksChars]] printed
    * compact. Stored as Nimbus prints its public keys, so nothing but their public members is kept:
    * the set's other members go, and a key of a type Nimbus does not know is dropped, then the set
    * must still hold one. Printing the set recurses per level, so it runs under [[TooDeep]]: a set
    * nested too deeply is refused, whoever calls.
    */
  def oidcJwks(jwks: Json): Either[String, Json] =
    val Shape =
      "invalid_config: an oidc issuer's jwks is a key set, {\"keys\": [...]}, as kubectl get " +
        "--raw /openid/v1/jwks prints it"
    val NoKey =
      "invalid_config: the oidc issuer's jwks holds no key: give the issuer's public signing " +
        "keys, or leave it out to read them from the issuer's discovery document"
    if !jwks.isObject then Left(Shape)
    else if jwks.hcursor.downField("keys").focus.flatMap(_.asArray).exists(_.isEmpty) then
      Left(NoKey)
    else
      TooDeep.orElse[Either[String, Json]](Left(Shape)) {
        val text = jwks.noSpaces
        if text.length > MaxOidcJwksChars then
          Left(s"invalid_config: an oidc issuer's jwks holds at most $MaxOidcJwksChars characters")
        else
          Try(JWKSet.parse(text)).toOption match
            case None      => Left(Shape)
            case Some(set) =>
              val keys = set.getKeys.asScala.toList
              // Every key of a type Nimbus does not know was dropped: say what a key is.
              if keys.isEmpty then Left(WeakKey)
              else
                keys.iterator.flatMap(oidcKeyRefusal).nextOption() match
                  case Some(why) => Left(why)
                  case None      =>
                    // The keys alone: a parsed set keeps its other members (Nimbus' custom ones).
                    parser
                      .parse(new JWKSet(set.getKeys).toString(true))
                      .left
                      .map(_ => Shape)
      }

  private val WeakKey =
    "invalid_config: a jwks key is an RSA key of 2048 bits or more, or an EC key on P-256, " +
      "P-384 or P-521"

  private def oidcKeyRefusal(key: JWK): Option[String] =
    val strong = key match
      case r: RSAKey => r.size() >= 2048
      case e: ECKey  => OidcCurves(e.getCurve)
      case _         => false
    if !strong then Some(WeakKey)
    else if key.isPrivate then
      Some("invalid_config: the jwks holds a private key: give the public keys only")
    else if Option(key.getKeyUse).exists(_ != KeyUse.SIGNATURE) then
      Some("invalid_config: a jwks key's use is sig, or absent")
    else None

  /** Whether `s`, exactly as signed, can be an oidc subject: 1 to [[MaxOidcSubjectChars]]
    * characters, no control character, no surrounding space (a mapping stores it trimmed).
    */
  def isOidcSubject(s: String): Boolean =
    s.nonEmpty && s.length <= MaxOidcSubjectChars && s == s.trim && !s.exists(_.isControl)

  /** `raw` trimmed when it is an oidc subject: for an operator's input only. */
  def oidcSubject(raw: String): Option[String] = Some(raw.trim).filter(isOidcSubject)

  /** `raw` normalized for an issuer of `kind` keyed `issuerKey`. */
  def subject(kind: WorkloadKind, issuerKey: String, raw: String): Either[String, String] =
    kind match
      case WorkloadKind.Aws   => awsSubject(raw, issuerKey.stripPrefix("aws:"))
      case WorkloadKind.Azure =>
        guid(raw).toRight(
          "invalid_subject: an azure subject is the object (principal) id of a managed identity " +
            "or service principal, a GUID, not an application (client) id (user-assigned: az " +
            "identity show --name <identity> --resource-group <group> --query principalId -o tsv; " +
            "system-assigned, from its resource, for example az vm identity show --name <vm> " +
            "--resource-group <group> --query principalId -o tsv; service principal: az ad sp " +
            "show --id <app id> --query id -o tsv)"
        )
      case WorkloadKind.Gcp =>
        gcpUniqueId(raw).toRight(
          "invalid_subject: a gcp subject is the service account's unique id, its digits, never " +
            "its email (gcloud iam service-accounts describe <email> --format='value(uniqueId)')"
        )
      case WorkloadKind.Oidc =>
        oidcSubject(raw).toRight(
          "invalid_subject: an oidc subject is the token's sub as its issuer writes it, for a " +
            "Kubernetes service account system:serviceaccount:<namespace>:<name>"
        )

  private def awsSubject(raw: String, partition: String): Either[String, String] =
    raw.trim match
      case RoleArn(p, account, role) if p == partition => Right(awsRoleSubject(p, account, role))
      case AssumedRoleArn(p, account, role) if p == partition =>
        Right(awsRoleSubject(p, account, role))
      case RoleArn(_, _, _) | AssumedRoleArn(_, _, _) =>
        Left(s"invalid_subject: the role is not in this issuer's partition ($partition)")
      case _ =>
        Left(
          "invalid_subject: an aws subject is a role ARN, arn:<partition>:iam::<account>:role/<name>"
        )

  /** The stored subject of an AWS role: no path, the name lowercased (IAM role names are unique
    * ignoring case, and STS answers with the name as created).
    */
  def awsRoleSubject(partition: String, account: String, roleName: String): String =
    s"arn:$partition:iam::$account:role/${roleName.toLowerCase(Locale.ROOT)}"

  /** A fresh row id: 32 lowercase hex digits (Liquibase 0068's CHECK). */
  def newId(): String = java.util.UUID.randomUUID().toString.replace("-", "")
