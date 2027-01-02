package ai.starlake.quack.edge.config

import ai.starlake.quack.config.ConfigField
import pureconfig.*

import scala.annotation.meta.field

case class DatabaseAuthConfig(
    @field @ConfigField(
      envVar = "QOD_AUTH_DB_ENABLED",
      description = "Enable database (bcrypt) authentication for the FlightSQL edge."
    )
    enabled: Boolean,
    @field @ConfigField(
      envVar = "QOD_AUTH_DB_JDBC_URL",
      description = "JDBC URL for the auth-lookup database."
    )
    jdbcUrl: String,
    @field @ConfigField(
      envVar = "QOD_AUTH_DB_USER",
      description = "Username for the auth-lookup JDBC connection."
    )
    username: String,
    @field @ConfigField(
      envVar = "QOD_AUTH_DB_PASSWORD",
      description = "Password for the auth-lookup JDBC connection.",
      sensitive = true
    )
    password: String,
    @field @ConfigField(
      envVar = "QOD_AUTH_DB_SYSTEM_QUERY",
      description =
        "SQL template for AuthScope.System (empty tenant / superuser=true). MUST return the four mandatory columns (password_hash, kind, enabled, must_change_password) and accepts one ? placeholder for username; matches WHERE tenant IS NULL."
    )
    systemQuery: String,
    @field @ConfigField(
      envVar = "QOD_AUTH_DB_TENANT_QUERY",
      description =
        "SQL template for AuthScope.Tenant. MUST return the four mandatory columns (password_hash, kind, enabled, must_change_password) and accepts two ? placeholders in order: tenant, username."
    )
    tenantQuery: String
) derives ConfigReader

case class KeycloakAuthConfig(
    @field @ConfigField(
      envVar = "QOD_AUTH_KEYCLOAK_ENABLED",
      description = "Enable the Keycloak OIDC bearer provider."
    )
    enabled: Boolean,
    @field @ConfigField(
      envVar = "QOD_AUTH_KEYCLOAK_BASE_URL",
      description = "Keycloak base URL (e.g. https://keycloak.example.com)."
    )
    baseUrl: String,
    @field @ConfigField(envVar = "QOD_AUTH_KEYCLOAK_REALM", description = "Keycloak realm name.")
    realm: String,
    @field @ConfigField(
      envVar = "QOD_AUTH_KEYCLOAK_CLIENT_ID",
      description =
        "Keycloak client ID, for ROPC and as the audience (aud) a bearer token must carry. Required when the provider is on."
    )
    clientId: String,
    @field @ConfigField(
      envVar = "QOD_AUTH_KEYCLOAK_CLIENT_SECRET",
      description = "Keycloak client secret.",
      sensitive = true
    )
    clientSecret: String,
    @field @ConfigField(
      envVar = "QOD_AUTH_KEYCLOAK_ISSUER",
      description =
        "Override for the expected token issuer (the `iss` claim the bearer validator requires). " +
          "Leave empty to derive it from baseUrl + realm. Set it when Keycloak's browser-facing " +
          "issuer (KC_HOSTNAME_URL) differs from the in-cluster baseUrl used to fetch JWKS: tokens " +
          "minted via an ingress carry iss=https://host/auth/realms/<realm> while the manager " +
          "fetches JWKS in-cluster. JWKS is always derived from baseUrl, not this value."
    )
    issuer: String = ""
) derives ConfigReader

case class GoogleAuthConfig(
    @field @ConfigField(
      envVar = "QOD_AUTH_GOOGLE_ENABLED",
      description = "Enable the Google OIDC bearer provider."
    )
    enabled: Boolean,
    @field @ConfigField(
      envVar = "QOD_AUTH_GOOGLE_CLIENT_ID",
      description =
        "Google OAuth client ID, the audience (aud) a bearer token must carry. Required when the provider is on."
    )
    clientId: String,
    @field @ConfigField(
      envVar = "QOD_AUTH_GOOGLE_CLIENT_SECRET",
      description = "Google OAuth client secret.",
      sensitive = true
    )
    clientSecret: String,
    @field @ConfigField(
      envVar = "QOD_AUTH_GOOGLE_GROUPS_LOOKUP",
      description = "Resolve Google Workspace groups membership server-side."
    )
    groupsLookup: Boolean,
    @field @ConfigField(
      envVar = "QOD_AUTH_GOOGLE_SVC_ACCT_KEY_PATH",
      description = "Path to a Google service-account JSON used for groups lookup."
    )
    serviceAccountKeyPath: String,
    @field @ConfigField(
      envVar = "QOD_AUTH_GOOGLE_GROUPS_CACHE_TTL_SEC",
      description = "Cache TTL for Google groups lookups in seconds."
    )
    groupsCacheTtlSeconds: Long
) derives ConfigReader

case class AzureAuthConfig(
    @field @ConfigField(
      envVar = "QOD_AUTH_AZURE_ENABLED",
      description = "Enable the Azure AD bearer provider."
    )
    enabled: Boolean,
    @field @ConfigField(envVar = "QOD_AUTH_AZURE_TENANT_ID", description = "Azure AD tenant ID.")
    tenantId: String,
    @field @ConfigField(
      envVar = "QOD_AUTH_AZURE_CLIENT_ID",
      description =
        "Azure AD application (client) ID, the audience (aud) a bearer token must carry. Required when the provider is on."
    )
    clientId: String,
    @field @ConfigField(
      envVar = "QOD_AUTH_AZURE_CLIENT_SECRET",
      description = "Azure AD application client secret.",
      sensitive = true
    )
    clientSecret: String
) derives ConfigReader

case class AwsAuthConfig(
    @field @ConfigField(
      envVar = "QOD_AUTH_AWS_ENABLED",
      description = "Enable the AWS Cognito bearer provider."
    )
    enabled: Boolean,
    @field @ConfigField(
      envVar = "QOD_AUTH_AWS_REGION",
      description = "AWS region hosting the Cognito user pool."
    )
    region: String,
    @field @ConfigField(envVar = "QOD_AUTH_AWS_USER_POOL_ID", description = "Cognito user pool ID.")
    userPoolId: String,
    @field @ConfigField(
      envVar = "QOD_AUTH_AWS_CLIENT_ID",
      description =
        "Cognito app client ID, the audience (aud) a bearer token must carry. Required when the provider is on."
    )
    clientId: String
) derives ConfigReader

case class JwtAuthConfig(
    @field @ConfigField(
      envVar = "JWT_SECRET_KEY",
      description = "HMAC secret for HS256/HS512 external JWT verification.",
      sensitive = true
    )
    secretKey: String,
    @field @ConfigField(
      envVar = "JWT_PUBLIC_KEY_PATH",
      description = "Path to the RSA/ECDSA PEM public key for external JWT verification."
    )
    publicKeyPath: String,
    @field @ConfigField(
      envVar = "JWT_ISSUER",
      description = "Expected 'iss' claim value (empty = not checked)."
    )
    issuer: String,
    @field @ConfigField(
      envVar = "JWT_AUDIENCE",
      description = "Expected 'aud' claim value (empty = not checked)."
    )
    audience: String,
    @field @ConfigField(
      envVar = "JWT_MAX_LIFETIME_SEC",
      description = "Refuse an external JWT that expires further away than this many seconds " +
        "(0 = no bound). Every external JWT must carry an 'exp' claim."
    )
    maxLifetimeSec: Long = 0L
) derives ConfigReader

case class AuthenticationConfig(
    @field @ConfigField(
      envVar = "QOD_AUTH_ROLE_CLAIM",
      description = "JWT claim that carries the user's role."
    )
    roleClaim: String,
    database: DatabaseAuthConfig,
    keycloak: KeycloakAuthConfig,
    google: GoogleAuthConfig,
    azure: AzureAuthConfig,
    aws: AwsAuthConfig,
    jwt: JwtAuthConfig,
    @field @ConfigField(
      envVar = "QOD_AUTH_BEARER_SUPERUSER",
      description = "Let a bearer token from an external provider (the JWT provider, Keycloak, " +
        "Google, Azure, AWS) sign in as the superuser its user name claim names on FlightSQL " +
        "and the Quack front door. Off by default: such a token signs in only as a tenant's " +
        "user, and a superuser's QoD session (the Starflow pairing) is not affected."
    )
    bearerSuperuser: Boolean = false,
    @field @ConfigField(
      envVar = "QOD_AUTH_OAUTH_SCOPES",
      description = "OAuth scopes requested at authorization time for the browser SQL-token flow."
    )
    oauthScopes: String = "openid profile email",
    @field @ConfigField(
      envVar = "QOD_AUTH_PRIVATE_ISSUER_HOSTS",
      description = "Comma-separated host names (no scheme or port) a tenant's identity provider " +
        "may use although they resolve to a non-public address, such as an internal Keycloak. " +
        "Empty by default: a tenant's issuer, an oidc workload issuer included, must resolve to " +
        "public addresses only. The " +
        "manager-wide providers are not limited by it."
    )
    privateIssuerHosts: String = ""
) derives ConfigReader

object AuthenticationConfig:
  val disabled: AuthenticationConfig = AuthenticationConfig(
    roleClaim = "",
    database = DatabaseAuthConfig(
      enabled = false,
      jdbcUrl = "",
      username = "",
      password = "",
      systemQuery = "",
      tenantQuery = ""
    ),
    keycloak = KeycloakAuthConfig(
      enabled = false,
      baseUrl = "",
      realm = "",
      clientId = "",
      clientSecret = ""
    ),
    google = GoogleAuthConfig(
      enabled = false,
      clientId = "",
      clientSecret = "",
      groupsLookup = false,
      serviceAccountKeyPath = "",
      groupsCacheTtlSeconds = 0L
    ),
    azure = AzureAuthConfig(
      enabled = false,
      tenantId = "",
      clientId = "",
      clientSecret = ""
    ),
    aws = AwsAuthConfig(
      enabled = false,
      region = "",
      userPoolId = "",
      clientId = ""
    ),
    jwt = JwtAuthConfig(
      secretKey = "",
      publicKeyPath = "",
      issuer = "",
      audience = ""
    )
  )
