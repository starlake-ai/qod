---
paths:
  - "src/main/scala/ai/starlake/quack/mcp/**"
  - "src/main/resources/mcp-oauth/**"
---

# MCP OAuth for chat clients

## MCP OAuth for chat clients (issue #496)

Chat clients (claude.ai and Claude Desktop's custom connectors, Claude Code) sign in to MCP with
OAuth and no token to copy (design: docs/superpowers/specs/2026-12-20-mcp-oauth-design.md). Off by
default: `QOD_MCP_OAUTH_ENABLED` (`quack-on-demand.mcp.oauth.enabled`) needs MCP on
(`QOD_MCP_ENABLED`) and `QOD_MGMT_PUBLIC_BASE_URL` (`quack-on-demand.auth.management.publicBaseUrl`)
set to an origin (`https://`, or `http://` on a loopback host; no path, user info, query or
fragment; a lowercase host, a port only when it is not the scheme's default), which is the
issuer, written identically everywhere (`McpOAuthSettings`); boot refuses otherwise. Write it with
no path and no trailing `/`: boot accepts a trailing `/`, but `ManagementAuthWiring.publicBaseUrlOf`
only trims, so the OIDC redirect URI (the console's sign-in, MCP's included) would then read
`https://<host>//api/auth/oidc/callback`. Boot prints the issuer, the tenant URL's form and whether the client allow-list is empty
or how many client IDs it holds, on one line (`BootPreflight.mcpOAuthLine`,
`MCP OAuth: on, issuer ...`, by `println`). QoD is its own authorization server: clients identify by
a Client ID Metadata Document (an `https://` URL with a path, `ClientIdUrl`, fetched through
`ClientMetadataFetcher` after every address its host resolves to is checked public, `BoundedHttp`,
kept 5 minutes per replica and a failure 10 s), PKCE S256 only, exact redirect URIs (loopback ports
free), `iss` on every authorization response (RFC 9207). `QOD_MCP_OAUTH_ALLOWED_CLIENTS`
(comma-separated client IDs, compared exactly; boot refuses an entry that is not a client ID URL)
restricts which clients may ask (any other gets the page "This client cannot sign in here"); empty
admits any client behind consent. Before the user signs in, a client the list does not name gets its
errors on a QoD page ("Sign-in stopped"), never a redirect (A7).

Served only with the switch on: `/.well-known/oauth-authorization-server`,
`/.well-known/oauth-protected-resource/mcp[/t/<tenant id>]`, `/oauth/authorize`, the tenant,
sign-in, consent and error pages under `/oauth/`, `/oauth/token`, `/oauth/revoke`, and the
`WWW-Authenticate` challenge on MCP's 401 naming the URL's protected resource document (RFC 9728).
The tenant URL `/mcp/t/<tenant id>` (`McpResource`; a tenant id outside `[a-z0-9][a-z0-9_-]{0,127}`
has none) is served whatever the switch says and takes a PAT of that tenant only; bare `/mcp` takes
OAuth too, its sign-in asking for the tenant (`POST /oauth/tenant`). The sign-in is the tenant's own
console sign-in (its password chain on `/oauth/login`, or its OIDC provider through the console's
callback; `McpOAuthTenants`, under which a disabled or opted-out tenant reads "the tenant does not
accept this authorization"), binding an enabled row of that tenant only (`McpOAuthUsers`, by user
name, then for OIDC by a verified email; tenant users and tenant admins; superusers keep PATs, Q2,
and staff have no MCP); consent is asked on every authorization and bound to the browser by the
`qod_oauth` cookie; the POSTs refuse another origin by `Sec-Fetch-Site`, else `Origin`
(`McpOAuthAuthorizeRoutes.foreignPost`).

A grant (`qodstate_oauth_grant`, `oag-<32 hex>`, Liquibase `0071`) holds the user, the tenant, the
client, the redirect URI, the MCP URL the client asked for (`resource`: the tenant URL, or bare
`/mcp`) and the access level the user chose, `RO` or `RW` (no DDL, never admin standing, Q3, Q27);
tokens are `qod_oat_` (access, 1 h), `qod_ort_` (refresh, rotated on every refresh, each good for 30
days) and `qod_oac_` (codes, 60 s, single use), the first two never past the grant's cap, all stored
as SHA-256 only (`OAuthTokens`). A grant is live while not revoked, its owner enabled and of its
tenant, the tenant neither disabled nor opted out, used within 30 days and under its cap, the
owner's PAT maximum from its creation, all decided in SQL on the database's clock
(`OAuthGrantStore`). A used code or refresh token presented again revokes its grant (`reuse`,
reported once). An access token reaches only the MCP URL its grant names, never `/api`, `/data/v1`
or FlightSQL; its principal is the user narrowed by the grant
(`McpOAuthAuthenticator.restrictionOf`: the access level as the verb ceiling, `dropAdmin`), and its
statements are recorded as the user with the grant id where a PAT id goes (history and audit), so
revoking a grant kills them (`killByPats`, the `qod_pat_kill` broadcast).

Grants are managed whatever the switch says, on REST (`POST /api/profile/apps/list|revoke`, the
caller's own, on the profile allowlist; `POST /api/user/apps/list|revoke`, `TenantScopeCheck`; a PAT
reaches them, one with an `RO` ceiling the two lists only, `ReadOnlyCeilingRoutes.ReadsByPost`; a
revoke of an unknown, malformed, another user's or an already revoked grant is one `404 not_found`),
the CLI (`qod profile apps`, `qod user apps`) and the console (the Connected apps card of Profile >
Access tokens and of the admin user view, shown while the issuer is set or a grant is listed);
revoked grants stay listed 30 days; no MCP tool. A tenant opts out with
`POST /api/tenant/setMcpOAuth` (`qod tenant set-mcp-oauth <tenant> --enabled|--disabled`, the Chat clients card of the access
control page, manifest `tenants[].mcpOAuth`, which export always writes as `true` or `false` and
whose absent key keeps the stored value on import): `qodstate_tenant.mcp_oauth_disabled`, not on the
policy-version trigger (no verdict changes). Turning it off revokes every grant of the tenant in the
transaction that sets the flag (`OAuthGrantStore.optOutIn`, the tenant row updated first so a
concurrent approval, which holds it `FOR SHARE`, waits), then ends their statements and audits each;
turning it back on restores none (Q17). A manifest import turning it off revokes inside the import's
transaction, and the manager ends their statements and audits each after the commit, before it
reloads its caches (`ManifestHandlers.mcpOAuthRevoked`, A3; `qod manifest import` is that REST
call); the jar's own offline `manifest import` subcommand (`ManifestCli.importFrom`, no manager in
its process) revokes the rows but ends no statement and writes no audit row, and says so. The grant
store and the leader's sweep (`McpOAuthSweep`, every 10 minutes: spent codes and tokens deleted,
grants past their cap or unused for 30 days revoked and audited, ending no statement, and grants
revoked more than 30 days ago, `RevokedKeptDays`, deleted with their tokens and codes) run whatever
the switch says; with it off no token is used, so every grant lapses 30 days after its last use and
is deleted 30 days later. Audit: `auth.oauth.approve`, `auth.oauth.deny`, `auth.oauth.revoke` (`by`:
`client`, `user`, `admin`, `opt-out` or `sweep`), `auth.oauth.reuse`, `tenant.mcp-oauth.set`; token
issue and refresh are not audited. History shows a grant's client host beside its statements
(`StatementHistoryRowEntry.client`, one batched lookup per page, display only). The console reads
the issuer from the open client config (`ClientConfigResponse.mcpOAuthIssuer`) and the caller's
tenant choice from whoami (`mcpOAuth`, kept in `AuthContext`): Quick Connect leads with a card of
its own naming the tenant URL, the token-based MCP setups carry a note naming it, and neither names
it once the tenant opted out (A4). New user names may not start with `qod_pat_`, `qod_oat_`,
`qod_ort_` or `qod_oac_` (`CredentialNames.Prefixes`, read from `PatStore.TokenPrefix` and
`OAuthTokens.Prefixes`; `400 invalid_user` on REST, on every path through
`PoolSupervisor.createUser`; an existing row keeps its name and a manifest import restores one), and
a typed user name that is such a credential is written to an audit row as `anonymous`. Residuals
(spec, "Security notes and residuals"): the DNS rebinding race of the metadata fetch; anonymous
authorization requests naming many client URLs make the manager fetch documents (bounded, not rate
limited: that is the reverse proxy's); a changed document is seen within 5 minutes; a sign-in
refused after the IdP leaves the callback as a 302 to the client, which an IdP page with a strict
`form-action` blocks, showing no error; with an empty allow-list, an authorization link someone else
built for an OIDC tenant ends at their redirect URI when the user cancels at the IdP (A7; the
allow-list removes it). HTTPS is the reverse proxy's (the manager port is plain HTTP), and it must
pass `Sec-Fetch-Site` and `Origin` through unchanged; the manager needs outbound HTTPS to the
clients' metadata hosts. The proxy publishes at the issuer `/mcp` and every path under it,
`/.well-known/oauth-authorization-server`, `/.well-known/oauth-protected-resource/mcp` and every
path under it, and `/oauth/` and every path under it (a chat client calls `/mcp`, the two discovery
documents, `/oauth/token` and `/oauth/revoke`; the user's browser opens the other `/oauth/` pages,
the password sign-in `/oauth/login` among them), and, for a tenant that signs in through its
identity provider, `/api/auth/oidc/callback`, where the provider sends the browser back
(`OidcSsoService.CALLBACK_PATH`); a user who must change a password first is pointed to the
console (a link to `/ui/?tenant=<id>`, `McpOAuthPages.MustChange`), so for such a user the proxy
also publishes `/ui/` and every path under it and the routes the console's sign-in calls,
`/api/config/client`, `/api/auth/mode`, `/api/auth/login` and `/api/auth/change-password`.
