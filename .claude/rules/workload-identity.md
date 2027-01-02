---
paths:
  - "src/main/scala/ai/starlake/quack/edge/workload/**"
  - "src/main/scala/ai/starlake/quack/ondemand/api/WorkloadIdentityHandlers.scala"
  - "cli/src/qod_cli/workload.py"
  - "cli/src/qod_cli/aws_partitions.py"
  - "src/main/resources/workload/**"
  - "examples/python/**"
---

# Workload identity sign-in (Flight SQL, ADBC)

## Workload identity sign-in (Flight SQL, ADBC)

A tenant's workloads sign in to the Flight SQL edge with a cloud identity and no password
(examples/python/WORKLOAD_IDENTITY.md; design: docs/superpowers/specs/2026-12-15-workload-identity-design.md).
The client sends `authorization: Bearer <proof>`, the proof being `qod_wi_v1_aws_<base64url query>`
(at most 12288 characters, counted from `qod_wi_v1_`), a presigned STS `GetCallerIdentity` query
(SigV4, `X-Amz-Expires` 1 to 60, signing exactly `host` and `x-qod-workload-audience`), or
`qod_wi_v1_jwt_<compact JWS>` (at most 16384 characters, prefix included) for an `azure`, `gcp` or
`oidc` issuer, with the `tenant` and `pool` headers. `EdgeHandshake.decideWorkload`
takes any bearer starting `qod_wi_v1_` (`EdgeHandshake.workloadProofOf`, ahead of a PAT and the
provider chain) and calls `WorkloadSignIn.signIn` (`edge/workload/`), in order: the request
(`QOD_WORKLOAD_IDENTITY_ENABLED`, `quack-flightsql.workloadIdentity`; the edge's TLS; no
`superuser` header; a tenant and a pool), each refused with its own text; the proof read with no
network call (`AwsWorkloadVerifier.readProof`: its shape, signed at most 300 s ahead of this clock
and not expired, its region's partition through `AwsPartitions` over
`src/main/resources/workload/aws-partitions.json`, which the CLI ships byte for byte: `aws`,
`aws-cn`, `aws-us-gov`, `aws-eusc`, never `aws-iso*`); the tenant's issuer for that partition
(`qodstate_workload_issuer`, Liquibase `0068`, cached by `PoolSupervisor` and reloaded by
`restore()`: kind `aws`, `config.regions` 1 to 32 regions of one partition, issuer key
`aws:<partition>` unique per tenant); the proof's region among the issuer's; an effective audience,
the issuer's own, else `QOD_WORKLOAD_AUDIENCE` (an issuer create or update with neither is `400
audience_required`; one left with neither, the deployment's removed later or a manifest import,
refuses every proof and logs one WARN). Only then does `AwsWorkloadVerifier.verify` send the query
to that region's STS through `BoundedHttp` (32 exchanges, 8 KiB, 5 s), read the assumed-role ARN as
`arn:<p>:iam::<account>:role/<name lowercased>` (`WorkloadRules.awsRoleSubject`, the subject
mappings are stored under) and look it up in `qodstate_workload_mapping` (read from the store after
STS answered, never cached), which must name a user of the issuer's tenant. Only roles sign in (an
IAM user or root is `not_a_role`).

A JWT proof (`JwtWorkloadVerifier`, `edge/workload/`) is read with no network call: its compact
shape and its unverified `iss`, which a `JwtKind` maps to an issuer key (`AzureIssuers`:
`https://login.microsoftonline.com/<tid>/v2.0` and `https://sts.windows.net/<tid>/`, the GUID
lowercase, to `azure:<tid>`; `GcpIssuers`: `https://accounts.google.com` and `accounts.google.com`,
exactly, to `gcp`, a tenant holding one gcp issuer, its config `{}`); then the tenant's issuer for
that key and an effective audience; only then the signature (RS256/384/512, ES256/384/512) with that
issuer's keys, read from `https://login.microsoftonline.com/<tid>/discovery/v2.0/keys` only (gcp:
`https://www.googleapis.com/oauth2/v3/certs` only), through
`OidcBearerAuthenticator.jwksRetriever` (50 KiB, 5 s), one Nimbus key set per issuer row (Caffeine,
1024, an hour idle, no refresh-ahead, rate-limited to two fetches per 30 s); then `exp` (required)
and `nbf`, each with 60 s of skew, and `aud` against the verifier's own clock (Nimbus' claims verifier
is off); then `tid` equal to the issuer's (`tenant_mismatch`) and `oid` (a GUID) as the subject,
lowercased (mappings store it; `WorkloadRules.azureConfig` stores `{entraTenantId}` lowercase; no
`exp`, `tid` or `oid` is `missing_claim`). The kinds read claims as the token's JSON holds them
(`JwtKind.Signed`), never Nimbus' `JWTClaimsSet`, which turns a numeric `sub` into text. For gcp,
`sub` (a JSON string of 1 to 32 ASCII digits, `WorkloadRules.isGcpUniqueId`, never trimmed) is the
subject, the service account's unique id, never its email, and the audit row's caller is `email`,
else the unique id; no `sub` of digits is `missing_claim`. `JwtWorkloadVerifier.Kinds` lists the kinds a token's `iss` is
offered to. A key set that cannot be fetched is `keys_unavailable`, `UNAVAILABLE` and logged at
DEBUG by the sign-in (the retriever logged its cause); a refetch the rate limit refuses is an outage
only when the key set's last fetch failed, else `bad_signature`. For azure, the audit row's caller
is `azp`, else `appid`, else the `oid`.

An `oidc` issuer (`OidcIssuers`, offered a token's `iss` after the kinds with fixed issuers;
Kubernetes service accounts first, any OIDC issuer the same way) is `{issuerUrl}` or `{issuerUrl,
jwks}` (`WorkloadRules.oidcConfig`): an https URL with a host and no user info, query, fragment,
whitespace or control character, at most 2048 characters, not on a host another kind verifies
(`login.microsoftonline.com`, `sts.windows.net`, `accounts.google.com`, one trailing `.` read as
none: `invalid_config: tokens of <host> are verified by the <kind> kind: register an issuer of that
kind`), stored trimmed and keyed `oidc:https://<authority lowercased><path, one trailing '/'
dropped>` (`oidcIssuerKey`, unique per tenant, so an update may change only the host's case and one
trailing `/`, else `issuer_key_fixed`; clusters sharing an issuer URL, the default
`https://kubernetes.default.svc.cluster.local` included, give a tenant one issuer). A token's `iss`
must equal the URL exactly, checked after the issuer and its audience are found and before any key
is fetched (`JwtKind.issuerMatches`, abstract, true for azure and gcp, whose key pins the issuer;
`issuer_mismatch`). Keys (`JwtKind.keysAt`, `KeysAt`, abstract; `Fixed` for azure and gcp): the
inline `jwks` (`Inline`, `WorkloadRules.oidcJwks`: RSA keys of 2048 bits or more, EC keys on P-256,
P-384 or P-521, public, `use` `sig` or absent, at most 50 KiB printed compact, under `TooDeep`;
stored as Nimbus prints the public keys, so only `keys` is kept, any other member of the pasted set
dropped, and a key of a type Nimbus does not know is dropped; one `ImmutableJWKSet` per issuer row
and SHA-256 of the stored text, so replaced keys apply at the next sign-in; a stored set that does
not parse, which no writer stores, is `keys_unavailable` (`UNAVAILABLE`) and a WARN naming the
issuer and its tenant), else (`Discovered`) the `jwks_uri` of `<URL, one trailing '/'
dropped>/.well-known/openid-configuration` (`OidcKeysDiscovery`, through
`OidcBearerAuthenticator.tenantJwksRetriever` and its `TenantIssuerGuard`, as the key set after it: a
tenant admin chose both hosts, so public addresses or `QOD_AUTH_PRIVATE_ISSUER_HOSTS` only, never the
plain `jwksRetriever` of the fixed kinds, GHSA-3r9m-mg32-7pj6; the
document's `issuer` equal to the URL exactly, `jwks_uri` an https URL with a host and no user info,
fragment, whitespace or control character, of at most 2048 characters; an answer kept a day and a
failure 10 s per replica, 1024 URLs, one read at a time per URL; a read refused for a full exchange
pool, `OidcBearerAuthenticator.JwksBusy`, is never kept, `OidcDiscovery`'s rule; a read that fails
with an `IOException` logged at DEBUG naming the URL, besides the retriever's own WARN `JWKS read
failed`, any other failure a WARN naming the URL and the exception's class, and a refused document
a WARN naming the URL and quoting nothing), whose key set is then fetched as a fixed one is (per
issuer row and URL, two fetches per 30 s); `OidcDiscovery` cannot read a Kubernetes document, which
names no login endpoints. Subject and caller are `sub` as signed (`WorkloadRules.isOidcSubject`: 1
to 1024 characters, no control character or surrounding space; a mapping stores it trimmed), else
`missing_claim`. `WorkloadKind.Supported` and `unsupported_kind` are gone: every kind is verified
(`WorkloadRules.kind` answers `invalid_kind` for any other, and the REST defaults' `kinds` lists
`WorkloadKind.values`).

Every credential failure answers one text, `WorkloadSignIn.Refused` (`UNAUTHENTICATED`), its
category (`WorkloadCategory`) at DEBUG. STS unreachable, a 429 or 5xx, or a 400 naming a
throttling code (`AwsWorkloadVerifier`'s `ThrottlingCodes`, botocore's list) is `UNAVAILABLE` and
a WARN (a full exchange pool, `BoundedHttp.Busy`, at DEBUG); any other STS refusal is
`rejected_by_sts`. Then the pool gate as for any tenant user (`superuserAdmissible = false`): no
grant or a disabled user is `UNAUTHORIZED`. A proof is verified once per connection: the session
rides the Flight bearer,
`HandshakeBound.workloadMappingId` and `ConnectionContext.Entry.workloadMappingId` record the
mapping, and `SessionGrants` re-runs the gates with `WorkloadSignIn.stillMaps` whenever the
tenant's policy version or the replica's policy generation moves (both tables move it: `0068` gives
`qod_bump_policy_version()` an `issuer_id` arm), so a removed mapping or issuer or a disabled user
is refused at the next statement. A JWT proof is sent again on every connection until its workload
renews it, so `FlightEdgeServer.bearerSessions` gives its session back only under the same mapping
id: a session of a removed mapping is refused for good. A workload session never runs the SQL admin dialect
(`Entry.adminDialect`, false for a PAT's session too). One `auth.login` audit row (method
`workload`) a minute per edge, tenant, issuer, subject, pool and client address (`WorkloadAudit`,
naming the subject and the caller: for aws the role and the assumed-role ARN STS answered, for
azure the `oid` and `azp`, else `appid`, else the `oid`; for gcp the unique id and `email`, else
the unique id; for oidc the `sub`, both). The Quack front door refuses proofs
(`EdgeHandshake.WorkloadUnavailableHere`), and the feature never satisfies
`BootPreflight.checkEdgeAuthAvailable`. Management: `POST /api/tenant/workload/{issuer,mapping}/...`
and `/api/tenant/workload/check` (a dry run naming the issuer, subject, caller, mapping and user a
proof resolves to, or the category it fails on, with `WorkloadCategory.explain`; it opens nothing
and reads no pool: tenant admins debug there, since sign-in errors stay generic), superusers and the
tenant's admins only (`TenantScopeCheck` first), audited, no MCP tool; the manager's REST port is
plain HTTP, so the senders hold the proof to TLS there: `qod tenant workload check` refuses, before
it signs or reads one, a manager URL that is not `https://` or a plain `http://` loopback one
(`workload.may_carry_proofs`), and the console's card
takes a proof only on a page served the same way (`mayCarryProofs`, the same rule); `qod tenant workload ...`; the console's Tenant > Workload identities
(`QOD_WORKLOAD_AWS_REGIONS` and `quack-flightsql.workloadIdentity.presets` only fill its form; boot
refuses values no issuer could take); manifest `tenants[].workloadIssuers` (a listed set replaces
the tenant's issuers). Client: `qod_cli.workload.authorization`, `qod sql --workload aws` (extra
`qod[aws]`) or `--workload azure` (extra `qod[azure]`, `DefaultAzureCredential`; Azure has no
default audience: `QOD_WORKLOAD_AUDIENCE` or the profile's `workload_audience`) or `--workload gcp`
(extra `qod[gcp]`, `google-auth[requests]>=2.39`, `fetch_id_token`: the file
`GOOGLE_APPLICATION_CREDENTIALS` names, else the metadata server; that file is a service account key
file or the impersonation file `gcloud auth application-default login
--impersonate-service-account` writes (`~/.config/gcloud/application_default_credentials.json`,
`%APPDATA%\gcloud\application_default_credentials.json` on Windows), which `fetch_id_token` reads
only through the variable; a gcloud user login is refused; the audience defaults to the Flight SQL
host, as for aws) or `--workload oidc` (no extra: the token file `QOD_WORKLOAD_TOKEN_FILE`, profile
`workload_token_file`, `qod tenant workload check --token-file` (oidc only: a usage error with
another kind or a piped proof, which ignore the variable and the profile key), read at every
sign-in, at most 16384 characters, and the token never from an environment variable; a token whose
`aud` is not the audience alone is refused before it is sent; the audience defaults to the Flight SQL
host), verified TLS only.
Residuals, documented in the guide: `AwsWorkloadVerifier.readProof` checks shape, date and region
but no signature (only STS can), so a forged but well-formed AWS proof naming a tenant with a
matching issuer makes the manager call STS, and a flood of them (32 exchanges in flight, 16 to one
regional STS host) can slow genuine AWS sign-ins or get them throttled (`UNAVAILABLE`) while it
lasts; an AWS proof is a bearer for its window, up to 60 s after its signing time, which may be up
to 5 minutes ahead of the manager's clock; with a forged well-formed AWS proof, no AWS credentials
needed, answer time or an `UNAVAILABLE` during an STS outage tells an anonymous caller whether a
tenant has an AWS issuer accepting the proof's region with an audience; an Azure token is a bearer
until its `exp` plus 60 s (a managed identity's lives up to 24 h), and deleting or disabling the
identity in Azure stops neither it nor open sessions (verification is offline; removing the mapping
refuses it at once); a forged token naming an Entra tenant tells, by answer time (a fetch of keys
not yet held) or an `UNAVAILABLE` while the keys cannot be fetched, whether a tenant has an azure
issuer for that Entra tenant with an audience (a replica refetches an issuer's keys at most twice
per 30 s); and a manager that cannot reach `login.microsoftonline.com` parks the sign-ins through an
azure issuer on that issuer's key set lock (a fetch holds it up to 5 s, the others wait up to 15 s,
Nimbus' `cacheRefreshTimeout`; forged tokens with fresh key ids can keep it so), holding Flight
threads meanwhile ("Known and accepted" in
.claude/rules/edge-limits.md). Not supported: apps whose tokens are signed with
custom signing keys (claims-mapping policies) and Azure sovereign clouds. For gcp the same holds
with Google: a token lives an hour (plus 60 s), deleting or disabling the service account stops
neither it nor open sessions, a forged token naming Google tells whether a tenant has a gcp issuer
with an audience, and a manager that cannot reach `www.googleapis.com` parks sign-ins on that
issuer's key set lock; a Google account's (a person's) ID token carries the same `iss` and signs in
only when a mapping names its `sub`, so map service accounts' unique ids only.
For oidc: a projected token is a bearer until its `exp` plus 60 s (`expirationSeconds`, at least
600, an hour by default), and deleting the service account or the pod stops neither it nor open
sessions (no TokenReview); a token whose `aud` names any
other audience besides the effective one is `wrong_audience` (`JwtKind.soleAudience`, abstract, true
for oidc alone; the client refuses it too), since each service it lists holds a token that would sign
in here; a token naming a registered issuer URL, forged
or not, makes the manager read that URL's discovery document (once a day, once per 10 s after a
failure, per replica; a read refused for a full exchange pool is not remembered) and the key set the
document names (twice per 30 s), which a tenant admin chooses as for a tenant's SSO issuer, under the same guard (the
issuer host, and through its document the `jwks_uri` host), over the exchanges
`BoundedHttp.idpExchanges` shares with every identity provider (128, half to one origin), and tells
by answer time whether a tenant has an issuer for it; a hanging issuer parks the sign-ins naming it
on Flight threads, first on its discovery read (synchronous on the sign-in's thread, up to 5 s, one
at a time per URL inside Caffeine's `get`, the others naming that URL waiting on it, as may a cold
read of another issuer URL that meets it in the discovery cache, the read running inside the cache's
compute in `OidcKeysDiscovery.jwksUri`), then on its key set lock, so forged well-formed tokens
naming it stall FlightSQL for every tenant while they last ("Known and accepted" in
.claude/rules/edge-limits.md); a tenant
has no limit on its issuers, so one tenant admin's issuers on several hanging origins can take every
identity-provider exchange, and other tenants' SSO and azure and gcp key reads are refused as busy
meanwhile; egress is no cure, the host being the tenant admin's choice: removing the issuer stops
the reads made for its tenant alone (`resolveJwt` finds no issuer for the `iss` and answers
`unknown_issuer` before any fetch; another tenant's issuer for the same URL still reads it), and
`QOD_WORKLOAD_IDENTITY_ENABLED=false` stops sign-in and the check for every tenant before any proof
is read; inline keys go stale when the cluster rotates its signing key (`bad_signature` until
replaced).
