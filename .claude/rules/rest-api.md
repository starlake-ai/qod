---
paths:
  - "src/main/scala/ai/starlake/quack/ondemand/api/**"
  - "src/main/scala/ai/starlake/quack/ondemand/ManagerServer.scala"
---

# REST API authorization and SCIM

## REST authZ - tenant scope on every RBAC endpoint

Every handler in `api/{User,Role,Group,Membership,PoolPermission}Handlers.scala` calls `TenantScopeCheck.{reject,rejectForResource,rejectForUser}` before mutating. Id-only endpoints (e.g. `POST /api/role/delete {id}`) resolve the owning tenant via 5 supervisor lookup helpers (`tenantForUser`, `tenantForRole`, `tenantForGroup`, `tenantForRolePermission`, `tenantForPoolPermission`) before applying the gate. Tenant-A admin sessions and PATs get `403 tenant_forbidden` on any tenant-B resource; superusers bypass. Every caller is a session or a PAT (the static API key is gone), and the scope resolver is total (`SessionScope.resolver`): no credential, or one that stopped resolving, is `NoAccess`, never trusted. Missing ids 404 (no cross-tenant existence leak via differential error codes). **A tenant is named by its id alone**, in any letter case (`HandlerResolvers.resolveTenantId`, the one resolver; a handler that passes the name on as written meets `SessionScope.manages` at the check and `PoolSupervisor.getTenant` / `PoolKey` after it, which fold it alike, and audit rows are written in lowercase, `AuditRecorder.cleanTenant`; only the data edge's path and `/mcp/t/<id>` are read as written), and the handler checks scope on and acts on that one id: a display name is a label for the console and the listings, can equal another tenant's id, and no lookup reads it. A request naming one finds no tenant, and the answer never gives the id behind it. A manifest names tenants by id too: `ManifestImporter.withTenantIds` turns every name into the id before any check, and an import naming a stored display name is refused with the id to write (it is superuser-only). See `RbacTenantScopeSpec` for the 14 cases that pin the contract.

## SCIM 2.0 provisioning (`/api/scim/v2/{tenant}`)

`ScimEndpoints` / `ScimHandlers` (in `ondemand/api/`) serve RFC 7643/7644 Users and Groups
over the RBAC store for IdP connectors (Okta, Entra): CRUD, `eq` filters
(userName/externalId/displayName), pagination, PATCH (active toggle incl. Entra's string
booleans, member add/remove/replace), plus ServiceProviderConfig/ResourceTypes/Schemas.
Bodies are raw strings (SCIM clients send `application/scim+json`, and errors must be the
SCIM envelope, not `ErrorResponse`). Auth: a tenant-admin PAT (a session also works) as `Authorization: Bearer`,
accepted by `apiKeyGuard` for the `/api/scim/` prefix ONLY, alongside the usual
header/cookie; a tenant-scoped PAT reaches only its own tenant's base URL. Mapping: userName=username (immutable), active=enabled, primary
email=email (EmailPolicy applies), externalId=new `external_id` columns (Liquibase
`0036`, written only by SCIM). The superuser realm is invisible to SCIM; passwordless
creates get a random password (users sign in via tenant OIDC). SCIM routes are excluded
from CLI parity (`cli/tests/test_rest_parity.py`) as machine-to-machine. See `ScimSpec`.
