package ai.starlake.quack.ondemand.state

/** A row in `qodstate_role_row_policy`. Attaches one row-filter predicate on
  * `catalogName.schemaName.tableName` to a role. Catalog / schema / table accept `*` for wildcards
  * (same convention as [[RolePermission]] / [[RoleColumnPolicy]]). `predicateSql` is a boolean SQL
  * expression that may embed identity substitution tokens (`${user}`, `${tenant}`, `${tenantId}`,
  * `${groups}`, `${roles}`) filled at rewrite time. `command` says which statements the policy
  * covers (PostgreSQL's `FOR <command>`); `name` identifies it within its tenant and table. Every
  * stored policy has a non-blank name; the default serves policies built in memory by tests of the
  * enforcement paths, which never read it.
  */
final case class RoleRowPolicy(
    id: String,
    roleId: String,
    catalogName: String,
    schemaName: String,
    tableName: String,
    predicateSql: String,
    command: RowPolicyCommand = RowPolicyCommand.All,
    name: String = ""
)

object RoleRowPolicy:
  val Wildcard: String = "*"
