package ai.starlake.quack.edge.policy

import ai.starlake.quack.ondemand.state.RoleColumnPolicy
import ai.starlake.sql.IdentifierFold

/** Which `COMMENT ON` text a principal reads in catalog listings (issue #494): MCP's `list_tables`
  * and `describe_table` (`McpCatalogReach`) and DuckDB's own listings through the edge metadata
  * filter (`MetadataFilterRewriter`). A comment is free text a DDL holder wrote about a table or a
  * column, so it can say what a policy keeps from its reader. A withheld comment reads as no
  * comment.
  */
enum CommentView:

  /** Every comment: superusers, the tenant's admins, and members who hold no column policy. */
  case ShowAll

  /** No comment at all: the members of an OPA tenant, whose QoD grants and policies say nothing of
    * what its OPA lets them read.
    */
  case HideAll

  /** Every comment but those of the columns one of `policies` covers, a deny and a mask alike. */
  case HideUnder(policies: List[RoleColumnPolicy])

  /** Whether the comment of a table (or a view, or a schema) itself is withheld. */
  def hidesTable: Boolean = this == HideAll

  /** Whether the comment of `column` of `catalog.schema.table` is withheld. Matched as the node
    * matches column policies: [[PolicyCoverage]] on the table, the column compared as DuckDB binds
    * names; a policy column of `*` covers every column (fail closed, though no writer stores one).
    */
  def hidesColumn(catalog: String, schema: String, table: String, column: String): Boolean =
    this match
      case ShowAll             => false
      case HideAll             => true
      case HideUnder(policies) =>
        policies.exists { p =>
          val columnCovered =
            p.columnName == RoleColumnPolicy.Wildcard || IdentifierFold.same(p.columnName, column)
          columnCovered &&
          PolicyCoverage.covers(p.catalogName, p.schemaName, p.tableName, catalog, schema, table)
        }

object CommentView:

  /** What a principal who is not an admin of the tenant reads: nothing in an OPA tenant, else every
    * comment but those of the columns their column policies cover.
    */
  def forMember(columnPolicies: List[RoleColumnPolicy], opaTenant: Boolean): CommentView =
    if opaTenant then HideAll
    else if columnPolicies.isEmpty then ShowAll
    else HideUnder(columnPolicies)
