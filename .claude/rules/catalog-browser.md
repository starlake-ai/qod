---
paths:
  - "src/main/scala/ai/starlake/quack/ondemand/catalog/**"
  - "src/main/scala/ai/starlake/quack/ondemand/api/Catalog*.scala"
  - "src/main/scala/ai/starlake/quack/ondemand/api/SchemaArg.scala"
  - "src/main/scala/ai/starlake/quack/mcp/McpCatalogReach.scala"
  - "ui/src/nav/schemaPath.ts"
---

# The catalog browser: schema paths and nested schemas

**Nested schemas (DuckLake 1.1, #363) are browsed everywhere, acted on nowhere, and hidden from
non-admins.** Nodes refuse them to every principal until grants have a form for them (#203).

**One text per schema.** `SchemaPath` is the codec: segments joined by a dot, a segment holding a dot or
a double quote in double quotes (`a.main` is nested, `"a.main"` is flat). DuckLake's own functions print
schemas the same way. REST, CLI, MCP and the console take and give this text; statements, grants and
policies use the raw name of a top-level schema. `SchemaArg` reads a request's: `path` for a catalog
read, `topLevel` for anything that runs a statement (`400 nested_schema_unsupported`). Never let a
nested path fall back to its last segment.

**Two kinds of read in `DuckLakeCatalogReader`**, by the relation that stands in for `ducklake_schema`:

- `PathSchemas` (listings, table detail, snapshots, history, schema diff, `tableExistsAt`,
  `currentTableInfo`): path text in and out, nested included.
- `TopLevelSchemas` (`viewEverNamed`, `nameHistoryStable`, `columnNames`, `topLevelColumns`, dropped
  tables, `nameHeldAt`, `smallFileCounts`, `tableVersions`, `droppedSchemasSince`): raw names, nested
  rows left out. So undrop never restores a nested drop over its flat namesake, a branch's nested change
  has no table version and lands in `unsupported` (the merge is refused), and threshold compaction skips
  nested tables, which only the scheduled whole-database run compacts.

**DuckLake's functions read a path in their schema argument**: `'a.main'` is the nested schema whenever it
exists. Every `ducklake_table_changes` / `_insertions` / `_deletions` call takes `SchemaPath.top(name)`
(`DataDiffSql`, `RowMergeSql`), never the raw name. A DuckLake 1.0 catalog takes the raw name alone, so
there, until the manager migrates it, a diff or merge in a schema whose name holds a dot or a double quote
fails with "does not exist" (accepted).

No query names `ducklake_schema.parent_schema_id`: a DuckLake 1.0 catalog lacks it, so it is read
through `to_jsonb`. `ducklake_schema` has one row per `schema_id` and DuckLake cannot rename a schema,
which is why a path can be built without looking at snapshots.

**Members** (MCP, branch diffs) see by `BranchHandlers.seenByPath`: no nested schema, whatever the
wildcard.

Pinned by `DuckLakeCatalogReaderNestedSpec` (Postgres), `SchemaPathSpec` and the catalog handler specs.
