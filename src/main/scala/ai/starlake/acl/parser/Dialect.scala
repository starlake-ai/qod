package ai.starlake.acl.parser

import java.util.Locale
import ai.starlake.sql.IdentifierFold
import ai.starlake.acl.model.{Config, DenyReason, TableRef}
import net.sf.jsqlparser.schema.Table

import scala.jdk.CollectionConverters.*

trait DialectMapper:
  def toTableRef(table: Table, config: Config): Either[DenyReason, TableRef]

object DialectMapper:
  val ansi: DialectMapper   = AnsiDialectMapper
  val duckdb: DialectMapper = DuckDBDialectMapper

  def forConfig(config: Config): DialectMapper =
    config.dialect.name.toLowerCase(Locale.ROOT) match
      case "duckdb" => duckdb
      case _        => ansi

private[parser] object AnsiDialectMapper extends DialectMapper:

  def toTableRef(table: Table, config: Config): Either[DenyReason, TableRef] =
    // A name of more than three parts (a nested schema, or a server prefix) has no grantable
    // reading: refused on every dialect, not only DuckDB's, or the extra part is dropped and the
    // rest qualifies as a three-part ref some grant may cover. JSqlParser 5.4 leaves
    // `getDatabase.getServer` null for a four-part name (the extra part only shows in the
    // name-part list), so count the parts instead.
    if table.getNameParts.size > 3 then
      Left(DenyReason.NestedSchemaRef(table.getFullyQualifiedName))
    else qualify(table, config)

  private def qualify(table: Table, config: Config): Either[DenyReason, TableRef] =
    val tableName  = table.getUnquotedName
    val schemaName = Option(table.getUnquotedSchemaName)
    val dbName     = Option(table.getUnquotedDatabaseName)

    val rawDisplayName = reconstructName(dbName, schemaName, tableName)

    val resolvedSchema = schemaName.orElse(config.normalizedDefaultSchema)
    val resolvedDb     = dbName.orElse(config.normalizedDefaultDatabase)

    resolvedDb match
      case None =>
        Left(DenyReason.UnqualifiedTable(rawDisplayName, "database"))
      case Some(db) =>
        resolvedSchema match
          case None =>
            Left(DenyReason.UnqualifiedTable(rawDisplayName, "schema"))
          case Some(schema) =>
            Right(TableRef(db, schema, tableName))

  private def reconstructName(
      db: Option[String],
      schema: Option[String],
      table: String
  ): String =
    (db, schema) match
      case (Some(d), Some(s)) => s"$d.$s.$table"
      case (None, Some(s))    => s"$s.$table"
      case (Some(d), None)    => s"$d..$table"
      case (None, None)       => table

private[parser] object DuckDBDialectMapper extends DialectMapper:

  /** DuckDB partial-name resolution.
    *
    * A two-part name `X.Y` resolves as `schema=X, table=Y` under the session's default catalog
    * (ANSI semantics) -- the grant model, the demo manifests, and the RLS/CLS rewriters all qualify
    * two-part names this way. But DuckDB's runtime tries a catalog interpretation of `X` first, and
    * this gateway may have other catalogs attached on the session (the tenant-db ATTACH alias,
    * federation aliases, DuckDB built-ins like `memory`/`system`/`temp`). If `X` matches one of
    * those attached catalogs, the engine would bind `X.Y` catalog-first while the ACL check just
    * resolved it schema-first -- a potential grant mismatch. Such names are refused with
    * [[DenyReason.AmbiguousCatalogRef]] instead of guessed at; the caller must fully qualify
    * (`catalog.schema.table`).
    *
    * Three-part names (`X.Y.Z`) and single names (`X`) are handled identically to ANSI.
    *
    * String-literal file references (e.g., 'file.parquet') should be filtered by the caller before
    * calling toTableRef. If encountered here, they are treated as regular table names.
    */
  def toTableRef(table: Table, config: Config): Either[DenyReason, TableRef] =
    // DuckLake 1.1 supports nested schemas (e.g. catalog.partner.project.main.table).
    // JSqlParser stores getNameParts in reverse order: [table, leafSchema, ..., rootSchema, catalog].
    // Fold intermediate schema segments into a dotted schema path on TableRef so the catalog is
    // preserved and a >3-part name never collapses to a wrong 3-part ref.
    if table.getNameParts.size > 3 then
      val parts = table.getNameParts.asScala.toList.map(p => p.stripPrefix("\"").stripSuffix("\""))
      val tableName    = parts.head
      val dbName       = parts.last
      val nestedSchema = parts.tail.init.reverse.mkString(".")
      Right(TableRef(dbName, nestedSchema, tableName))
    else
      val tableName  = table.getUnquotedName
      val schemaName = Option(table.getUnquotedSchemaName)
      val dbName     = Option(table.getUnquotedDatabaseName)
      (dbName, schemaName) match
        case (None, Some(head))
            if config.normalizedAttachedCatalogs.contains(IdentifierFold.fold(head)) =>
          Left(DenyReason.AmbiguousCatalogRef(s"$head.$tableName", head))
        case _ =>
          AnsiDialectMapper.toTableRef(table, config)

  /** Check whether DuckDB reads a JSqlParser Table as a file rather than a table. The caller should
    * use this to filter before calling toTableRef.
    *
    * A string literal (`FROM 'x.parquet'`) is one. So is a name with a part holding a path
    * separator (a URL's `://` included) or a glob character: DuckDB 2.0 replacement-scans a name it
    * cannot resolve, its parts joined with dots, so `FROM "s3://b/x.parquet"`, `` FROM
    * `file:///d/x.csv` ``, `FROM "/d/x"."csv"` and `FROM "s3://b/x"."parquet"` read the object or
    * file exactly as the literal does (checked on the 2.0 CLI), with the node's credentials. Read
    * as a table, the name would be admitted by a wildcard grant on its schema.
    */
  def isFileReference(table: Table): Boolean =
    (table.getName != null && table.getName.startsWith("'")) ||
      Option(table.getNameParts).exists(
        _.asScala.exists(p => p != null && FileNameMarks.exists(p.contains))
      )

  // A path separator (a URL scheme's `://` holds one) or a glob character.
  private val FileNameMarks = List("/", "\\", "*", "?", "[", "{")

  /** The `unsupported` marker of a file reference ([[isFileReference]]). */
  def fileReferenceMarker(table: Table): String =
    TableExtractor.FileReferencePrefix + table.getFullyQualifiedName
