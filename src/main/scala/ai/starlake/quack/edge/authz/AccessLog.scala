package ai.starlake.quack.edge.authz

import ai.starlake.quack.edge.opa.OpaLocation
import ai.starlake.quack.edge.policy.PolicyCoverage
import ai.starlake.quack.ondemand.rbac.EffectiveSet
import ai.starlake.quack.ondemand.state.RolePermission
import ai.starlake.sql.IdentifierFold
import io.circe.{Json, JsonObject}

import java.nio.charset.StandardCharsets
import java.util.{Locale, UUID}
import scala.collection.immutable.ListMap
import scala.collection.mutable

/** Why one statement was allowed or refused, as statement history records it: filled while the
  * statement's handles are minted and its plans are decided, and emptied by [[release]] when the
  * statement ends.
  *
  * A node answers a repeated plan from its verdict cache without calling the manager. So a
  * statement that carries a log gets a `ctx` digest of its own ([[statement]], [[NodeKeys]]), and
  * its first plan on each node is always decided here.
  */
final class AccessLog(superuser: Boolean):
  import AccessLog.*

  val statement: String = UUID.randomUUID().toString

  private var snapshot: NodePolicySnapshot = NodePolicySnapshot.Empty
  private var decidedBy: Option[String]    = Option.when(superuser)(Superuser)
  private val tables                       = mutable.LinkedHashMap.empty[TableKey, Table]
  private val files                        = mutable.LinkedHashMap.empty[OpaLocation, String]
  private var refusal                      = Option.empty[Refusal]
  private var bytes                        = 0
  private var truncated                    = false
  private var released                     = false

  /** The policies signed into the statement's handle: what the node applies. */
  def applies(policies: NodePolicySnapshot): Unit = synchronized {
    if !released then snapshot = policies
  }

  def byOpa(): Unit = synchronized {
    if !released then decidedBy = Some(Opa)
  }

  /** A plan with no object and no location to ask about. */
  def noGrantNeeded(): Unit = synchronized {
    if !released && decidedBy.isEmpty then decidedBy = Some(NoGrantNeeded)
  }

  /** An allow under QoD rules: each object judged, with the permissions that cover it, and each
    * location admitted.
    */
  def byGrants(
      eff: EffectiveSet,
      judged: List[(DescribedObject, List[RolePermission])],
      locations: List[OpaLocation] = Nil
  ): Unit = synchronized {
    if judged.isEmpty && locations.isEmpty then noGrantNeeded()
    else if !released then
      decidedBy = Some(Grants)
      judged.foreach { (o, grants) =>
        val key     = TableKey(o.catalog, o.schema, o.name, o.kind, o.access, o.via)
        val applied = columnPolicies(eff, snapshot, o)
        if tables.contains(key) then addColumns(key, applied)
        else if tables.size >= MaxTables then truncated = true
        else addTable(key, eff, o, grants, applied)
      }
      locations.foreach(l => addFile(l, file(l)))
  }

  /** The first refusal of the rules: the one that ended the statement. */
  def refused(why: Refusal): Unit = synchronized {
    if !released && refusal.isEmpty then refusal = Some(why)
  }

  /** The record of a refused statement: what the rules refused it for, else `rule`, the refusal of
    * whoever stopped it without asking them. The tables and files allowed before the refusal are
    * kept with it: an earlier statement of a batch may have run, and an error text can carry what
    * the statement read.
    */
  def refusedRecord(rule: Rule): String = synchronized {
    AccessLog.refusedRecord(
      refusal.getOrElse(Refusal(rule, policies = denying(rule))),
      tables.values.map(_.text).toList,
      files.values.toList,
      truncated
    )
  }

  /** The deny policy behind a column refusal, known only when the node holds exactly one. */
  private def denying(rule: Rule): List[DenyPolicy] =
    snapshot.columns.filter(_.action == "deny") match
      case Seq(p) if rule == Rule.ColumnPolicy =>
        List(DenyPolicy(p.id, p.catalog, p.schema, p.table, p.column))
      case _ => Nil

  /** Adds what `other`, the log of a statement run for this one, was allowed. */
  def absorb(other: AccessLog): Unit =
    val (by, moreTables, moreFiles, cut) = other.held
    synchronized {
      if !released then
        by.foreach { b =>
          if decidedBy.forall(_ == NoGrantNeeded) then decidedBy = Some(b)
        }
        moreTables.foreach { (key, entry) =>
          if tables.contains(key) then addColumns(key, entry.columns)
          else if tables.size < MaxTables && fits(entry.text) then
            tables(key) = entry
            bytes += size(entry.text)
          else truncated = true
        }
        moreFiles.foreach(addFile)
        truncated ||= cut
    }

  private def held = synchronized((decidedBy, tables.toList, files.toList, truncated))

  /** The record as JSON of at most [[MaxBytes]]. None when nothing was decided, after [[release]],
    * and for a statement that failed with no more than a plan that needed no grant: that plan can
    * be one the router sent ahead of the statement.
    */
  def record(ok: Boolean = true): Option[String] = synchronized {
    decidedBy.filterNot(_ == NoGrantNeeded && !ok).map { by =>
      def array(entries: Iterable[String]) = entries.mkString("[", ",", "]")
      val fields                           = List(s""""decidedBy":"$by"""") ++
        Option.when(by == Grants)(s""""tables":${array(tables.values.map(_.text))}""") ++
        Option.when(files.nonEmpty)(s""""files":${array(files.values)}""") ++
        Option.when(truncated)(""""truncated":true""")
      fields.mkString("{", ",", "}")
    }
  }

  /** Drops everything held: the log hangs off a context kept long after the statement. What is
    * decided afterwards is ignored.
    */
  def release(): Unit = synchronized {
    released = true
    decidedBy = None
    refusal = None
    snapshot = NodePolicySnapshot.Empty
    tables.clear()
    files.clear()
    bytes = 0
  }

  /** How many bytes of entries are held. */
  private[quack] def retained: Int = synchronized(bytes)

  private def fits(entry: String): Boolean = bytes + size(entry) <= Budget

  /** One table. One too large by itself keeps its roles without its policies, or failing that only
    * its name.
    */
  private def addTable(
      key: TableKey,
      eff: EffectiveSet,
      o: DescribedObject,
      grants: List[RolePermission],
      applied: ColumnPolicies
  ): Unit =
    val full  = Table(table(eff, snapshot, o, grants), Some(applied))
    val entry =
      if size(full.text) <= Budget then full
      else
        truncated = true
        val noPolicies = Table(full.base.remove("rowPolicies"), None)
        if size(noPolicies.text) <= Budget then noPolicies
        else Table(noPolicies.base.remove("roles"), None)
    if fits(entry.text) then
      tables(key) = entry
      bytes += size(entry.text)
      if rowPolicies(snapshot, o).exists(p => isCut(p.sql)) then truncated = true
      if applied.values.exists(_.cut) then truncated = true
    else truncated = true

  /** The same table read again, with other columns: their policies join its entry. */
  private def addColumns(key: TableKey, applied: ColumnPolicies): Unit =
    tables.get(key).foreach { held =>
      val more = applied.filterNot((id, _) => held.columns.forall(_.contains(id)))
      if more.nonEmpty then
        val wider = held.copy(columns = held.columns.map(_ ++ more))
        val grown = bytes - size(held.text) + size(wider.text)
        if grown <= Budget then
          tables(key) = wider
          bytes = grown
          if more.values.exists(_.cut) then truncated = true
        else truncated = true
    }

  private def addColumns(key: TableKey, applied: Option[ColumnPolicies]): Unit =
    applied.foreach(addColumns(key, _))

  private def addFile(l: OpaLocation, entry: String): Unit =
    if !files.contains(l) then
      if files.size < MaxFiles && fits(entry) then
        files(l) = entry
        bytes += size(entry)
        if isCut(withoutSecrets(l.location)) || isCut(withoutSecrets(l.scope)) then truncated = true
      else truncated = true

object AccessLog:

  /** A record of a statement that ran with values its client bound, marked as one. */
  def markBound(record: String): String =
    io.circe.parser
      .parse(record)
      .toOption
      .flatMap(_.asObject)
      .fold(record)(o => Json.fromJsonObject(o.add("boundValues", Json.True)).noSpaces)

  val MaxTables: Int = 100
  val MaxFiles: Int  = 100
  val MaxBytes: Int  = 32 * 1024

  /** How much of a policy or a location is kept: as long as a policy may be written. One whose user
    * attributes are filled in can be longer.
    */
  val MaxTextLength: Int = 1024
  private val Budget     = MaxBytes - 128

  private final case class TableKey(
      catalog: String,
      schema: String,
      name: String,
      kind: String,
      access: String,
      via: Option[String]
  )

  /** A column policy as the record shows it; `cut` when its mask is not whole. */
  private final case class ColumnEntry(json: Json, cut: Boolean)

  /** By policy id. */
  private type ColumnPolicies = ListMap[String, ColumnEntry]

  /** One table's entry; no `columns` when its policies were dropped for size. */
  private final case class Table(base: JsonObject, columns: Option[ColumnPolicies]):
    val text: String =
      columns
        .fold(base)(c => base.add("columnPolicies", Json.arr(c.values.map(_.json).toList*)))
        .toJson
        .noSpaces

  private val Grants        = "grants"
  private val Opa           = "opa"
  private val Superuser     = "superuser"
  private val NoGrantNeeded = "noGrantNeeded"

  /** The rule that refused a statement, by the name its record gives it. */
  enum Rule(val wire: String):
    /** No grant covers an object: `objects` lists what is missing. */
    case MissingGrant extends Rule("missingGrant")

    /** The tenant's OPA policy. */
    case OpaPolicy extends Rule("opaPolicy")

    /** The token allows fewer verbs than its owner has. */
    case TokenVerbCeiling extends Rule("tokenVerbCeiling")

    /** The token may write on a branch only. */
    case TokenBranchOnly extends Rule("tokenBranchOnly")

    /** A file outside the locations the user may use, or one the statement does not spell out. */
    case FileLocation  extends Rule("fileLocation")
    case SuperuserOnly extends Rule("superuserOnly")

    /** Not available to a user a row or column policy applies to. */
    case PolicyHolder extends Rule("policyHolder")

    /** A rename, drop or retype of what a row or column policy names. */
    case PolicyTarget extends Rule("policyTarget")

    /** A write to what a row or column policy protects. */
    case ProtectedWrite extends Rule("protectedWrite")

    /** A catalog listing that cannot be narrowed to what the user may see. */
    case MetadataFilter extends Rule("metadataFilter")

    /** The policy rewrite would have read more than the statement does. */
    case PolicyRewrite  extends Rule("policyRewrite")
    case ClientDataScan extends Rule("clientDataScan")
    case OtherTenant    extends Rule("otherTenant")

    /** A function or setting QoD does not know. */
    case Unclassified extends Rule("unclassified")
    case InvalidPlan  extends Rule("invalidPlan")
    case TooDeep      extends Rule("tooDeep")

    /** What the protected-write guard refuses besides writes. */
    case ChangeFeed         extends Rule("changeFeed")
    case TimeTravel         extends Rule("timeTravel")
    case StatementScreen    extends Rule("statementScreen")
    case AmbiguousName      extends Rule("ambiguousName")
    case IncompleteAnalysis extends Rule("incompleteAnalysis")

    /** A protected table read into a write or a batch. */
    case ProtectedRead extends Rule("protectedRead")

    /** A column deny policy. */
    case ColumnPolicy extends Rule("columnPolicy")

    /** A column deny or mask on a connector scan: the node does not say which. */
    case ConnectorColumnPolicy extends Rule("columnPolicy")
    case ColumnMaskConflict    extends Rule("columnMaskConflict")
    case RowPolicyWrite        extends Rule("rowPolicyWrite")
    case ColumnPolicyWrite     extends Rule("columnPolicyWrite")
    case ReadOnlyCatalog       extends Rule("readOnlyCatalog")
    case ReservedCatalog       extends Rule("reservedCatalog")

    /** Refused at the door: the caller may not use the pool. */
    case PoolAccess extends Rule("poolAccess")

    /** The node refused it by itself, for no rule named above. */
    case Node extends Rule("node")

  // qod-node's fixed texts (column_policies.cpp, node_hooks.cpp, authz.cpp, protected_scan.cpp).
  private val NodeTexts: Map[String, Rule] = Map(
    "access to a column is denied by a column policy"                       -> Rule.ColumnPolicy,
    "field_denied: a connector scan uses a column that has a column policy" ->
      Rule.ConnectorColumnPolicy,
    "conflicting column masks" -> Rule.ColumnMaskConflict,
    "writes to a row-policy table require write-check policies, which node RLS does not yet support"
      -> Rule.RowPolicyWrite,
    "writes to a column-policy table are not supported in native CLS" -> Rule.ColumnPolicyWrite
  )

  private val ReadOnlyText = "catalog [^\n]+ is read-only".r
  private val ReservedText = "catalog [^\n]+ is reserved".r

  // describer.cpp.
  private val SuperuserText    = "function [^\n]+ is superuser-only".r
  private val UnclassifiedText = "function [^\n]+ is not classified".r
  private val LocationText     = "[^\n]+ is outside the tenant's authorized locations".r

  // locations.cpp: why a path is no location the node can judge.
  private val PathReasons = List(
    "is a relative path",
    "has an empty, '.' or '..' segment",
    "names no bucket",
    "uses a scheme QoD does not admit (only s3:// URLs and absolute local paths)",
    "carries a query string or a fragment, which QoD does not admit in an s3:// URL (httpfs reads " +
      "credentials from it)",
    "cannot be resolved: it passes through a symbolic link that leads nowhere or a folder this " +
      "node cannot read",
    "is not an absolute path with a drive letter"
  ).map(" " + _)

  // screen_rules.cpp, and describer.cpp for a view that lists every catalog.
  private val SuperuserTexts = Set(
    "EXPORT DATABASE is reserved to superusers",
    "CREATE MACRO is reserved to superusers",
    "secrets are reserved to superusers",
    "CONNECT and DISCONNECT are reserved to superusers",
    "external resources are reserved to superusers: they run SQL no screen sees",
    "LOAD or INSTALL of a file, a URL or a repository, and extension repositories, are reserved " +
      "to superusers",
    "SHOW and DESCRIBE listings are reserved to superusers (they list every attached catalog; " +
      "duckdb_tables() and information_schema.tables list what you are granted)",
    "DESCRIBE, SHOW and SUMMARIZE of a table or query are reserved to superusers " +
      "(duckdb_tables() and duckdb_columns() list the same)"
  )
  private val ReservedNameText =
    ("(PRAGMA )?\\S+ is reserved to superusers" +
      "(: it runs SQL no screen sees|: it lists the objects of every catalog)?").r
  private val ReservedSettingText = "SET and RESET of \\S+ are reserved to superusers".r
  private val TableFunctionText   = "table function ([^\n]+) is not available to non-superusers".r

  private def isPathText(text: String): Boolean =
    !text.contains('\n') && PathReasons.exists(r => text.length > r.length && text.endsWith(r))

  private def isSuperuserText(text: String): Boolean =
    SuperuserTexts(text) ||
      List(SuperuserText, ReservedNameText, ReservedSettingText)
        .exists(_.matches(text))

  /** The node has one text for a table function reserved to superusers and for a name it knows as
    * another kind of function only (`FROM lower('x')`).
    */
  private def tableFunctionRule(text: String): Option[Rule] = text match
    case TableFunctionText(name) if FunctionClasses.isTableFunction(name) =>
      Some(Rule.SuperuserOnly)
    case TableFunctionText(_) => Some(Rule.Unclassified)
    case _                    => None

  /** The rule behind a refusal the node made alone, from its whole text after the `QoD: ` prefix:
    * anything else, a text that only quotes one included, is [[Rule.Node]]. `screened`: it has the
    * parse screen's form. The screen knows no policy and a user's `error()` can copy its form (the
    * router then books no denial), so that form never names a policy rule.
    */
  def nodeRule(text: String, screened: Boolean): Rule =
    NodeTexts
      .get(text)
      .filterNot(_ => screened)
      .getOrElse(
        if ReadOnlyText.matches(text) then Rule.ReadOnlyCatalog
        else if ReservedText.matches(text) then Rule.ReservedCatalog
        else if isSuperuserText(text) then Rule.SuperuserOnly
        else if UnclassifiedText.matches(text) then Rule.Unclassified
        else if LocationText.matches(text) || isPathText(text) then Rule.FileLocation
        else tableFunctionRule(text).getOrElse(Rule.Node)
      )

  /** What a rule refused: `verb` is the grant it takes, on `via` when the object is read through a
    * secure view.
    */
  final case class RefusedObject(
      catalog: String,
      schema: String,
      name: String,
      kind: String,
      access: String,
      verb: String,
      via: Option[String]
  )

  final case class DenyPolicy(
      id: String,
      catalog: String,
      schema: String,
      table: String,
      column: String
  )

  final case class Refusal(
      rule: Rule,
      objects: List[RefusedObject] = Nil,
      location: Option[String] = None,
      policies: List[DenyPolicy] = Nil
  )

  /** `r` as the record of a refused statement, of at most [[MaxBytes]], with the `tables` and
    * `files` allowed before it. A long list of refused objects leaves them half of the room.
    */
  def refusedRecord(
      r: Refusal,
      tables: List[String] = Nil,
      files: List[String] = Nil,
      truncated: Boolean = false
  ): String =
    val entries = r.objects.distinct.map(o =>
      Json
        .obj(
          (named(o.catalog, o.schema, o.name, o.kind, "name") ++ List(
            "kind"   -> str(o.kind),
            "access" -> str(o.access),
            "verb"   -> str(o.verb)
          ) ++ o.via.map("via" -> str(_)))*
        )
        .noSpaces
    )
    val bare     = r.location.map(withoutSecrets)
    val location = bare.map(l => text(l).noSpaces)
    val policies = r.policies.map(p =>
      Json
        .obj(
          "id"      -> str(p.id),
          "catalog" -> str(p.catalog),
          "schema"  -> str(p.schema),
          "table"   -> str(p.table),
          "column"  -> str(p.column)
        )
        .noSpaces
    )
    val denied =
      Option.when(policies.nonEmpty)(s""""policies":${policies.mkString("[", ",", "]")}""")
    val allowed = (tables ++ files).map(size).sum
    val limit   = math.max(Budget / 2, Budget - allowed)
    val kept    =
      fitting(entries.take(MaxTables), limit - location.fold(0)(size) - denied.fold(0)(size))
    val fields = List(s""""rule":"${r.rule.wire}"""") ++
      Option.when(kept.nonEmpty)(s""""objects":${kept.mkString("[", ",", "]")}""") ++
      location.map(l => s""""location":$l""") ++
      denied
    val refusal    = s""""refusal":${fields.mkString("{", ",", "}")}"""
    val keptTables = fitting(tables, Budget - size(refusal))
    val keptFiles  = fitting(files, Budget - size(refusal) - keptTables.map(size).sum)
    val cut        = truncated || kept.size < entries.size || keptTables.size < tables.size ||
      keptFiles.size < files.size || bare.exists(isCut)
    val all = List(refusal) ++
      Option.when(keptTables.nonEmpty)(s""""tables":${keptTables.mkString("[", ",", "]")}""") ++
      Option.when(keptFiles.nonEmpty)(s""""files":${keptFiles.mkString("[", ",", "]")}""") ++
      Option.when(cut)(""""truncated":true""")
    all.mkString("{", ",", "}")

  /** The first of `entries` that `room` bytes hold. */
  private def fitting(entries: List[String], room: Int): List[String] =
    entries
      .zip(entries.scanLeft(0)((held, e) => held + size(e)).tail)
      .takeWhile((_, held) => held <= room)
      .map((e, _) => e)

  private def size(entry: String): Int = entry.getBytes(StandardCharsets.UTF_8).length + 1

  private def file(l: OpaLocation): String =
    Json
      .obj(
        List(
          "access"     -> str(l.access),
          "location"   -> text(withoutSecrets(l.location)),
          "via"        -> str(l.via),
          "admittedBy" -> text(withoutSecrets(l.scope))
        )*
      )
      .noSpaces

  /** A URL without its user info, query string and fragment, any of which can hold a credential. */
  private[authz] def withoutSecrets(location: String): String =
    location.indexOf("://") match
      case -1 => location
      case i  =>
        val rest      = location.substring(i + 3)
        val end       = rest.indexWhere(c => c == '?' || c == '#')
        val kept      = if end < 0 then rest else rest.substring(0, end)
        val authority = kept.takeWhile(_ != '/')
        val at        = authority.lastIndexOf('@')
        // In an Azure URL the part before @ names the container, unless it holds a password.
        val container = AzureSchemes.contains(location.substring(0, i).toLowerCase(Locale.ROOT)) &&
          !authority.take(at.max(0)).contains(':')
        location.substring(0, i + 3) + kept.substring(if container then 0 else at + 1) +
          (if end < 0 then "" else "?...")

  private val AzureSchemes = Set("abfs", "abfss", "wasb", "wasbs")

  // jsonb cannot hold a NUL character.
  private def str(s: String): Json      = Json.fromString(s.replace("\u0000", ""))
  private def text(s: String): Json     = str(s.take(MaxTextLength))
  private def isCut(s: String): Boolean = s.length > MaxTextLength

  /** An object's name, its parts apart: a part can hold a dot. A schema has no name below it. */
  private def named(
      catalog: String,
      schema: String,
      name: String,
      kind: String,
      field: String
  ): List[(String, Json)] =
    List("catalog" -> str(catalog), "schema" -> str(schema)) ++
      Option.when(kind != "schema")(field -> str(name))

  // The node applies policies to base table scans only.
  private def covers(c: String, s: String, t: String, o: DescribedObject): Boolean =
    o.kind == "table" && PolicyCoverage.covers(c, s, t, o.catalog, o.schema, o.name)

  private def rowPolicies(snapshot: NodePolicySnapshot, o: DescribedObject): List[NodeRowPolicy] =
    snapshot.rows.filter(p => covers(p.catalog, p.schema, p.table, o))

  /** The policies the node applies to the columns `o` reads, chosen per column as it does
    * (column_policies.cpp, `Chosen`): a deny first, then a policy naming the table over one for
    * every table. The node describes a plan with its row policies in it, so a column only a
    * predicate reads counts as read.
    */
  private def columnPolicies(
      eff: EffectiveSet,
      snapshot: NodePolicySnapshot,
      o: DescribedObject
  ): ColumnPolicies =
    val covering = snapshot.columns.filter(p => covers(p.catalog, p.schema, p.table, o))
    val applied  =
      if covering.isEmpty then Nil
      else
        o.columns.flatMap { column =>
          val on             = covering.filter(p => IdentifierFold.same(p.column, column))
          val (denies, rest) = on.partition(_.action == "deny")
          val named          = rest.filter(_.table != "*")
          if denies.nonEmpty then denies else if named.nonEmpty then named else rest
        }
    ListMap.from(applied.map { p =>
      val role = eff.columnPolicies.find(_.id == p.id).map(s => str(roleName(eff, s.roleId)))
      p.id -> ColumnEntry(
        Json.obj(
          List(
            "id"     -> str(p.id),
            "role"   -> role.getOrElse(Json.Null),
            "column" -> str(p.column),
            "action" -> str(p.action)
          ) ++ Option.when(p.action == "mask")("mask" -> text(p.sql))*
        ),
        cut = p.action == "mask" && isCut(p.sql)
      )
    })

  private def roleName(eff: EffectiveSet, id: String): String =
    (eff.identityRoles ++ eff.roles).findLast(_.id == id).fold(id)(_.name)

  private def table(
      eff: EffectiveSet,
      snapshot: NodePolicySnapshot,
      o: DescribedObject,
      grants: List[RolePermission]
  ): JsonObject =
    def role(id: String): Json = str(roleName(eff, id))
    val roles = grants.groupBy(_.roleId).toList.sortBy((id, _) => id).map { (id, held) =>
      val direct = eff.directRoles.exists(_.id == id)
      val groups = eff.groups.filter(g => eff.groupRoles.get(g.id).exists(_.contains(id)))
      Json.obj(
        List(
          "id"     -> str(id),
          "name"   -> role(id),
          "direct" -> Json.fromBoolean(direct),
          "groups" -> Json.arr(
            groups.map(g =>
              Json.obj(
                List("id" -> str(g.id), "name" -> str(g.name)) ++
                  Option.when(eff.claimGroups.contains(g.id))("tokenClaim" -> Json.True)*
              )
            )*
          ),
          "grants" -> Json.arr(
            held
              .map(p => str(s"${p.verb} ${p.catalogName}.${p.schemaName}.${p.tableName}"))
              .distinct*
          )
        ) ++ Option.when(!direct && groups.isEmpty)("tokenClaim" -> Json.True)*
      )
    }
    val rows = rowPolicies(snapshot, o).map { p =>
      val stored = eff.rowPolicies.find(_.id == p.id)
      Json.obj(
        "id"        -> str(p.id),
        "name"      -> str(stored.fold("")(_.name)),
        "role"      -> stored.fold(Json.Null)(s => role(s.roleId)),
        "predicate" -> text(p.sql)
      )
    }
    JsonObject.fromIterable(
      named(o.catalog, o.schema, o.name, o.kind, "table") ++ List(
        "access"      -> str(o.access),
        "roles"       -> Json.arr(roles*),
        "rowPolicies" -> Json.arr(rows*)
      ) ++ o.via.map("via" -> str(_))
    )
