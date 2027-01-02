// src/main/scala/ai/starlake/quack/ondemand/manifest/ManifestImporter.scala
package ai.starlake.quack.ondemand.manifest

import ai.starlake.quack.ondemand.initsql.InitSqlTrust
import ai.starlake.quack.model.{
  AutoscaleBand,
  FederatedSecret,
  FederatedSource,
  FederatedSourceType,
  Names,
  NodePlacement,
  NodeToleration,
  Pool,
  PoolCohort,
  RoleDistribution,
  SplitSettings,
  Tenant,
  TenantAcl,
  TenantDb,
  TenantDbKind
}
import ai.starlake.quack.ondemand.EncryptionKeyGen
import ai.starlake.quack.mcp.McpToolCatalog
import ai.starlake.quack.ondemand.auth.{PatLifetime, TenantSignInWrite, TokenRestriction}
import ai.starlake.quack.ondemand.branch.BranchNames
import ai.starlake.quack.ondemand.federation.FederatedSourceRules
import ai.starlake.quack.ondemand.rbac.PolicyScope
import ai.starlake.quack.ondemand.state.{
  BuiltinRbac,
  ControlPlaneStore,
  DeclaredPat,
  EmailPolicy,
  FederatedSourceStore,
  PatDeclared,
  PoolPermission,
  RbacGroup,
  RbacRole,
  RoleColumnPolicy,
  RolePermission,
  RoleRowPolicy,
  RowPolicyCommand,
  RowPolicyName,
  UserKind
}
import com.typesafe.scalalogging.LazyLogging

import java.util.Locale

object ManifestImporter extends LazyLogging:

  type ValidationResult = Either[List[String], Unit]

  /** Whether a pool's statement time limit a manifest import writes (only superusers import) is a
    * superuser's, as [[ai.starlake.quack.ondemand.initsql.InitSqlTrust.onImport]] decides for
    * initSql: the manifest's own flag when it carries one (an exported pool says who set it, so
    * export then import lifts no tenant admin's limit past the manager's), else a superuser's,
    * except that a pool whose limit the manifest leaves unchanged keeps its stored flag. Never for
    * no limit of the pool's own. `existing` is the stored pool's (limit, flag).
    */
  def statementTimeoutBySuperuser(
      seconds: Option[Int],
      declared: Option[Boolean],
      existing: Option[(Option[Int], Boolean)]
  ): Boolean =
    seconds.isDefined && (declared match
      case Some(flag) => flag
      case None       =>
        existing match
          case Some((stored, flag)) if stored == seconds => flag
          case _                                         => true)

  // ------------------------------------------------------------------
  // tenant names
  // ------------------------------------------------------------------

  /** The tenant of `tenants` a manifest names by its id, in any letter case; None for anything
    * else. A display name never resolves: it is a label, and it can equal another tenant's id.
    */
  private[ondemand] def tenantNamed(tenants: List[Tenant], name: String): Option[Tenant] =
    tenants
      .find(_.id == name)
      .orElse(tenants.find(_.id == name.toLowerCase(Locale.ROOT)))

  /** `written` with every tenant it names, entries and references alike, written as the tenant's
    * id: the stored one, else the one this import creates for an entry, whose name it lowercases.
    * What follows then compares ids alone. A reference to neither stays as written, for the error
    * that refuses it, and so does an entry naming a stored display name ([[labelledEntries]]).
    */
  private def withTenantIds(written: ConfigManifest, stored: List[Tenant]): ConfigManifest =
    val labelled = labelledEntries(written, stored).map(_._1).toSet
    val entries  = written.tenants.map { t =>
      if labelled(t.name) then t
      else
        t.copy(name =
          tenantNamed(stored, t.name).map(_.id).getOrElse(t.name.toLowerCase(Locale.ROOT))
        )
    }
    val listed                     = entries.map(_.name).toSet
    def idOf(name: String): String =
      tenantNamed(stored, name)
        .map(_.id)
        .orElse(List(name, name.toLowerCase(Locale.ROOT)).find(listed.contains))
        .getOrElse(name)
    def grants(gs: List[ManifestPoolGrant]) = gs.map(g => g.copy(tenant = g.tenant.map(idOf)))
    written.copy(
      tenants = entries,
      roles = written.roles.map(r => r.copy(tenant = idOf(r.tenant))),
      groups = written.groups
        .map(g => g.copy(tenant = idOf(g.tenant), poolGrants = grants(g.poolGrants))),
      users = written.users
        .map(u => u.copy(tenant = u.tenant.map(idOf), poolGrants = grants(u.poolGrants)))
    )

  /** The tenant entries of `m` named by a stored tenant's display name, each with that tenant: an
    * older manifest, which this import would otherwise turn into a second tenant. A new tenant may
    * still take the display name of a tenant the manifest lists by its id.
    */
  private def labelledEntries(m: ConfigManifest, stored: List[Tenant]): List[(String, Tenant)] =
    val listed = m.tenants.flatMap(t => tenantNamed(stored, t.name)).map(_.id).toSet
    m.tenants
      .map(_.name)
      .distinct
      .filter(tenantNamed(stored, _).isEmpty)
      .flatMap(n => stored.find(t => t.displayName == n && !listed(t.id)).map(n -> _))

  /** Why `name`, a stored tenant's display name, names no tenant. It gives the id to write: only a
    * superuser imports a manifest.
    */
  private def displayNameError(name: String, tenant: Tenant): String =
    s"tenant '$name' is a display name, and a manifest names a tenant by its id: write " +
      s"'${tenant.id}'"

  /** The display name this import leaves on the tenant of `mt`: the entry's, else the one `stored`
    * holds, else the tenant's id. A blank one is none.
    */
  private def labelOf(mt: ManifestTenant, stored: Option[Tenant]): String =
    val written = mt.displayName.trim
    if written.nonEmpty then written
    else stored.map(_.displayName).filter(_.trim.nonEmpty).getOrElse(mt.name)

  /** One error per entry of `entries` whose display name another tenant holds when that entry is
    * written, entries being written in order: the store keeps display names unique, and would fail
    * part way.
    */
  private def takenLabels(entries: List[ManifestTenant], stored: List[Tenant]): List[String] =
    val held = stored.map(t => t.id -> t.displayName).toMap
    entries
      .foldLeft((List.empty[String], held)) { case ((errs, held), mt) =>
        val label = labelOf(mt, stored.find(_.id == mt.name))
        held.collectFirst { case (id, `label`) if id != mt.name => id } match
          case Some(other) =>
            (
              errs :+ s"tenant '${mt.name}': display name '$label' is taken by tenant '$other'",
              held
            )
          case None => (errs, held.updated(mt.name, label))
      }
      ._1

  // ------------------------------------------------------------------
  // validate
  // ------------------------------------------------------------------

  def validate(
      written: ConfigManifest,
      store: ControlPlaneStore,
      tenantFilesRoot: Option[String] = None,
      rbacOnly: Boolean = false
  ): ValidationResult =
    val errs = scala.collection.mutable.ListBuffer.empty[String]

    if written.apiVersion != ConfigManifest.ApiVersion then
      errs += s"apiVersion '${written.apiVersion}' is not supported (expected '${ConfigManifest.ApiVersion}')"

    // Tenants in YAML + tenants already in the DB form the set of valid tenants
    // a user/role/group may reference.
    val storedTenants = store.listTenants()
    // From here on every tenant is named by its id, as apply() names it.
    val m            = withTenantIds(written, storedTenants)
    val knownTenants = m.tenants.map(_.name).toSet ++ storedTenants.map(_.id)
    val labelled     = labelledEntries(m, storedTenants)
    labelled.foreach((name, t) => errs += displayNameError(name, t))
    errs ++= takenLabels(m.tenants.filterNot(t => labelled.exists(_._1 == t.name)), storedTenants)
    def displayNameRefusal(name: String): Option[String] =
      if knownTenants.contains(name) then None
      else storedTenants.find(_.displayName == name).map(displayNameError(name, _))
    def unknownTenant(name: String): String =
      displayNameRefusal(name).getOrElse(s"tenant '$name' not in YAML or DB")

    // ACL: pure checks (mode / opaUrl / opaPolicyPath validity, and a redacted opaToken with
    // nothing on file to reuse) run here, before apply() writes a single row. Moving this out of
    // the per-tenant apply() loop is what stops an invalid acl on tenant B from being discovered
    // only after tenant A's pools have already been upserted -- validate() always runs in full,
    // and apply() only starts writing once validate() returns Right.
    m.tenants.foreach { t =>
      t.acl.foreach { incoming =>
        val existingAcl =
          storedTenants
            .find(_.id == t.name)
            .map(_.acl)
            .getOrElse(TenantAcl())
        importAcl(t.name, Some(incoming), existingAcl).left.foreach(err => errs += err)
      }
    }

    // Sign-in secret: pure checks too, for the same reason. A client secret together with a
    // clientSecretRef, a redacted clientSecret with no stored value to keep or with an issuerUrl the
    // stored value was not saved with, and an authConfig carrying a clientSecret key all fail the
    // import before apply() writes a single row.
    m.tenants.foreach { t =>
      val existing = storedTenants.find(_.id == t.name)
      clientSecretInConfigError(t).foreach(err => errs += err)
      importClientSecret(t, existing).left.foreach(err => errs += err)
    }

    // Validate every definition before any tenant, role or policy row changes. Imports share
    // the exact REST/SQL definition contract; an invalid mask never enters query-time transport.
    m.roles.foreach { role =>
      role.columnPolicies.foreach { p =>
        ai.starlake.quack.edge.cls.ColumnPolicyDefinition
          .validate(
            p.catalog,
            p.schema,
            p.table,
            p.column,
            p.action,
            p.transformSql
          )
          .left
          .foreach(reason => errs += s"role '${role.name}' column policy '${p.column}': $reason")
      }
    }

    // Dup detection
    def dup[A, K](xs: List[A], key: A => K, label: String): Unit =
      xs.groupBy(key).collect {
        case (k, vs) if vs.size > 1 =>
          errs += s"duplicate $label: $k"
      }
    dup(m.tenants, _.name, "tenant name")
    dup(m.roles, r => (r.tenant, r.name), "role (tenant, name)")
    dup(m.groups, g => (g.tenant, g.name), "group (tenant, name)")
    dup(m.users, u => (u.tenant, u.username), "user (tenant, username)")

    // Per-tenant nested duplicates
    m.tenants.foreach { t =>
      dup(t.tenantDbs, _.name, s"tenant-db within ${t.name}")
      dup(t.pools, _.name, s"pool within ${t.name}")
    }

    // Metastore keys, like database/create: before apply() writes a single row.
    errs ++= metastoreKeyErrors(m)

    // Cross-references
    m.users.foreach { u =>
      u.tenant.foreach { tn =>
        if !knownTenants.contains(tn) then errs += s"user '${u.username}': ${unknownTenant(tn)}"
      }
      // Every tenant carries the built-ins (seeded or healed by apply), so a tenant user may
      // reference them without the manifest declaring them. A superuser has no tenant and
      // therefore no built-ins.
      val rolesInTenant =
        m.roles.filter(_.tenant == u.tenant.getOrElse("")).map(_.name).toSet ++
          u.tenant.map(_ => BuiltinRbac.RoleNames).getOrElse(Set.empty)
      val groupsInTenant =
        m.groups.filter(_.tenant == u.tenant.getOrElse("")).map(_.name).toSet ++
          u.tenant.map(_ => BuiltinRbac.GroupNames).getOrElse(Set.empty)
      u.roles.foreach { r =>
        if !rolesInTenant.contains(r) then
          errs += s"user '${u.username}' references role '$r' not defined in tenant '${u.tenant.getOrElse("(superuser)")}'"
      }
      u.groups.foreach { g =>
        if !groupsInTenant.contains(g) then
          errs += s"user '${u.username}' references group '$g' not defined in tenant '${u.tenant.getOrElse("(superuser)")}'"
      }
    }

    m.roles.foreach { r =>
      // The create's definition contract (scope and predicate), shared by the full import and the
      // RBAC-only import: a blank scope matches no table and would leave it unfiltered.
      r.rowPolicies.foreach { p =>
        val table = s"${p.catalog}.${p.schema}.${p.table}"
        p.name.foreach { n =>
          RowPolicyName
            .validate(n)
            .left
            .foreach(reason => errs += s"role '${r.name}': row policy on $table: $reason")
        }
        RowPolicyCommand.parse(p.command) match
          case None =>
            errs += s"role '${r.name}': row policy on $table: unknown command ${p.command}; " +
              "use ALL, SELECT, INSERT, UPDATE or DELETE"
          case Some(cmd) =>
            ai.starlake.quack.edge.rls.RowPolicyDefinition
              .validate(p.catalog, p.schema, p.table, cmd, Some(p.predicateSql), p.withCheckSql)
              .left
              .foreach(reason => errs += s"role '${r.name}': invalid row policy on $table: $reason")
      }
      if !knownTenants.contains(r.tenant) then
        errs += s"role '${r.name}': ${unknownTenant(r.tenant)}"
    }
    errs ++= policyScopeCollisions(m)
    // Rules 4 and 5 per tenant. A tenant not stored yet holds no policy outside the manifest.
    m.roles
      .groupBy(_.tenant)
      .toList
      .sortBy(_._1)
      .foreach { case (tenant, roles) =>
        val held =
          if storedTenants.exists(_.id == tenant) then
            heldOutside(store, tenant, roles.map(_.name).toSet, rbacOnly)
          else Map.empty
        errs ++= rowPolicyNameErrors(tenant, roles, held)
      }
    m.groups.foreach { g =>
      if !knownTenants.contains(g.tenant) then
        errs += s"group '${g.name}': ${unknownTenant(g.tenant)}"
      val rolesInTenant =
        m.roles.filter(_.tenant == g.tenant).map(_.name).toSet ++ BuiltinRbac.RoleNames
      g.roles.foreach { rn =>
        if !rolesInTenant.contains(rn) then
          errs += s"group '${g.name}' references role '$rn' not defined in tenant '${g.tenant}'"
      }
    }

    // Reserved `qod_` names: the importer writes the store directly (no supervisor guard), so it
    // refuses here anything but a built-in in its exact built-in shape. Such an entry is a no-op
    // on apply; the built-in rows themselves are seeded or healed by the tenant pass.
    m.roles.foreach { r =>
      if BuiltinRbac.isReserved(r.name) && !isExactBuiltinRole(r) then
        errs += s"role '${r.name}' in tenant '${r.tenant}': the qod_ prefix is reserved for " +
          "built-ins, and a built-in may only appear in its exact built-in shape"
    }
    m.groups.foreach { g =>
      val ok = BuiltinRbac.GroupNames.contains(g.name) && g.roles.isEmpty && g.poolGrants.isEmpty
      if BuiltinRbac.isReserved(g.name) && !ok then
        errs += s"group '${g.name}' in tenant '${g.tenant}': the qod_ prefix is reserved for " +
          "built-ins, and a built-in group carries no roles and no pool grants"
    }

    // The line the node launchers write around a tenant's initSql section (InitSqlTrust).
    m.tenants.foreach { t =>
      t.tenantDbs.foreach { d =>
        ai.starlake.quack.ondemand.initsql.InitSqlTrust
          .markerRefusal(d.initSql)
          .foreach(msg => errs += s"tenant '${t.name}' tenant-db '${d.name}': $msg")
      }
      t.pools.foreach { p =>
        ai.starlake.quack.ondemand.initsql.InitSqlTrust
          .markerRefusal(p.initSql)
          .foreach(msg => errs += s"tenant '${t.name}' pool '${p.name}': $msg")
      }
    }

    // Pools reference their tenant-db by name (sibling check, no DB lookup needed)
    m.tenants.foreach { t =>
      val dbNames = t.tenantDbs.map(_.name).toSet
      t.pools.foreach { p =>
        if !dbNames.contains(p.tenantDb) then
          errs += s"tenant '${t.name}' pool '${p.name}': tenantDb '${p.tenantDb}' not declared under tenant"
        // Reject a malformed demand scale-out band (one-sided, inverted,
        // below the write-capable floor, over the hard cap, or outside the
        // declared size) the same way -- accumulate rather than throw. The
        // manifest has no operator-configured autoscale.hardCap, so the
        // importer admits any cap the pool's own size satisfies.
        val dist = RoleDistribution(
          writeonly = p.roleDistribution.writeonly,
          readonly = p.roleDistribution.readonly,
          dual = p.roleDistribution.dual
        )
        AutoscaleBand
          .validate(p.minNodes, p.maxNodes, dist, size = dist.total, hardCap = Int.MaxValue)
          .foreach { msg =>
            errs += s"tenant '${t.name}' pool '${p.name}': $msg"
          }
        // A statement time limit is seconds, 0 for none, or absent for the manager's.
        p.statementTimeoutSec.filter(_ < 0).foreach { v =>
          errs += s"tenant '${t.name}' pool '${p.name}': statementTimeoutSec $v is negative " +
            "(seconds, 0 for no limit, or absent for the manager's)"
        }
        if p.exports && BranchNames.isBranchPool(p.name) then
          errs += s"tenant '${t.name}' pool '${p.name}': a branch's pool cannot be the pool for " +
            "exports"
        // Per-cohort sums must match the pool's roleDistribution and total.
        if p.cohorts.nonEmpty then
          val sumW = p.cohorts.map(_.distribution.writeonly).sum
          val sumR = p.cohorts.map(_.distribution.readonly).sum
          val sumD = p.cohorts.map(_.distribution.dual).sum
          val rd   = p.roleDistribution
          if sumW != rd.writeonly || sumR != rd.readonly || sumD != rd.dual then
            errs += s"tenant '${t.name}' pool '${p.name}': cohort distributions " +
              s"sum to (wo=$sumW, ro=$sumR, dual=$sumD) but pool roleDistribution is " +
              s"(wo=${rd.writeonly}, ro=${rd.readonly}, dual=${rd.dual})"
      }
      // One pool of a database takes its exports.
      t.pools.filter(_.exports).groupBy(_.tenantDb).foreach { (db, ps) =>
        if ps.sizeIs > 1 then
          errs += s"tenant '${t.name}' tenant-db '$db': exports is true on " +
            s"${ps.map(p => s"'${p.name}'").sorted.mkString(", ")}; at most one pool of a database " +
            "has it"
      }
    }

    // Authorized locations: the add rules, before apply() writes a single row.
    m.tenants.foreach { t =>
      t.locations.foreach { ls =>
        val resolved = ls.map(l => resolveLocation(t.name, t.name, l, tenantFilesRoot))
        resolved.foreach(_.left.foreach(errs += _))
        // On the stored spelling: /srv/a and /srv/a/ are one location.
        dup(
          resolved.collect { case Right(a) => a.location },
          identity,
          s"location within ${t.name}"
        )
      }
    }

    // Branches: a branch names its parent among its own tenant's databases in the manifest (a
    // tenant of the manifest keeps exactly the manifest's databases).
    m.tenants.foreach { t =>
      val names = t.tenantDbs.map(_.name).toSet
      t.tenantDbs.foreach { d =>
        d.branchOf.foreach { parent =>
          if parent == d.name then
            errs += s"tenant '${t.name}' tenant-db '${d.name}': branchOf names itself"
          else if !names.contains(parent) then
            errs += s"tenant '${t.name}' tenant-db '${d.name}': branchOf '$parent' is not a " +
              "tenant-db of this tenant in the manifest"
        }
      }
    }

    // Account kinds, stored in their one spelling: an unknown or padded one (" admin ") would be
    // no recognized kind once stored.
    m.users.foreach { u =>
      UserKind.normalize(u.kind).left.foreach(msg => errs += s"user '${u.username}': $msg")
    }

    // Maximum token lifetimes: 0 or at least an hour, and none on a tenant-less user. A value
    // above the ceiling is accepted (kept, capped at use; apply logs it).
    def ttlError(v: Long): Option[String] = PatLifetime.valueError(v, 0L).map(_._2)
    m.tenants.foreach { t =>
      t.patMaxTtlSec.flatMap(ttlError).foreach(msg => errs += s"tenant '${t.name}': $msg")
      t.accessDecisions.filterNot(Tenant.AccessDecisionModes.contains).foreach { _ =>
        errs += s"tenant '${t.name}': accessDecisions must be one of on, off, default"
      }
    }
    m.users.foreach { u =>
      u.patMaxTtlSec.foreach { v =>
        if u.tenant.isEmpty && v != 0 then
          errs += s"user '${u.username}': a superuser or staff account takes no patMaxTtlSec; " +
            "only QOD_PAT_MAX_TTL_SEC bounds its tokens"
        else ttlError(v).foreach(msg => errs += s"user '${u.username}': $msg")
      }
    }

    errs ++= platformRoleErrors(m)
    errs ++= tokenErrors(m)

    // Database kinds: apply() would refuse one only after the replace passes ran.
    m.tenants.foreach { t =>
      t.tenantDbs.foreach { d =>
        TenantDbKind
          .fromWire(d.kind)
          .left
          .foreach(err => errs += s"tenant '${t.name}' tenant-db '${d.name}': $err")
      }
    }

    // Pool grants. apply() stores a grant naming no pool as "every pool of the tenant", so a pool
    // or tenant name that resolves to nothing must be refused, never stored as a wider grant. A
    // grant reaches only its owner's own tenant; a superuser's names its tenant. A tenant of the
    // manifest has exactly the manifest's pools after apply() (its replace pass deletes the rest);
    // any other tenant keeps the stored ones.
    def poolsAfterApply(tenant: String): Set[String] =
      m.tenants.find(_.name == tenant) match
        case Some(t) => t.pools.map(_.name).toSet
        case None    =>
          store
            .listTenantDbs(tenant)
            .flatMap(d => store.listPools(d.id))
            .map(_.name)
            .toSet
    def grantErrors(owner: String, home: Option[String], g: ManifestPoolGrant): List[String] =
      (home, g.tenant) match
        case (Some(h), Some(q)) if h != q && displayNameRefusal(q).isEmpty =>
          List(s"$owner: pool grant into tenant '$q', outside its own tenant '$h'")
        case (None, None) =>
          List(s"$owner: a superuser's pool grant must name its tenant")
        case _ =>
          val target = g.tenant.orElse(home).get
          if !knownTenants.contains(target) then
            val unknown = s"pool grant into tenant '$target', which is not in YAML or DB"
            List(s"$owner: ${displayNameRefusal(target).getOrElse(unknown)}")
          else
            g.pool
              .filterNot(poolsAfterApply(target).contains)
              .map(p => s"$owner: pool grant names pool '$p', which tenant '$target' does not have")
              .toList
    m.users.foreach { u =>
      u.poolGrants.foreach(g => errs ++= grantErrors(s"user '${u.username}'", u.tenant, g))
    }
    m.groups.foreach { g =>
      g.poolGrants.foreach(pg =>
        errs ++= grantErrors(s"group '${g.name}' in tenant '${g.tenant}'", Some(g.tenant), pg)
      )
    }

    // Workload issuers: the REST rules (WorkloadRules), before apply() writes a single row. A
    // mapping names a user of the issuer's own tenant, stored or created by this manifest; a user
    // of another tenant and a tenant-less row (a superuser, staff) are refused, as
    // tenant/workload/mapping/create refuses them: the store does not tie a mapping's user to its
    // issuer's tenant.
    m.tenants.foreach { t =>
      t.workloadIssuers.foreach { wis =>
        val tenantId = t.name
        val resolved = wis.map(wi => resolveWorkloadIssuer(t.name, wi))
        resolved.foreach(_.left.foreach(errs += _))
        val ok = resolved.collect { case Right(r) => r }
        dup(ok, _.name.toLowerCase(Locale.ROOT), s"workload issuer within ${t.name}")
        dup(ok, _.issuerKey, s"workload issuer key within ${t.name}")
        def manifestUser(name: String) =
          m.users.exists(u => u.username == name && u.tenant.contains(tenantId))
        def storedUser(name: String) =
          storedTenants.exists(_.id == tenantId) &&
            store.findUser(Some(tenantId), name).exists(_.tenant.contains(tenantId))
        ok.foreach { r =>
          dup(
            r.mappings.map(_._1),
            identity,
            s"workload mapping subject within ${t.name}/${r.name}"
          )
          r.mappings.foreach { (subject, user) =>
            if !manifestUser(user) && !storedUser(user) then
              errs += notTenantUser(t.name, r.name, subject, user)
          }
        }
      }
    }

    if errs.isEmpty then Right(()) else Left(errs.toList)

  /** The manifest's platform roles and staff users (issue #274), as the platform role endpoints and
    * `user/create` judge them: a role name is non-blank, unpadded, not the reserved `superuser` and
    * unique ignoring case; only a tenant-less staff user holds platform roles, a staff user has no
    * tenant, and a staff user's role names one of the manifest's roles, ignoring case. Permissions
    * are not checked against the loaded modules: a backup always restores, and boot reports a
    * permission no module declares.
    */
  private def platformRoleErrors(m: ConfigManifest): List[String] =
    val errs     = scala.collection.mutable.ListBuffer.empty[String]
    val reserved = ai.starlake.quack.ondemand.rbac.PlatformPermissions.ReservedRoleName
    val names    = m.platformRoles.map(_.name)
    names.zipWithIndex.foreach { (n, i) =>
      if n.trim.isEmpty then errs += s"platform role '$n': a platform role needs a name"
      else if n != n.trim then
        errs += s"platform role '$n': the name has leading or trailing spaces"
      else if n.equalsIgnoreCase(reserved) then
        errs += s"platform role '$n': the name '$reserved' is reserved: superusers hold every " +
          "permission"
      names.take(i).find(_.equalsIgnoreCase(n)).foreach { prev =>
        val pair = List(prev, n).sorted.map(x => s"'$x'").mkString(" and ")
        errs += s"platform roles $pair: names are unique ignoring case"
      }
    }
    m.users.foreach { u =>
      val staff = UserKind.normalize(u.kind).contains(UserKind.Staff)
      if staff && u.tenant.isDefined then
        errs += s"user '${u.username}': a staff user has no tenant"
      if u.platformRoles.nonEmpty && (u.tenant.isDefined || !staff) then
        errs += s"user '${u.username}': platform roles are held only by a tenant-less staff user"
      u.platformRoles.filterNot(r => names.exists(_.equalsIgnoreCase(r))).foreach { r =>
        errs += s"user '${u.username}' references platform role '$r', which the manifest's " +
          "platformRoles do not define"
      }
    }
    errs.toList

  /** The stored row policies of the roles of stored tenant `tenantId` that the import keeps outside
    * the manifest (their policies stay), by folded table and name, to the role holding each: the
    * roles `listed` does not name and, in an RBAC-only import (`rbacOnly`), which deletes every
    * custom role it does not list, only the built-ins among them.
    */
  private def heldOutside(
      store: ControlPlaneStore,
      tenantId: String,
      listed: Set[String],
      rbacOnly: Boolean
  ): Map[List[String], String] =
    store
      .listRoles(tenantId)
      .filterNot(r => listed.contains(r.name))
      // The RBAC-only import deletes every custom role it does not list: only built-ins stay.
      .filter(r => !rbacOnly || r.builtin)
      .flatMap(r => store.listRowPolicies(r.id).map(p => PolicyScope.of(p) -> r.name))
      .toMap

  /** The explicit row-policy names of `roles`: each one's key (folded table and name), the name as
    * written and its table.
    */
  private def explicitRowPolicyNames(
      roles: List[ManifestRole]
  ): List[(List[String], String, String)] =
    for
      r <- roles
      p <- r.rowPolicies
      n <- p.name
    yield (
      PolicyScope.rowPolicyKey(p.catalog, p.schema, p.table, n),
      n,
      s"${p.catalog}.${p.schema}.${p.table}"
    )

  /** Rules 4 and 5 for the manifest roles `roles` of one tenant (`tenant`): no two explicit names
    * one on one table, and none a policy kept outside the manifest holds (`held`, from
    * [[heldOutside]]). [[validate]] checks them, and the write phase again under the tenant's lock
    * on row-policy names.
    */
  private def rowPolicyNameErrors(
      tenant: String,
      roles: List[ManifestRole],
      held: Map[List[String], String]
  ): List[String] =
    val explicit = explicitRowPolicyNames(roles)
    val twice    = explicit
      .groupBy(_._1)
      .values
      .filter(_.size > 1)
      .toList
      .map(_.head)
      .sortBy(_._1.mkString("\u0000"))
      .map { case (_, n, table) => s"tenant '$tenant': two row policies named $n on $table" }
    val taken = explicit.flatMap { (key, n, table) =>
      held
        .get(key)
        .map(other =>
          s"tenant '$tenant': row policy $n on $table is held by role '$other', " +
            "which this manifest does not list"
        )
    }
    twice ++ taken

  /** Takes, before any write of the import's transaction, the lock on row-policy names
    * ([[ControlPlaneStore.lockRowPolicyNames]]) of every tenant the manifest's roles name (`m`,
    * [[withTenantIds]]), one this import creates included. No interactive writer reaches a tenant
    * that does not exist, but one created meanwhile under that id (through REST) could receive a
    * role and a named policy before this import commits; locked, that write waits.
    */
  private def lockRowPolicyTenants(m: ConfigManifest, store: ControlPlaneStore): Unit =
    store.lockRowPolicyNames(m.roles.map(_.tenant).distinct.sorted)

  /** One error per manifest role holding two or more column policies whose names DuckDB reads as
    * one object (`PolicyScope`: ASCII letters folded only), naming the tenant, the role and the
    * folded scope, never a mask: the node would apply all of them, so one role holds one column
    * policy per scope. Row policies are named and may share a table.
    */
  def policyScopeCollisions(m: ConfigManifest): List[String] =
    m.roles.flatMap { r =>
      def error(what: String, key: List[String]) =
        s"role '${r.name}' in tenant '${r.tenant}': two or more $what on ${key.mkString(".")}, " +
          "names DuckDB binds as one (ASCII letters folded): keep one"
      PolicyScope
        .collisions(r.columnPolicies)(
          _ => r.name,
          p => PolicyScope.columnKey(p.catalog, p.schema, p.table, p.column)
        )
        .map(ps =>
          error(
            "column policies",
            PolicyScope.columnKey(ps.head.catalog, ps.head.schema, ps.head.table, ps.head.column)
          )
        )
    }

  /** One error per manifest tenant-db whose metastore holds a key outside
    * [[TenantDb.KnownMetastoreKeys]], naming the tenant, the tenant-db and every such key, never a
    * value: the refusal `database/create` and `database/update` apply to a metastore, which feeds
    * every node's launcher. [[validate]] refuses them; `ManifestHandlers` answers them
    * `400 invalid_metastore_key`.
    */
  def metastoreKeyErrors(m: ConfigManifest): List[String] =
    for
      t   <- m.tenants
      db  <- t.tenantDbs
      err <- TenantDb.metastoreKeyError(db.metastore).toList
    yield s"tenant '${t.name}' tenant-db '${db.name}': $err"

  /** Whether `db`'s `defaultDatabase` names another catalog than the one its nodes resolve
    * unqualified names in (`TenantDb.defaultDatabaseError`), which `database/create` and
    * `database/update` refuse. An import keeps the row and drops the value, so a backup always
    * restores; nothing reads it at runtime. A kind the manifest misspells is left to the kind
    * check.
    */
  private def defaultDatabaseMismatch(db: ManifestTenantDb): Boolean =
    TenantDbKind
      .fromWire(db.kind)
      .toOption
      .exists(kind =>
        TenantDb
          .defaultDatabaseError(
            db.defaultDatabase,
            TenantDb.sessionCatalog(kind, db.name, db.metastore)
          )
          .isDefined
      )

  /** One ERROR line per tenant-db of `m` whose `defaultDatabase` the import dropped
    * ([[defaultDatabaseMismatch]]), naming the tenant and the database, never the value.
    */
  private[manifest] def defaultDatabasesDropped(m: ConfigManifest): List[String] =
    for
      t  <- m.tenants
      db <- t.tenantDbs
      if defaultDatabaseMismatch(db)
    yield s"database '${db.name}' of tenant '${t.name}': imported without its defaultDatabase, " +
      "which names another catalog than the database's own (where unqualified table names " +
      "resolve on its nodes) and which database/create and database/update refuse"

  /** A manifest role that names a built-in AND carries exactly its built-in content:
    * `qod_no_tables` holds nothing, `qod_all_tables` holds the single `* * * ALL` permission, and
    * neither carries a column or row policy. The description is not compared (it is never written).
    */
  private def isExactBuiltinRole(r: ManifestRole): Boolean =
    r.columnPolicies.isEmpty && r.rowPolicies.isEmpty && (r.name match
      case BuiltinRbac.NoTables  => r.permissions.isEmpty
      case BuiltinRbac.AllTables =>
        r.permissions.map(p => (p.catalog, p.schema, p.table, p.verb.toUpperCase(Locale.ROOT))) ==
          List(("*", "*", "*", "ALL"))
      case _ => false)

  // ------------------------------------------------------------------
  // apply
  // ------------------------------------------------------------------

  /** Apply a manifest against `store`. Validation runs first; on success the per-resource replace
    * pipeline executes. Returns `Right(())` on success; `Left(errors)` on a validation or apply
    * failure.
    *
    * Per-resource semantics: resources that appear in the YAML get upserted; sibling rows that no
    * longer appear under a parent that IS in the YAML get deleted (delete-then-upsert). The
    * importer never drops a Postgres database -- only the `qodstate_*` registry rows are removed.
    *
    * Passwords: a user with `passwordHash` set has it applied verbatim, no re-hashing (this is the
    * field [[ManifestExporter]] populates, so an export/import round-trip preserves the SAME
    * credential without ever seeing plaintext). Otherwise a user with `password` set has it
    * bcrypt-ed (or kept verbatim if it already looks like a hash); a user with neither field reuses
    * the existing hash captured at the start (snapshot); a brand-new user without either is an
    * error.
    *
    * @param federatedStore
    *   when present, federated sources and secrets nested inside each tenant-db are upserted using
    *   the same replace-by-alias + reuse-on-redacted semantics as the dedicated federation YAML
    *   endpoint. Pass None in file-mode or tests that do not exercise federation.
    * @param requireEncryption
    *   mirrors `quack-on-demand.requireEncryption` (`QOD_REQUIRE_ENCRYPTION`), the same policy
    *   `TenantDbHandlers` applies to `database/create`. This importer upserts tenant-db rows
    *   directly rather than going through `PoolSupervisor.createTenantDb`, so without the gate here
    *   a manifest apply would be an open side door for plaintext databases and the deployment-wide
    *   guarantee the knob promises would not hold. Gates CREATES only, exactly like REST: a row
    *   that already exists keeps being applied, so turning the knob on never makes an operator's
    *   own manifest unreplayable.
    */
  def apply(
      m: ConfigManifest,
      store: ControlPlaneStore,
      federatedStore: Option[FederatedSourceStore] = None,
      requireEncryption: Boolean,
      tenantFilesRoot: Option[String] = None,
      /** QOD_PAT_MAX_TTL_SEC, for the report of values above it (which are kept). */
      patCeilingSec: Long = 0L
  ): ValidationResult =
    importManifest(m, store, federatedStore, requireEncryption, tenantFilesRoot, patCeilingSec)
      .map(_ => ())

  /** What a committed import did that its caller must follow up: the OAuth grants of MCP it revoked
    * (a tenant whose `mcpOAuth` it turned off), whose statements the caller ends and audits, and
    * how many tokens it added.
    */
  final case class Applied(revokedGrants: List[String], tokensAdded: Int = 0)

  /** [[apply]], answering what the caller must follow up. */
  def importManifest(
      m: ConfigManifest,
      store: ControlPlaneStore,
      federatedStore: Option[FederatedSourceStore] = None,
      requireEncryption: Boolean,
      tenantFilesRoot: Option[String] = None,
      patCeilingSec: Long = 0L
  ): Either[List[String], Applied] =
    validate(m, store, tenantFilesRoot).flatMap { _ =>
      // One transaction: an error found while applying, or a failed write, rolls back every row
      // written before it (the deletes of the replace passes included), so a refused import
      // changes nothing. Errors are thrown out of the transaction to roll it back.
      val revoked = scala.collection.mutable.ListBuffer.empty[String]
      val tokens  = new TokenPass(patCeilingSec)
      try
        val applied = store.atomically {
          val result =
            applyValidated(
              m,
              store,
              federatedStore,
              requireEncryption,
              tenantFilesRoot,
              revoked,
              tokens
            )
          result.left.foreach(errs => throw ApplyRefused(errs))
          result
        }
        namesANewCreateWouldRefuse(m).foreach(line => logger.error(line))
        defaultDatabasesDropped(m).foreach(line => logger.error(line))
        reservedAliases(m).foreach(line => logger.error(line))
        patValuesAboveCeiling(m, patCeilingSec).foreach(line => logger.error(line))
        (tokens.notes.toList ++ unknownTokenTools(m)).foreach(line => logger.error(line))
        applied.map(_ => Applied(revoked.toList, tokens.added))
      catch case ApplyRefused(errs) => Left(errs)
    }

  private val TokenHash = "[0-9a-f]{64}".r

  /** What validation refuses in `users[].tokens`. A hash is never quoted: a token pasted in its
    * place would end up in the answer and the log.
    */
  private def tokenErrors(m: ConfigManifest): List[String] =
    val declared = m.users.flatMap(u => u.tokens.getOrElse(Nil).map(u -> _))
    val each     = declared.flatMap { (u, t) =>
      val who = s"user '${u.username}' token '${t.name}'"
      List(
        Option.when(t.name.trim.isEmpty)(s"user '${u.username}': a token needs a name"),
        Option.when(!TokenHash.matches(t.tokenHash))(
          s"$who: tokenHash is not a SHA-256 hash (64 lowercase hex digits), as " +
            "`qod manifest token` prints it"
        ),
        t.verbCeiling
          .filter(TokenRestriction.covers(_).isEmpty)
          .map(_ => s"$who: verbCeiling must be one of RO, RW, DDL, ALL"),
        Option.when(t.stmtTimeoutMs.exists(_ <= 0))(s"$who: stmtTimeoutMs must be positive")
      ).flatten
    }
    val repeated = declared.groupBy(_._2.tokenHash).values.filter(_.size > 1).map { same =>
      val names = same.map((u, t) => s"'${t.name}' of user '${u.username}'")
      s"tokens ${names.mkString(" and ")} have the same tokenHash"
    }
    each ++ repeated

  /** One line per name on a token's `tools` this release does not know. Such a name allows nothing,
    * and an export of an older release may hold one, so the token is imported as it is.
    */
  private[manifest] def unknownTokenTools(m: ConfigManifest): List[String] =
    for
      u <- m.users
      t <- u.tokens.getOrElse(Nil)
      unknown = McpToolCatalog.unknown(t.tools.getOrElse(Nil))
      if unknown.nonEmpty
    yield s"manifest import: user '${u.username}' token '${t.name}': unknown tool(s) " +
      s"${unknown.mkString(", ")}, which allow nothing"

  /** The token step of one import: how many it added, and a line for each it left as it was. */
  private[manifest] final class TokenPass(ceilingSec: Long):
    var added: Int = 0
    val notes      = scala.collection.mutable.ListBuffer.empty[String]

    /** Adds the tokens `mu` lists to `userId`, answering what refuses the import. */
    def apply(store: ControlPlaneStore, userId: String, mu: ManifestUser): List[String] =
      mu.tokens.getOrElse(Nil).flatMap { t =>
        val who      = s"user '${mu.username}' token '${t.name.trim}'"
        val declared = declaredPat(t)
        store.declarePat(userId, declared, ceilingSec) match
          case PatDeclared.Added =>
            added += 1
            None
          case PatDeclared.Kept(stored) =>
            val same = stored.name == declared.name &&
              stored.restriction.copy(expiresAt = None) ==
              declared.restriction.copy(expiresAt = None) &&
              (stored.storedExpiresAt.contains(declared.expiresAt) ||
                stored.expiresAt.contains(declared.expiresAt))
            if !same then
              notes += s"manifest import: $who: already there with other settings, which stay: a " +
                "token cannot be changed, so declare a new one"
            None
          case PatDeclared.Retired =>
            notes += s"manifest import: $who: revoked or removed earlier, so not added. Take it " +
              "out of the manifest"
            None
          case PatDeclared.OtherUser => Some(s"$who: tokenHash is another user's token")
      }

  private def declaredPat(t: ManifestToken): DeclaredPat =
    // As the column keeps it, so an import of the same manifest compares equal.
    val expiresAt = t.expiresAt.truncatedTo(java.time.temporal.ChronoUnit.MICROS)
    DeclaredPat(
      name = t.name.trim,
      tokenHash = t.tokenHash,
      expiresAt = expiresAt,
      restriction = TokenRestriction(
        roles = t.roles.map(_.toSet),
        databases = t.databases.map(_.toSet),
        pools = t.pools.map(_.toSet),
        tools = t.tools.map(_.toSet),
        verbCeiling = t.verbCeiling.map(_.toUpperCase(Locale.ROOT)),
        dropAdmin = t.dropAdmin,
        stmtTimeoutMs = t.stmtTimeoutMs,
        maxRows = t.maxRows,
        expiresAt = Some(expiresAt),
        branchOnly = t.branchOnly
      )
    )

  /** One line per manifest value above the manager's ceiling: imported as it is, so a backup taken
    * under a higher ceiling restores, and capped at the ceiling when a token is created or used.
    */
  def patValuesAboveCeiling(m: ConfigManifest, ceilingSec: Long): List[String] =
    if ceilingSec <= 0 then Nil
    else
      def line(row: String, v: Long) =
        s"manifest import: $row patMaxTtlSec ${PatLifetime.show(v)} is above QOD_PAT_MAX_TTL_SEC " +
          s"(${PatLifetime.show(ceilingSec)}): kept, and its tokens are capped at the ceiling"
      m.tenants.flatMap(t =>
        t.patMaxTtlSec.filter(_ > ceilingSec).map(line(s"tenant '${t.name}'", _))
      ) ++ m.users.flatMap(u =>
        u.patMaxTtlSec.filter(_ > ceilingSec).map(line(s"user '${u.username}'", _))
      )

  /** Makes one tenant's custom RBAC exactly `bundle`, in one transaction: its roles and groups are
    * upserted through the usual pipeline, and the tenant's other custom roles and groups are
    * deleted, their bindings going with them through the foreign keys. Built-ins, a group's pool
    * grants and SCIM provisioned groups are left as they are. The caller checks
    * [[RbacManifest.refusal]] first.
    */
  def applyRbac(
      bundle: RbacManifest,
      tenantId: String,
      store: ControlPlaneStore
  ): ValidationResult =
    val m = bundle.toManifest(tenantId)
    validate(m, store, None, rbacOnly = true).flatMap { _ =>
      try
        store.atomically {
          val result = applyValidated(
            m,
            store,
            federatedStore = None,
            requireEncryption = false,
            tenantFilesRoot = None,
            // An RBAC import writes no tenant row, so it revokes no grant.
            revokedGrants = scala.collection.mutable.ListBuffer.empty,
            // Nor any user.
            tokens = new TokenPass(0L),
            keepGroupPoolGrants = true,
            rbacOnly = true
          )
          result.left.foreach(errs => throw ApplyRefused(errs))
          removeAbsentRbac(m, tenantId, store)
          result
        }
      catch case ApplyRefused(errs) => Left(errs)
    }

  private def removeAbsentRbac(
      m: ConfigManifest,
      tenantId: String,
      store: ControlPlaneStore
  ): Unit =
    val keptRoles  = m.roles.map(_.name).toSet
    val keptGroups = m.groups.map(_.name).toSet
    store
      .listRoles(tenantId)
      .filterNot(r => r.builtin || keptRoles(r.name))
      .foreach(r => store.deleteRole(r.id))
    store
      .listGroups(tenantId)
      .filterNot(g => g.builtin || g.externalId.isDefined || keptGroups(g.name))
      .foreach(g => store.deleteGroup(g.id))

  /** One line per name of `m` a new create would refuse: a backup always restores, and an operator
    * hears about them. A branch's database and pool hold `__` by design, known by the row that says
    * it is a branch, and are not reported. Nodes of a key holding such a name take a hashed id, by
    * the same refusals ([[Names.newCreateCouldMake]]), so the name itself breaks nothing.
    */
  private[manifest] def namesANewCreateWouldRefuse(m: ConfigManifest): List[String] =
    val Kept = "imported as it is, but a new create would refuse it"
    m.tenants.flatMap { t =>
      val tenantLine = Names.tenantNameRefusal(t.name).map(_ => s"tenant '${t.name}': $Kept")
      val branchDbs  = t.tenantDbs.filter(_.branchOf.isDefined).map(_.name).toSet
      val dbLines    = t.tenantDbs.filterNot(d => branchDbs(d.name)).flatMap { d =>
        Names
          .databaseNameRefusal(t.name, d.name)
          .map(_ => s"database '${d.name}' of tenant '${t.name}': $Kept")
      }
      val pools     = t.pools.filterNot(p => branchDbs(p.tenantDb))
      val poolLines = pools.flatMap { p =>
        Names
          .poolNameRefusal(p.name)
          .map(_ => s"pool '${p.name}' of tenant '${t.name}': $Kept")
      }
      val readAlike = pools
        .groupBy(p => (p.tenantDb, Names.reading(p.name)))
        .toList
        .collect {
          case ((db, _), same) if same.map(_.name).distinct.size > 1 =>
            val names = same.map(_.name).distinct.sorted.map(n => s"'$n'").mkString(" and ")
            s"pools $names of database '$db': they read the same, so they share a node id and " +
              "Secrets; recreate one under another name"
        }
      tenantLine.toList ++ dbLines ++ poolLines ++ readAlike
    }

  /** One line per catalog alias of a database (`catalogAlias`, else `dbName`) and per federated
    * source alias of `m` starting with QoD's reserved prefix (decision 15), which a new create
    * refuses: the import keeps them, so a backup always restores, and an operator hears about them.
    * No node attaches such a catalog (node protocol 13): its database is blocked, its source
    * skipped.
    */
  private[quack] def reservedAliases(m: ConfigManifest): List[String] =
    val Kept =
      "imported as it is, but a new create would refuse it and no node attaches it: names " +
        s"starting with ${ai.starlake.quack.model.DuckDbCatalogs.ReservedPrefix} are QoD's own catalogs"
    for
      t     <- m.tenants
      db    <- t.tenantDbs
      alias <- TenantDb.catalogAlias(db.metastore) :: db.federatedSources.map(_.alias)
      if ai.starlake.quack.model.DuckDbCatalogs.isReserved(alias)
    yield s"alias '$alias' of database '${db.name}' of tenant '${t.name}': $Kept"

  private final case class ApplyRefused(errs: List[String])
      extends RuntimeException(errs.mkString("; "), null, false, false)

  /** The write phase of [[apply]] and [[applyRbac]], on a manifest [[validate]] admitted. Runs
    * inside the import's transaction, which it starts by taking the row-policy name locks.
    */
  private def applyValidated(
      written: ConfigManifest,
      store: ControlPlaneStore,
      federatedStore: Option[FederatedSourceStore],
      requireEncryption: Boolean,
      tenantFilesRoot: Option[String],
      /** Collects the ids of the OAuth grants of MCP the tenant step revokes. */
      revokedGrants: scala.collection.mutable.ListBuffer[String],
      tokens: TokenPass,
      keepGroupPoolGrants: Boolean = false,
      rbacOnly: Boolean = false
  ): ValidationResult =
    locally {
      val errs = scala.collection.mutable.ListBuffer.empty[String]

      // Every tenant named by its id, as validate() read the manifest.
      val m = withTenantIds(written, store.listTenants())

      // Before any write (lockRowPolicyTenants): the role pass checks rules 4 and 5 again and
      // generates names under these locks.
      lockRowPolicyTenants(m, store)

      // 0. Snapshot the existing graph ONCE so the per-tenant loops below
      //    don't re-query the store on every iteration. The maps are
      //    mutated in lock-step with every upsert so the rest of apply()
      //    sees the live state.
      val snap = store.snapshot()
      // The row-policy names of a tenant, read under its name lock, once per tenant, by its first
      // role holding row policies: rules 4 and 5 again (a policy committed since validation would
      // otherwise give a table two policies of one name), then the keys a generated name must avoid.
      val takenByTenant =
        scala.collection.mutable.Map.empty[String, scala.collection.mutable.Set[List[String]]]
      def takenNames(tenantId: String): scala.collection.mutable.Set[List[String]] =
        takenByTenant.getOrElseUpdate(
          tenantId, {
            val tenantRoles = m.roles.filter(_.tenant == tenantId)
            val held        = heldOutside(store, tenantId, tenantRoles.map(_.name).toSet, rbacOnly)
            val refused     = rowPolicyNameErrors(tenantId, tenantRoles, held)
            if refused.nonEmpty then throw ApplyRefused(refused)
            scala.collection.mutable.Set.from(
              held.keys ++ explicitRowPolicyNames(tenantRoles).map(_._1)
            )
          }
        )
      val tenantDbsByTenant =
        snap.tenantDbs
          .groupBy(_.tenantId)
          .map { case (k, xs) =>
            k -> scala.collection.mutable.Map.from(xs.map(td => td.name -> td))
          }
          .to(scala.collection.mutable.Map)
      val poolsByDb =
        snap.pools
          .groupBy(_.tenantDbId)
          .map { case (k, xs) =>
            k -> scala.collection.mutable.Map.from(xs.map(p => p.name -> p))
          }
          .to(scala.collection.mutable.Map)
      val rolesByTenant =
        snap.roles
          .groupBy(_.tenantId)
          .map { case (k, xs) =>
            k -> scala.collection.mutable.Map.from(xs.map(r => r.name -> r))
          }
          .to(scala.collection.mutable.Map)
      val groupsByTenant =
        snap.groups
          .groupBy(_.tenantId)
          .map { case (k, xs) =>
            k -> scala.collection.mutable.Map.from(xs.map(g => g.name -> g))
          }
          .to(scala.collection.mutable.Map)

      def dbsOf(tid: String): collection.Map[String, TenantDb] =
        tenantDbsByTenant.getOrElse(tid, scala.collection.mutable.Map.empty)
      def poolsOf(dbId: String): collection.Map[String, Pool] =
        poolsByDb.getOrElse(dbId, scala.collection.mutable.Map.empty)
      def rolesOf(tid: String): collection.Map[String, RbacRole] =
        rolesByTenant.getOrElse(tid, scala.collection.mutable.Map.empty)
      def groupsOf(tid: String): collection.Map[String, RbacGroup] =
        groupsByTenant.getOrElse(tid, scala.collection.mutable.Map.empty)

      // Built-ins: this importer writes the store directly, so it is the path that gives a
      // manifest-created tenant its built-ins (demo bootstrap runs after the boot backfill) and
      // heals a tenant that predates them. ensureBuiltins may also rename a user-made row that
      // held a built-in name, so the tenant's local role/group maps are reloaded from the store
      // rather than patched. Once per tenant per apply.
      val builtinsEnsured                       = scala.collection.mutable.Set.empty[String]
      def ensureBuiltinsOnce(tid: String): Unit =
        if builtinsEnsured.add(tid) then
          store.ensureBuiltins(tid)
          rolesByTenant.update(
            tid,
            scala.collection.mutable.Map.from(store.listRoles(tid).map(r => r.name -> r))
          )
          groupsByTenant.update(
            tid,
            scala.collection.mutable.Map.from(store.listGroups(tid).map(g => g.name -> g))
          )

      // 1. Snapshot existing password hashes for every user mentioned in
      //    the manifest so the "no password field" path can carry them
      //    forward. Only of a tenant stored now: the users a tenant delete of an earlier release
      //    left behind (#265) are none of the tenant this import creates under their id.
      val snapshot: Map[(Option[String], String), String] =
        m.users
          .filter(_.tenant.forall(id => snap.tenants.exists(_.id == id)))
          .flatMap { u =>
            store.getPasswordHash(u.tenant, u.username).map(h => (u.tenant, u.username) -> h)
          }
          .toMap

      // 2. Tenants + their nested collections (tenant-dbs, pools).
      m.tenants.foreach { mt =>
        // Resolved from the snapshot taken at the top of apply(), i.e. the tenant's acl BEFORE
        // this manifest is applied -- not re-read after the upserts below, so `mt.acl = None`
        // (not present in the manifest) keeps whatever acl the tenant already had rather than
        // resetting it to TenantAcl() defaults. validate() has already rejected every invalid or
        // unreusable acl before this loop runs at all, so the Left branch here is unreachable in
        // practice; existingAcl is the safe fallback rather than failing a second time.
        val existingTenant: Option[Tenant] =
          snap.tenants.find(_.id == mt.name)
        val existingAcl: TenantAcl = existingTenant.map(_.acl).getOrElse(TenantAcl())
        val resolvedAcl: TenantAcl = importAcl(mt.name, mt.acl, existingAcl).getOrElse(existingAcl)
        // Same snapshot and same rules as validate(), which refused every unusable clientSecret
        // before this loop runs. Should one still fail here, the tenant is written without a
        // secret: a stored secret is never carried to an issuer it was not saved with.
        val resolvedSecret: Option[String] =
          importClientSecret(mt, existingTenant).toOption.flatten
        // The auth config is stored as written, except the key changeset 0048 parked, which
        // follows the rule of tenant/setAuth (one function, TenantSignInWrite.settleParkedKey):
        // dropped once the tenant holds a secret source, when the manifest moves issuerUrl, and
        // when the manifest adds or changes it; kept only by an unchanged round trip of a tenant
        // that is still parked. A tenant the store does not hold yet has no stored key, so a key
        // the manifest brings is an added one.
        val storedAuthConfig: Map[String, String] =
          TenantSignInWrite.settleParkedKey(
            existingTenant.map(_.authConfig).getOrElse(Map.empty),
            mt.authConfig,
            resolvedSecret
          )

        val tenantId = tenantIdFor(store, mt.name).getOrElse {
          // The manifest's name is the new tenant's id.
          val newId = Names.normalize(mt.name, "tenant id")
          store.createTenantWithBuiltins(
            Tenant(
              id = newId,
              displayName = labelOf(mt, None),
              disabled = mt.disabled,
              authProvider = mt.authProvider,
              authConfig = storedAuthConfig,
              acl = resolvedAcl,
              authClientSecret = resolvedSecret
            ),
            BuiltinRbac.rowsFor(newId)
          )
          newId
        }
        // A fresh tenant was seeded above; an existing one is healed here (idempotent).
        ensureBuiltinsOnce(tenantId)

        // Existing tenant: refresh top-level fields. upsertTenant never touches an existing
        // row's acl, so a manifest that carries one writes it explicitly (column-scoped); an
        // absent acl leaves the stored one as it is. The client secret, by contrast, is written
        // together with authConfig in the same statement (see ControlPlaneStore.upsertTenant), so
        // the secret resolved against this manifest's issuerUrl lands with that issuerUrl.
        if tenantIdFor(store, mt.name).contains(tenantId) then
          store.upsertTenant(
            Tenant(
              id = tenantId,
              displayName = labelOf(mt, existingTenant),
              disabled = mt.disabled,
              authProvider = mt.authProvider,
              authConfig = storedAuthConfig,
              acl = resolvedAcl,
              authClientSecret = resolvedSecret
            )
          )
          if mt.acl.isDefined then store.updateTenantAcl(tenantId, resolvedAcl)
        // Absent keeps the stored value; 0 clears it (column-scoped, like the acl).
        mt.patMaxTtlSec.foreach(v => store.updateTenantPatMaxTtl(tenantId, Option.when(v > 0)(v)))
        // Absent keeps the stored value. false turns OAuth off and revokes every grant of the
        // tenant in this transaction (a refused import rolls the revocations back with it); the
        // caller ends their statements once the import committed. true restores no grant (Q17).
        mt.mcpOAuth.foreach(on =>
          revokedGrants ++= store.updateTenantMcpOAuthDisabled(tenantId, !on)
        )
        // validate() refused any other mode.
        mt.accessDecisions
          .flatMap(Tenant.AccessDecisionModes.get)
          .foreach(on => store.updateTenantAccessDecisions(tenantId, on))

        mt.locations.foreach(ls =>
          applyLocations(store, mt.name, tenantId, ls, tenantFilesRoot, errs)
        )

        // ---- TenantDbs: delete-then-upsert.
        val keepDbNames = mt.tenantDbs.map(_.name).toSet
        val localDbs    = tenantDbsByTenant.getOrElseUpdate(
          tenantId,
          scala.collection.mutable.Map.empty
        )
        localDbs.values.toList.foreach { d =>
          if !keepDbNames.contains(d.name) then
            // Pools do NOT cascade on the DB side (FK RESTRICT), so sweep them
            // (and their node rows) before the tenant-db row itself.
            poolsByDb
              .get(d.id)
              .foreach(_.values.toList.foreach { p =>
                store.deleteNodesForPool(p.id)
                store.deletePool(p.id)
              })
            store.deleteTenantDb(d.id)
            localDbs.remove(d.name)
            poolsByDb.remove(d.id)
        }
        // Each database's id, settled before any is written, so a branch resolves its parent's
        // whatever the order the manifest lists them in.
        val plannedDbIds = mt.tenantDbs
          .map(m => m.name -> localDbs.get(m.name).map(_.id).getOrElse(Names.newSurrogateId("td")))
          .toMap
        mt.tenantDbs.foreach { mtd =>
          TenantDbKind.fromWire(mtd.kind) match
            case Left(err) =>
              errs += s"tenant '${mt.name}' tenant-db '${mtd.name}': $err"
            case Right(dbKind) =>
              val existing = localDbs.get(mtd.name)
              val tdId     = plannedDbIds(mtd.name)
              if existing.exists(_.encrypted != mtd.encrypted) then
                // `encrypted` is create-time only and can never be flipped in either direction on
                // an existing row: neither DuckDB nor DuckLake can encrypt or decrypt data in
                // place. DuckLake records `encrypted` in its own catalog metadata at creation, and
                // a DuckDB file is either encrypted on disk or it is not -- changing the flag on a
                // live row would only make the control plane disagree with the data, permanently.
                // This importer is the only code path in the system that can change this flag at
                // all (REST has no update field for it by design), so both directions must be
                // refused here. TenantDb's own encryptionError would also catch the off-direction
                // once the existing key is carried forward below, but its message talks about
                // `encryptionKey`, which is misleading here -- the incoming manifest carries no key
                // at all; the operator is trying to change whether encryption is on for a row that
                // already exists, and that is what must be said.
                val direction = if mtd.encrypted then "on" else "off"
                errs += s"tenant '${mt.name}' tenant-db '${mtd.name}': encryption cannot be turned $direction for an existing database -- create a new database and copy the data instead"
              else if existing.exists(_.readOnly != mtd.readOnly) then
                errs += s"tenant '${mt.name}' tenant-db '${mtd.name}': readOnly cannot be changed for an existing database -- create a new database on the same file instead"
              else if requireEncryption && existing.isEmpty && dbKind == TenantDbKind.InMemory then
                // Same two refusals `TenantDbHandlers.validateEncryption` applies to
                // database/create, in the same order and with the same wording, because they are
                // the same policy: this importer is the other way a tenant-db row is born, and a
                // policy that only one of the two honours guarantees nothing. `existing.isEmpty`
                // keeps it a CREATE gate: re-applying a manifest that describes databases which
                // already exist stays legal, matching the documented "turning it on never breaks
                // databases that already exist".
                errs += s"tenant '${mt.name}' tenant-db '${mtd.name}': this deployment requires encryption at rest (QOD_REQUIRE_ENCRYPTION): kind=memory cannot satisfy it"
              else if requireEncryption && existing.isEmpty && !mtd.encrypted then
                errs += s"tenant '${mt.name}' tenant-db '${mtd.name}': this deployment requires encryption at rest (QOD_REQUIRE_ENCRYPTION): set encrypted: true"
              else
                // ManifestExporter redacts `encryptionKey` out of `metastore` (see the comment
                // there), unlike every other metastore/objectStore secret, which round-trips
                // verbatim. Re-importing that redacted manifest onto the SAME row (the ordinary
                // "declarative apply" path, matched by tenant-db name above) would otherwise wipe
                // a live encrypted duckdb-file database's key out of the stored metastore map --
                // carry the existing key forward when the incoming manifest omits it, the same
                // "no client can round-trip a value it was never shown" rule PoolSupervisor
                // applies to REST updates via mergeSecretKeys. A brand-new encrypted duckdb-file
                // row with no key anywhere (a fresh create via manifest) mints one instead,
                // mirroring PoolSupervisor's mint-on-create so the same declared intent produces
                // the same result whether it arrives via REST or a manifest apply.
                val metastoreWithKey =
                  if mtd.metastore.get(TenantDb.EncryptionKeyName).exists(_.nonEmpty) then
                    mtd.metastore
                  else
                    existing
                      .flatMap(_.metastore.get(TenantDb.EncryptionKeyName))
                      .filter(_.nonEmpty) match
                      case Some(key) => mtd.metastore.updated(TenantDb.EncryptionKeyName, key)
                      case None      =>
                        if mtd.encrypted && dbKind == TenantDbKind.DuckDbFile then
                          // Say so. On a fresh create this is exactly right, but the same code
                          // runs when a manifest exported from ANOTHER cluster is replayed here:
                          // the row is new locally while the file it names may already exist, in
                          // which case the minted key opens nothing and the only symptom is a node
                          // that never turns healthy. Nothing can distinguish the two cases from
                          // inside the importer, so name the mint in the log instead.
                          logger.warn(
                            s"manifest import: minted a NEW encryption key for tenant-db " +
                              s"'${mtd.name}' (tenant '${mt.name}'), which carried none. If a " +
                              "DuckDB file already exists for this database (a manifest replayed " +
                              "from another cluster), it will NOT open with this key: restore the " +
                              "original key from that cluster's control plane, or create the " +
                              "database fresh."
                          )
                          mtd.metastore.updated(TenantDb.EncryptionKeyName, EncryptionKeyGen.mint())
                        else mtd.metastore
                val upserted = TenantDb(
                  id = tdId,
                  tenantId = tenantId,
                  name = mtd.name,
                  kind = dbKind,
                  // As an update: left out, the stored metadata schema stays.
                  metastore = TenantDb.withMetadataSchemaKept(
                    existing
                      .filter(_ => dbKind == TenantDbKind.DuckLake)
                      .fold(Map.empty[String, String])(_.metastore),
                    mtd.metastore,
                    metastoreWithKey
                  ),
                  dataPath = mtd.dataPath,
                  objectStore = mtd.objectStore,
                  // Dropped when it names another catalog than the database's own: a create
                  // or an update refuses one, and an import keeps the row (logged after commit,
                  // defaultDatabasesDropped).
                  defaultDatabase =
                    mtd.defaultDatabase.filterNot(_ => defaultDatabaseMismatch(mtd)),
                  defaultSchema = mtd.defaultSchema,
                  initSql = mtd.initSql,
                  // Only a superuser imports a manifest (and the boot hook, as the manager); an
                  // exported row says who wrote its SQL, so an export and import trusts nothing.
                  initSqlTrusted = InitSqlTrust.onImport(
                    mtd.initSql,
                    mtd.initSqlTrusted,
                    existing.map(e => (e.initSql, e.initSqlTrusted))
                  ),
                  encrypted = mtd.encrypted,
                  readOnly = mtd.readOnly,
                  // validate() resolved the parent among this tenant's databases. Absent keeps the
                  // stored row's own: an older manifest must not turn a branch into a plain
                  // database, which maintenance would then clean, deleting its parent's files.
                  branchOf = mtd.branchOf
                    .flatMap(plannedDbIds.get)
                    .orElse(existing.flatMap(_.branchOf))
                )
                // Injection-safety only: a manifest tenant-db legitimately omits the pg*/dbName/
                // schemaName keys (they are merged from the default metastore at spawn time), so we
                // must not enforce required-key presence here. We still reject any interpolation-
                // breaking metacharacter in the values that ARE supplied, including a semicolon in an
                // objectStore value (validateSafety covers both).
                TenantDb
                  .validateSafety(upserted)
                  .orElse(existing.flatMap(TenantDb.metadataSchemaChangeError(_, upserted))) match
                  case Some(err) =>
                    errs += s"tenant '${mt.name}' tenant-db '${mtd.name}': $err"
                  case None =>
                    store.upsertTenantDb(upserted)
                    localDbs.put(mtd.name, upserted)
                    applyFederatedSources(
                      federatedStore,
                      mtd,
                      tdId,
                      tenantId,
                      TenantDb.catalogAlias(upserted.metastore, upserted.name),
                      errs
                    )
        }

        // ---- Pools: delete-then-upsert, keyed by (tenant, pool name).
        val keepPoolNames = mt.pools.map(_.name).toSet
        localDbs.values.foreach { d =>
          val localPools = poolsByDb.getOrElseUpdate(d.id, scala.collection.mutable.Map.empty)
          localPools.values.toList.foreach { p =>
            if !keepPoolNames.contains(p.name) then
              store.deleteNodesForPool(p.id)
              store.deletePool(p.id)
              localPools.remove(p.name)
          }
        }
        mt.pools.foreach { mp =>
          val dbId = localDbs.get(mp.tenantDb).map(_.id).getOrElse {
            // Validation already caught dangling tenantDb references, so
            // this branch is unreachable -- but bail loudly if it ever
            // fires rather than corrupting the row.
            errs += s"tenant '${mt.name}' pool '${mp.name}': tenant-db '${mp.tenantDb}' not found after upsert"
            ""
          }
          if dbId.nonEmpty then
            val localPools = poolsByDb.getOrElseUpdate(dbId, scala.collection.mutable.Map.empty)
            val existing   = localPools.get(mp.name)
            val poolId     = existing.map(_.id).getOrElse(Names.newSurrogateId("p"))
            val dist       = RoleDistribution(
              writeonly = mp.roleDistribution.writeonly,
              readonly = mp.roleDistribution.readonly,
              dual = mp.roleDistribution.dual
            )
            val cohorts = mp.cohorts.map { mc =>
              PoolCohort(
                placement = NodePlacement(
                  nodeSelector = mc.placement.nodeSelector,
                  tolerations = mc.placement.tolerations.map(t =>
                    NodeToleration(t.key, t.operator, t.value, t.effect)
                  )
                ),
                distribution = RoleDistribution(
                  writeonly = mc.distribution.writeonly,
                  readonly = mc.distribution.readonly,
                  dual = mc.distribution.dual
                )
              )
            }
            val upserted = Pool(
              id = poolId,
              tenantId = tenantId,
              tenantDbId = dbId,
              name = mp.name,
              size = dist.total,
              distribution = dist,
              maxConcurrentPerNode = mp.maxConcurrentPerNode,
              disabled = mp.disabled,
              suspended = mp.suspended,
              cohorts = cohorts,
              initSql = mp.initSql,
              // See the tenant-db's: the manifest's flag, else trusted unless unchanged.
              initSqlTrusted = InitSqlTrust.onImport(
                mp.initSql,
                mp.initSqlTrusted,
                existing.map(e => (e.initSql, e.initSqlTrusted))
              ),
              cpu = mp.cpu,
              memory = mp.memory,
              podTemplateYaml = mp.podTemplateYaml,
              minNodes = mp.minNodes,
              maxNodes = mp.maxNodes,
              split = SplitSettings(enabled = mp.split),
              statementTimeoutSec = mp.statementTimeoutSec,
              statementTimeoutBySuperuser = ManifestImporter.statementTimeoutBySuperuser(
                mp.statementTimeoutSec,
                mp.statementTimeoutBySuperuser,
                existing.map(e => (e.statementTimeoutSec, e.statementTimeoutBySuperuser))
              ),
              exports = mp.exports
            )
            store.upsertPool(upserted)
            // upsertPool leaves the split columns and the statement time limit of an existing
            // pool alone, and never writes `exports`.
            store.setPoolSplit(upserted.id, upserted.split)
            store.setPoolStatementTimeout(
              upserted.id,
              upserted.statementTimeoutSec,
              upserted.statementTimeoutBySuperuser
            )
            store.setPoolExports(upserted.id, upserted.exports)
            localPools.put(mp.name, upserted)
        }
      }

      // Tenants the manifest references but does not declare (already in the store) get healed
      // too, so a user/group naming a built-in always resolves.
      (m.roles.map(_.tenant) ++ m.groups.map(_.tenant) ++ m.users.flatMap(_.tenant)).distinct
        .flatMap(tenantIdFor(store, _))
        .foreach(ensureBuiltinsOnce)

      // 3. Roles + permissions (per-tenant). Roles whose tenant is in the
      //    YAML or pre-existing in the DB are valid; validation already
      //    rejected the rest.
      m.roles.foreach { mr =>
        // validate() admitted a built-in name only in its exact shape: nothing to write.
        if BuiltinRbac.RoleNames.contains(mr.name) then ()
        else
          tenantIdFor(store, mr.tenant) match
            case None =>
              errs += s"role '${mr.name}': tenant '${mr.tenant}' not found after tenant pass"
            case Some(tenantId) =>
              val localRoles = rolesByTenant.getOrElseUpdate(
                tenantId,
                scala.collection.mutable.Map.empty
              )
              val existing = localRoles.get(mr.name)
              val roleId   = existing.map(_.id).getOrElse(Names.newSurrogateId("r"))
              val upserted = RbacRole(
                id = roleId,
                tenantId = tenantId,
                name = mr.name,
                description = mr.description.filter(_.nonEmpty)
              )
              store.upsertRole(upserted)
              localRoles.put(mr.name, upserted)
              // Replace permissions: delete every existing then re-insert.
              store.listRolePermissions(roleId).foreach(p => store.deleteRolePermission(p.id))
              mr.permissions.foreach { perm =>
                store.insertRolePermission(
                  RolePermission(
                    id = Names.newSurrogateId("rp"),
                    roleId = roleId,
                    catalogName = perm.catalog,
                    schemaName = perm.schema,
                    tableName = perm.table,
                    verb = perm.verb
                  )
                )
              }
              // Replace column policies: delete every existing then re-insert.
              store.listColumnPolicies(roleId).foreach(p => store.deleteColumnPolicy(p.id))
              mr.columnPolicies.foreach { mcp =>
                store.insertColumnPolicy(
                  RoleColumnPolicy(
                    id = Names.newSurrogateId("cp"),
                    roleId = roleId,
                    catalogName = mcp.catalog,
                    schemaName = mcp.schema,
                    tableName = mcp.table,
                    columnName = mcp.column,
                    action = mcp.action,
                    transformSql = ai.starlake.quack.edge.cls.ColumnPolicyDefinition
                      .validate(
                        mcp.catalog,
                        mcp.schema,
                        mcp.table,
                        mcp.column,
                        mcp.action,
                        mcp.transformSql
                      )
                      .fold(
                        _ =>
                          throw new IllegalStateException(
                            "column policy changed after manifest validation"
                          ),
                        identity
                      )
                  )
                )
              }
              // Replace row policies: delete every existing then re-insert.
              store.listRowPolicies(roleId).foreach(p => store.deleteRowPolicy(p.id))
              val taken =
                if mr.rowPolicies.isEmpty then scala.collection.mutable.Set.empty[List[String]]
                else takenNames(tenantId)
              mr.rowPolicies.foreach { mrp =>
                val cmd = RowPolicyCommand
                  .parse(mrp.command)
                  .getOrElse(
                    throw new IllegalStateException("row policy changed after manifest validation")
                  )
                val name = mrp.name.getOrElse(
                  RowPolicyName.generated(
                    mr.name,
                    cmd,
                    n =>
                      taken.contains(
                        PolicyScope.rowPolicyKey(mrp.catalog, mrp.schema, mrp.table, n)
                      )
                  )
                )
                if mrp.name.isEmpty then
                  taken += PolicyScope.rowPolicyKey(mrp.catalog, mrp.schema, mrp.table, name)
                store.insertRowPolicy(
                  RoleRowPolicy(
                    id = Names.newSurrogateId("rp"),
                    roleId = roleId,
                    catalogName = mrp.catalog,
                    schemaName = mrp.schema,
                    tableName = mrp.table,
                    predicateSql = ai.starlake.quack.edge.rls.RowPolicyDefinition
                      .validate(
                        mrp.catalog,
                        mrp.schema,
                        mrp.table,
                        cmd,
                        Some(mrp.predicateSql),
                        mrp.withCheckSql
                      )
                      .fold(
                        _ =>
                          throw new IllegalStateException(
                            "row policy changed after manifest validation"
                          ),
                        identity
                      ),
                    command = cmd,
                    name = name
                  )
                )
              }
      }

      // 4. Groups + group-role memberships (per-tenant).
      m.groups.foreach { mg =>
        // validate() admitted a built-in name only with no roles: nothing to write.
        if BuiltinRbac.GroupNames.contains(mg.name) then ()
        else
          tenantIdFor(store, mg.tenant) match
            case None =>
              errs += s"group '${mg.name}': tenant '${mg.tenant}' not found after tenant pass"
            case Some(tenantId) =>
              val localGroups = groupsByTenant.getOrElseUpdate(
                tenantId,
                scala.collection.mutable.Map.empty
              )
              val existing = localGroups.get(mg.name)
              val groupId  = existing.map(_.id).getOrElse(Names.newSurrogateId("g"))
              val upserted = RbacGroup(
                id = groupId,
                tenantId = tenantId,
                name = mg.name,
                description = mg.description.filter(_.nonEmpty)
              )
              store.upsertGroup(upserted)
              localGroups.put(mg.name, upserted)
              val tenantRoles = rolesOf(tenantId)
              val keepRoleIds =
                mg.roles.flatMap(rn => tenantRoles.get(rn).map(_.id)).toSet
              store.listRolesForGroup(groupId).foreach { rid =>
                if !keepRoleIds.contains(rid) then store.removeGroupRole(groupId, rid)
              }
              keepRoleIds.foreach(rid => store.addGroupRole(groupId, rid))
              // Pool permissions: full replace, as for users. An RBAC-only import has none to
              // write and must not erase the ones in place.
              if !keepGroupPoolGrants then
                store
                  .listPoolPermissionsForGroup(groupId)
                  .foreach(p => store.deletePoolPermission(p.id))
              mg.poolGrants.foreach { mpg =>
                resolvePoolGrant(store, mpg, Some(tenantId), dbsOf, poolsOf) match
                  case Left(reason) =>
                    errs += s"group '${mg.name}' in tenant '${mg.tenant}': $reason"
                  case Right((grantTenantId, poolId)) =>
                    store.insertPoolPermission(
                      PoolPermission(
                        id = Names.newSurrogateId("pp"),
                        tenantId = grantTenantId,
                        poolId = poolId,
                        userId = None,
                        groupId = Some(groupId)
                      )
                    )
              }
      }

      // 4b. Platform roles (issue #274), before the staff users naming them. Upserted by name,
      //     ignoring case as the names are unique so: a stored match is updated and takes the
      //     manifest's spelling, anything else is inserted. A stored role the manifest does not
      //     list is left as it is.
      val platformRoleIds: List[(String, String)] =
        val stored = store.listPlatformRoles()
        m.platformRoles.map { mr =>
          val perms = mr.permissions.toSet
          val id    = stored
            .find(_.name.equalsIgnoreCase(mr.name))
            .flatMap(r => store.updatePlatformRole(r.id, mr.name, mr.description, perms))
            .getOrElse(store.insertPlatformRole(mr.name, mr.description, perms))
            .id
          mr.name -> id
        }
      def platformRoleId(name: String): Option[String] =
        platformRoleIds.collectFirst { case (n, id) if n.equalsIgnoreCase(name) => id }

      // 5. Users (with password snapshot fallback).
      m.users.foreach { mu =>
        // Priority: an explicit passwordHash is applied verbatim (no
        // re-hashing -- it is already the real bcrypt hash captured at
        // export time, so this is what makes a round-tripped user
        // authenticate with the SAME credential it had before export).
        // Otherwise fall back to plaintext-or-prior-credential exactly as
        // before this field existed.
        val hashOpt: Option[String] = mu.passwordHash
          .orElse(mu.password.map(BcryptUtils.toHash))
          .orElse(snapshot.get((mu.tenant, mu.username)))
        hashOpt match
          case None =>
            errs += s"users[]: '${mu.username}' has no password and no prior credential in the manager"
          case Some(_) if mu.tenant.exists(tenantIdFor(store, _).isEmpty) =>
            errs += s"users[]: '${mu.username}': tenant '${mu.tenant.mkString}' not found after tenant pass"
          case Some(hash) =>
            // The tenant's id, which is what `qodstate_user.tenant` holds; None for a superuser.
            val tenantId: Option[String] = mu.tenant
            // An email-format username IS its own email: derive/verify it here so a
            // conflicting manifest email is refused instead of persisted (mirrors
            // PoolSupervisor.createUser / updateUserPassword).
            EmailPolicy.resolve(mu.username, mu.email) match
              case Left(msg) =>
                errs += s"users[]: '${mu.username}': $msg"
              case Right(effEmail) =>
                val userId =
                  store.upsertUserWithHash(
                    tenant = tenantId,
                    username = mu.username,
                    passwordHash = hash,
                    // validate() admitted only a known kind; stored in its one spelling.
                    kind = UserKind.normalize(mu.kind).getOrElse(mu.kind),
                    enabled = mu.enabled,
                    mustChangePassword = mu.mustChangePassword,
                    email = effEmail
                  )
                mu.patMaxTtlSec.foreach(v => store.setUserPatMaxTtl(userId, Option.when(v > 0)(v)))
                errs ++= tokens.apply(store, userId, mu)

                // --- User roles
                val tenantRoles   = tenantId.map(rolesOf).getOrElse(collection.Map.empty)
                val keepUserRoles = mu.roles.flatMap { rn =>
                  tenantRoles.get(rn).map(_.id)
                }.toSet
                store.listDirectRolesForUser(userId).foreach { rid =>
                  if !keepUserRoles.contains(rid) then store.removeUserRole(userId, rid)
                }
                keepUserRoles.foreach(rid => store.addUserRole(userId, rid))

                // --- User groups
                val tenantGroups   = tenantId.map(groupsOf).getOrElse(collection.Map.empty)
                val keepUserGroups = mu.groups.flatMap { gn =>
                  tenantGroups.get(gn).map(_.id)
                }.toSet
                store.listGroupsForUser(userId).foreach { gid =>
                  if !keepUserGroups.contains(gid) then store.removeUserGroup(userId, gid)
                }
                keepUserGroups.foreach(gid => store.addUserGroup(userId, gid))

                // --- Platform roles: every tenant-less row the manifest lists gets exactly its
                // manifest set, a staff row its roles (possibly none) and any other row none, so a
                // row moved to staff never keeps edges it held before. validate() admitted only
                // names of the manifest's roles.
                if mu.tenant.isEmpty then
                  val staff = UserKind.normalize(mu.kind).contains(UserKind.Staff)
                  val ids   =
                    if staff then mu.platformRoles.flatMap(platformRoleId).toSet else Set.empty
                  store.setUserPlatformRoles(userId, ids)

                // --- Pool permissions: full replace.
                store.listPoolPermissionsForUser(userId).foreach { p =>
                  store.deletePoolPermission(p.id)
                }
                mu.poolGrants.foreach { mpg =>
                  resolvePoolGrant(store, mpg, tenantId, dbsOf, poolsOf) match
                    case Left(reason) =>
                      errs += s"users[]: '${mu.username}': $reason"
                    case Right((grantTenantId, poolId)) =>
                      store.insertPoolPermission(
                        PoolPermission(
                          id = Names.newSurrogateId("pp"),
                          // The pool's OWNING tenant (qodstate_pool_permission.tenant_id
                          // FK-references qodstate_tenant), which for a superuser's grant is the
                          // qualifier's, not the grant owner's.
                          tenantId = grantTenantId,
                          poolId = poolId,
                          userId = Some(userId),
                          groupId = None
                        )
                      )
                }
      }

      // 6. Workload issuers and their mappings, after the users they name.
      m.tenants.foreach { mt =>
        mt.workloadIssuers.foreach { wis =>
          tenantIdFor(store, mt.name) match
            case None => errs += s"tenant '${mt.name}': not found for its workload issuers"
            case Some(tenantId) => applyWorkloadIssuers(store, mt.name, tenantId, wis, errs)
        }
      }

      if errs.isEmpty then Right(()) else Left(errs.toList)
    }

  /** `id`, the id of a tenant the manifest names ([[withTenantIds]]), once the store holds it. */
  private def tenantIdFor(store: ControlPlaneStore, id: String): Option[String] =
    store.listTenants().find(_.id == id).map(_.id)

  /** Where a manifest pool grant points once the tenant pass has run: the pool's tenant id and the
    * pool id, None only for a grant that names no pool (every pool of the tenant). A tenant or pool
    * name that resolves to nothing is an error, never a wider grant, and a grant reaches only its
    * owner's own tenant (`ownerTenantId`, None for a superuser, whose grant must name its tenant).
    * [[validate]] refuses the same cases first; this is the write side's own check.
    */
  private def resolvePoolGrant(
      store: ControlPlaneStore,
      mpg: ManifestPoolGrant,
      ownerTenantId: Option[String],
      dbsOf: String => collection.Map[String, TenantDb],
      poolsOf: String => collection.Map[String, Pool]
  ): Either[String, (String, Option[String])] =
    val target: Either[String, String] = mpg.tenant match
      case Some(t) =>
        tenantIdFor(store, t).toRight(s"pool grant names tenant '$t', which does not exist")
      case None => ownerTenantId.toRight("a superuser's pool grant must name its tenant")
    target.flatMap { tid =>
      if ownerTenantId.exists(_ != tid) then
        Left(s"pool grant into tenant '$tid', outside its own tenant")
      else
        mpg.pool match
          case None     => Right(tid -> None)
          case Some(pn) =>
            dbsOf(tid).values.iterator
              .flatMap(d => poolsOf(d.id).get(pn))
              .nextOption()
              .map(p => tid -> Some(p.id))
              .toRight(s"pool grant names pool '$pn', which tenant '$tid' does not have")
    }

  /** A manifest location as it would be stored: the add rules (TenantLocationRules). */
  private def resolveLocation(
      tenantName: String,
      tenantId: String,
      ml: ManifestTenantLocation,
      filesRoot: Option[String]
  ): Either[String, ai.starlake.quack.model.TenantLocationRules.Accepted] =
    ai.starlake.quack.model.TenantLocationRules
      .validate(tenantId, ml.location, filesRoot)
      .left
      .map((code, msg) => s"tenant '$tenantName' location '${ml.location.trim}': $code: $msg")

  /** A manifest issuer as `tenant/workload/issuer/create` would store it, its mappings' subjects in
    * their stored form beside their user names.
    */
  private final case class ResolvedWorkloadIssuer(
      name: String,
      kind: ai.starlake.quack.model.WorkloadKind,
      config: io.circe.Json,
      issuerKey: String,
      audience: Option[String],
      mappings: List[(String, String)]
  )

  /** `wi` through the checks of the REST path ([[ai.starlake.quack.model.WorkloadRules]]): name,
    * kind (one this release verifies), config, audience and each mapping's subject.
    */
  private def resolveWorkloadIssuer(
      tenantName: String,
      wi: ManifestWorkloadIssuer
  ): Either[String, ResolvedWorkloadIssuer] =
    import ai.starlake.quack.model.WorkloadRules
    val resolved = for
      name     <- WorkloadRules.name(wi.name)
      kind     <- WorkloadRules.kind(wi.kind)
      stored   <- WorkloadRules.config(kind, wi.config)
      audience <- WorkloadRules.audience(wi.audience)
      mappings <- wi.mappings.foldLeft[Either[String, List[(String, String)]]](Right(Nil)) {
        (acc, mm) =>
          for
            done    <- acc
            subject <- WorkloadRules.subject(kind, stored._2, mm.subject)
          yield done :+ (subject -> mm.user.trim)
      }
    yield ResolvedWorkloadIssuer(name, kind, stored._1, stored._2, audience, mappings)
    resolved.left.map(msg => s"tenant '$tenantName' workload issuer '${wi.name.trim}': $msg")

  private def notTenantUser(tenant: String, issuer: String, subject: String, user: String) =
    s"tenant '$tenant' workload issuer '$issuer' subject '$subject': user '$user' is not a user " +
      "of the tenant"

  /** Make `tenantId`'s workload issuers equal `incoming` (validated by validate()). A stored issuer
    * of the same name (ignoring case), kind and issuer key keeps its id and is updated only when
    * its config or audience differ; any other stored issuer is deleted, its mappings with it (the
    * foreign key), before a new one is inserted, so the `(tenant, issuer key)` unique constraint
    * never sees two. Each kept issuer's mappings become exactly the listed ones: a mapping whose
    * subject and user are unchanged keeps its id. So an export imported again writes nothing and
    * moves no policy version. A mapping's user is looked up in the issuer's own tenant only.
    */
  private def applyWorkloadIssuers(
      store: ControlPlaneStore,
      tenantName: String,
      tenantId: String,
      incoming: List[ManifestWorkloadIssuer],
      errs: scala.collection.mutable.ListBuffer[String]
  ): Unit =
    import ai.starlake.quack.model.{WorkloadIssuer, WorkloadMapping, WorkloadRules}
    val wanted = incoming.flatMap { wi =>
      resolveWorkloadIssuer(tenantName, wi) match
        case Left(err) =>
          errs += err
          None
        case Right(r) => Some(r)
    }
    def sameIssuer(s: WorkloadIssuer, r: ResolvedWorkloadIssuer) =
      s.name.equalsIgnoreCase(r.name) && s.kind == r.kind && s.issuerKey == r.issuerKey
    val stored          = store.listWorkloadIssuers(tenantId)
    val (kept, dropped) = stored.partition(s => wanted.exists(sameIssuer(s, _)))
    dropped.foreach(s => store.deleteWorkloadIssuer(tenantId, s.id))
    val now                                  = System.currentTimeMillis()
    val mappings                             = store.listWorkloadMappings(tenantId)
    def userId(name: String): Option[String] =
      store.findUser(Some(tenantId), name).filter(_.tenant.contains(tenantId)).map(_.id)
    wanted.foreach { r =>
      val issuer: Option[WorkloadIssuer] = kept.find(sameIssuer(_, r)) match
        case Some(s) if s.config == r.config && s.audience == r.audience => Some(s)
        case Some(s) => store.updateWorkloadIssuer(tenantId, s.id, r.config, r.audience, now)
        case None    =>
          val created = WorkloadIssuer(
            WorkloadRules.newId(),
            tenantId,
            r.name,
            r.kind,
            r.config,
            r.issuerKey,
            r.audience,
            now,
            now
          )
          Option.when(store.insertWorkloadIssuer(created))(created)
      issuer match
        case None =>
          errs += s"tenant '$tenantName' workload issuer '${r.name}': not written: the tenant's " +
            "issuers changed while importing; import again"
        case Some(i) =>
          val wantedPairs = r.mappings.flatMap { (subject, user) =>
            userId(user) match
              case None =>
                errs += notTenantUser(tenantName, r.name, subject, user)
                None
              case Some(id) => Some(subject -> id)
          }
          val current       = mappings.filter(_.mapping.issuerId == i.id).map(_.mapping)
          val (same, stale) = current.partition(c => wantedPairs.contains(c.subject -> c.userId))
          stale.foreach(c => store.deleteWorkloadMapping(i.id, c.id))
          val sameSubjects = same.map(_.subject).toSet
          wantedPairs.filterNot((s, _) => sameSubjects(s)).foreach { (subject, uid) =>
            val row = WorkloadMapping(WorkloadRules.newId(), i.id, uid, subject, now)
            if !store.insertWorkloadMapping(row) then
              errs += s"tenant '$tenantName' workload issuer '${r.name}' subject '$subject': " +
                "not written: the issuer already maps it"
          }
    }

  /** Make `tenantId`'s stored locations equal `incoming` (validated by validate()): a stored
    * location the manifest no longer lists is deleted, a listed one not stored is inserted under a
    * fresh id, an unchanged one keeps its id. Nothing reaches running nodes: a local folder needs
    * no node secret.
    */
  private def applyLocations(
      store: ControlPlaneStore,
      tenantName: String,
      tenantId: String,
      incoming: List[ManifestTenantLocation],
      filesRoot: Option[String],
      errs: scala.collection.mutable.ListBuffer[String]
  ): Unit =
    val wanted = incoming.flatMap { ml =>
      resolveLocation(tenantName, tenantId, ml, filesRoot) match
        case Left(err) =>
          errs += err
          None
        case Right(accepted) => Some(accepted.location -> accepted)
    }.toMap
    val (kept, dropped) =
      store.listTenantLocations(tenantId).partition(s => wanted.contains(s.location))
    dropped.foreach(s => store.deleteTenantLocation(tenantId, s.id))
    val keptLocations = kept.map(_.location).toSet
    wanted.values.toList
      .filterNot(a => keptLocations.contains(a.location))
      .sortBy(_.location)
      .foldLeft(kept.map(_.id)) { (taken, a) =>
        val id = ai.starlake.quack.model.TenantLocationRules.newId(taken)
        store.insertTenantLocation(
          ai.starlake.quack.model.TenantLocation(
            id,
            tenantId,
            a.kind,
            a.location,
            System.currentTimeMillis(),
            Some("manifest")
          )
        )
        id :: taken
      }
    ()

  /** Resolve a manifest tenant's `acl` block against the tenant's existing stored acl. Pure (no
    * store access), so it can run unchanged from both `validate()` (before any write) and `apply()`
    * (to compute the row to persist).
    *
    * `incoming = None` (the field absent from the manifest) keeps `existing` untouched -- this is
    * what stops a manifest re-export/re-import round trip from wiping a tenant's OPA settings,
    * since the importer otherwise rebuilds the whole `Tenant` row on every apply.
    *
    * `opaToken` is exported redacted (`FederatedSecret.RedactedMarker`), so on import:
    *   - redacted + an existing token is already on file -> keep the existing token (the common
    *     re-import-without-editing-the-token case), but only when `opaUrl` is unchanged: the stored
    *     bearer was issued for the stored URL and never follows a URL change, so redacted + a
    *     changed URL is the same hard error as redacted + nothing to reuse.
    *   - redacted + no existing token -> there is nothing to restore. Same precedent as a federated
    *     secret's redacted-with-nothing-to-reuse case (see `applyFederatedSources` below): a hard
    *     import error, not a silent drop, so a manifest can never leave a tenant mid-edit with an
    *     OPA mode but no token.
    *   - anything else (including blank, folded to `None`) is written verbatim.
    *
    * `mode` normalizes an empty string to `None` (the manager default), matching
    * `PoolSupervisor.setTenantAcl`'s own REST normalization; it is not trimmed, so a stray
    * leading/trailing space is refused rather than silently fixed. `opaUrl` / `opaPolicyPath` are
    * trimmed, blank folding to `None` the same way.
    *
    * Returns `Left` for a value that fails the same validation `PoolSupervisor.setTenantAcl`
    * applies (`TenantAcl.ValidModes` / `validUrl` / `validPolicyPath`), or for the redacted/
    * nothing-to-reuse case above: both are a hard error for the import, reported like any other
    * per-row validation failure.
    */
  private def importAcl(
      tenantName: String,
      incoming: Option[ManifestTenantAcl],
      existing: TenantAcl
  ): Either[String, TenantAcl] =
    incoming match
      case None    => Right(existing)
      case Some(a) =>
        val opaUrl                                      = a.opaUrl.map(_.trim).filter(_.nonEmpty)
        val tokenResult: Either[String, Option[String]] = a.opaToken match
          case Some(FederatedSecret.RedactedMarker)
              if existing.opaToken.nonEmpty && opaUrl != existing.opaUrl =>
            // The stored bearer was issued for the stored URL and never follows a URL change.
            Left(
              s"tenant '$tenantName': opaToken is redacted in the manifest but opaUrl changed; " +
                "the stored token is not carried to a new URL: provide the token for the new " +
                "opaUrl, or omit opaToken"
            )
          case Some(FederatedSecret.RedactedMarker) if existing.opaToken.nonEmpty =>
            Right(existing.opaToken)
          case Some(FederatedSecret.RedactedMarker) =>
            Left(
              s"tenant '$tenantName': opaToken is redacted in the manifest and no existing token " +
                "to reuse; provide the value or set it later with qod tenant set-acl after " +
                "importing without opaToken"
            )
          case other => Right(other.filter(_.nonEmpty))
        tokenResult.flatMap { token =>
          val mode          = a.mode.filter(_.nonEmpty)
          val opaPolicyPath = a.opaPolicyPath.map(_.trim).filter(_.nonEmpty)
          val acl           = TenantAcl(mode, opaUrl, opaPolicyPath, token, a.sendStatementText)
          if acl.mode.exists(m => !TenantAcl.ValidModes.contains(m)) then
            Left(s"tenant '$tenantName': invalid acl mode '${acl.mode.get}'")
          else if acl.opaUrl.exists(u => !TenantAcl.validUrl(u)) then
            Left(s"tenant '$tenantName': invalid opaUrl: ${TenantAcl.InvalidUrlMessage}")
          else if acl.opaPolicyPath.exists(p => !TenantAcl.validPolicyPath(p)) then
            Left(s"tenant '$tenantName': invalid opaPolicyPath '${acl.opaPolicyPath.get}'")
          else Right(acl)
        }

  /** The command that stores a tenant's own client secret after an import left it out. `set-auth`
    * replaces the tenant's whole auth config map, so the advice says every other key is repeated.
    * Placeholders stand for the tenant and its provider: the manifest's own values are untrusted
    * text, and this is a command line to paste.
    */
  private val SetSecretCommand: String =
    "qod tenant set-auth <tenant> --auth-provider <provider> --auth-config ... " +
      "--client-secret-prompt (the save replaces the whole auth config map, so repeat every " +
      "other key of the tenant's authConfig, such as issuerUrl and clientId, with one " +
      "--auth-config key=value each)"

  /** Resolve a manifest tenant's `clientSecret` against the tenant's stored row (`existing`, None
    * for a tenant the store does not hold yet). Pure (no store access), so it runs unchanged from
    * `validate()` (before any write) and `apply()` (to compute the row to persist).
    *
    * One secret source per tenant, as on `tenant/setAuth` (`secret_conflict`): a client secret (a
    * value or the marker) together with a `clientSecretRef` in `authConfig` is refused. What counts
    * as a reference is `TenantSignInWrite.refOf`'s answer: trimmed, a blank one is none. Otherwise,
    * since the exporter writes a stored secret as `FederatedSecret.RedactedMarker`, the import
    * follows the `opaToken` rules of `importAcl`:
    *   - the marker + a stored value + the same issuer -> keep the stored value (the
    *     re-import-without-editing case). Issuers compare through `TenantSignInWrite.issuerOf`, the
    *     comparison `tenant/setAuth` makes.
    *   - the marker + a stored value + a changed issuer -> refused: a stored secret is only ever
    *     sent to the issuer it was saved with, so it never follows an issuer change.
    *   - the marker + no stored value -> refused: there is nothing to restore.
    *   - `""` -> no secret, as `""` clears it on `tenant/setAuth`; a whitespace-only value ->
    *     refused, as `tenant/setAuth` refuses it.
    *   - any other value -> stored as given; an absent field -> no secret.
    *
    * A `clientSecretRef` alone imports as written, whatever the issuer: manifest import is
    * superuser-only, and on `tenant/setAuth` only a superuser may set a reference too. No message
    * echoes a value.
    */
  private def importClientSecret(
      mt: ManifestTenant,
      existing: Option[Tenant]
  ): Either[String, Option[String]] =
    val carriesSecret = mt.clientSecret.exists(_.trim.nonEmpty)
    if carriesSecret && TenantSignInWrite.refOf(mt.authConfig).isDefined then
      Left(
        s"tenant '${mt.name}': a tenant holds a client secret or a clientSecretRef, not both; " +
          "drop clientSecret or authConfig.clientSecretRef"
      )
    else
      (mt.clientSecret, existing) match
        case (Some(FederatedSecret.RedactedMarker), Some(t)) if t.authClientSecret.isDefined =>
          val sameIssuer =
            TenantSignInWrite.issuerOf(t.authConfig) == TenantSignInWrite.issuerOf(mt.authConfig)
          if sameIssuer then Right(t.authClientSecret)
          else
            Left(
              s"tenant '${mt.name}': clientSecret is redacted in the manifest but issuerUrl " +
                "changed; the stored secret is not carried to a new issuer: provide the secret " +
                "for the new issuerUrl, or omit clientSecret"
            )
        case (Some(FederatedSecret.RedactedMarker), _) =>
          Left(
            s"tenant '${mt.name}': clientSecret is redacted in the manifest and no existing " +
              "secret to reuse; provide the value, or import without clientSecret and set the " +
              s"secret afterwards with: $SetSecretCommand"
          )
        case (Some(v), _) if v.isEmpty      => Right(None)
        case (Some(v), _) if v.trim.isEmpty =>
          Left(
            s"tenant '${mt.name}': clientSecret is blank; provide the value, or omit clientSecret"
          )
        case (other, _) => Right(other)

  /** `authConfig` may not carry a `clientSecret` key, the rule `tenant/setAuth` applies: a secret
    * value only ever arrives through the write-only `clientSecret` field, while `authConfig` is
    * returned by every tenant response and exported in the clear. The message never echoes the
    * value.
    */
  private def clientSecretInConfigError(mt: ManifestTenant): Option[String] =
    Option.when(mt.authConfig.contains(TenantSignInWrite.SecretKey))(
      s"tenant '${mt.name}': authConfig may not carry a ${TenantSignInWrite.SecretKey} key; " +
        s"move the value to the tenant's ${TenantSignInWrite.SecretKey} field"
    )

  /** Apply federated sources from a manifest tenant-db into the federated source store.
    * Replace-by-alias semantics, but only when the manifest declares at least one source: a
    * tenant-db carrying a NON-EMPTY `federatedSources` list has its stored sources not named by
    * that list deleted and every named one upserted, while an EMPTY list is a no-op that deletes
    * nothing (the `nonEmpty` guard below skips the whole body). The asymmetry is pre-existing and
    * load-bearing in at least one shape: `ManifestExporter` emits no sources at all when it is
    * built without a federated store, so treating an empty list as "delete everything" would let
    * such a manifest wipe the federation of the manager it is replayed against. Secrets follow the
    * same delete-then-upsert pattern with reuse of existing values when the manifest carries
    * "***REDACTED***".
    *
    * This is the one write path that builds a `FederatedSource` row directly instead of going
    * through `FederatedSourceHandlers`, so the guards that handler applies are applied here too:
    * the alias is normalized through `Names.normalizeOrError` (an invalid one is reported and the
    * source skipped, never written under a name every other path rejects), the constructed row is
    * run through `FederatedSourceRules.errors` (the SAME row rules the REST and MCP paths apply,
    * typed config validation included: a postgres config with a literal password or a socket host
    * is refused here exactly as REST refuses it), and a blank inline secret value is refused the
    * way `upsertSecret` refuses it. Aliases are reserved against the tenant-db's own catalog alias
    * and every other source the manifest declares for it, as the blob builder reserves them.
    *
    * Identity is the ROW ID throughout, never the alias string: aliases are case-insensitive to
    * DuckDB, and rows written before normalization landed may carry a case the manifest does not
    * repeat. Matching by string made a manifest carrying `Sales` delete the stored `sales` row and
    * recreate it.
    */
  private def applyFederatedSources(
      federatedStore: Option[FederatedSourceStore],
      mtd: ManifestTenantDb,
      tdId: String,
      tenantId: String,
      ownCatalogAlias: String,
      errs: scala.collection.mutable.ListBuffer[String]
  ): Unit =
    if federatedStore.isDefined && mtd.federatedSources.nonEmpty then
      val fs = federatedStore.get

      val existingSources: List[FederatedSource] = fs.listSources(tdId)

      // OWNER DECISION (session audit): every imported alias is normalized exactly as on REST
      // create -- lowercase, 1..63 chars, identifier pattern. A source whose alias does not
      // normalize is reported and skipped; it is never written.
      //
      // Same grandfather clause as `FederatedSourceHandlers.toSource`, for the same reason and
      // with the same narrowness: an alias the rule rejects is still accepted when a STORED row
      // already carries it, and it resolves to that row's OWN spelling. Without it a manifest-
      // driven install holding a pre-normalization `ext-s3` row could not import AT ALL -- the
      // error below is accumulated, so it fails the whole apply, every time, with no edit path to
      // fix it. A new invalid alias (no stored row) is still reported and never written.
      val resolvedAliases: List[(ManifestFederatedSource, Option[String])] =
        mtd.federatedSources.map { msrc =>
          Names.normalizeOrError(msrc.alias, "alias") match
            case Right(a) => (msrc, Some(a))
            case Left(e)  =>
              existingSources.find(s => fold(s.alias) == fold(msrc.alias)) match
                case Some(row) => (msrc, Some(row.alias))
                case None      =>
                  errs += s"tenant-db '${mtd.name}': $e"
                  (msrc, None)
        }

      // Reject duplicate aliases in payload, on the NORMALIZED form: `Sales` and `sales` are one
      // catalog to DuckDB and must not both be written.
      //
      // Reporting is not enough: a duplicated alias must also be kept OUT of the upsert loop
      // below. `sourceByAlias` is a snapshot taken before the loop, so with no stored row the
      // second entry does not see the id the first one minted; it mints its own and issues a
      // second INSERT under the same (tenant_db, alias). On `InMemoryFederatedSourceStore` that
      // lands as two rows; on Postgres it violates `uq_fedsrc_tenant_db_alias` and throws out of
      // `apply`, so the caller gets an exception where this code means to return the accumulated
      // `Left`. Skipping them writes nothing and leaves the error as the only outcome.
      val duplicateAliases: Set[String] =
        resolvedAliases
          .flatMap(_._2)
          .groupBy(identity)
          .collect { case (a, vs) if vs.size > 1 => a }
          .toSet
      duplicateAliases.toList.sorted.foreach { a =>
        errs += s"tenant-db '${mtd.name}': duplicate alias '$a' in payload"
      }

      // The stored row for an incoming alias, matched case-insensitively. This is where the id of
      // an existing source is recovered, from the SOURCE rows rather than (as before) from a map
      // flat-mapped over each source's SECRETS: a source with zero secrets contributed no entry
      // there, so its re-import minted a fresh id and hit `uq_fedsrc_tenant_db_alias` against the
      // alias the tenant-db already held.
      //
      // `.toMap` collapses two legacy rows whose aliases differ only in case (`Sales` and
      // `sales`, both writable before REST normalized aliases) onto one entry, last one wins.
      // That is not a leak: only the surviving row's id reaches `keepIds`, so the delete sweep
      // below removes the other one, which is the cleanup the alias-string code also did. Which
      // of the two survives is `listSources` order, and the survivor is rewritten with the
      // normalized alias, so the tenant-db ends with exactly one row under one alias either way.
      val sourceByAlias: Map[String, FederatedSource] =
        existingSources.map(s => fold(s.alias) -> s).toMap

      // Existing secret values for reuse when the manifest carries the redaction sentinel, keyed
      // by (source row id, secret name) so the alias string is out of the lookup here too.
      val existingSecrets: Map[(String, String), FederatedSecret] =
        existingSources
          .flatMap(src => fs.listSecrets(src.id).map(sec => (src.id, sec.name) -> sec))
          .toMap

      // Delete sources not in the incoming payload, by row id. A source the manifest DOES name but
      // that was rejected above still counts as named: a rejected source is an error to fix, not a
      // reason to destroy the stored row.
      //
      // Matched on the RAW incoming alias, folded. This arm IS load-bearing -- emptying `keepIds`
      // deletes rows Test 20 and the shape-rejection test both check are kept -- but it is no
      // longer the ONLY form that would work: with the grandfather clause above, a legacy row's
      // resolved alias is the stored spelling, which folds to this same key, so matching on the
      // resolved alias instead would pick the same entry. Mutating one INTO the other therefore
      // kills nothing, and that is a proven equivalence rather than a hole.
      //
      // The resolved alias used to be carried here as a SECOND arm. It was retained on the stated
      // grounds that `Names` folds with the DEFAULT locale while `fold` here uses `Locale.ROOT`,
      // so a `tr`/`az` JVM would diverge on a single-letter `I` alias and only that arm would
      // match. That was never true: `Names.normalize` and `Names.normalizeOrError` both fold with
      // `Locale.ROOT` (Names.scala:45,49), which is why mutating that arm killed no test. Removed
      // rather than re-justified; the raw form is kept because it does not depend on the
      // resolution step at all.
      val keepIds: Set[String] =
        resolvedAliases.flatMap { case (msrc, _) =>
          sourceByAlias.get(fold(msrc.alias)).map(_.id)
        }.toSet
      existingSources.filterNot(s => keepIds.contains(s.id)).foreach(s => fs.deleteSource(s.id))

      // Upsert each source and its secrets. A duplicated alias is skipped: it was already
      // reported above, and writing it twice is the constraint violation described there.
      resolvedAliases.foreach { case (msrc, normalized) =>
        normalized.filterNot(duplicateAliases.contains).foreach { alias =>
          // Keyed through `fold`, not on `alias` raw: a grandfathered legacy alias resolves to
          // the stored row's OWN spelling, which need not already be lowercase, while the map is
          // keyed on the folded form. A raw lookup would miss that row, mint a fresh id and issue
          // a second INSERT under the same (tenant_db, alias). No-op for a normalized alias,
          // which folds to itself.
          val srcId = sourceByAlias.get(fold(alias)).map(_.id).getOrElse(Names.newSurrogateId("fs"))
          val source = FederatedSource(
            id = srcId,
            tenantDbId = tdId,
            alias = alias,
            setupSql = msrc.setupSql,
            description = msrc.description,
            disabled = msrc.disabled,
            // The typed triple. `readOnly` above all: it is what puts READ_ONLY on the ATTACH the
            // blob builder renders for an iceberg_rest source, so losing it here would re-attach
            // the catalog WRITABLE at the next node spawn -- an engine-level regression, not just
            // the loss of the edge screen.
            sourceType = FederatedSourceType.fromWireOrSql(msrc.sourceType),
            config = msrc.config,
            readOnly = msrc.readOnly,
            // Who wrote the setupSql, by the same rule as a tenant-db's initSql.
            setupSqlTrusted = InitSqlTrust.onImport(
              msrc.setupSql,
              msrc.setupSqlTrusted,
              sourceByAlias.get(fold(alias)).map(e => (e.setupSql, e.setupSqlTrusted))
            )
          )

          val reserved =
            resolvedAliases
              .flatMap(_._2)
              .filterNot(_ == alias)
              .map(fold)
              .toSet ++ Option(ownCatalogAlias).filter(_.nonEmpty).map(fold)
          val shapeErrors = FederatedSourceRules.errors(source, tenantId, reserved)
          if shapeErrors.nonEmpty then
            errs += s"tenant-db '${mtd.name}' source '$alias': ${shapeErrors.mkString("; ")}"
          else
            // `FederatedSourceHandlers.toSource` REFUSES an in-place flip between `sql` and
            // `iceberg_rest`; this path applies it, because a manifest is a declarative statement
            // of desired state rather than an incremental edit. That is intended, but it is the
            // one place a read-only iceberg_rest catalog can become a writable sql source -- a
            // stale manifest replayed after the alias was converted through REST does exactly
            // that, and rewrites `readOnly` to the manifest's value along with it. It must not be
            // silent: this WARN is the only audit line the downgrade leaves.
            sourceByAlias.get(fold(alias)).map(_.sourceType).filter(_ != source.sourceType).foreach {
              was =>
                logger.warn(
                  s"manifest import: tenant-db '${mtd.name}' federated source '$alias' changes " +
                    s"sourceType '${was.wire}' -> '${source.sourceType.wire}' (readOnly " +
                    s"becomes ${source.readOnly}); REST refuses this transition in place"
                )
            }
            fs.upsertSource(source)

            val incomingSecretNames = msrc.secrets.map(_.name).toSet
            fs.listSecrets(srcId)
              .filterNot(s => incomingSecretNames.contains(s.name))
              .foreach(s => fs.deleteSecret(srcId, s.name))

            msrc.secrets.foreach { msec =>
              val resolved: (Option[String], Option[String]) =
                (msec.value, msec.externalRef) match
                  case (Some(FederatedSecret.RedactedMarker), None) | (None, None) =>
                    existingSecrets.get((srcId, msec.name)) match
                      case Some(old) => (old.value, old.externalRef)
                      case None      =>
                        errs += s"tenant-db '${mtd.name}' source '$alias' secret '${msec.name}': " +
                          "no existing value to reuse; provide value or externalRef"
                        (None, None)
                  // A blank inline value renders `ATTACH ''` (or `CREATE SECRET ... (VALUE '')`)
                  // into the node's piped init script; DuckDB refuses it, and because the piped
                  // CLI does not bail, the node comes up healthy with the catalog silently
                  // missing. Same refusal as FederatedSourceHandlers.upsertSecret.
                  case (Some(v), _) if v.trim.isEmpty =>
                    errs += s"tenant-db '${mtd.name}' source '$alias' secret '${msec.name}': " +
                      "has a blank value"
                    (None, None)
                  case (v, ref) => (v, ref)

              if resolved._1.isDefined || resolved._2.isDefined then
                val secId = existingSecrets
                  .get((srcId, msec.name))
                  .map(_.id)
                  .getOrElse(Names.newSurrogateId("fsec"))
                fs.upsertSecret(
                  FederatedSecret(
                    id = secId,
                    federatedSourceId = srcId,
                    name = msec.name,
                    value = resolved._1,
                    externalRef = resolved._2
                  )
                )
            }
        }
      }

  /** The one alias fold, [[ai.starlake.quack.model.FederatedAlias.fold]], for matching a manifest
    * alias against a stored one: the default locale must not decide what two aliases are the same
    * row. Aliased locally only to keep the call sites above short.
    */
  private def fold(s: String): String = ai.starlake.quack.model.FederatedAlias.fold(s)
