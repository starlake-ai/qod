package ai.starlake.quack.ondemand.state

import ai.starlake.quack.model.Names
import ai.starlake.quack.ondemand.{PgJdbcUrl, PgTls}
import ai.starlake.quack.ondemand.auth.{
  PatLife,
  PatLifetime,
  PatLimit,
  PatMaximum,
  PatPolicy,
  PatRecheck,
  TokenRestriction
}
import com.typesafe.scalalogging.LazyLogging
import com.zaxxer.hikari.{HikariConfig, HikariDataSource}

import java.security.{MessageDigest, SecureRandom}
import java.sql.{Connection, ResultSet, Timestamp}
import java.time.Instant
import java.util.Base64

/** A row in `qodstate_pat` (Liquibase `0032`, scope columns added in `0033`). `id` is a surrogate
  * `pat-<32 hex chars>`; the raw bearer token is never persisted, only its SHA-256 hash (see
  * [[PatStore.sha256Hex]]). `revokedAt` and an expired `expiresAt` both make the token permanently
  * unusable via [[PatStore.verify]]. `parentId` / `depth` place this token in the mint chain rooted
  * at a full-strength credential; `restriction` is the scope narrowed at mint time relative to the
  * parent (see `TokenRestriction.narrow`). `expiresAt` is the token's EFFECTIVE expiry on every
  * read: the earlier of its stored `expires_at` and its chain's creation plus the owner's maximum
  * (spec 2026-12-16-pat-max-lifetime-design.md), and `restriction.expiresAt` always holds the same
  * value (see [[PatStore.rowOf]]). [[PatStore.mint]] returns the stored expiry, in both `expiresAt`
  * and `storedExpiresAt`. `limitedBy` says which bound ends it (`None`: neither, the token never
  * expires).
  */
final case class PatRecord(
    id: String,
    userId: String,
    name: String,
    createdAt: Instant,
    expiresAt: Option[Instant],
    lastUsedAt: Option[Instant],
    revokedAt: Option[Instant],
    parentId: Option[String] = None,
    depth: Int = 0,
    restriction: TokenRestriction = TokenRestriction.Unrestricted,
    chainCreatedAt: Option[Instant] = None,
    limitedBy: Option[PatLimit] = None,
    /** The stored `expires_at`, before any maximum (`expiresAt` is the effective one). */
    storedExpiresAt: Option[Instant] = None
):
  /** The creation of this token's chain (its root's), which the owner's maximum counts from. */
  def chainStart: Instant = chainCreatedAt.getOrElse(createdAt)

  /** What the expiry warnings read of this token. */
  def life: PatLife =
    PatLife(createdAt, expiresAt, storedExpiresAt, limitedBy, lastUsedAt, revokedAt.isDefined)

/** A token the expiry email may name, with its owner's name, tenant and address, and the expiry it
  * was last warned for.
  */
final case class PatWarnCandidate(
    record: PatRecord,
    username: String,
    tenant: Option[String],
    email: Option[String],
    warnedFor: Option[Instant]
)

/** A token a manifest declares: the SHA-256 hash of its value, never the value.
  * `restriction.expiresAt` repeats `expiresAt`.
  */
final case class DeclaredPat(
    name: String,
    tokenHash: String,
    expiresAt: Instant,
    restriction: TokenRestriction
)

/** What importing a [[DeclaredPat]] did. */
enum PatDeclared:
  case Added

  /** The user already holds this token, not revoked. Nothing was written. */
  case Kept(stored: PatRecord)

  /** This token was revoked, or deleted once dead. It stays dead. */
  case Retired

  /** The hash is another user's token. */
  case OtherUser

/** The token side of the expiry email (`PatExpiryMailer`). */
trait PatWarningSource:
  /** Every token created from a sign-in (no parent) of an enabled user, not revoked, with an
    * effective expiry no later than `nextRun` plus [[PatLifetime.WarnWindowCap]], used since
    * `runAt` minus [[PatLifetime.RecentUse]], and not yet warned for its effective expiry. The job
    * decides which of them to name.
    */
  def warningCandidates(runAt: Instant, nextRun: Instant): List[PatWarnCandidate]

  /** Every token of `userId`, live and dead, as the replaced rule `PatNotices.replaced` reads. */
  def tokensOf(userId: String): List[PatRecord]

  /** Marks `patId` warned for `warnedFor` when its mark is still `previous`; false otherwise. */
  def claimWarning(patId: String, previous: Option[Instant], warnedFor: Instant): Boolean

  /** Puts `previous` back when the mark is still `warnedFor` (a send that failed). */
  def releaseWarning(patId: String, warnedFor: Instant, previous: Option[Instant]): Unit

/** Manages the `qodstate_pat` table -- personal access tokens, long-lived bearer credentials for
  * agents (MCP) and scripts that authenticate as a `qodstate_user` row without a password.
  *
  * Mint returns the raw token exactly once; only its SHA-256 hash is stored (`token_hash`, unique).
  * `verify` looks the hash up, rejects a revoked or expired row, and keeps `last_used_at` true to
  * the minute on a live hit so operators can see which tokens are actually in use. `revoke` is
  * scoped to the owning user: a caller can never revoke another user's token, mirroring
  * `UserStore`'s per-row semantics.
  */
final class PatStore(
    jdbcUrl: String,
    dbUser: String,
    dbPassword: String,
    /** The global ceiling `QOD_PAT_MAX_TTL_SEC` (0: none). Required: a store built without it would
      * let every token outlive the ceiling. Inlined into the SQL as a literal.
      */
    maxTtlSec: Long,
    poolSize: Int = 5,
    clock: () => Instant = () => Instant.now()
) extends LazyLogging,
      PatWarningSource:

  require(
    maxTtlSec == 0 || maxTtlSec >= PatLifetime.MinSec,
    s"a token lifetime ceiling is 0 or at least ${PatLifetime.MinSec} seconds, got $maxTtlSec"
  )

  /** Every token row with its owner's maximum and its effective expiry
    * ([[PatStore.effectiveSelect]]).
    */
  private val Effective: String = PatStore.effectiveSelect(maxTtlSec, "t.pat_max_ttl_sec")

  // Force driver registration so the JDBC URL resolves before HikariCP
  // probes the connection.
  Class.forName("org.postgresql.Driver")

  private val dataSource: HikariDataSource =
    val hc = new HikariConfig()
    hc.setJdbcUrl(jdbcUrl)
    hc.setUsername(dbUser)
    hc.setPassword(dbPassword)
    hc.setMaximumPoolSize(poolSize)
    hc.setMinimumIdle(math.min(2, poolSize))
    hc.setConnectionTimeout(5000)
    hc.setPoolName("qod-pat-store")
    new HikariDataSource(ReadCommitted.pin(hc))

  import PatStore.{rowOf, writeSet}

  private def withConn[A](f: Connection => A): A =
    val c = dataSource.getConnection
    try f(c)
    finally c.close()

  /** `f` in one transaction holding the per-user PAT lock ([[PatStore.UserLockSql]]): a child mint
    * and a revoke of the same user's tokens never overlap. Without it a revoke reads the subtree in
    * its statement's snapshot, then waits on the parent row a mint is inserting a child under; the
    * mint commits, the revoke flips the parent and misses the child, which keeps authenticating
    * under a revoked parent. With it the revoke reads the subtree only once every such mint has
    * committed, and a mint that waits on a revoke finds its parent revoked. Transaction-scoped, so
    * a crash or a closed connection releases it; across HA replicas too (one Postgres).
    */
  private def withUserLock[A](userId: String)(f: Connection => A): A =
    withConn { c =>
      c.setAutoCommit(false)
      try
        val lock = c.prepareStatement(PatStore.UserLockSql)
        try
          lock.setInt(1, PatStore.LockClass)
          lock.setString(2, userId)
          lock.execute()
        finally lock.close()
        val out = f(c)
        c.commit()
        out
      catch
        case e: Throwable =>
          scala.util.Try(c.rollback())
          throw e
      finally c.setAutoCommit(true)
    }

  /** Release the pool's idle connections. Idempotent. Called from Main's shutdown hook. */
  def close(): Unit = if !dataSource.isClosed then dataSource.close()

  private val rnd = new SecureRandom()

  /** Mint a fresh token for `userId`, scoped by `restriction` and placed at `depth` under
    * `parentId` (both `None`/`0` for a root token minted directly by a human session). Returns the
    * stored record and the raw token; the raw value is shown to the caller exactly once here and is
    * never persisted or retrievable again.
    *
    * `restriction.expiresAt` is the only source written to `expires_at`; there is no separate
    * top-level expiry input, so the clamped value produced by `TokenRestriction.narrow` is exactly
    * what gets persisted -- EXCEPT for precision: `expires_at` is `TIMESTAMPTZ` (microsecond
    * precision) and pgjdbc ROUNDS a finer-grained `Instant` on write rather than truncating it, so
    * an `Instant` carrying nanoseconds would silently become a DIFFERENT instant once read back
    * from the row. This method truncates `restriction.expiresAt` to microseconds before it is used
    * anywhere below -- including the returned `PatRecord` -- so the in-process response and every
    * later read of the same row are bit-identical for every caller, not only ones that happen to
    * pre-truncate their own input.
    *
    * When `parentId` is `Some`, the insert is a single conditional statement (`INSERT ... SELECT
    * ... WHERE EXISTS (SELECT ... FOR UPDATE)`) that re-checks, in the same statement as the write,
    * that the parent is owned by `userId` and still live (neither revoked nor past its effective
    * expiry, the owner's maximum included). Zero rows inserted means that check failed, and this
    * throws [[PatStore.ParentNotLiveException]]. This is a race backstop, not the primary error
    * path: a caller should pre-check with [[PatStore.findById]] and answer a friendly error before
    * ever calling `mint`, but a concurrent revoke or expiry between that pre-check and this call
    * could otherwise still let a child be minted under a parent that is no longer live.
    *
    * `FOR UPDATE` on the EXISTS subquery is load-bearing, not decorative. Under READ COMMITTED a
    * plain `EXISTS` is a non-locking read: it can see the pre-revoke row version while a concurrent
    * `revoke` is still uncommitted in another transaction, so this insert would go through, the row
    * would be born live, and the revoke's own recursive-CTE cascade (which had already computed its
    * subtree before this insert existed) would never touch it -- a child minted under a parent that
    * is revoked a moment later, permanently outside the cascade. The row's foreign key does not
    * save us here: the `ON DELETE CASCADE` trigger only ever takes `FOR KEY SHARE`, which does not
    * conflict with the `FOR NO KEY UPDATE` a plain `UPDATE` (revoke's statement) takes on the
    * parent row. `FOR UPDATE` forces this subquery to take a real row lock and block behind the
    * concurrent revoke's uncommitted `UPDATE` until it commits (or rolls back), so the EXISTS check
    * always evaluates against the parent's post-revoke state. This is the ONLY thing that closes
    * the concurrent-revoke window; without it, the window described above is open regardless of the
    * conditional-insert shape.
    */
  def mint(
      userId: String,
      name: String,
      restriction: TokenRestriction,
      parentId: Option[String],
      depth: Int,
      createdAt: Instant = clock()
  ): (PatRecord, String) =
    // See the scaladoc above: truncate BEFORE this value is used anywhere else, so the
    // returned record, the row inserted, and a later `verify`/`findById` read all agree.
    val effective = restriction.copy(
      expiresAt = restriction.expiresAt.map(_.truncatedTo(java.time.temporal.ChronoUnit.MICROS))
    )
    val raw =
      val bytes = new Array[Byte](32)
      rnd.nextBytes(bytes)
      PatStore.TokenPrefix + Base64.getUrlEncoder.withoutPadding.encodeToString(bytes)
    val now    = createdAt.truncatedTo(java.time.temporal.ChronoUnit.MICROS)
    val record = PatRecord(
      id = Names.newSurrogateId("pat"),
      userId = userId,
      name = name,
      createdAt = now,
      expiresAt = effective.expiresAt,
      lastUsedAt = None,
      revokedAt = None,
      parentId = parentId,
      depth = depth,
      restriction = effective,
      storedExpiresAt = effective.expiresAt
    )
    // A root mint has no parent a revoke could race; a child mint takes the user's PAT lock. The
    // trigger qod_pat_chain_created_at (Liquibase 0069) sets chain_created_at; RETURNING reads it
    // (None when no row was inserted; Some(None) when the column came back NULL, which leaves the
    // record's chainStart at its own creation, as effectiveSelect's COALESCE reads the row).
    // The parent must be unrevoked (FOR UPDATE: see above) and live by its EFFECTIVE expiry.
    val insertRow: Connection => Option[Option[Instant]] = { c =>
      val ps = c.prepareStatement(
        "INSERT INTO qodstate_pat (id, user_id, name, token_hash, created_at, expires_at, " +
          "parent_id, depth, roles, databases, pools, tools, verb_ceiling, drop_admin, " +
          "stmt_timeout_ms, max_rows, branch_only) " +
          "SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ? " +
          "WHERE ? IS NULL OR (EXISTS (SELECT 1 FROM qodstate_pat WHERE id = ? AND user_id = ? " +
          "AND revoked_at IS NULL FOR UPDATE) " +
          s"AND EXISTS (SELECT 1 FROM ($Effective) pe WHERE pe.id = ? AND ${PatStore.LivePe})) " +
          "RETURNING chain_created_at"
      )
      try
        ps.setString(1, record.id)
        ps.setString(2, userId)
        ps.setString(3, name)
        ps.setString(4, PatStore.sha256Hex(raw))
        ps.setTimestamp(5, Timestamp.from(now))
        effective.expiresAt match
          case Some(e) => ps.setTimestamp(6, Timestamp.from(e))
          case None    => ps.setNull(6, java.sql.Types.TIMESTAMP_WITH_TIMEZONE)
        parentId match
          case Some(p) => ps.setString(7, p)
          case None    => ps.setNull(7, java.sql.Types.VARCHAR)
        ps.setInt(8, depth)
        ps.setArray(9, writeSet(c, effective.roles))
        ps.setArray(10, writeSet(c, effective.databases))
        ps.setArray(11, writeSet(c, effective.pools))
        ps.setArray(12, writeSet(c, effective.tools))
        effective.verbCeiling match
          case Some(v) => ps.setString(13, v)
          case None    => ps.setNull(13, java.sql.Types.VARCHAR)
        ps.setBoolean(14, effective.dropAdmin)
        effective.stmtTimeoutMs match
          case Some(t) => ps.setInt(15, t)
          case None    => ps.setNull(15, java.sql.Types.INTEGER)
        effective.maxRows match
          case Some(m) => ps.setInt(16, m)
          case None    => ps.setNull(16, java.sql.Types.INTEGER)
        ps.setBoolean(17, effective.branchOnly)
        // The WHERE-clause guard: `? IS NULL` (18) short-circuits the check for a root mint, the
        // locking probe (19, 20) re-reads the claimed parent under this user, and the effective
        // probe (21) checks it is live by its effective expiry.
        ps.setString(18, parentId.orNull)
        ps.setString(19, parentId.orNull)
        ps.setString(20, userId)
        ps.setString(21, parentId.orNull)
        val rs = ps.executeQuery()
        try if rs.next() then Some(Option(rs.getTimestamp(1)).map(_.toInstant)) else None
        finally rs.close()
      finally ps.close()
    }
    val chain =
      if parentId.isDefined then withUserLock(userId)(insertRow) else withConn(insertRow)
    chain match
      case None        => throw PatStore.ParentNotLiveException(parentId.getOrElse(""))
      case Some(start) => (record.copy(chainCreatedAt = start), raw)

  /** Live-token lookup: `None` on an unrecognized hash, a revoked row, a row past its effective
    * expiry, or a value that doesn't even carry [[PatStore.TokenPrefix]]. A live hit is a use of
    * the token: `last_used_at` is written when it is older than [[PatStore.StampEverySec]], and the
    * token is then admitted only when that write finds it still live ([[stamp]]). Otherwise this
    * writes nothing.
    */
  def verify(token: String): Option[PatRecord] =
    withLive(token) { (c, record, due) =>
      if due then stamp(c, record.id).map(at => record.copy(lastUsedAt = Some(at)))
      else Some(record)
    }

  /** [[verify]] without recording a use: the live token behind `token`, its `last_used_at` left as
    * it is. For a caller that may still refuse it (`PatAuthenticator.resolveUnstamped`, read by
    * `McpRoutes`, whose tenant URL admits only that tenant's tokens), which records the use with
    * [[touch]] once it would admit it, and admits it only when that touch answers true: a refused
    * request is no use of the token, and a token revoked or expired since this read is no longer
    * admitted.
    */
  def lookup(token: String): Option[PatRecord] = withLive(token)((_, record, _) => Some(record))

  /** `f` on the live token behind `token` and whether its `last_used_at` is due for a write. */
  private def withLive(
      token: String
  )(f: (Connection, PatRecord, Boolean) => Option[PatRecord]): Option[PatRecord] =
    if !token.startsWith(PatStore.TokenPrefix) then None
    else
      withConn { c =>
        val ps = c.prepareStatement(
          s"SELECT ${PatStore.ReadCols}, ${PatStore.StampDuePe} AS stamp_due " +
            s"FROM ($Effective) pe WHERE pe.token_hash = ? AND ${PatStore.LivePe}"
        )
        val hit =
          try
            ps.setString(1, PatStore.sha256Hex(token))
            val rs = ps.executeQuery()
            try if rs.next() then Some((rowOf(rs), rs.getBoolean("stamp_due"))) else None
            finally rs.close()
          finally ps.close()
        hit.flatMap((record, due) => f(c, record, due))
      }

  /** Record a use of the token `patId` when it is still live, as [[verify]] judges it (not revoked
    * and before its effective expiry), and answer whether it is. False means the token is no longer
    * live: a revocation or an expiry since its [[lookup]], or a revocation that committed while the
    * write waited on the row's lock. A caller must then not admit the token. Like [[verify]], it
    * writes only when the last write is older than [[PatStore.StampEverySec]].
    */
  def touch(patId: String): Boolean =
    withConn { c =>
      val ps = c.prepareStatement(
        s"SELECT ${PatStore.StampDuePe} FROM ($Effective) pe WHERE pe.id = ? AND ${PatStore.LivePe}"
      )
      val due =
        try
          ps.setString(1, patId)
          val rs = ps.executeQuery()
          try if rs.next() then Some(rs.getBoolean(1)) else None
          finally rs.close()
        finally ps.close()
      due.exists(d => !d || stamp(c, patId).isDefined)
    }

  /** Write `last_used_at` on the token `patId` when it is still live, and answer the time written.
    * `None` when it is not: it may have been revoked or expired since it was read, or revoked while
    * this statement waited on the row's lock (PostgreSQL then judges `revoked_at` again on the row
    * as committed).
    */
  private def stamp(c: Connection, patId: String): Option[Instant] =
    val ps = c.prepareStatement(
      s"""WITH live AS (
         |  SELECT pe.id FROM ($Effective) pe WHERE pe.id = ? AND ${PatStore.LivePe})
         |UPDATE qodstate_pat p SET last_used_at = NOW() FROM live
         |WHERE p.id = live.id AND p.revoked_at IS NULL
         |RETURNING p.last_used_at""".stripMargin
    )
    try
      ps.setString(1, patId)
      val rs = ps.executeQuery()
      try if rs.next() then Some(rs.getTimestamp(1).toInstant) else None
      finally rs.close()
    finally ps.close()

  /** All PATs (live and revoked/expired) owned by `userId`, newest first. */
  def list(userId: String): List[PatRecord] =
    withConn { c =>
      val ps = c.prepareStatement(
        s"SELECT ${PatStore.ReadCols} FROM ($Effective) pe WHERE pe.user_id = ? " +
          "ORDER BY pe.created_at DESC"
      )
      try
        ps.setString(1, userId)
        val rs  = ps.executeQuery()
        val buf = scala.collection.mutable.ListBuffer.empty[PatRecord]
        try
          while rs.next() do buf += rowOf(rs)
        finally rs.close()
        buf.toList
      finally ps.close()
    }

  /** Owner-scoped single-row lookup by id, live or dead. Used at mint time so a chained mint reads
    * the parent's `depth` and `restriction` fresh from the table rather than trusting a principal
    * resolved earlier in the request. `None` for another user's token and for an unknown id alike,
    * so existence under another account never leaks.
    */
  def findById(userId: String, patId: String): Option[PatRecord] =
    withConn { c =>
      val ps = c.prepareStatement(
        s"SELECT ${PatStore.ReadCols} FROM ($Effective) pe WHERE pe.id = ? AND pe.user_id = ?"
      )
      try
        ps.setString(1, patId)
        ps.setString(2, userId)
        val rs = ps.executeQuery()
        try if rs.next() then Some(rowOf(rs)) else None
        finally rs.close()
      finally ps.close()
    }

  /** A Flight SQL session's re-read of its token: one read-only statement by id that stamps no
    * `last_used_at` (a token used only over Flight SQL shows its last handshake). Revoked, past its
    * effective expiry, or gone: `Stopped`. A database that cannot be read: `Unavailable`.
    */
  def recheck(patId: String): PatRecheck =
    try
      withConn { c =>
        val ps = c.prepareStatement(
          s"SELECT ${PatStore.LivePe} AS live, pe.effective_expires_at " +
            s"FROM ($Effective) pe WHERE pe.id = ?"
        )
        try
          ps.setString(1, patId)
          val rs = ps.executeQuery()
          try
            if rs.next() && rs.getBoolean("live") then
              PatRecheck.Live(Option(rs.getTimestamp("effective_expires_at")).map(_.toInstant))
            else PatRecheck.Stopped
          finally rs.close()
        finally ps.close()
      }
    catch
      case e: java.sql.SQLException =>
        logger.warn(s"cannot read personal access token $patId again: ${e.getMessage}")
        PatRecheck.Unavailable

  /** The owner's maximum M ([[PatLifetime.maximum]], computed in SQL); None for no M or no row. */
  def ownerMaximum(userId: String): Option[PatMaximum] =
    withConn { c =>
      val ps = c.prepareStatement(
        "SELECT m.max_sec, m.max_source FROM qodstate_user u " +
          "LEFT JOIN qodstate_tenant t ON t.id = u.tenant " +
          PatStore.maximumJoins(maxTtlSec, "t.pat_max_ttl_sec") + " WHERE u.id = ?"
      )
      try
        ps.setString(1, userId)
        val rs = ps.executeQuery()
        try
          if rs.next() then
            Option(rs.getObject("max_sec")).map(_.asInstanceOf[Number].longValue).flatMap { s =>
              PatLimit.fromWire(rs.getString("max_source")).map(PatMaximum(s, _))
            }
          else None
        finally rs.close()
      finally ps.close()
    }

  /** The ids of the tokens live now, of `tenantId`'s users, that the tenant value `newSec` (None:
    * none) would stop: a user holding a value of their own keeps their maximum either way, and a
    * token already revoked or stopped is not live now. Writes nothing.
    */
  def stoppedBy(tenantId: String, newSec: Option[Long]): List[String] =
    withConn { c =>
      val next = PatStore.effectiveSelect(maxTtlSec, "(SELECT tsec FROM newval)")
      val ps   = c.prepareStatement(
        s"""WITH newval AS (SELECT CAST(? AS BIGINT) AS tsec)
           |SELECT pe.id FROM ($Effective) pe
           |JOIN ($next) nx ON nx.id = pe.id
           |JOIN qodstate_user ou ON ou.id = pe.user_id
           |WHERE ou.tenant = ? AND ${PatStore.LivePe}
           |  AND NOT (nx.effective_expires_at IS NULL OR nx.effective_expires_at > NOW())
           |ORDER BY pe.id""".stripMargin
      )
      try
        newSec match
          case Some(s) => ps.setLong(1, s)
          case None    => ps.setNull(1, java.sql.Types.BIGINT)
        ps.setString(2, tenantId)
        val rs  = ps.executeQuery()
        val buf = scala.collection.mutable.ListBuffer.empty[String]
        try
          while rs.next() do buf += rs.getString(1)
        finally rs.close()
        buf.toList
      finally ps.close()
    }

  def warningCandidates(runAt: Instant, nextRun: Instant): List[PatWarnCandidate] =
    withConn { c =>
      val ps = c.prepareStatement(
        s"""SELECT ${PatStore.ReadCols}, pe.expiry_warned_for, wu.username AS owner_name,
           |  wu.tenant AS owner_tenant, wu.email AS owner_email
           |FROM ($Effective) pe JOIN qodstate_user wu ON wu.id = pe.user_id
           |WHERE pe.revoked_at IS NULL AND pe.parent_id IS NULL AND wu.enabled
           |  AND pe.effective_expires_at IS NOT NULL AND pe.effective_expires_at <= ?
           |  AND pe.last_used_at >= ?
           |  AND pe.expiry_warned_for IS DISTINCT FROM pe.effective_expires_at
           |ORDER BY pe.user_id, pe.effective_expires_at, pe.id""".stripMargin
      )
      try
        ps.setTimestamp(1, Timestamp.from(nextRun.plus(PatLifetime.WarnWindowCap)))
        ps.setTimestamp(2, Timestamp.from(runAt.minus(PatLifetime.RecentUse)))
        val rs  = ps.executeQuery()
        val buf = scala.collection.mutable.ListBuffer.empty[PatWarnCandidate]
        try
          while rs.next() do
            buf += PatWarnCandidate(
              record = rowOf(rs),
              username = rs.getString("owner_name"),
              tenant = Option(rs.getString("owner_tenant")),
              email = Option(rs.getString("owner_email")).map(_.trim).filter(_.nonEmpty),
              warnedFor = Option(rs.getTimestamp("expiry_warned_for")).map(_.toInstant)
            )
        finally rs.close()
        buf.toList
      finally ps.close()
    }

  def tokensOf(userId: String): List[PatRecord] = list(userId)

  def claimWarning(patId: String, previous: Option[Instant], warnedFor: Instant): Boolean =
    withConn { c =>
      val ps = c.prepareStatement(
        "UPDATE qodstate_pat SET expiry_warned_for = ? WHERE id = ? " +
          "AND expiry_warned_for IS NOT DISTINCT FROM CAST(? AS TIMESTAMPTZ)"
      )
      try
        ps.setTimestamp(1, Timestamp.from(warnedFor))
        ps.setString(2, patId)
        previous match
          case Some(p) => ps.setTimestamp(3, Timestamp.from(p))
          case None    => ps.setNull(3, java.sql.Types.TIMESTAMP_WITH_TIMEZONE)
        ps.executeUpdate() == 1
      finally ps.close()
    }

  def releaseWarning(patId: String, warnedFor: Instant, previous: Option[Instant]): Unit =
    withConn { c =>
      val ps = c.prepareStatement(
        "UPDATE qodstate_pat SET expiry_warned_for = CAST(? AS TIMESTAMPTZ) " +
          "WHERE id = ? AND expiry_warned_for = ?"
      )
      try
        previous match
          case Some(p) => ps.setTimestamp(1, Timestamp.from(p))
          case None    => ps.setNull(1, java.sql.Types.TIMESTAMP_WITH_TIMEZONE)
        ps.setString(2, patId)
        ps.setTimestamp(3, Timestamp.from(warnedFor))
        ps.executeUpdate()
        ()
      finally ps.close()
    }

  /** This store's ceiling and [[stoppedBy]], for the tenant handlers. */
  def policy: PatPolicy = PatPolicy(maxTtlSec, stoppedBy)

  /** Every descendant of `rootPatId` (not including it), owner-scoped, newest first. Backs the
    * PAT-scoped `list` surfaced to a restricted caller in Task 7: it may see the tokens it minted,
    * never its own row nor a sibling subtree.
    */
  def listSubtree(userId: String, rootPatId: String): List[PatRecord] =
    withConn { c =>
      val ps = c.prepareStatement(
        s"""WITH RECURSIVE subtree AS (
           |  SELECT id FROM qodstate_pat WHERE parent_id = ? AND user_id = ?
           |  UNION ALL
           |  SELECT p.id FROM qodstate_pat p JOIN subtree s ON p.parent_id = s.id
           |    AND p.user_id = ?
           |)
           |SELECT ${PatStore.ReadCols} FROM ($Effective) pe
           |WHERE pe.id IN (SELECT id FROM subtree) ORDER BY pe.created_at DESC""".stripMargin
      )
      try
        ps.setString(1, rootPatId)
        ps.setString(2, userId)
        ps.setString(3, userId)
        val rs  = ps.executeQuery()
        val buf = scala.collection.mutable.ListBuffer.empty[PatRecord]
        try
          while rs.next() do buf += rowOf(rs)
        finally rs.close()
        buf.toList
      finally ps.close()
    }

  /** Revoke `patId` and every descendant, in one statement. The cascade is what makes PAT-minted
    * children safe: a thief who mints a successor from a stolen token loses it the moment the
    * stolen token is revoked, so rolling forward does not work. Owner-scoped throughout: both the
    * anchor and the recursive step require `user_id = userId`, so a bad `parent_id` can never walk
    * the subtree into another user's rows even by accident.
    *
    * Returns the ids of every row flipped by the cascade, empty when there is nothing left to flip:
    * the id is unknown, owned by a different user, or the token and its entire subtree are already
    * revoked. A non-empty result means at least one row in the subtree had `revoked_at IS NULL` and
    * got revoked by this call -- note that the anchor match (`id = ? AND user_id = ?`) does not
    * itself require the anchor to be live, so if `patId` were already revoked while a descendant of
    * it was somehow still live, this call would revoke that descendant and return its id rather
    * than an empty list. That state is unreachable through this store's own API: [[PatStore.mint]]
    * refuses to place a child under a parent that is not live, and a revoke always cascades to
    * every descendant in the same statement, so an already-revoked token can never have a live
    * child to begin with. Both hold the user's PAT lock ([[withUserLock]]), so a child whose mint
    * was under way when the revoke began is committed before the subtree is read, and revoked with
    * it.
    */
  def revoke(userId: String, patId: String): List[String] =
    withUserLock(userId) { c =>
      val ps = c.prepareStatement(
        """WITH RECURSIVE subtree AS (
          |  SELECT id FROM qodstate_pat WHERE id = ? AND user_id = ?
          |  UNION ALL
          |  SELECT p.id FROM qodstate_pat p JOIN subtree s ON p.parent_id = s.id
          |    AND p.user_id = ?
          |)
          |UPDATE qodstate_pat SET revoked_at = NOW()
          |WHERE id IN (SELECT id FROM subtree) AND revoked_at IS NULL
          |RETURNING id""".stripMargin
      )
      try
        ps.setString(1, patId)
        ps.setString(2, userId)
        ps.setString(3, userId)
        val rs  = ps.executeQuery()
        val buf = scala.collection.mutable.ListBuffer.empty[String]
        try
          while rs.next() do buf += rs.getString(1)
        finally rs.close()
        buf.toList
      finally ps.close()
    }

  /** Whether `candidateId` is a strict descendant of `rootPatId`, both owned by `userId`. Never
    * true for `rootPatId` itself: a token may retire what it created, never itself. Owner-scoped at
    * both the anchor and the recursive step, so a bad `parent_id` can never walk the subtree across
    * users.
    */
  def isInSubtree(userId: String, rootPatId: String, candidateId: String): Boolean =
    withConn { c =>
      val ps = c.prepareStatement(
        """WITH RECURSIVE subtree AS (
          |  SELECT id FROM qodstate_pat WHERE parent_id = ? AND user_id = ?
          |  UNION ALL
          |  SELECT p.id FROM qodstate_pat p JOIN subtree s ON p.parent_id = s.id
          |    AND p.user_id = ?
          |)
          |SELECT 1 FROM subtree WHERE id = ?""".stripMargin
      )
      try
        ps.setString(1, rootPatId)
        ps.setString(2, userId)
        ps.setString(3, userId)
        ps.setString(4, candidateId)
        val rs = ps.executeQuery()
        try rs.next()
        finally rs.close()
      finally ps.close()
    }

  /** Delete `patId`, scoped to `userId` like [[revoke]], and further restricted to rows that are
    * already unusable (revoked, or past their effective expiry): revoke stays the only way to kill
    * a live token, delete is pure listing cleanup and can never resurrect or retire anything.
    * `Live` reports a row the caller owns that must be revoked first; a dead row owned by someone
    * else and an unknown id are both `NotFound`, so existence under another account never leaks.
    * The hash is kept in `qodstate_pat_retired`, so a manifest that still declares the token does
    * not bring it back.
    */
  def delete(userId: String, patId: String): PatStore.DeleteOutcome =
    withConn { c =>
      val del = c.prepareStatement(
        "WITH gone AS (DELETE FROM qodstate_pat WHERE id = ? AND user_id = ? AND id IN " +
          s"(SELECT pe.id FROM ($Effective) pe WHERE pe.id = ? AND NOT (${PatStore.LivePe})) " +
          "RETURNING token_hash), " +
          "retired AS (INSERT INTO qodstate_pat_retired (token_hash) " +
          "SELECT token_hash FROM gone ON CONFLICT DO NOTHING) " +
          "SELECT 1 FROM gone"
      )
      val deleted =
        try
          del.setString(1, patId)
          del.setString(2, userId)
          del.setString(3, patId)
          val rs = del.executeQuery()
          try rs.next()
          finally rs.close()
        finally del.close()
      if deleted then PatStore.DeleteOutcome.Deleted
      else
        // Nothing matched: either the caller owns a still-live row, or the id is
        // unknown / someone else's (indistinguishable by design).
        val probe = c.prepareStatement(
          "SELECT 1 FROM qodstate_pat WHERE id = ? AND user_id = ?"
        )
        try
          probe.setString(1, patId)
          probe.setString(2, userId)
          val rs = probe.executeQuery()
          try
            if rs.next() then PatStore.DeleteOutcome.Live else PatStore.DeleteOutcome.NotFound
          finally rs.close()
        finally probe.close()
    }

object PatStore:

  /** Class of the per-user PAT lock: the two-int advisory key space, which Postgres keeps apart
    * from the single-key one the manager's other advisory locks (HA leadership, pool locks,
    * DuckLake init) take with `hashtext`, so no hash collision can make a mint wait on a lock held
    * for good.
    */
  val LockClass: Int = 0x51504154 // "QPAT"

  /** The per-user PAT lock, held until the transaction ends: `(LockClass, hashtext(user id))`. */
  val UserLockSql: String = "SELECT pg_advisory_xact_lock(?, hashtext(?))"
  val TokenPrefix         = "qod_pat_"

  /** How old a token's `last_used_at` may be before a use writes it again: what reads it (the
    * console, the expiry email and its banner) needs no more, and a write per request costs a
    * commit and makes the requests of one token wait for each other.
    */
  val StampEverySec: Long = 60L

  /** No global ceiling: for stores built in tests, and the default `QOD_PAT_MAX_TTL_SEC`. */
  val NoCeiling: Long = 0L

  /** The stored columns every read returns, in order. */
  private val ColNames: List[String] = List(
    "id",
    "user_id",
    "name",
    "created_at",
    "expires_at",
    "last_used_at",
    "revoked_at",
    "parent_id",
    "depth",
    "roles",
    "databases",
    "pools",
    "tools",
    "verb_ceiling",
    "drop_admin",
    "stmt_timeout_ms",
    "max_rows",
    "branch_only"
  )

  private def colsOf(alias: String): String = ColNames.map(c => s"$alias.$c").mkString(", ")

  /** What a read returns from the derived table `pe` (an [[effectiveSelect]]). */
  private val ReadCols: String =
    (ColNames ++ List("chain_created_at", "effective_expires_at", "limited_by"))
      .map(c => s"pe.$c")
      .mkString(", ")

  /** `pe` is live: not revoked, and before its effective expiry. */
  private[state] val LivePe: String =
    "pe.revoked_at IS NULL AND (pe.effective_expires_at IS NULL OR pe.effective_expires_at > NOW())"

  /** Whether `pe`'s `last_used_at` is due for a write ([[StampEverySec]]), on the database's clock.
    */
  private val StampDuePe: String =
    s"(pe.last_used_at IS NULL OR pe.last_used_at < NOW() - INTERVAL '$StampEverySec seconds')"

  /** The owner's maximum M for the user row `u` (with its tenant row `t` LEFT JOINed): two LATERAL
    * joins yielding `m.max_sec` (NULL: none) and `m.max_source` (`user`, `tenant` or `global`).
    * `tenantSec` is the tenant's value: `t.pat_max_ttl_sec`, or a value under test for the dry run.
    * The rule is [[PatLifetime.maximum]]'s: the ceiling (when not 0) capped by (the user's value,
    * else the tenant's), a tenant-less row taking neither; an own value equal to the ceiling is
    * attributed to that value. The values are compared as stored, then `max_sec` is capped at
    * [[PatLifetime.MaxSec]] (the source kept), so a timestamp plus `max_sec * INTERVAL '1 second'`
    * stays in range.
    */
  private[state] def maximumJoins(ceilingSec: Long, tenantSec: String): String =
    val g   = ceilingSec.toString
    val cap = PatLifetime.MaxSec.toString
    val gc  = math.min(ceilingSec, PatLifetime.MaxSec).toString
    s"""CROSS JOIN LATERAL (SELECT
       |  CASE WHEN u.tenant IS NULL THEN NULL ELSE COALESCE(u.pat_max_ttl_sec, $tenantSec) END AS sec,
       |  CASE WHEN u.pat_max_ttl_sec IS NOT NULL THEN 'user' ELSE 'tenant' END AS src) o
       |CROSS JOIN LATERAL (SELECT
       |  CASE WHEN o.sec IS NOT NULL AND ($g = 0 OR o.sec <= $g) THEN LEAST(o.sec, $cap)
       |       WHEN $g > 0 THEN CAST($gc AS BIGINT) END AS max_sec,
       |  CASE WHEN o.sec IS NOT NULL AND ($g = 0 OR o.sec <= $g) THEN o.src
       |       WHEN $g > 0 THEN 'global' END AS max_source) m""".stripMargin

  /** Every token row with `chain_created_at` (guarded), the expiry email's mark
    * (`expiry_warned_for`), the owner's maximum, the effective expiry (`LEAST` ignores NULL) and
    * `limited_by`. The one expression every statement reading a token's life uses, so `verify`,
    * `list`, `findById`, `listSubtree`, `delete`, the child mint, `recheck`, `stoppedBy` and
    * `warningCandidates` cannot drift.
    */
  private[state] def effectiveSelect(ceilingSec: Long, tenantSec: String): String =
    s"""SELECT ${colsOf("p")}, p.token_hash, p.expiry_warned_for,
       |  COALESCE(p.chain_created_at, p.created_at) AS chain_created_at,
       |  m.max_sec, m.max_source,
       |  LEAST(p.expires_at, b.policy_end) AS effective_expires_at,
       |  CASE WHEN b.policy_end IS NOT NULL AND (p.expires_at IS NULL OR b.policy_end <= p.expires_at)
       |         THEN m.max_source
       |       WHEN p.expires_at IS NOT NULL THEN 'token' END AS limited_by
       |FROM qodstate_pat p
       |JOIN qodstate_user u ON u.id = p.user_id
       |LEFT JOIN qodstate_tenant t ON t.id = u.tenant
       |${maximumJoins(ceilingSec, tenantSec)}
       |CROSS JOIN LATERAL (SELECT COALESCE(p.chain_created_at, p.created_at)
       |  + m.max_sec * INTERVAL '1 second' AS policy_end) b""".stripMargin

  /** `NULL` reads back as `None` (unrestricted); an empty array reads back as `Some(Set.empty)`
    * (nothing allowed). Collapsing the two would silently widen a token that was minted to allow
    * nothing.
    */
  private def readSet(rs: ResultSet, col: String): Option[Set[String]] =
    Option(rs.getArray(col)).map { a =>
      a.getArray.asInstanceOf[Array[AnyRef]].map(_.asInstanceOf[String]).toSet
    }

  private def writeSet(c: Connection, v: Option[Set[String]]): java.sql.Array =
    v.map(s => c.createArrayOf("text", s.toArray[AnyRef])).orNull

  /** Adds the token a manifest declares for `userId`, on the caller's transaction (the import's),
    * as a token created now from a sign-in: the owner's maximum counts from here. A hash the
    * control plane already knows is left as it is, whatever the manifest says of it.
    */
  private[state] def declareIn(
      c: Connection,
      userId: String,
      pat: DeclaredPat,
      ceilingSec: Long
  ): PatDeclared =
    val id = Names.newSurrogateId("pat")
    val r  = pat.restriction
    val ps = c.prepareStatement(
      "INSERT INTO qodstate_pat (id, user_id, name, token_hash, created_at, expires_at, depth, " +
        "roles, databases, pools, tools, verb_ceiling, drop_admin, stmt_timeout_ms, max_rows, " +
        "branch_only) VALUES (?, ?, ?, ?, NOW(), ?, 0, ?, ?, ?, ?, ?, ?, ?, ?, ?) " +
        "ON CONFLICT (token_hash) DO NOTHING"
    )
    val added =
      try
        ps.setString(1, id)
        ps.setString(2, userId)
        ps.setString(3, pat.name)
        ps.setString(4, pat.tokenHash)
        ps.setTimestamp(5, Timestamp.from(pat.expiresAt))
        ps.setArray(6, writeSet(c, r.roles))
        ps.setArray(7, writeSet(c, r.databases))
        ps.setArray(8, writeSet(c, r.pools))
        ps.setArray(9, writeSet(c, r.tools))
        ps.setString(10, r.verbCeiling.orNull)
        ps.setBoolean(11, r.dropAdmin)
        ps.setObject(12, r.stmtTimeoutMs.map(Int.box).orNull, java.sql.Types.INTEGER)
        ps.setObject(13, r.maxRows.map(Int.box).orNull, java.sql.Types.INTEGER)
        ps.setBoolean(14, r.branchOnly)
        ps.executeUpdate() == 1
      finally ps.close()
    if added then
      // Read after the insert, which waits for a delete of the same token under way.
      if !isRetired(c, pat.tokenHash) then PatDeclared.Added
      else
        val del = c.prepareStatement("DELETE FROM qodstate_pat WHERE id = ?")
        try
          del.setString(1, id)
          del.executeUpdate()
        finally del.close()
        PatDeclared.Retired
    else
      storedBy(c, pat.tokenHash, ceilingSec) match
        case Some(o) if o.userId != userId    => PatDeclared.OtherUser
        case Some(o) if o.revokedAt.isDefined => PatDeclared.Retired
        case Some(o)                          => PatDeclared.Kept(o)
        // Deleted between the insert and this read: only a dead token is.
        case None => PatDeclared.Retired

  /** Keeps the hashes of the dead tokens of the users whose `userColumn` is `id`, before those
    * users are deleted. The table's trigger only knows the revoked ones: it cannot see the maximum.
    */
  private[state] def retireDeadIn(
      c: Connection,
      userColumn: String,
      id: String,
      ceilingSec: Long
  ): Unit =
    val ps = c.prepareStatement(
      "INSERT INTO qodstate_pat_retired (token_hash) SELECT pe.token_hash FROM " +
        s"(${effectiveSelect(ceilingSec, "t.pat_max_ttl_sec")}) pe WHERE NOT ($LivePe) " +
        s"AND pe.user_id IN (SELECT id FROM qodstate_user WHERE $userColumn = ?) " +
        "ON CONFLICT DO NOTHING"
    )
    try
      ps.setString(1, id)
      ps.executeUpdate()
      ()
    finally ps.close()

  private def isRetired(c: Connection, hash: String): Boolean =
    val ps = c.prepareStatement("SELECT 1 FROM qodstate_pat_retired WHERE token_hash = ?")
    try
      ps.setString(1, hash)
      val rs = ps.executeQuery()
      try rs.next()
      finally rs.close()
    finally ps.close()

  private def storedBy(c: Connection, hash: String, ceilingSec: Long): Option[PatRecord] =
    val ps = c.prepareStatement(
      s"SELECT $ReadCols FROM (${effectiveSelect(ceilingSec, "t.pat_max_ttl_sec")}) pe " +
        "WHERE pe.token_hash = ?"
    )
    try
      ps.setString(1, hash)
      val rs = ps.executeQuery()
      try if rs.next() then Some(rowOf(rs)) else None
      finally rs.close()
    finally ps.close()

  /** Every live token with its hash, oldest first, for an export that asks for them. */
  private[state] def liveWithHashIn(c: Connection, ceilingSec: Long): List[(PatRecord, String)] =
    val ps = c.prepareStatement(
      s"SELECT $ReadCols, pe.token_hash FROM " +
        s"(${effectiveSelect(ceilingSec, "t.pat_max_ttl_sec")}) pe WHERE $LivePe " +
        "ORDER BY pe.created_at, pe.id"
    )
    try
      val rs  = ps.executeQuery()
      val buf = scala.collection.mutable.ListBuffer.empty[(PatRecord, String)]
      try while rs.next() do buf += (rowOf(rs) -> rs.getString("token_hash"))
      finally rs.close()
      buf.toList
    finally ps.close()

  private def rowOf(rs: ResultSet): PatRecord =
    // The EFFECTIVE expiry fills both PatRecord.expiresAt and restriction.expiresAt: one value, two
    // views, so a child narrowed against its parent never outlives the parent's effective expiry.
    val expiresAt = Option(rs.getTimestamp("effective_expires_at")).map(_.toInstant)
    PatRecord(
      id = rs.getString("id"),
      userId = rs.getString("user_id"),
      name = rs.getString("name"),
      createdAt = rs.getTimestamp("created_at").toInstant,
      expiresAt = expiresAt,
      lastUsedAt = Option(rs.getTimestamp("last_used_at")).map(_.toInstant),
      revokedAt = Option(rs.getTimestamp("revoked_at")).map(_.toInstant),
      parentId = Option(rs.getString("parent_id")),
      depth = rs.getInt("depth"),
      restriction = TokenRestriction(
        roles = readSet(rs, "roles"),
        databases = readSet(rs, "databases"),
        pools = readSet(rs, "pools"),
        tools = readSet(rs, "tools"),
        verbCeiling = Option(rs.getString("verb_ceiling")),
        dropAdmin = rs.getBoolean("drop_admin"),
        stmtTimeoutMs =
          Option(rs.getObject("stmt_timeout_ms")).map(_.asInstanceOf[Number].intValue),
        maxRows = Option(rs.getObject("max_rows")).map(_.asInstanceOf[Number].intValue),
        expiresAt = expiresAt,
        branchOnly = rs.getBoolean("branch_only")
      ),
      chainCreatedAt = Option(rs.getTimestamp("chain_created_at")).map(_.toInstant),
      limitedBy = Option(rs.getString("limited_by")).flatMap(PatLimit.fromWire),
      storedExpiresAt = Option(rs.getTimestamp("expires_at")).map(_.toInstant)
    )

  /** Result of [[PatStore.delete]]: only an already-dead row (revoked or expired) is deletable. */
  enum DeleteOutcome:
    case Deleted, Live, NotFound

  /** Thrown by [[PatStore.mint]] when a `parentId` was given but, at the instant of the atomic
    * insert, no row with that id was owned by the caller and live (neither revoked nor expired).
    * This is the race backstop, not the primary error path: a caller should pre-check with
    * [[PatStore.findById]] and answer a friendly 4xx before ever calling `mint` (Task 7's REST
    * handler does this). This exception exists only to close the window between that pre-check and
    * the insert, where a concurrent revoke or expiry could otherwise still let a child be minted
    * under a parent that is no longer live.
    */
  final class ParentNotLiveException(val parentId: String)
      extends RuntimeException(s"parent PAT $parentId is not live")

  def sha256Hex(s: String): String =
    MessageDigest.getInstance("SHA-256").digest(s.getBytes("UTF-8")).map(b => f"$b%02x").mkString

  /** Build a store from the global `defaultMetastore` map. Same shape as
    * `UserStore.fromDefaultMetastore` so the PAT table lives next to the user table by default.
    */
  def fromDefaultMetastore(
      meta: Map[String, String],
      maxTtlSec: Long,
      tls: PgTls = PgTls.fromEnv()
  ): PatStore =
    def required(k: String) =
      meta
        .get(k)
        .filter(_.nonEmpty)
        .getOrElse(
          sys.error(s"defaultMetastore.$k must be set for PatStore")
        )
    val host = required("pgHost")
    val port = required("pgPort")
    val user = required("pgUser")
    val pass = required("pgPassword")
    val db   = required("dbName")
    val url  = PgJdbcUrl.build(host, port, db, tls)
    new PatStore(url, user, pass, maxTtlSec)
