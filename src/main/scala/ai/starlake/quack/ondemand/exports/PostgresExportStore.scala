package ai.starlake.quack.ondemand.exports

import ai.starlake.quack.edge.authz.FailureText
import ai.starlake.quack.ondemand.state.{FederatedSourceStore, ReadCommitted}
import ai.starlake.quack.ondemand.{PgJdbcUrl, PgTls}
import com.zaxxer.hikari.{HikariConfig, HikariDataSource}

import java.sql.{Connection, PreparedStatement, ResultSet, SQLException, Timestamp, Types}

/** [[ExportStore]] over the control-plane database, in a pool of its own (as the PATs and the OAuth
  * grants are), so a burst of exports takes no connection from the registry's pool. Every rule that
  * two replicas could race is decided in one statement or under a row lock, at READ COMMITTED: a
  * destination's count under its tenant's row, a user's one running job by the partial unique
  * index, and every job write by `status = 'running'` in its WHERE clause.
  *
  * Every connect and every answer is bounded (10 s and 30 s, unless `jdbcUrl` sets its own): a run
  * records its end where nothing can cancel it, so a Postgres that takes a connection and never
  * answers would otherwise hold the job, its slot and the manager's shutdown.
  */
final class PostgresExportStore(jdbcUrl: String, user: String, password: String)
    extends ExportStore
    with AutoCloseable:
  import PostgresExportStore.*

  Class.forName("org.postgresql.Driver")

  private val ds: HikariDataSource =
    val hc = new HikariConfig()
    hc.setJdbcUrl(FederatedSourceStore.withTimeouts(jdbcUrl))
    hc.setUsername(user)
    hc.setPassword(password)
    hc.setMaximumPoolSize(PoolSize)
    hc.setMinimumIdle(1)
    hc.setConnectionTimeout(5000)
    hc.setPoolName("qod-export-store")
    new HikariDataSource(ReadCommitted.pin(hc))

  /** The URL this store's pool connects with, for the spec that reads its timeouts. */
  private[exports] def connectsTo: String = ds.getJdbcUrl

  def close(): Unit = ds.close()

  private def withConn[A](f: Connection => A): A =
    val c = ds.getConnection()
    try f(c)
    finally c.close()

  /** `f` in one transaction, committed when it returns and rolled back when it throws. */
  private def inTransaction[A](f: Connection => A): A = withConn { c =>
    c.setAutoCommit(false)
    try
      val a = f(c)
      c.commit()
      a
    catch
      case e: Throwable =>
        scala.util.Try(c.rollback())
        throw e
    finally c.setAutoCommit(true)
  }

  /** `f`, a database failure rethrown as [[ExportStore.WriteFailed]], with no cause: for a refused
    * write pgjdbc quotes the failing row, the destination's secret included.
    */
  private def withoutRow[A](f: => A): A =
    try f
    catch case e: SQLException => throw new ExportStore.WriteFailed(FailureText.of(e))

  def insertDestination(d: ExportDestination): ExportStore.Insert = withoutRow(inTransaction { c =>
    // The tenant row's lock orders two inserts of one tenant, so neither reads a count the other
    // is about to raise. NO KEY UPDATE leaves the row's foreign key checks free.
    val lock   = c.prepareStatement("SELECT id FROM qodstate_tenant WHERE id = ? FOR NO KEY UPDATE")
    val locked =
      try
        lock.setString(1, d.tenantId)
        one(lock)(_.getString(1))
      finally lock.close()
    if locked.isEmpty then ExportStore.Insert.NoTenant else insertUnderLock(c, d)
  })

  /** [[insertDestination]] once `d`'s tenant row is locked in `c`'s transaction. */
  private def insertUnderLock(c: Connection, d: ExportDestination): ExportStore.Insert =
    val count =
      c.prepareStatement("SELECT count(*) FROM qodstate_export_destination WHERE tenant_id = ?")
    val held =
      try
        count.setString(1, d.tenantId)
        val rs = count.executeQuery()
        try
          rs.next()
          rs.getInt(1)
        finally rs.close()
      finally count.close()
    if held >= ExportDestination.MaxPerTenant then ExportStore.Insert.TooMany
    else
      val ps = c.prepareStatement(
        s"INSERT INTO qodstate_export_destination ($DestinationColumns) " +
          "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING"
      )
      try
        bindDestination(ps, d.copy(name = ExportDestination.storedName(d.name)))
        if ps.executeUpdate() == 1 then ExportStore.Insert.Inserted
        else ExportStore.Insert.NameTaken
      finally ps.close()

  def updateDestination(d: ExportDestination, readAt: Long): ExportStore.Update = withoutRow(
    withConn { c =>
      // The column holds microseconds (its default writes them), and a destination read from it
      // milliseconds, cut like this.
      val ps = c.prepareStatement(
        s"""UPDATE qodstate_export_destination SET location = ?, endpoint = ?, region = ?,
         |  url_style = ?, access_key_id = ?, secret_access_key = ?, max_bytes = ?,
         |  link_seconds = ?, signed_in_links = ?, updated_at = ?
         |WHERE tenant_id = ? AND id = ? AND date_trunc('milliseconds', updated_at) = ?
         |RETURNING $DestinationColumns""".stripMargin
      )
      try
        ps.setString(1, d.location)
        nullable(ps, 2, d.endpoint)
        nullable(ps, 3, d.region)
        nullable(ps, 4, d.urlStyle)
        ps.setString(5, d.accessKeyId)
        ps.setString(6, d.secretAccessKey)
        nullableLong(ps, 7, d.maxBytes)
        ps.setInt(8, d.linkSeconds)
        ps.setBoolean(9, d.signedInLinks)
        ps.setTimestamp(10, new Timestamp(d.updatedAt))
        ps.setString(11, d.tenantId)
        ps.setString(12, d.id)
        ps.setTimestamp(13, new Timestamp(readAt))
        one(ps)(readDestination) match
          case Some(row)          => ExportStore.Update.Updated(row)
          case None if held(c, d) => ExportStore.Update.Changed
          case None               => ExportStore.Update.Missing
      finally ps.close()
    }
  )

  /** Whether `d`'s tenant has it, whatever its row reads. */
  private def held(c: Connection, d: ExportDestination): Boolean =
    val ps =
      c.prepareStatement(
        "SELECT id FROM qodstate_export_destination WHERE tenant_id = ? AND id = ?"
      )
    try
      ps.setString(1, d.tenantId)
      ps.setString(2, d.id)
      one(ps)(_.getString(1)).isDefined
    finally ps.close()

  def deleteDestination(tenantId: String, name: String): Option[ExportDestination] =
    withConn { c =>
      val ps = c.prepareStatement(
        "DELETE FROM qodstate_export_destination WHERE tenant_id = ? AND name = ? " +
          s"RETURNING $DestinationColumns"
      )
      try
        ps.setString(1, tenantId)
        ps.setString(2, ExportDestination.storedName(name))
        one(ps)(readDestination)
      finally ps.close()
    }

  def listDestinations(tenantId: String): List[ExportDestination] = withConn { c =>
    val ps = c.prepareStatement(
      s"SELECT $DestinationColumns FROM qodstate_export_destination WHERE tenant_id = ? " +
        // Code point order, whatever the database's collation, as the in-memory store sorts.
        "ORDER BY name COLLATE \"C\""
    )
    try
      ps.setString(1, tenantId)
      all(ps)(readDestination)
    finally ps.close()
  }

  def destination(tenantId: String, name: String): Option[ExportDestination] = withConn { c =>
    val ps = c.prepareStatement(
      s"SELECT $DestinationColumns FROM qodstate_export_destination " +
        "WHERE tenant_id = ? AND name = ?"
    )
    try
      ps.setString(1, tenantId)
      ps.setString(2, ExportDestination.storedName(name))
      one(ps)(readDestination)
    finally ps.close()
  }

  def destinationById(id: String): Option[ExportDestination] = withConn { c =>
    val ps = c.prepareStatement(
      s"SELECT $DestinationColumns FROM qodstate_export_destination WHERE id = ?"
    )
    try
      ps.setString(1, id)
      one(ps)(readDestination)
    finally ps.close()
  }

  def insertJob(j: ExportJob): Boolean = withConn { c =>
    // ON CONFLICT DO NOTHING also covers the partial unique index: a user's second running job.
    val ps = c.prepareStatement(
      """INSERT INTO qodstate_export_job
        |  (id, tenant_id, user_id, username, pat_id, destination_id, destination_name, tenant_db,
        |   pool, sql, format, spreadsheet, status, location)
        |VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'running', ?)
        |ON CONFLICT DO NOTHING""".stripMargin
    )
    try
      ps.setString(1, j.id)
      ps.setString(2, j.tenantId)
      ps.setString(3, j.userId)
      ps.setString(4, j.username)
      nullable(ps, 5, j.patId)
      nullable(ps, 6, j.destinationId)
      ps.setString(7, j.destinationName)
      ps.setString(8, j.tenantDb)
      ps.setString(9, j.pool)
      ps.setString(10, j.sql)
      ps.setString(11, j.format.wire)
      ps.setBoolean(12, j.spreadsheet)
      ps.setString(13, j.location)
      ps.executeUpdate() == 1
    finally ps.close()
  }

  def job(id: String): Option[ExportJob] = withConn { c =>
    val ps = c.prepareStatement(s"SELECT $JobColumns FROM qodstate_export_job WHERE id = ?")
    try
      ps.setString(1, id)
      one(ps)(readJob)
    finally ps.close()
  }

  def listJobs(
      tenantId: Option[String],
      userId: Option[String],
      tokenId: Option[String],
      limit: Int
  ): List[ExportJob] =
    withConn { c =>
      val ps = c.prepareStatement(
        s"""SELECT $ListedJobColumns FROM qodstate_export_job
           |WHERE (?::text IS NULL OR tenant_id = ?) AND (?::text IS NULL OR user_id = ?)
           |  AND (?::text IS NULL OR pat_id = ?)
           |ORDER BY created_at DESC, id LIMIT ?""".stripMargin
      )
      try
        nullable(ps, 1, tenantId)
        nullable(ps, 2, tenantId)
        nullable(ps, 3, userId)
        nullable(ps, 4, userId)
        nullable(ps, 5, tokenId)
        nullable(ps, 6, tokenId)
        ps.setInt(7, limit)
        all(ps)(rs => ExportJob.listed(readJob(rs)))
      finally ps.close()
    }

  def startUpload(id: String, uploadId: String): Boolean =
    running("UPDATE qodstate_export_job SET upload_id = ?, heartbeat_at = NOW()", id) { ps =>
      ps.setString(1, uploadId)
      1
    }

  def nextTry(id: String): Boolean =
    running(
      "UPDATE qodstate_export_job SET tries = tries + 1, upload_id = NULL, heartbeat_at = NOW()",
      id
    )(_ => 0)

  def finishJob(id: String, o: ExportOutcome): Boolean =
    running(
      "UPDATE qodstate_export_job SET status = ?, row_count = ?, byte_count = ?, " +
        "error_code = ?, error = ?, upload_id = NULL, finished_at = NOW()",
      id
    ) { ps =>
      ps.setString(1, o.status.wire)
      nullableLong(ps, 2, o.rowCount)
      nullableLong(ps, 3, o.byteCount)
      nullable(ps, 4, o.errorCode)
      nullable(ps, 5, o.error)
      5
    }

  def requestCancel(id: String): Boolean =
    running("UPDATE qodstate_export_job SET cancel_requested = TRUE", id)(_ => 0)

  def heartbeat(id: String): ExportStore.Beat = withConn { c =>
    val ps = c.prepareStatement(
      "UPDATE qodstate_export_job SET heartbeat_at = NOW() WHERE id = ? AND status = 'running' " +
        "RETURNING cancel_requested"
    )
    try
      ps.setString(1, id)
      one(ps)(_.getBoolean(1)).fold(ExportStore.Beat.Gone)(ExportStore.Beat.Running(_))
    finally ps.close()
  }

  def reapSilent(silentSec: Int): List[ExportJob] = withConn { c =>
    // RETURNING reads the row after the update; the upload id is left on it for the sweep.
    val ps = c.prepareStatement(
      s"""UPDATE qodstate_export_job SET status = 'failed', error_code = ?, error = ?,
         |  finished_at = NOW()
         |WHERE status = 'running' AND heartbeat_at < NOW() - make_interval(secs => ?)
         |RETURNING $JobColumns""".stripMargin
    )
    try
      ps.setString(1, ExportStore.ReplicaLost)
      ps.setString(2, ExportStore.ReplicaLostText)
      ps.setInt(3, silentSec)
      all(ps)(readJob)
    finally ps.close()
  }

  def purgeFinished(keepDays: Int): Int = withConn { c =>
    val ps = c.prepareStatement(
      "DELETE FROM qodstate_export_job WHERE finished_at IS NOT NULL " +
        "AND finished_at < NOW() - make_interval(days => ?)"
    )
    try
      ps.setInt(1, keepDays)
      ps.executeUpdate()
    finally ps.close()
  }

  /** `UPDATE <set> WHERE id = ? AND status = 'running'`: `bind` fills the SET's parameters from 1
    * and answers how many it set, so the id goes right after them.
    */
  private def running(set: String, id: String)(bind: PreparedStatement => Int): Boolean =
    withConn { c =>
      val ps = c.prepareStatement(s"$set WHERE id = ? AND status = 'running'")
      try
        val bound = bind(ps)
        ps.setString(bound + 1, id)
        ps.executeUpdate() == 1
      finally ps.close()
    }

object PostgresExportStore:

  /** Exports are few (one running per user, at most `QOD_EXPORT_MAX_CONCURRENT` per replica), and
    * each holds a connection only for one short statement at a time.
    */
  private val PoolSize: Int = 4

  /** A store on the control-plane database named by the default metastore, like `PatStore`'s. `tls`
    * has no default: the configured `pgSslMode` (a config file's included) must reach it.
    */
  def fromDefaultMetastore(meta: Map[String, String], tls: PgTls): PostgresExportStore =
    def required(k: String) =
      meta
        .get(k)
        .filter(_.nonEmpty)
        .getOrElse(sys.error(s"defaultMetastore.$k must be set for PostgresExportStore"))
    val url = PgJdbcUrl.build(required("pgHost"), required("pgPort"), required("dbName"), tls)
    new PostgresExportStore(url, required("pgUser"), required("pgPassword"))

  private val DestinationColumns =
    "id, tenant_id, name, location, endpoint, region, url_style, access_key_id, " +
      "secret_access_key, max_bytes, link_seconds, signed_in_links, created_at, updated_at, " +
      "created_by"

  private val JobColumns = jobColumns("sql")

  /** [[JobColumns]] with the start of the statement alone, one character past what a listing
    * carries, which tells a cut one: the rest never leaves Postgres.
    */
  private val ListedJobColumns = jobColumns(s"left(sql, ${ExportJob.ListedSqlChars + 1}) AS sql")

  private def jobColumns(sql: String): String =
    "id, tenant_id, user_id, username, pat_id, destination_id, destination_name, tenant_db, " +
      s"pool, $sql, format, spreadsheet, status, tries, location, upload_id, row_count, " +
      "byte_count, error_code, error, cancel_requested, created_at, heartbeat_at, finished_at"

  private def bindDestination(ps: PreparedStatement, d: ExportDestination): Unit =
    ps.setString(1, d.id)
    ps.setString(2, d.tenantId)
    ps.setString(3, d.name)
    ps.setString(4, d.location)
    nullable(ps, 5, d.endpoint)
    nullable(ps, 6, d.region)
    nullable(ps, 7, d.urlStyle)
    ps.setString(8, d.accessKeyId)
    ps.setString(9, d.secretAccessKey)
    nullableLong(ps, 10, d.maxBytes)
    ps.setInt(11, d.linkSeconds)
    ps.setBoolean(12, d.signedInLinks)
    ps.setTimestamp(13, new Timestamp(d.createdAt))
    ps.setTimestamp(14, new Timestamp(d.updatedAt))
    nullable(ps, 15, d.createdBy)

  private def readDestination(rs: ResultSet): ExportDestination =
    ExportDestination(
      id = rs.getString("id"),
      tenantId = rs.getString("tenant_id"),
      name = rs.getString("name"),
      location = rs.getString("location"),
      endpoint = Option(rs.getString("endpoint")),
      region = Option(rs.getString("region")),
      urlStyle = Option(rs.getString("url_style")),
      accessKeyId = rs.getString("access_key_id"),
      secretAccessKey = rs.getString("secret_access_key"),
      maxBytes = longOpt(rs, "max_bytes"),
      linkSeconds = rs.getInt("link_seconds"),
      signedInLinks = rs.getBoolean("signed_in_links"),
      createdAt = rs.getTimestamp("created_at").getTime,
      updatedAt = rs.getTimestamp("updated_at").getTime,
      createdBy = Option(rs.getString("created_by"))
    )

  private def readJob(rs: ResultSet): ExportJob =
    val format = rs.getString("format")
    ExportJob(
      id = rs.getString("id"),
      tenantId = rs.getString("tenant_id"),
      userId = rs.getString("user_id"),
      username = rs.getString("username"),
      patId = Option(rs.getString("pat_id")),
      destinationId = Option(rs.getString("destination_id")),
      destinationName = rs.getString("destination_name"),
      tenantDb = rs.getString("tenant_db"),
      pool = rs.getString("pool"),
      sql = rs.getString("sql"),
      format = ExportFormat
        .parse(format)
        .getOrElse(throw new IllegalStateException(s"export format $format")),
      spreadsheet = rs.getBoolean("spreadsheet"),
      status = ExportStatus.parse(rs.getString("status")),
      tries = rs.getInt("tries"),
      location = rs.getString("location"),
      uploadId = Option(rs.getString("upload_id")),
      rowCount = longOpt(rs, "row_count"),
      byteCount = longOpt(rs, "byte_count"),
      errorCode = Option(rs.getString("error_code")),
      error = Option(rs.getString("error")),
      cancelRequested = rs.getBoolean("cancel_requested"),
      createdAt = rs.getTimestamp("created_at").getTime,
      heartbeatAt = rs.getTimestamp("heartbeat_at").getTime,
      finishedAt = Option(rs.getTimestamp("finished_at")).map(_.getTime)
    )

  private def longOpt(rs: ResultSet, column: String): Option[Long] =
    val v = rs.getLong(column)
    if rs.wasNull() then None else Some(v)

  private def nullable(ps: PreparedStatement, i: Int, v: Option[String]): Unit =
    v.fold(ps.setNull(i, Types.VARCHAR))(ps.setString(i, _))

  private def nullableLong(ps: PreparedStatement, i: Int, v: Option[Long]): Unit =
    v.fold(ps.setNull(i, Types.BIGINT))(ps.setLong(i, _))

  private def one[A](ps: PreparedStatement)(read: ResultSet => A): Option[A] =
    val rs = ps.executeQuery()
    try if rs.next() then Some(read(rs)) else None
    finally rs.close()

  private def all[A](ps: PreparedStatement)(read: ResultSet => A): List[A] =
    val rs = ps.executeQuery()
    try Iterator.continually(rs.next()).takeWhile(identity).map(_ => read(rs)).toList
    finally rs.close()
