package ai.starlake.quack.boot

import ai.starlake.quack.ondemand.{PgJdbcUrl, PgTls}
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres

import java.io.{IOException, PrintStream}
import java.net.{InetAddress, ServerSocket}
import java.nio.channels.{FileChannel, OverlappingFileLockException}
import java.nio.file.{Files, Path, StandardCopyOption, StandardOpenOption}
import java.sql.{Connection, DriverManager}
import java.time.Duration
import java.util.Locale
import java.util.concurrent.{ThreadLocalRandom, TimeUnit}
import scala.collection.mutable.ListBuffer
import scala.jdk.CollectionConverters.*
import scala.jdk.OptionConverters.*
import scala.util.Try
import scala.util.control.NonFatal

/** Moves the embedded control plane's data folder from PostgreSQL 14 to the bundled major, once,
  * before a manager starts on it (`java -jar qod.jar embedded-postgres migrate`, which `qod serve`
  * runs).
  *
  * Both servers run side by side and every database goes through `pg_dump | psql` into a new
  * folder, which is compared with the old one before it takes its place. The old folder is only
  * read and ends as the backup, so whatever goes wrong before the last renames leaves it in use as
  * it was, and [[EmbeddedDataFolder.state]] says how to go on from any point.
  */
object EmbeddedMigration:

  enum Outcome:
    /** The folder can be started. */
    case Ready

    /** Nothing was tried; the reason says what to do. */
    case Refused(reason: String)

    /** The copy was tried and undone; `pgdata` is as it was. */
    case Failed(reason: String)

  /** `pg14Bin` holds the PostgreSQL 14 programs; it is needed only to migrate. */
  def run(folder: EmbeddedDataFolder, pg14Bin: Option[Path], out: PrintStream): Outcome =
    if !Files.isDirectory(folder.root) then Outcome.Ready
    else
      val channel = FileChannel.open(
        folder.root.resolve("migrate.lock"),
        StandardOpenOption.CREATE,
        StandardOpenOption.WRITE
      )
      try
        val lock =
          try Option(channel.tryLock())
          catch case _: OverlappingFileLockException => None
        if lock.isEmpty then
          Outcome.Refused(s"another qod serve is already moving ${folder.root}: wait for it to end")
        else locked(folder, pg14Bin, out)
      finally channel.close()

  private def locked(
      folder: EmbeddedDataFolder,
      pg14Bin: Option[Path],
      out: PrintStream
  ): Outcome =
    import EmbeddedDataFolder.State
    folder.state match
      case State.Usable | State.Fresh => Outcome.Ready
      case State.Unfinished           =>
        rename(folder.ready, folder.pgData)
        out.println(s"qod: finished moving ${folder.pgData} to PostgreSQL ${folder.major}")
        Outcome.Ready
      case State.OnlyBackup(_) | State.Foreign(_) =>
        Outcome.Refused(EmbeddedDataFolder.refusal(folder).getOrElse("not usable"))
      case State.Old =>
        pg14Bin.map(new Postgres14(_)) match
          case None =>
            Outcome.Refused(
              s"${folder.pgData} was made by PostgreSQL 14: name its programs with --pg14-bin"
            )
          case Some(pg14) if pg14.missing.nonEmpty =>
            Outcome.Refused(s"no ${pg14.missing.mkString(", ")} in ${pg14Bin.mkString}")
          case Some(pg14) => new EmbeddedMigration(folder, pg14, out).migrate()

  private val Windows = System.getProperty("os.name").toLowerCase(Locale.ROOT).contains("win")

  /** On Windows a virus scanner or an indexer can hold a file of the folder for a moment. */
  private def rename(from: Path, to: Path): Unit =
    val deadline        = System.nanoTime() + TimeUnit.SECONDS.toNanos(if Windows then 10 else 0)
    def attempt(): Unit =
      val failed =
        try
          Files.move(from, to, StandardCopyOption.ATOMIC_MOVE)
          None
        catch case e: IOException => Some(e)
      failed.foreach { e =>
        if System.nanoTime() >= deadline then
          throw new MigrationFailure(s"cannot rename $from to $to: ${e.getMessage}")
        Thread.sleep(250)
        attempt()
      }
    attempt()

  /** The bytes of a data folder without its write-ahead log, which is not copied. */
  private[boot] def dataBytes(dataFolder: Path): Long =
    val wal   = dataFolder.resolve("pg_wal")
    val files = Files.walk(dataFolder)
    try
      files
        .iterator()
        .asScala
        .filter(p => !p.startsWith(wal) && Files.isRegularFile(p))
        .map(Files.size)
        .sum
    finally files.close()

  private[boot] def deleteFolder(folder: Path): Unit =
    if Files.exists(folder) then
      val all = Files.walk(folder)
      try all.sorted(java.util.Comparator.reverseOrder()).iterator().asScala.foreach(Files.delete)
      finally all.close()

  private def megabytes(bytes: Long): Long = (bytes + 999_999) / 1_000_000

  /** What the new folder needs beyond the size of the old one: its own system tables and log. */
  private[boot] val SpareBytes: Long = 512L * 1000 * 1000

  /** A free loopback port, below those a system gives to outgoing connections (from 32768 on Linux,
    * 49152 elsewhere): one of them could take the port before the server does.
    */
  private[boot] def freePort(): Int =
    val loopback = InetAddress.getByName("127.0.0.1")
    Iterator
      .continually(ThreadLocalRandom.current().nextInt(10000, 20000))
      .take(1000)
      .find(port => Try(new ServerSocket(port, 1, loopback).close()).isSuccess)
      .getOrElse(throw new MigrationFailure("no free port between 10000 and 20000"))

  /** The settings initdb writes itself, with the value of each that a user may have changed. It
    * writes `log_file_mode` on Windows only.
    */
  private val InitdbSettings = Map(
    "datestyle"                  -> None,
    "default_text_search_config" -> None,
    "dynamic_shared_memory_type" -> None,
    "lc_messages"                -> None,
    "lc_monetary"                -> None,
    "lc_numeric"                 -> None,
    "lc_time"                    -> None,
    "log_timezone"               -> None,
    "timezone"                   -> None,
    "log_file_mode"              -> Some("0640"),
    "max_connections"            -> Some("100"),
    "max_wal_size"               -> Some("1GB"),
    "min_wal_size"               -> Some("80MB"),
    "shared_buffers"             -> Some("128MB")
  )

private final class EmbeddedMigration(
    folder: EmbeddedDataFolder,
    pg14: Postgres14,
    out: PrintStream
):

  import EmbeddedMigration.*

  private val root    = folder.root
  private val pgData  = folder.pgData
  private val partial = folder.partial
  private val log     = root.resolve("migrate.log")

  // Read by the shutdown hook, from its own thread.
  @volatile private var oldRunning                       = false
  @volatile private var target: Option[EmbeddedPostgres] = None
  @volatile private var interrupted                      = false

  private final case class Database(
      name: String,
      encoding: String,
      collate: String,
      ctype: String,
      owner: String,
      bytes: Long
  )

  def migrate(): Outcome =
    WindowsRuntime.refusal().fold(migrateHere())(Outcome.Refused(_))

  private def migrateHere(): Outcome =
    EmbeddedControlPlane.livePostmaster(pgData) match
      case Some(pid) =>
        Outcome.Refused(
          s"a PostgreSQL server (pid $pid) still uses $pgData: stop it first, with qod stop " +
            s"(on Windows, taskkill /PID $pid /F)"
        )
      case None =>
        leftover() match
          case Some(reason) => Outcome.Refused(reason)
          case None         =>
            deleteFolder(partial)
            deleteFolder(folder.ready)
            val needed = dataBytes(pgData) + SpareBytes
            val free   = Files.getFileStore(root).getUsableSpace
            if free < needed then
              Outcome.Refused(
                s"moving $pgData to PostgreSQL ${folder.major} needs ${megabytes(needed)} MB " +
                  s"free on its disk, which has ${megabytes(free)} MB"
              )
            else guarded()

  /** Stop a server that outlived an earlier try on the copy, once it has said that this is the
    * folder it serves: the pid a file names can have become another process's, another server's
    * included. The reason to touch nothing, or None when nothing is in the way.
    */
  private def leftover(): Option[String] =
    EmbeddedControlPlane.livePostmaster(partial).flatMap { pid =>
      val command = ProcessHandle.of(pid).flatMap(_.info().command()).toScala
      if servesPartial() then
        pg14.stop(partial, "immediate", log)
        None
      else if command.exists(c => !Path.of(c).getFileName.toString.startsWith("postgres")) then None
      else
        Some(
          s"a PostgreSQL server (pid $pid) may still use $partial: run qod stop, or end it, " +
            "then retry"
        )
    }

  private def servesPartial(): Boolean =
    EmbeddedControlPlane
      .postmasterPort(partial)
      .flatMap(port =>
        Try(
          connected(port, "postgres")(query(_, "SHOW data_directory")(_.getString(1))).head
        ).toOption
      )
      .exists(served => Try(Path.of(served).toRealPath() == partial.toRealPath()).getOrElse(false))

  private def guarded(): Outcome =
    val hook = new Thread(() => { interrupted = true; stopBoth() }, "embedded-migration-stop")
    Runtime.getRuntime.addShutdownHook(hook)
    val outcome =
      try
        copy()
        Outcome.Ready
      catch
        case NonFatal(e) =>
          stopBoth()
          // Without a pgdata the copy is finished and `.ready` is what the next start uses.
          if Files.isDirectory(pgData) then
            Try(deleteFolder(partial))
            Try(deleteFolder(folder.ready))
          Outcome.Failed(
            if interrupted then "interrupted" else Option(e.getMessage).getOrElse(e.toString)
          )
    // Refused once the JVM is going down, when the hook is already running.
    Try(Runtime.getRuntime.removeShutdownHook(hook))
    Postgres14.logs(log).foreach(file => Try(Files.deleteIfExists(file)))
    outcome

  /** Never throws: it runs on the way out of a failure and in the shutdown hook, one at a time, so
    * that a failure caused by the hook waits for it. zonky's own close does nothing the second
    * time, and it holds no handle on a server whose start it gave up on: [[leftover]] stops that
    * one.
    */
  private def stopBoth(): Unit = synchronized {
    if oldRunning then
      Try(pg14.stop(pgData, "fast", log))
      oldRunning = false
    target.foreach(t => Try(t.close()))
    Try(leftover())
    ()
  }

  private def copy(): Unit =
    val started = System.nanoTime()
    val oldPort = freePort()
    oldRunning = true
    pg14.start(pgData, oldPort, log)
    val databases = listDatabases(oldPort)
    val left      = notCarriedOver(oldPort)
    announce(databases)
    val newPort = startTarget()
    copyRoles(oldPort, newPort)
    databases.foreach(copyDatabase(_, oldPort, newPort))
    stopTarget(newPort)
    pg14.stop(pgData, "fast", log)
    oldRunning = false

    val backup = folder.freeBackup(EmbeddedDataFolder.MigratableMajor)
    rename(partial, folder.ready)
    rename(pgData, backup)
    rename(folder.ready, pgData)

    out.println(
      s"qod: done in ${TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - started)} s. The old " +
        s"folder is kept at $backup."
    )
    out.println(
      "     Delete it once you are satisfied. It holds passwords and keys, like the current one."
    )
    if left.nonEmpty then
      out.println(s"qod: not carried over, set it again if you need it: ${left.mkString("; ")}")

  private def announce(databases: List[Database]): Unit =
    val shown = databases.filter(_.name != "postgres")
    val names = shown.map(_.name).take(5).mkString(", ") +
      (if shown.size > 5 then s" and ${shown.size - 5} more" else "")
    out.println(
      s"qod: copying ${shown.size} database${if shown.size == 1 then "" else "s"} " +
        s"(${megabytes(databases.map(_.bytes).sum)} MB)${if shown.isEmpty then "" else s": $names"}"
    )

  /** The bundled server on the copy. `fsync` is on here although a manager runs without it: once
    * renamed, this folder is the only one in use, so a power cut must not find it half written.
    */
  private def startTarget(): Int =
    val port     = freePort()
    val instance = EmbeddedPostgres
      .builder()
      .setOverrideWorkingDirectory(root.toFile)
      .setDataDirectory(partial.toFile)
      .setCleanDataDirectory(false)
      .setPort(port)
      .setPGStartupWait(Duration.ofSeconds(60))
      .setServerConfig("fsync", "on")
      .setServerConfig("max_locks_per_transaction", "1024")
      .setServerConfig("max_wal_size", "256MB")
      .setServerConfig("log_min_error_statement", "panic")
      .setServerConfig("log_error_verbosity", "terse")
      .start()
    target = Some(instance)
    port

  /** zonky gives the stop 5 s and only logs a failure, so the checkpoint is done first and the end
    * of the server is read from its pid file, which a clean stop removes.
    */
  private def stopTarget(port: Int): Unit =
    connected(port, "postgres")(execute(_, "CHECKPOINT"))
    target.foreach(_.close())
    val pidFile  = partial.resolve("postmaster.pid")
    val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(120)
    while Files.exists(pidFile) && System.nanoTime() < deadline do Thread.sleep(100)
    if Files.exists(pidFile) then
      throw new MigrationFailure(s"the PostgreSQL ${folder.major} server on $partial did not stop")

  private def listDatabases(port: Int): List[Database] =
    connected(port, "postgres")(
      query(
        _,
        """SELECT datname, pg_encoding_to_char(encoding), datcollate, datctype,
          |       pg_get_userbyid(datdba), pg_database_size(oid)
          |  FROM pg_database
          | WHERE NOT datistemplate AND datallowconn ORDER BY datname""".stripMargin
      )(rs =>
        Database(
          rs.getString(1),
          rs.getString(2),
          rs.getString(3),
          rs.getString(4),
          rs.getString(5),
          rs.getLong(6)
        )
      )
    )

  private def copyRoles(oldPort: Int, newPort: Int): Unit =
    pg14.copyRoles(oldPort, newPort)
    def roles(port: Int): Set[String] =
      connected(port, "postgres")(
        query(_, "SELECT rolname FROM pg_roles WHERE rolname !~ '^pg_'")(_.getString(1))
      ).toSet
    val lost = roles(oldPort) -- roles(newPort)
    if lost.nonEmpty then
      throw new MigrationFailure(s"roles not copied: ${lost.toList.sorted.mkString(", ")}")

  private def copyDatabase(db: Database, oldPort: Int, newPort: Int): Unit =
    if db.name != "postgres" then
      connected(newPort, "postgres")(
        execute(
          _,
          s"CREATE DATABASE ${identifier(db.name)} TEMPLATE template0 " +
            s"ENCODING ${literal(db.encoding)} LC_COLLATE ${literal(db.collate)} " +
            s"LC_CTYPE ${literal(db.ctype)} OWNER ${identifier(db.owner)}"
        )
      )
    pg14.copyDatabase(db.name, oldPort, newPort)
    connected(newPort, db.name)(execute(_, "ANALYZE"))
    val differences = connected(oldPort, db.name)(DatabaseContents.read)
      .differences(connected(newPort, db.name)(DatabaseContents.read))
    if differences.nonEmpty then
      throw new MigrationFailure(
        s"the copy of database '${db.name}' differs: ${differences.take(5).mkString("; ")}"
      )

  /** What a user may have set by hand that `pg_dump` does not carry, by name and never by value. */
  private def notCarriedOver(port: Int): List[String] =
    connected(port, "postgres") { conn =>
      val settings = query(conn, "SELECT DISTINCT lower(name), setting FROM pg_file_settings")(rs =>
        rs.getString(1) -> rs.getString(2)
      ).filterNot((name, value) => InitdbSettings.get(name).exists(_.forall(_ == value)))
      val access = query(
        conn,
        """SELECT count(*) FROM pg_hba_file_rules
          | WHERE error IS NOT NULL OR auth_method <> 'trust' OR user_name <> '{all}'
          |    OR database NOT IN ('{all}', '{replication}')
          |    OR address NOT IN ('127.0.0.1', '::1')""".stripMargin
      )(_.getLong(1)).head
      val perDatabase = query(
        conn,
        """SELECT DISTINCT d.datname FROM pg_database d
          |  LEFT JOIN pg_db_role_setting s ON s.setdatabase = d.oid
          | WHERE NOT d.datistemplate AND (s.setdatabase IS NOT NULL OR d.datacl IS NOT NULL)
          | ORDER BY 1""".stripMargin
      )(_.getString(1))
      val closed = query(
        conn,
        "SELECT datname FROM pg_database WHERE NOT datistemplate AND NOT datallowconn ORDER BY 1"
      )(_.getString(1))
      val found = ListBuffer.empty[String]
      if settings.nonEmpty then
        found += s"server settings ${settings.map(_._1).distinct.sorted.mkString(", ")}"
      if access > 0 then found += "the rules of pg_hba.conf"
      if perDatabase.nonEmpty then
        found += s"settings or grants on the database itself of ${perDatabase.mkString(", ")}"
      if closed.nonEmpty then
        found += s"databases that allow no connection: ${closed.mkString(", ")}"
      found.toList
    }

  private def connected[A](port: Int, database: String)(use: Connection => A): A =
    val conn = DriverManager.getConnection(
      PgJdbcUrl.build("127.0.0.1", port.toString, database, PgTls.empty),
      "postgres",
      "postgres"
    )
    try use(conn)
    finally conn.close()

  private def execute(conn: Connection, sql: String): Unit =
    val st = conn.createStatement()
    try st.execute(sql)
    finally st.close()

  private def query[A](conn: Connection, sql: String)(row: java.sql.ResultSet => A): List[A] =
    val st = conn.createStatement()
    try
      val rs  = st.executeQuery(sql)
      val out = ListBuffer.empty[A]
      while rs.next() do out += row(rs)
      out.toList
    finally st.close()

  private def identifier(name: String): String = "\"" + name.replace("\"", "\"\"") + "\""
  private def literal(value: String): String   = "'" + value.replace("'", "''") + "'"
