package ai.starlake.quack.ondemand.exports

import scala.collection.mutable

/** [[ExportStore]] in memory for specs, held to [[ExportStoreContract]] like the Postgres one.
  * `tenants`: the tenants the control plane holds.
  */
final class InMemoryExportStore(tenants: Set[String] = Set("acme", "globex")) extends ExportStore:
  private val destinations = mutable.LinkedHashMap.empty[String, ExportDestination]
  private val jobs         = mutable.LinkedHashMap.empty[String, ExportJob]

  private def now(): Long = System.currentTimeMillis()

  private def named(tenantId: String, name: String): Option[ExportDestination] =
    val stored = ExportDestination.storedName(name)
    destinations.values.find(d => d.tenantId == tenantId && d.name == stored)

  def insertDestination(d: ExportDestination): ExportStore.Insert = synchronized {
    // The count first, as the Postgres store reads it before its insert.
    val held = destinations.values.count(_.tenantId == d.tenantId)
    if !tenants.contains(d.tenantId) then ExportStore.Insert.NoTenant
    else if held >= ExportDestination.MaxPerTenant then ExportStore.Insert.TooMany
    else if named(d.tenantId, d.name).isDefined || destinations.contains(d.id) then
      ExportStore.Insert.NameTaken
    else
      destinations.put(d.id, d.copy(name = ExportDestination.storedName(d.name)))
      ExportStore.Insert.Inserted
  }

  def updateDestination(d: ExportDestination, readAt: Long): ExportStore.Update = synchronized {
    destinations.get(d.id).filter(_.tenantId == d.tenantId) match
      case None                                 => ExportStore.Update.Missing
      case Some(old) if old.updatedAt != readAt => ExportStore.Update.Changed
      case Some(old)                            =>
        val next = old.copy(
          location = d.location,
          endpoint = d.endpoint,
          region = d.region,
          urlStyle = d.urlStyle,
          accessKeyId = d.accessKeyId,
          secretAccessKey = d.secretAccessKey,
          maxBytes = d.maxBytes,
          linkSeconds = d.linkSeconds,
          signedInLinks = d.signedInLinks,
          updatedAt = d.updatedAt
        )
        destinations.put(d.id, next)
        ExportStore.Update.Updated(next)
  }

  def deleteDestination(tenantId: String, name: String): Option[ExportDestination] = synchronized {
    named(tenantId, name).map { d =>
      destinations.remove(d.id)
      jobs.mapValuesInPlace { (_, j) =>
        if j.destinationId.contains(d.id) then j.copy(destinationId = None) else j
      }
      d
    }
  }

  def listDestinations(tenantId: String): List[ExportDestination] = synchronized {
    // Names are ASCII, so String order is the byte order of Postgres's COLLATE "C".
    destinations.values.filter(_.tenantId == tenantId).toList.sortBy(_.name)
  }

  def destination(tenantId: String, name: String): Option[ExportDestination] = synchronized {
    named(tenantId, name)
  }

  def destinationById(id: String): Option[ExportDestination] = synchronized(destinations.get(id))

  def insertJob(j: ExportJob): Boolean = synchronized {
    // The foreign key Postgres checks: a job names a destination the store holds, or none.
    if j.destinationId.exists(id => !destinations.contains(id)) then
      throw new IllegalArgumentException("insertJob: the job names no stored destination")
    val busy =
      jobs.contains(j.id) ||
        jobs.values.exists(x => x.userId == j.userId && x.status == ExportStatus.Running)
    if busy then false
    else
      val t = now()
      jobs.put(
        j.id,
        j.copy(
          status = ExportStatus.Running,
          tries = 1,
          uploadId = None,
          rowCount = None,
          byteCount = None,
          errorCode = None,
          error = None,
          cancelRequested = false,
          createdAt = t,
          heartbeatAt = t,
          finishedAt = None
        )
      )
      true
  }

  def job(id: String): Option[ExportJob] = synchronized(jobs.get(id))

  def listJobs(
      tenantId: Option[String],
      userId: Option[String],
      tokenId: Option[String],
      limit: Int
  ): List[ExportJob] =
    synchronized {
      jobs.values
        .filter(j =>
          tenantId.forall(_ == j.tenantId) && userId.forall(_ == j.userId) &&
            tokenId.forall(j.patId.contains)
        )
        .toList
        // As Postgres orders them: created, newest first, then id.
        .sortBy(j => (-j.createdAt, j.id))
        .take(limit)
        .map(ExportJob.listed)
    }

  private def update(id: String)(f: ExportJob => ExportJob): Boolean = synchronized {
    jobs.get(id).filter(_.status == ExportStatus.Running) match
      case Some(j) =>
        jobs.put(id, f(j))
        true
      case None => false
  }

  def startUpload(id: String, uploadId: String): Boolean =
    update(id)(_.copy(uploadId = Some(uploadId), heartbeatAt = now()))

  def nextTry(id: String): Boolean =
    update(id)(j => j.copy(tries = j.tries + 1, uploadId = None, heartbeatAt = now()))

  def finishJob(id: String, o: ExportOutcome): Boolean =
    update(id)(
      _.copy(
        status = o.status,
        rowCount = o.rowCount,
        byteCount = o.byteCount,
        errorCode = o.errorCode,
        error = o.error,
        uploadId = None,
        finishedAt = Some(now())
      )
    )

  def requestCancel(id: String): Boolean = update(id)(_.copy(cancelRequested = true))

  def heartbeat(id: String): ExportStore.Beat = synchronized {
    if update(id)(_.copy(heartbeatAt = now())) then
      ExportStore.Beat.Running(jobs(id).cancelRequested)
    else ExportStore.Beat.Gone
  }

  def reapSilent(silentSec: Int): List[ExportJob] = synchronized {
    val cutoff = now() - silentSec * 1000L
    val silent =
      jobs.values.filter(j => j.status == ExportStatus.Running && j.heartbeatAt < cutoff).toList
    silent.map { j =>
      val reaped = j.copy(
        status = ExportStatus.Failed,
        errorCode = Some(ExportStore.ReplicaLost),
        error = Some(ExportStore.ReplicaLostText),
        finishedAt = Some(now())
      )
      jobs.put(j.id, reaped)
      reaped
    }
  }

  def purgeFinished(keepDays: Int): Int = synchronized {
    val cutoff = now() - keepDays * 86400000L
    val gone   = jobs.values.filter(_.finishedAt.exists(_ < cutoff)).map(_.id).toList
    gone.foreach(jobs.remove)
    gone.size
  }

  /** Test hook: what a deletion of the job's user or tenant does to its row. */
  def drop(id: String): Unit = synchronized { jobs.remove(id); () }

  /** Test hook: sets a running job's heartbeat back by `ms`, so the sweep finds it silent. */
  def age(id: String, ms: Long): Unit = synchronized {
    jobs.get(id).foreach(j => jobs.put(id, j.copy(heartbeatAt = j.heartbeatAt - ms)))
  }
