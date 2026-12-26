package ai.starlake.quack.route

import ai.starlake.quack.model.RunningNode

/** Why a node is unhealthy, as the pool listing shows it: a fixed `code`, one line of `detail` and
  * `sinceMs`, the epoch milliseconds of the first failure of the run it belongs to (a later failure
  * of another kind keeps it, so it says how long the node has been out).
  *
  * The detail is written by the manager from what it knows of the failure: the node's own address,
  * which the listing shows anyway, and the kind of failure. It never quotes a node's error text: a
  * tenant admin reads it, and an error can name QoD's Postgres server, which only superusers are
  * shown.
  */
final case class NodeUnhealthy(code: String, detail: String, sinceMs: Long)

object NodeUnhealthy:

  /** The kind of failure and its line, before a time is put on it. */
  final case class Cause(code: String, detail: String)

  /** Why `node` cannot be this manager's, when its row was written by another runtime against the
    * same control plane: on a backend whose every node carries a pid (`recordsPids`, the local
    * one), a row with none came from a fleet or Kubernetes manager that ran before. It names what
    * the row names (the fleet server or the pod, and the address), which the listing shows anyway.
    * Reconcile replaces such a node; this says what it was while it lasts, and in the log line of
    * its replacement. None for a row this backend could have written.
    */
  def leftover(node: RunningNode, recordsPids: Boolean): Option[Cause] =
    Option.when(recordsPids && node.pid.isEmpty) {
      val at      = s"${node.host}:${node.port}"
      val replace =
        "this manager runs the local runtime, so nothing here runs it: reconcile replaces the " +
          "node on this host"
      (node.serverName, node.podName) match
        case (Some(server), _) =>
          Cause(
            "fleet_leftover",
            s"its row was written by a fleet manager (server $server, $at); $replace"
          )
        case (None, Some(pod)) =>
          Cause(
            "foreign_row",
            s"its row was written by a Kubernetes manager (pod $pod, $at); $replace"
          )
        case (None, None) =>
          Cause(
            "foreign_row",
            s"its row carries no process id, so another runtime wrote it ($at); $replace"
          )
    }

  /** Nothing answered at the node's address: no connection, or no session handle could be sent. */
  def unreachable(host: String, port: Int): Cause =
    Cause("unreachable", s"no connection to $host:$port: nothing answers there")

  /** The node answered the connection with its database closed or invalidated (quack's
    * `must_invalidate`): it is stopping, which takes seconds, or an internal error invalidated its
    * database, which only a restart cures. Reconcile goes by whether the process lives, so it never
    * restarts such a node by itself.
    */
  def databaseClosed(host: String, port: Int): Cause =
    Cause(
      "database_closed",
      s"the node at $host:$port answers with its database closed or invalidated: it is stopping, " +
        "or an internal error invalidated it; restart the node if it does not stop by itself"
    )

  /** The code of a node this replica's health probe has not answered for yet, as the process it
    * runs as ([[NodeLoad.awaitsCheck]]): out of routing until it does.
    */
  val NotChecked: String = "not_checked"

  /** The node runs as another process than the one this replica measured (a peer restarted it under
    * the same id), and this replica's probe has not asked the new one yet.
    */
  def notChecked(host: String, port: Int): Cause =
    Cause(
      NotChecked,
      s"the node was restarted as another process ($host:$port) that this manager has not " +
        "checked yet"
    )

  /** This replica's probe has not answered for the node yet: it was just started or adopted, or
    * this manager just started.
    */
  def firstCheck(host: String, port: Int): Cause =
    Cause(NotChecked, s"this manager's health probe has not checked the node at $host:$port yet")

  /** The node answers, but this manager's probe has not seen its process refuse a statement that
    * carries no session handle (an inconclusive canary,
    * [[ai.starlake.quack.edge.adapter.ProbeVerdict.Unverified]]): out of routing, and checked
    * again, until it does.
    */
  def unverified(host: String, port: Int): Cause =
    Cause(
      NotChecked,
      s"this manager's health probe has not yet seen the node at $host:$port refuse a statement " +
        "with no session handle; it checks it again"
    )

  /** The probe statement left and its answer was lost. */
  val ProbeLost: Cause =
    Cause("probe_lost", "the health probe's statement was sent and its answer was lost")

  /** The node answered the probe statement with an error. */
  val ProbeRefused: Cause =
    Cause(
      "probe_refused",
      "the node answered the health probe's statement with an error: its catalog may be " +
        "unreachable or refused at start"
    )

  /** The node could not attach the file of its read-only database at start. */
  val FileNotAttached: Cause =
    Cause(
      "file_not_attached",
      "the node could not open the database's read-only file: it must be at the database's data " +
        "path on the machine the node runs on, or on S3 with keys that can read it, and no other " +
        "process may have it open for writing; then restart the node"
    )

  /** The file of the node's read-only database has no schema of the name the database gives. */
  val SchemaMissing: Cause =
    Cause(
      "schema_missing",
      "the database's read-only file does not have the schema the database names (schemaName), " +
        "and QoD does not create it: publish a file that has it, then restart the node"
    )

  /** The node refuses the manager's session handles: no statement runs on it. */
  val HandleRefused: Cause =
    Cause("handle_refused", "the node refuses the manager's session handles")

  /** The handle refusal says the node holds a key from another node-key secret. */
  val HandleKeyMismatch: Cause =
    Cause(
      "handle_refused",
      "the node refuses the manager's session handles: it holds a key derived from another " +
        "node-key secret; make QOD_NODE_KEY_SECRET the same on every replica (or unset on all), " +
        "then restart the node"
    )

  /** The handle refusal says the node reads another handle version: it runs another release. */
  val HandleVersion: Cause =
    Cause(
      "handle_refused",
      "the node refuses the manager's session handles: it runs a release of another node " +
        "protocol; restart it with this release, pulling this release's node image on Kubernetes " +
        "or upgrading qod fleet join on a fleet server"
    )

  /** The handle refusal says the manager's and the node's clocks disagree. */
  val HandleClock: Cause =
    Cause(
      "handle_refused",
      "the node refuses the manager's session handles: the manager's and the node's clocks " +
        "disagree by about the handle lifetime or more; check clock sync"
    )

  /** The node ran a statement that carried no session handle. */
  val Unenforced: Cause =
    Cause(
      "unenforced",
      "the node ran a statement with no session handle: it does not enforce authorization, so " +
        "it is never routed to; restart it, or upgrade its image or fleet server"
    )

  /** The manager runs its nodes with local files off and this one did not show it. */
  def localFilesOn(reason: String): Cause = Cause("local_files_on", reason)

  /** The probe itself raised before it had an answer. */
  val ProbeError: Cause =
    Cause("probe_error", "the health probe could not run; the manager log has the error")

  /** A statement sent to the node failed in transport (the send path, not the probe). */
  val StatementLost: Cause =
    Cause("statement_failed", "a statement sent to the node failed in transport")
