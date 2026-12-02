package ai.starlake.quack.split

import java.security.SecureRandom
import java.util.HexFormat

/** The names a distributed run (plan E) uses: why it reran on one node (spec, "When a query runs on
  * one node"; besides plan C's [[SplitDecider]] reasons), its mode and outcomes as metrics and
  * history read them, the writer's spec members, a run's id and its partials' stream names.
  */
object SplitRun:
  val TaskFailed        = "task_failed"
  val TaskRefused       = "task_refused"
  val TooManyGroups     = "too_many_groups"
  val TimeTravelRefused = "time_travel_refused"
  // The spec's `policy_changed` is not produced: every handle signs the statement's start set
  // (decision 20, the owner's).

  /** `qod_split_total`'s mode, and statement history's `run_mode` of a completed run or a rerun. */
  val Mode      = "split_scan"
  val RunMode   = "split_scan"
  val RerunMode = "split_scan_rerun"

  val Completed = "completed"
  val Rerun     = "rerun"

  /** The members of the writer's spec (qod-node split_write.cpp, version 2), the label of
    * `qod_split_writer_refusals_total`.
    */
  val WriterMembers: Set[String] =
    Set("v", "sql", "snapshot", "fragments", "combine", "schema", "cuts", "run", "cap", "spec")

  private val WriterMarker = "qod_split_write: "

  /** The spec member a writer refusal names: the first word after `qod_split_write: `, up to its
    * first character that is not a lowercase letter, when it is one of [[WriterMembers]]; else
    * `other`. The refusal's text is read here only, never shown or logged.
    */
  def writerMember(message: String): String =
    val at = if message == null then -1 else message.indexOf(WriterMarker)
    if at < 0 then "other"
    else
      val word = message.substring(at + WriterMarker.length).takeWhile(c => c >= 'a' && c <= 'z')
      if WriterMembers.contains(word) then word else "other"

  /** The load stream of fragment `fragment` of run `runId`: also its partial table's name. */
  def streamOf(runId: String, fragment: Int): String = s"p_${runId}_$fragment"

  private val random = new SecureRandom()

  /** A run id: 32 lowercase hex digits, what the writer reads as `run`. */
  def newRunId(): String =
    val bytes = new Array[Byte](16)
    random.nextBytes(bytes)
    HexFormat.of().formatHex(bytes)
