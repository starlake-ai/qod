package ai.starlake.quack.split

import ai.starlake.quack.model.SqlLiterals
import io.circe.Json

/** One cut of a writer spec: the table reference, the column and its DuckDB type, the columns the
  * statement reads of the reference (the writer's cut subquery selects only these), and one range
  * per fragment.
  */
final case class WriterCut(
    ref: Int,
    column: String,
    typeName: String,
    columns: List[String],
    ranges: Vector[CutRange]
)

/** The spec `system.main.qod_split_write` reads (qod-node split_write.hpp, version 2): the
  * statement, the snapshot every fragment is pinned to (None for no pin), the fragments, the
  * combine mode, the planning call's result schema and the cuts; for a run (plan E), its id (32
  * lowercase hex digits, naming its partial tables) and the partial-row cap. The runner always sets
  * both; without them the writer answers fragments and a combine only.
  */
final case class WriterSpec(
    sql: String,
    snapshot: Option[Long],
    fragments: Int,
    combine: String,
    schema: List[ResultColumn],
    cuts: List[WriterCut],
    run: Option[String] = None,
    cap: Option[Long] = None
):

  def json: Json =
    def bound(b: Option[Bound]): Json = b.fold(Json.Null)(x => Json.fromString(x.text))
    Json
      .obj(
        "v"         -> Json.fromInt(WriterSpec.Version),
        "sql"       -> Json.fromString(sql),
        "snapshot"  -> snapshot.fold(Json.Null)(Json.fromLong),
        "fragments" -> Json.fromInt(fragments),
        "combine"   -> Json.fromString(combine),
        "schema"    -> Json.arr(
          schema.map(c =>
            Json.obj("name" -> Json.fromString(c.name), "type" -> Json.fromString(c.typeName))
          )*
        ),
        "cuts" -> Json.arr(
          cuts.map { c =>
            Json.obj(
              "ref"     -> Json.fromInt(c.ref),
              "column"  -> Json.fromString(c.column),
              "type"    -> Json.fromString(c.typeName),
              "columns" -> Json.arr(c.columns.map(Json.fromString)*),
              "ranges"  -> Json.arr(
                c.ranges.map(r =>
                  Json.obj(
                    "lo"    -> bound(r.lo),
                    "hi"    -> bound(r.hi),
                    "nulls" -> Json.fromBoolean(r.nulls)
                  )
                )*
              )
            )
          }*
        )
      )
      .deepMerge(
        Json.fromFields(
          run.map(r => "run" -> Json.fromString(r)).toList ++
            cap.map(n => "cap" -> Json.fromLong(n)).toList
        )
      )

  /** The statement the system principal runs on the coordinator to have the fragments written. */
  def call: String =
    s"FROM system.main.qod_split_write(${SqlLiterals.duckdbLiteral(json.noSpaces)})"

object WriterSpec:

  /** The spec version qod-node's writer reads (kSplitWriteVersion): 2 since plan E's run and cap.
    */
  val Version = 2

  /** The combine modes (qod-node split_write.hpp): partials concatenated, or aggregated again. The
    * planner writes them and the answer's `over` rule reads Reaggregate, so both spell it once
    * (M6.2): a rename on one side would make `over` optional for a reaggregate combine.
    */
  val Concatenate = "concatenate"
  val Reaggregate = "reaggregate"

/** The writer's answer to a run's spec (version 2): per fragment, the fragment, the CREATE of its
  * partial table, the load that fills it from the manager's stream and its DROP; the run combine,
  * which reads only the run's partial tables; and the partial-row check, a one-BOOLEAN SELECT, when
  * the spec's cap applies to its combine. Its text is the statement's: never logged, and
  * [[toString]] prints counts only.
  */
final case class WriterAnswer(
    fragments: Vector[String],
    combine: String,
    create: Vector[String],
    load: Vector[String],
    drop: Vector[String],
    over: Option[String]
):

  override def toString: String =
    s"WriterAnswer(fragments=${fragments.size}, create=${create.size}, load=${load.size}, " +
      s"drop=${drop.size}, over=${over.isDefined})"

object WriterAnswer:

  /** `text` read against `spec`: None unless `spec` names a run, the answer is version 2, holds
    * exactly one non-empty statement per fragment in each list, a non-empty combine, and a check
    * only where `spec` sent a cap. On a reaggregate combine the check is required: the node caps
    * every such fragment at LIMIT cap+1 and always writes it, so an answer without one would
    * combine truncated partials unchecked. A concatenate combine's is optional (the node decides it
    * from the GROUP BY keys, which the spec does not carry). A check that is present must be a
    * non-empty string.
    */
  def parse(text: String, spec: WriterSpec): Option[WriterAnswer] =
    io.circe.parser.parse(text).toOption.filter(_ => spec.run.isDefined).flatMap { json =>
      val c                                         = json.hcursor
      def list(key: String): Option[Vector[String]] =
        c.get[Vector[String]](key)
          .toOption
          .filter(l => l.size == spec.fragments && l.forall(_.nonEmpty))
      val over: Option[Option[String]] = c.downField("over").focus match
        case None    => Some(None)
        case Some(j) => j.asString.filter(_.nonEmpty).map(Some(_))
      for
        v         <- c.get[Int]("v").toOption if v == WriterSpec.Version
        fragments <- list("fragments")
        combine   <- c.get[String]("combine").toOption if combine.nonEmpty
        create    <- list("create")
        load      <- list("load")
        drop      <- list("drop")
        checked   <- over
        if checked.isEmpty || spec.cap.isDefined
        if checked.isDefined || !(spec.cap.isDefined && spec.combine == WriterSpec.Reaggregate)
      yield WriterAnswer(fragments, combine, create, load, drop, checked)
    }
