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
  * combine mode, the planning call's result schema and the cuts.
  */
final case class WriterSpec(
    sql: String,
    snapshot: Option[Long],
    fragments: Int,
    combine: String,
    schema: List[ResultColumn],
    cuts: List[WriterCut]
):

  def json: Json =
    def bound(b: Option[Bound]): Json = b.fold(Json.Null)(x => Json.fromString(x.text))
    Json.obj(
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

  /** The statement the system principal runs on the coordinator to have the fragments written. */
  def call: String =
    s"FROM system.main.qod_split_write(${SqlLiterals.duckdbLiteral(json.noSpaces)})"

object WriterSpec:

  /** The spec version qod-node's writer reads (kSplitWriteVersion): 2 since plan E's run and cap.
    */
  val Version = 2
