package ai.starlake.quack.split

import io.circe.{Decoder, Json}

/** A column of one table reference of the statement: `ref` is the reference's position in the walk
  * over the statement's text (qod-node split_ast.hpp), -1 for anything that is not a plain column
  * of a reference (an expression, a column of a subquery's output).
  */
final case class RefColumn(ref: Int, column: String)

/** One result column of the statement, as the planning call bound it. */
final case class ResultColumn(name: String, typeName: String)

/** A filter the planning call found on one table: `column op value` (`op` one of =, <, <=, >, >=)
  * or `column in values`, the constants as DuckDB renders them and `valueType` their DuckDB type. A
  * filter on a masked column is never reported.
  */
final case class TableFilter(column: String, op: String, valueType: String, values: List[String])

/** What the planning call says of one base-table reference. `keys` are the columns its WHERE, GROUP
  * BY, equality joins and window partitions use; `columns` every column the statement reads of it,
  * in the table's order; `masked` the columns the caller's column policies cover.
  */
final case class TableFacts(
    ref: Int,
    catalog: String,
    schema: String,
    table: String,
    kind: String,
    masked: List[String],
    filters: List[TableFilter],
    keys: List[String],
    columns: List[String]
)

/** `left = right` between a column of a reference on the join's left and one on its right. */
final case class JoinKey(left: RefColumn, right: RefColumn, typeName: String)

/** One join of the plan: its type (inner, left, right, full, semi, anti, mark, single, cross, ...),
  * the references under each side and its equality keys.
  */
final case class JoinFacts(joinType: String, left: List[Int], right: List[Int], keys: List[JoinKey])

/** The planning call's answer (qod-node split_plan.hpp, version 1). */
final case class SplitAnalysis(
    refusal: String,
    schema: List[ResultColumn],
    tables: List[TableFacts],
    joins: List[JoinFacts],
    aggregate: String,
    groups: List[RefColumn],
    countDistinct: Boolean,
    windows: String,
    windowPartitions: List[List[RefColumn]],
    orderBy: Boolean,
    limit: Boolean
):
  def refused: Boolean = refusal.nonEmpty

object SplitAnalysis:

  /** The analysis version this manager reads (qod-node's kSplitPlanVersion). */
  val Version = 1

  given Decoder[RefColumn]    = Decoder.forProduct2("ref", "column")(RefColumn.apply)
  given Decoder[ResultColumn] = Decoder.forProduct2("name", "type")(ResultColumn.apply)

  given Decoder[TableFilter] = Decoder.instance { c =>
    for
      column    <- c.get[String]("column")
      op        <- c.get[String]("op")
      valueType <- c.get[String]("type")
      values    <-
        if op == "in" then c.get[List[String]]("values") else c.get[String]("value").map(List(_))
    yield TableFilter(column, op, valueType, values)
  }

  given Decoder[TableFacts] = Decoder.forProduct9(
    "ref",
    "catalog",
    "schema",
    "table",
    "kind",
    "masked",
    "filters",
    "keys",
    "columns"
  )(TableFacts.apply)

  /** A join key's side, `[ref, column]`. */
  private val side: Decoder[RefColumn] = Decoder.instance { c =>
    for
      ref    <- c.downN(0).as[Int]
      column <- c.downN(1).as[String]
    yield RefColumn(ref, column)
  }

  given Decoder[JoinKey] = Decoder.instance { c =>
    for
      left     <- c.downField("left").as[RefColumn](using side)
      right    <- c.downField("right").as[RefColumn](using side)
      typeName <- c.get[String]("type")
    yield JoinKey(left, right, typeName)
  }

  given Decoder[JoinFacts] = Decoder.forProduct4("type", "left", "right", "keys")(JoinFacts.apply)

  def parse(text: String): Either[String, SplitAnalysis] =
    io.circe.parser.parse(text).left.map(e => s"not JSON: ${e.message}").flatMap(decode)

  def decode(json: Json): Either[String, SplitAnalysis] =
    val c = json.hcursor
    c.get[Int]("v").left.map(_.getMessage).flatMap { v =>
      if v != Version then Left(s"analysis version $v, this manager reads version $Version")
      else
        (for
          refusal       <- c.get[String]("refusal")
          schema        <- c.get[List[ResultColumn]]("schema")
          tables        <- c.getOrElse[List[TableFacts]]("tables")(Nil)
          joins         <- c.getOrElse[List[JoinFacts]]("joins")(Nil)
          aggregate     <- c.getOrElse[String]("aggregate")("none")
          groups        <- c.getOrElse[List[RefColumn]]("groups")(Nil)
          countDistinct <- c.getOrElse[Boolean]("countDistinct")(false)
          windows       <- c.getOrElse[String]("windows")("none")
          partitions    <- c.getOrElse[List[List[RefColumn]]]("windowPartitions")(Nil)
          orderBy       <- c.getOrElse[Boolean]("orderBy")(false)
          limit         <- c.getOrElse[Boolean]("limit")(false)
        yield SplitAnalysis(
          refusal,
          schema,
          tables,
          joins,
          aggregate,
          groups,
          countDistinct,
          windows,
          partitions,
          orderBy,
          limit
        )).left.map(_.getMessage)
    }
