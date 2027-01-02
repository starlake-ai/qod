package ai.starlake.quack.edge

import org.apache.arrow.vector.types.pojo.{ArrowType, Schema}

import scala.jdk.CollectionConverters.*

/** The schemas of many tables read with one statement, for `GetTables` with `include_schema`.
  *
  * Each table gives one column holding its whole row as a STRUCT, from a read of no rows
  * ([[batch]]). DuckDB itself types the columns, so the children of column `i` are table `i`'s
  * columns as a `SELECT * ... LIMIT 0` of that table gives them ([[split]]). The statement is
  * judged as each table's own probe is, by the gateway and by the node: a table either would refuse
  * has the whole statement refused, and its tables are then probed one by one ([[probe]]).
  */
private[edge] object TableSchemas:

  /** A table or view of a listing, as `information_schema.tables` names it. */
  final case class Table(catalog: String, schema: String, name: String):
    def quoted: String = s"${ident(catalog)}.${ident(schema)}.${ident(name)}"

  /** How many tables one statement reads. Planning a statement grows faster than its number of
    * tables, so a listing goes in several.
    */
  val BatchSize: Int = 50

  /** How many statements of one listing run at once. */
  val Parallelism: Int = 8

  private def ident(name: String): String = "\"" + name.replace("\"", "\"\"") + "\""

  /** One table's own probe: its columns, no row. */
  def probe(table: Table): String = s"SELECT * FROM ${table.quoted} LIMIT 0"

  /** The alias every table of a batch reads its row under. A column named like it would be read in
    * place of the row, so it is new for each batch: no table can know it.
    */
  def freshAlias(): String =
    val bytes = new Array[Byte](12)
    random.nextBytes(bytes)
    AliasPrefix + bytes.map(b => f"${b & 0xff}%02x").mkString

  /** How every [[freshAlias]] starts. */
  val AliasPrefix: String = "_qod_row_"

  private val random = new java.security.SecureRandom()

  /** One statement giving `tables`' rows as columns `c0`, `c1`, ..., in their order, and no row. */
  def batch(tables: Seq[Table], alias: String): String =
    val row = ident(alias)
    tables.zipWithIndex
      .map((table, i) => s"(SELECT $row AS c$i FROM ${table.quoted} AS $row LIMIT 0) AS s$i")
      .mkString("SELECT * FROM ", ", ", "")

  /** Each table's schema from the schema a client is shown for a [[batch]] of `count` tables
    * ([[FlightProducerImpl.shownSchema]]), in their order: the fields of its column. None for a
    * table whose column is not a row of fields, which is then probed alone. None when the answer is
    * not the batch's.
    */
  def split(shown: Schema, count: Int): Option[Vector[Option[Schema]]] =
    val fields = shown.getFields.asScala.toVector
    if fields.size != count || fields.zipWithIndex.exists((f, i) => f.getName != s"c$i") then None
    else
      Some(fields.map { field =>
        Option.when(field.getType.isInstanceOf[ArrowType.Struct] && !field.getChildren.isEmpty)(
          new Schema(field.getChildren, shown.getCustomMetadata)
        )
      })
