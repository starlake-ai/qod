package ai.starlake.quack.ondemand.state

/** A row policy's name, as PostgreSQL's `CREATE POLICY <name>`: unique per tenant and table
  * (`PolicyScope.rowPolicyKey`), compared as DuckDB binds identifiers.
  */
object RowPolicyName:
  val MaxChars = 128

  def validate(name: String): Either[String, String] =
    if name == null || name.trim.isEmpty then Left("a row policy needs a name")
    else if name.length > MaxChars then Left(s"a row policy name is at most $MaxChars characters")
    else if name.exists(_.isControl) then Left("a row policy name holds no control character")
    else Right(name)

  /** `<role>_<command>`, lowercased, then `_2`, `_3`, ... until `taken` refuses none. The migration
    * (Liquibase 0062) names stored policies the same way.
    */
  def generated(roleName: String, command: RowPolicyCommand, taken: String => Boolean): String =
    val base =
      s"${roleName.toLowerCase(java.util.Locale.ROOT)}_${command.sql.toLowerCase(java.util.Locale.ROOT)}"
    Iterator.from(1).map(i => if i == 1 then base else s"${base}_$i").find(n => !taken(n)).get
