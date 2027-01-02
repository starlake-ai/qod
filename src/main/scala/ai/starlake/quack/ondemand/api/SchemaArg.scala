package ai.starlake.quack.ondemand.api

import ai.starlake.quack.ondemand.catalog.SchemaPath
import sttp.model.StatusCode

/** The schema of a catalog request, a path text ([[SchemaPath]]) as the listings give it. Left = a
  * ready-made 400.
  */
object SchemaArg:

  private def parsed(schema: String): Either[(StatusCode, ErrorResponse), SchemaPath] =
    SchemaPath
      .parse(schema)
      .toRight(
        (
          StatusCode.BadRequest,
          ErrorResponse(
            "invalid_schema",
            s"'$schema' is not a schema path: write a.b for schema b inside a, and a name " +
              "holding a dot or a double quote in double quotes"
          )
        )
      )

  /** The path in its one spelling: what the browser's reads match. */
  def path(schema: String): Either[(StatusCode, ErrorResponse), String] =
    parsed(schema).map(_.render)

  /** The raw name of a top-level schema, for a request that runs a statement on its tables: a
    * nested one is refused here, never read as the top-level schema its last segment names.
    */
  def topLevel(schema: String): Either[(StatusCode, ErrorResponse), String] =
    parsed(schema).flatMap(p =>
      p.topLevel.toRight(
        (
          StatusCode.BadRequest,
          ErrorResponse(
            "nested_schema_unsupported",
            s"'${p.render}' is a nested schema: ${SchemaPath.NestedRefusal}"
          )
        )
      )
    )
