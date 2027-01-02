package ai.starlake.quack.ondemand.auth

import org.http4s.Method

/** What a token with a ceiling of `RO` reaches on `/api`: every `GET`, and the few reads the API
  * exposes as `POST`. Every other method is refused, so a write route added later stays closed to
  * these tokens. A new `POST` that only reads has to be added here on purpose.
  *
  * The export routes are here too, `start` and `cancel` included (issue 495, decision 10): an
  * export is one `SELECT`, held to the token's ceiling as any statement is, and its file goes only
  * where an admin of the tenant chose. It changes no data and no setting. Managing the destinations
  * does, so of `tenant/export-destination` only the listing is here.
  */
object ReadOnlyCeilingRoutes:

  private val ReadsByPost: Set[List[String]] = Set(
    List("api", "auth", "pat", "list"),
    List("api", "export", "cancel"),
    List("api", "export", "destinations"),
    List("api", "export", "get"),
    List("api", "export", "link"),
    List("api", "export", "list"),
    List("api", "export", "open"),
    List("api", "export", "start"),
    // A user's OAuth grants of MCP (issue #496): the lists only; a revoke writes.
    List("api", "profile", "apps", "list"),
    List("api", "profile", "s3", "list"),
    List("api", "tenant", "export-destination", "list"),
    List("api", "tenant", "location", "list"),
    // Not tenant/workload/check: it calls STS, as tenant/opaTest calls OPA.
    List("api", "tenant", "workload", "issuer", "list"),
    List("api", "tenant", "workload", "mapping", "list"),
    List("api", "user", "apps", "list"),
    List("api", "user", "pat", "list"),
    List("api", "user", "s3", "list")
  )

  /** `segments` must be the path as the router will see it: decoded, leading empty segments gone.
    */
  def admits(method: Method, segments: Seq[String]): Boolean =
    method == Method.GET || (method == Method.POST && ReadsByPost.contains(segments.toList))
