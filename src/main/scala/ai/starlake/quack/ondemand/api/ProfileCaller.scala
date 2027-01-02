package ai.starlake.quack.ondemand.api

import ai.starlake.quack.ondemand.PoolSupervisor
import ai.starlake.quack.ondemand.state.RbacUser
import sttp.model.StatusCode

/** The caller of a profile route that acts on the caller's own `qodstate_user` row (the S3
  * credential routes, the OAuth grant routes of MCP, the exports). The row comes from the
  * credential only ([[RestCaller.resolve]]: a session's tenant and account, a PAT's owner), never
  * from a request field, so no such route can be aimed at another user. Every such route asks here,
  * so a fix to the check reaches them all.
  */
object ProfileCaller:

  /** The caller's own row, enabled. `noIdentity` (the route's own text) when the credential names
    * no row; [[AccountDisabled]] for a disabled one, since a session JWT outlives a disablement. It
    * reads the control plane: call it inside `IO.blocking`.
    */
  def ownRow(
      callers: RestCaller,
      sup: PoolSupervisor,
      token: Option[String],
      noIdentity: (StatusCode, ErrorResponse)
  ): Either[(StatusCode, ErrorResponse), RbacUser] =
    callers
      .resolve(token)
      .left
      .map(_ => noIdentity)
      .flatMap(rowOf(sup, _))
      .flatMap(_.toRight(noIdentity))

  /** [[ownRow]]'s reading of a credential already resolved, for a handler that needs the principal
    * too: None when it names no row, [[AccountDisabled]] for a disabled one.
    */
  def rowOf(
      sup: PoolSupervisor,
      principal: RestCaller.Principal
  ): Either[(StatusCode, ErrorResponse), Option[RbacUser]] =
    val row = principal match
      // The account the session's rights come from: signed in through an identity provider that
      // matched a verified email, its own name is the provider's.
      case RestCaller.Principal.Session(s) =>
        sup.findUser(s.profile.tenant, s.binding.fold(s.profile.username)(_.account))
      case RestCaller.Principal.Pat(p) => sup.findUserById(p.user.id)
    if row.exists(!_.enabled) then Left(AccountDisabled) else Right(row)

  val AccountDisabled: (StatusCode, ErrorResponse) =
    StatusCode.Forbidden -> ErrorResponse("account_disabled", "this account is disabled")
