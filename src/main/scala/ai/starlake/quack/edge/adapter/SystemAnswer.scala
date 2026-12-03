package ai.starlake.quack.edge.adapter

/** What one statement of the manager's own answered ([[QuackHttpAdapter.systemCell]], plan E: the
  * writer's call, the partial-row check, a drop): the first cell of its one row (None for no row),
  * the node's refusal or error with its text, which the caller labels and never shows or logs, any
  * other failure, or no answer within its bound.
  */
enum SystemAnswer:
  case Answered(cell: Option[String])
  case Refused(message: String)
  case Failed
  case TimedOut
