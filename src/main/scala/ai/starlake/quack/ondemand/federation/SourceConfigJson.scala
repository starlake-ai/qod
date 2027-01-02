package ai.starlake.quack.ondemand.federation

import io.circe.{parser, Decoder, DecodingFailure, ParsingFailure}
import org.typelevel.jawn.ParseException

/** Reads the `config` of a typed federated source.
  *
  * A failure says where and what was expected, never what the text holds: it reaches the manager's
  * log, and circe's own messages quote it. The text can hold a password, written as a bare value
  * where a `{{secret.NAME}}` placeholder belongs.
  */
private[federation] object SourceConfigJson:

  def decode[A: Decoder](config: String): Either[String, A] =
    parser.decode[A](config).left.map {
      case ParsingFailure(_, e: ParseException) =>
        s"not valid JSON at line ${e.line}, column ${e.col}"
      case _: ParsingFailure  => "not valid JSON"
      case d: DecodingFailure =>
        val reason = d.reason match
          case DecodingFailure.Reason.WrongTypeExpectation(expected, _) => s"expected $expected"
          case DecodingFailure.Reason.MissingField                      => "missing field"
          case DecodingFailure.Reason.CustomReason(message)             => message
        d.pathToRootString.filter(_.nonEmpty).fold(reason)(at => s"$at: $reason")
    }
