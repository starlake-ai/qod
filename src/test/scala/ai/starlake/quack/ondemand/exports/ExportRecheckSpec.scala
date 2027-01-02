package ai.starlake.quack.ondemand.exports

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.collection.mutable

class ExportRecheckSpec extends AnyFlatSpec with Matchers:

  private val d = ExportDestination(
    "d" * 32,
    "acme",
    "finance",
    "s3://exports/finance/",
    None,
    None,
    None,
    "AKIA",
    "s",
    None,
    900,
    false,
    0L,
    10L,
    None
  )

  private def recheck(
      session: Boolean = true,
      pat: Option[Boolean] = Some(true),
      grant: Boolean = true,
      owner: Boolean = true,
      destination: Option[ExportDestination] = Some(d)
  ) = new ExportRecheck(
    sessionLive = _ => session,
    patLive = _ => pat,
    grantLive = _ => grant,
    ownerEnabled = _ => owner,
    destinationNow = _ => destination
  )

  private def subject(c: ExportCredential, admitted: Boolean = true) =
    ExportRecheck.Subject(c, "u-alice", d, () => admitted)

  private def code(r: Either[ExportOutcome, Unit]) = r.left.toOption.flatMap(_.errorCode)

  private val GrantId = "oag-" + "a" * 32

  /** A recheck whose readers record each call, with what it was asked, in order. Each answers as
    * given, except the one `throws` names, which throws.
    */
  private final class Recorded(
      session: Boolean = true,
      pat: Option[Boolean] = Some(true),
      grant: Boolean = true,
      owner: Boolean = true,
      admitted: Boolean = true,
      destination: Option[ExportDestination] = Some(d),
      taken: ExportDestination = d,
      throws: Option[String] = None,
      failure: () => Throwable = () => new RuntimeException("down")
  ):
    val calls: mutable.ListBuffer[String] = mutable.ListBuffer.empty

    private def read[A](name: String, asked: String, answer: A): A =
      calls += s"$name($asked)"
      if throws.contains(name) then throw failure() else answer

    val recheck = new ExportRecheck(
      sessionLive = t => read("session", t, session),
      patLive = id => read("pat", id, pat),
      grantLive = id => read("grant", id, grant),
      ownerEnabled = id => read("owner", id, owner),
      destinationNow = id => read("destination", id, destination)
    )

    def check(c: ExportCredential): Either[ExportOutcome, Unit] =
      recheck.check(ExportRecheck.Subject(c, "u-alice", taken, () => read("pool", "", admitted)))

  "check" should "pass when everything still holds" in {
    recheck().check(subject(ExportCredential.Pat("pat-1"))) shouldBe Right(())
    recheck().check(subject(ExportCredential.Session("jwt"))) shouldBe Right(())
    recheck().check(subject(ExportCredential.OAuthGrant("oag-1"))) shouldBe Right(())
  }

  it should "fail when the credential ended" in {
    code(recheck(session = false).check(subject(ExportCredential.Session("jwt")))) shouldBe
      Some("credential_ended")
    code(recheck(pat = Some(false)).check(subject(ExportCredential.Pat("pat-1")))) shouldBe
      Some("credential_ended")
    code(recheck(grant = false).check(subject(ExportCredential.OAuthGrant("oag-1")))) shouldBe
      Some("credential_ended")
  }

  it should "fail closed when a read cannot answer" in {
    code(recheck(pat = None).check(subject(ExportCredential.Pat("pat-1")))) shouldBe
      Some("check_unavailable")
    val throwing = new ExportRecheck(
      _ => throw new RuntimeException("down"),
      _ => Some(true),
      _ => true,
      _ => true,
      _ => Some(d)
    )
    code(throwing.check(subject(ExportCredential.Session("jwt")))) shouldBe Some(
      "check_unavailable"
    )
  }

  it should "fail when the account, the pool or the destination changed" in {
    code(recheck(owner = false).check(subject(ExportCredential.Pat("p")))) shouldBe
      Some("account_disabled")
    code(recheck().check(subject(ExportCredential.Pat("p"), admitted = false))) shouldBe
      Some("pool_access_lost")
    code(recheck(destination = None).check(subject(ExportCredential.Pat("p")))) shouldBe
      Some("destination_changed")
    code(
      recheck(destination = Some(d.copy(updatedAt = 11L))).check(subject(ExportCredential.Pat("p")))
    ) shouldBe
      Some("destination_changed")
  }

  it should "read the credential, the owner, the pool and the destination, in that order" in {
    val bySession = new Recorded()
    bySession.check(ExportCredential.Session("jwt")) shouldBe Right(())
    bySession.calls.toList shouldBe
      List("session(jwt)", "owner(u-alice)", "pool()", s"destination(${d.id})")
    val byPat = new Recorded()
    byPat.check(ExportCredential.Pat("pat-1")) shouldBe Right(())
    byPat.calls.toList shouldBe
      List("pat(pat-1)", "owner(u-alice)", "pool()", s"destination(${d.id})")
    val byGrant = new Recorded()
    byGrant.check(ExportCredential.OAuthGrant(GrantId)) shouldBe Right(())
    byGrant.calls.toList shouldBe
      List(s"grant($GrantId)", "owner(u-alice)", "pool()", s"destination(${d.id})")
  }

  it should "read nothing past the first answer that settles the outcome" in {
    val ended = new Recorded(session = false)
    code(ended.check(ExportCredential.Session("jwt"))) shouldBe Some("credential_ended")
    ended.calls.toList shouldBe List("session(jwt)")

    val unreadPat = new Recorded(pat = None)
    code(unreadPat.check(ExportCredential.Pat("pat-1"))) shouldBe Some("check_unavailable")
    unreadPat.calls.toList shouldBe List("pat(pat-1)")

    val stoppedPat = new Recorded(pat = Some(false))
    code(stoppedPat.check(ExportCredential.Pat("pat-1"))) shouldBe Some("credential_ended")
    stoppedPat.calls.toList shouldBe List("pat(pat-1)")

    val revokedGrant = new Recorded(grant = false)
    code(revokedGrant.check(ExportCredential.OAuthGrant(GrantId))) shouldBe
      Some("credential_ended")
    revokedGrant.calls.toList shouldBe List(s"grant($GrantId)")

    val disabled = new Recorded(owner = false)
    code(disabled.check(ExportCredential.Pat("pat-1"))) shouldBe Some("account_disabled")
    disabled.calls.toList shouldBe List("pat(pat-1)", "owner(u-alice)")

    val refused = new Recorded(admitted = false)
    code(refused.check(ExportCredential.Pat("pat-1"))) shouldBe Some("pool_access_lost")
    refused.calls.toList shouldBe List("pat(pat-1)", "owner(u-alice)", "pool()")

    val removed = new Recorded(destination = None)
    code(removed.check(ExportCredential.Pat("pat-1"))) shouldBe Some("destination_changed")
    removed.calls.toList shouldBe
      List("pat(pat-1)", "owner(u-alice)", "pool()", s"destination(${d.id})")
  }

  it should "answer check_unavailable when the session read throws" in {
    val r = new Recorded(throws = Some("session"))
    code(r.check(ExportCredential.Session("jwt"))) shouldBe Some("check_unavailable")
    r.calls.toList shouldBe List("session(jwt)")
  }

  it should "answer check_unavailable when the token read throws" in {
    val r = new Recorded(throws = Some("pat"))
    code(r.check(ExportCredential.Pat("pat-1"))) shouldBe Some("check_unavailable")
    r.calls.toList shouldBe List("pat(pat-1)")
  }

  it should "answer check_unavailable when the grant read throws" in {
    val r = new Recorded(throws = Some("grant"))
    code(r.check(ExportCredential.OAuthGrant(GrantId))) shouldBe Some("check_unavailable")
    r.calls.toList shouldBe List(s"grant($GrantId)")
  }

  it should "answer check_unavailable when the owner read throws" in {
    val r = new Recorded(throws = Some("owner"))
    code(r.check(ExportCredential.Pat("pat-1"))) shouldBe Some("check_unavailable")
    r.calls.toList shouldBe List("pat(pat-1)", "owner(u-alice)")
  }

  it should "answer check_unavailable when the pool decision throws" in {
    val r = new Recorded(throws = Some("pool"))
    code(r.check(ExportCredential.Pat("pat-1"))) shouldBe Some("check_unavailable")
    r.calls.toList shouldBe List("pat(pat-1)", "owner(u-alice)", "pool()")
  }

  it should "answer check_unavailable when the destination read throws" in {
    val r = new Recorded(throws = Some("destination"))
    code(r.check(ExportCredential.Pat("pat-1"))) shouldBe Some("check_unavailable")
    r.calls.toList shouldBe
      List("pat(pat-1)", "owner(u-alice)", "pool()", s"destination(${d.id})")
  }

  it should "let an interrupt through rather than answer" in {
    val r = new Recorded(throws = Some("owner"), failure = () => new InterruptedException("stop"))
    an[InterruptedException] should be thrownBy r.check(ExportCredential.Pat("pat-1"))
    r.calls.toList shouldBe List("pat(pat-1)", "owner(u-alice)")
  }

  it should "pass a destination read again with the same id and the same update time" in {
    val r = new Recorded(destination = Some(d.copy()))
    r.check(ExportCredential.Pat("pat-1")) shouldBe Right(())
  }

  it should "fail when the destination's keys were rotated under the same id" in {
    val rotated =
      d.copy(accessKeyId = "AKIANEW", secretAccessKey = "s2", updatedAt = d.updatedAt + 1)
    code(new Recorded(destination = Some(rotated)).check(ExportCredential.Pat("pat-1"))) shouldBe
      Some("destination_changed")
    val earlier = d.copy(updatedAt = d.updatedAt - 1)
    code(new Recorded(destination = Some(earlier)).check(ExportCredential.Pat("pat-1"))) shouldBe
      Some("destination_changed")
  }

  it should "fail when the destination was removed" in {
    val r = new Recorded(destination = None)
    code(r.check(ExportCredential.Pat("pat-1"))) shouldBe Some("destination_changed")
  }

  it should "fail when the destination was created again under its name" in {
    val again = d.copy(id = "e" * 32)
    again.name shouldBe d.name
    again.updatedAt shouldBe d.updatedAt
    code(new Recorded(destination = Some(again)).check(ExportCredential.Pat("pat-1"))) shouldBe
      Some("destination_changed")
  }

  it should "name no token, key or bucket in any outcome" in {
    val token  = "eyJsessiontokenvalue"
    val keyId  = "AKIAEXPORTKEYID"
    val secret = "wJalrExportSecretValue"
    val bucket = "acme-exports-bucket"
    val taken  = d.copy(
      location = s"s3://$bucket/finance/",
      accessKeyId = keyId,
      secretAccessKey = secret
    )
    def failing     = () => new RuntimeException(s"$token $keyId $secret $bucket")
    val credentials = List(
      ExportCredential.Session(token),
      ExportCredential.Pat("pat-1"),
      ExportCredential.OAuthGrant(GrantId)
    )
    val ended = List(
      new Recorded(session = false, taken = taken),
      new Recorded(pat = Some(false), taken = taken),
      new Recorded(pat = None, taken = taken),
      new Recorded(grant = false, taken = taken),
      new Recorded(owner = false, taken = taken),
      new Recorded(admitted = false, taken = taken),
      new Recorded(destination = None, taken = taken),
      new Recorded(destination = Some(taken.copy(updatedAt = 99L)), taken = taken)
    )
    val thrown = List("session", "pat", "grant", "owner", "pool", "destination").map(n =>
      new Recorded(throws = Some(n), taken = taken, failure = failing)
    )
    val outcomes = for
      r <- ended ++ thrown
      c <- credentials
      o <- r.check(c).left.toOption
    yield o
    outcomes.map(_.errorCode.get).toSet shouldBe Set(
      "credential_ended",
      "check_unavailable",
      "account_disabled",
      "pool_access_lost",
      "destination_changed"
    )
    outcomes.foreach { o =>
      val shown = o.toString
      List("token" -> token, "key id" -> keyId, "secret" -> secret, "bucket" -> bucket).foreach {
        case (what, v) =>
          val named = shown.contains(v)
          withClue(s"${o.errorCode.getOrElse("")} names the $what: ")(named shouldBe false)
      }
    }
  }

  "ExportCredential" should "never print a session token and tell grants from tokens" in {
    ExportCredential.Session("eyJsecret").toString should not include "eyJsecret"
    ExportCredential.ofTokenId("oag-" + "a" * 32) shouldBe ExportCredential.OAuthGrant(
      "oag-" + "a" * 32
    )
    ExportCredential.ofTokenId("pat-1") shouldBe ExportCredential.Pat("pat-1")
  }

  it should "keep a session token out of any value that prints it" in {
    val c: ExportCredential = ExportCredential.Session("eyJsecret")
    s"$c" should not include "eyJsecret"
    (c, "u-alice").toString should not include "eyJsecret"
    List(c).toString should not include "eyJsecret"
    ExportRecheck.Subject(c, "u-alice", d, () => true).toString should not include "eyJsecret"
  }

  it should "read only a grant id's exact shape as a grant" in {
    ExportCredential.ofTokenId("oag-" + "A" * 32) shouldBe ExportCredential.Pat("oag-" + "A" * 32)
    ExportCredential.ofTokenId("oag-" + "a" * 31) shouldBe ExportCredential.Pat("oag-" + "a" * 31)
    ExportCredential.ofTokenId("pat-" + "a" * 32) shouldBe ExportCredential.Pat("pat-" + "a" * 32)
  }
