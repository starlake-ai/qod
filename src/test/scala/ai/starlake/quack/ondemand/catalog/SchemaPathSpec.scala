package ai.starlake.quack.ondemand.catalog

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class SchemaPathSpec extends AnyFlatSpec with Matchers:

  private val spelled = List(
    List("main")            -> "main",
    List("a", "main")       -> "a.main",
    List("a.main")          -> "\"a.main\"",
    List("x", "y.z")        -> "x.\"y.z\"",
    List("x", "y", "z")     -> "x.y.z",
    List("say \"hi\"")      -> "\"say \"\"hi\"\"\"",
    List("with space", "É") -> "with space.É"
  )

  "render" should "write one distinct string per path, quoting a dot or a quote" in
    spelled.foreach((segments, text) => SchemaPath(segments).render shouldBe text)

  "parse" should "read back what render writes" in
    spelled.foreach((segments, text) => SchemaPath.parse(text) shouldBe Some(SchemaPath(segments)))

  it should "read a segment quoted without need as the plain one" in {
    SchemaPath.parse("\"a\".\"main\"") shouldBe Some(SchemaPath(List("a", "main")))
  }

  it should "refuse an empty segment, an open quote and a quote inside a bare segment" in
    List("", ".", "a.", ".a", "a..b", "\"a", "\"a\"b", "a\"b", "\"\"", "a.\"\"").foreach(s =>
      withClue(s"[$s] ")(SchemaPath.parse(s) shouldBe None)
    )

  "topLevel" should "name a top-level schema only" in {
    SchemaPath.parse("\"a.main\"").flatMap(_.topLevel) shouldBe Some("a.main")
    SchemaPath.parse("a.main").flatMap(_.topLevel) shouldBe None
  }
