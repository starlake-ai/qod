package ai.starlake.quack.ondemand.catalog

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Path}

class CatalogCommentsSpec extends AnyFlatSpec with Matchers:

  "cut" should "leave no comment and a short one as they are" in {
    CatalogComments.cut(None) shouldBe (None, false)
    CatalogComments.cut(Some("the orders")) shouldBe (Some("the orders"), false)
    CatalogComments.cut(Some("x" * 4096)) shouldBe (Some("x" * 4096), false)
  }

  it should "cut a longer one at 4096 code points and say so" in {
    CatalogComments.cut(Some("x" * 5000)) shouldBe (Some("x" * 4096), true)
  }

  it should "count code points, never splitting a surrogate pair" in {
    val clef        = "\uD834\uDD1E" // U+1D11E, two UTF-16 units
    val (out, flag) = CatalogComments.cut(Some(clef * 4097))
    flag shouldBe true
    out shouldBe Some(clef * 4096)
  }

  // The reader's own answer is cut either way, so only its queries show that no comment is loaded
  // whole.
  "the catalog queries" should "select no comment whole" in {
    val reader = Files.readString(
      Path.of("src/main/scala/ai/starlake/quack/ondemand/catalog/DuckLakeCatalogReader.scala")
    )
    val selects = "SELECT (.*) FROM (?:ducklake_tag|ducklake_column_tag) ".r
      .findAllMatchIn(reader)
      .map(_.group(1))
      .toList
    selects should have size 3
    selects.foreach(_ should startWith("${CatalogComments.selected("))
  }
