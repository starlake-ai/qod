package ai.starlake.quack.split

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class CuttingSpec extends AnyFlatSpec with Matchers:

  private def b(v: Int): Bound = Bound(BigDecimal(v), v.toString)

  /** Files of 100 bytes, each holding values in [lo, hi]. */
  private def spans(ranges: (Int, Int)*): List[FileSpan] =
    ranges.toList.zipWithIndex.map { case ((lo, hi), i) =>
      FileSpan(i, 100, Some(b(lo)), Some(b(hi)))
    }

  private val Disjoint = spans((0, 99), (100, 199), (200, 299), (300, 399))

  "Cutting.cut" should "cut disjoint files into equal shares at their least values" in {
    Cutting.cut(Disjoint, 4).map(_.text) shouldBe Vector("100", "200", "300")
    Cutting.cut(Disjoint, 2).map(_.text) shouldBe Vector("200")
  }

  it should "cut nothing when every file starts at the same value" in {
    Cutting.cut(spans((1, 50), (1, 50), (1, 50)), 3) shouldBe Vector.empty
  }

  it should "leave out files whose values are unknown" in {
    val unknown = FileSpan(9, 1000, None, None)
    Cutting.cut(unknown :: Disjoint, 4).map(_.text) shouldBe Vector("100", "200", "300")
  }

  "Cutting.ranges" should "open both ends and put the NULLs in the first range" in {
    Cutting.ranges(Vector(b(100), b(200))) shouldBe Vector(
      CutRange(None, Some(b(100)), nulls = true),
      CutRange(Some(b(100)), Some(b(200)), nulls = false),
      CutRange(Some(b(200)), None, nulls = false)
    )
  }

  "Cutting.score" should "be 1/N for disjoint files and cut well" in {
    val bounds = Cutting.cut(Disjoint, 4)
    Cutting.score(Disjoint, bounds) shouldBe 0.25
    Cutting.cutsWell(0.25, 4, 1.5) shouldBe true
  }

  it should "be 0.5 when a column halves a table's files, which cuts well at N = 2" in {
    val bounds = Cutting.cut(Disjoint, 2)
    Cutting.score(Disjoint, bounds) shouldBe 0.5
    Cutting.cutsWell(0.5, 2, 1.5) shouldBe true
  }

  it should "be far above 1/N when every file spans almost every range, which never cuts well" in {
    val wide   = spans((0, 1000), (1, 999), (2, 998), (3, 997))
    val bounds = Cutting.cut(wide, 4)
    bounds.map(_.text) shouldBe Vector("1", "2", "3")
    Cutting.score(wide, bounds) shouldBe 0.625
    Cutting.cutsWell(0.625, 4, 1.5) shouldBe false
  }

  it should "count a file with unknown values in every range" in {
    val unknown = FileSpan(9, 100, None, None)
    Cutting.score(unknown :: Disjoint, Cutting.cut(Disjoint, 4)) shouldBe 0.4 +- 1e-9
  }

  "CutRange.touches" should "hold lo <= x < hi" in {
    val r = CutRange(Some(b(100)), Some(b(200)), nulls = false)
    r.touches(FileSpan(0, 1, Some(b(0)), Some(b(99)))) shouldBe false
    r.touches(FileSpan(0, 1, Some(b(0)), Some(b(100)))) shouldBe true
    r.touches(FileSpan(0, 1, Some(b(199)), Some(b(300)))) shouldBe true
    r.touches(FileSpan(0, 1, Some(b(200)), Some(b(300)))) shouldBe false
  }

  "Cutting.bytesIn" should "add the files a range touches" in {
    Cutting.bytesIn(Disjoint, CutRange(Some(b(100)), Some(b(300)), nulls = false)) shouldBe 200L
  }

  "FileSpan.of" should "read exact statistics and leave the rest unknown" in {
    val t     = SplitType.of("int64").get
    val files = List(DataFileInfo(1, 10, 5), DataFileInfo(2, 20, 5), DataFileInfo(3, 30, 5))
    val stats = List(
      FileStat(1, Some("0"), Some("9"), exact = true),
      FileStat(2, Some("10"), Some("19"), exact = false)
    )
    val out = FileSpan.of(files, stats, t)
    out.map(_.known) shouldBe List(true, false, false)
    out.head.lo shouldBe Some(Bound(BigDecimal(0), "0"))
    out.map(_.sizeBytes) shouldBe List(10L, 20L, 30L)
  }
