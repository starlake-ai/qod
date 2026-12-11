package ai.starlake.quack.split.engine

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class TaskReportsSpec extends AnyFlatSpec with Matchers:

  private val text =
    """[{"stage":1,"task":0,"report":{"ops":[
      |{"kind":"send","physical":"INOUT_FUNCTION","children":1,"rows":2,"streamed":true},
      |{"kind":"aggregate","physical":"HASH_GROUP_BY","children":1,"rows":7,"groups":1,"sets":1},
      |{"kind":"get","physical":"TABLE_SCAN","children":0,"rows":5000,"table":"lake.main.t",
      | "columns":["g"],"filteredBy":-1}]}},
      |{"stage":1,"task":1,"unreported":"mismatch"}]""".stripMargin

  "a close answer's reports" should "read every entry" in {
    val entries = TaskReports.parse(text).toOption.get
    entries should have size 2
    val TaskEntry.Reported(r) = entries.head: @unchecked
    (r.stage, r.task, r.ops.map(_.kind)) shouldBe (1, 0, Vector("send", "aggregate", "get"))
    r.ops(1).groups shouldBe Some(1)
    r.ops(2).table shouldBe Some("lake.main.t")
    r.ops(0).streamed shouldBe true
    entries(1) shouldBe TaskEntry.Unreported(1, 1, "mismatch")
  }

  it should "read a filteredBy of -1 as none and leave absent members at their defaults" in {
    val TaskEntry.Reported(r) = TaskReports.parse(text).toOption.get.head: @unchecked
    r.ops(2).filteredBy shouldBe None
    r.ops(2).columns shouldBe List("g")
    r.ops(2).filtered shouldBe Nil
    r.ops(1).streamed shouldBe false
    r.ops(1).early shouldBe false
    r.ops(0).join shouldBe None
  }

  it should "refuse text past its bound, unreadable text, and a report past its operators" in {
    TaskReports.parse("x" * (TaskReports.MaxTextBytes + 1)) shouldBe Left("too_large")
    // Under the bound in characters, past it in UTF-8 bytes (two per character).
    TaskReports.parse("\u00e9" * (TaskReports.MaxTextBytes / 2 + 1)) shouldBe Left("too_large")
    TaskReports.parse("{") shouldBe Left("unreadable")
    // A root over `leaves` leaves is a tree at any width, so only the operator bound refuses one.
    def op(children: Int) =
      s"""{"kind":"pass","physical":"PROJECTION","children":$children,"rows":1}"""
    def wide(leaves: Int) =
      val ops = (op(leaves) +: Vector.fill(leaves)(op(0))).mkString(",")
      s"""[{"stage":0,"task":0,"report":{"ops":[$ops]}}]"""
    def wideOps(leaves: Int) =
      ReportedOp("pass", "PROJECTION", leaves, 1) +:
        Vector.fill(leaves)(ReportedOp("pass", "PROJECTION", 0, 1))
    TaskReports.tree(wideOps(TaskReports.MaxOps)).isDefined shouldBe true
    TaskReports.parse(wide(TaskReports.MaxOps - 1)).map(_.size) shouldBe Right(1)
    TaskReports.parse(wide(TaskReports.MaxOps)).map(_.size) shouldBe Left("unreadable")
  }

  it should "refuse a count or an index below what the node writes, keeping its -1 sentinels" in {
    // The other entry is well formed: one bad member makes the whole text unreadable.
    def report(members: String) =
      s"""[{"stage":0,"task":0,"report":{"ops":[{"kind":"limit","physical":"LIMIT",$members}]}},
         |{"stage":0,"task":1,"unreported":"mismatch"}]""".stripMargin
    val refused = List(
      """"children":0,"rows":-1""",
      """"children":-1,"rows":1""",
      """"children":0,"rows":1,"limit":-2""",
      """"children":0,"rows":1,"offset":-2""",
      """"children":0,"rows":1,"groups":-1""",
      """"children":0,"rows":1,"sets":-1""",
      """"children":0,"rows":1,"exchange":-1"""
    )
    refused.filterNot(members =>
      TaskReports.parse(report(members)) == Left("unreadable")
    ) shouldBe Nil
    // A limit or offset that is not constant is written -1; a count of 0 is a count.
    val read = TaskReports.parse(
      report(""""children":0,"rows":0,"limit":-1,"offset":-1,"groups":0,"sets":0,"exchange":0""")
    )
    val TaskEntry.Reported(r) = read.toOption.get.head: @unchecked
    r.ops.head shouldBe ReportedOp(
      "limit",
      "LIMIT",
      0,
      0,
      exchange = Some(0),
      groups = Some(0),
      sets = Some(0),
      limit = Some(-1L),
      offset = Some(-1L)
    )
  }

  it should "refuse a filteredBy below -1 and read 0 as the operator it names" in {
    def report(filteredBy: Int) =
      s"""[{"stage":0,"task":0,"report":{"ops":[
         |{"kind":"get","physical":"TABLE_SCAN","children":0,"rows":1,
         | "filteredBy":$filteredBy}]}}]""".stripMargin
    TaskReports.parse(report(-2)) shouldBe Left("unreadable")
    def filteredBy(text: String) =
      TaskReports.parse(text).toOption.get.collect { case TaskEntry.Reported(r) =>
        r.ops.head.filteredBy
      }
    filteredBy(report(-1)) shouldBe List(None)
    filteredBy(report(0)) shouldBe List(Some(0))
  }

  it should "read a scan's terms as the facts write a get's filters, on any operator" in {
    def report(members: String) =
      s"""[{"stage":0,"task":0,"report":{"ops":[
         |{"kind":"filter","physical":"FILTER","children":1,"rows":1$members},
         |{"kind":"get","physical":"TABLE_SCAN","children":0,"rows":2,"table":"l.main.d",
         | "terms":[{"column":"k","op":"<=","type":"BIGINT","value":"999"},
         |  {"column":"s","op":"in","type":"VARCHAR","values":["a","b"]}]}]}}]""".stripMargin
    val TaskEntry.Reported(r) = TaskReports.parse(report("")).toOption.get.head: @unchecked
    r.ops(0).terms shouldBe Nil
    r.ops(1).terms shouldBe List(
      GetFilter("k", "<=", "BIGINT", List("999")),
      GetFilter("s", "in", "VARCHAR", List("a", "b"))
    )
    val onFilter = TaskReports.parse(
      report(""","terms":[{"column":"k","op":">=","type":"INTEGER","value":"-3"}]""")
    )
    val TaskEntry.Reported(f) = onFilter.toOption.get.head: @unchecked
    f.ops(0).terms shouldBe List(GetFilter("k", ">=", "INTEGER", List("-3")))
    // What the fixture writes reads back as it was.
    val written = TaskReportFixture.json(List(TaskEntry.Reported(r)))
    TaskReports.parse(written) shouldBe Right(List(TaskEntry.Reported(r)))
  }

  it should "read the conjuncts an operator could not write as terms, absent as none" in {
    val id                        = "7127b2aee1d14aa0df93bf903c6bbe7b"
    def report(unwritten: String) =
      s"""[{"stage":0,"task":0,"report":{"ops":[
         |{"kind":"filter","physical":"FILTER","children":1,"rows":1$unwritten},
         |{"kind":"get","physical":"TABLE_SCAN","children":0,"rows":2,"unwritten":[
         |{"columns":["x"],"id":"$id","kind":"COMPARE_BETWEEN"}]}]}}]""".stripMargin
    val TaskEntry.Reported(r) = TaskReports.parse(report("")).toOption.get.head: @unchecked
    r.ops.map(_.unwritten) shouldBe
      Vector(Nil, List(Unwritten(id, "COMPARE_BETWEEN", List("x"))))
    val unnamed = s""","unwritten":[{"columns":["?"],"id":"$id","kind":"COMPARE_EQUAL"}]"""
    val TaskEntry.Reported(one) = TaskReports.parse(report(unnamed)).toOption.get.head: @unchecked
    one.ops(0).unwritten shouldBe List(Unwritten(id, "COMPARE_EQUAL", List("?")))
    val shut =
      s""","unwritten":[{"columns":["?"],"id":"$id","kind":"COMPARE_EQUAL","opaque":true}]"""
    val TaskEntry.Reported(opaque) = TaskReports.parse(report(shut)).toOption.get.head: @unchecked
    opaque.ops(0).unwritten shouldBe List(Unwritten(id, "COMPARE_EQUAL", List("?"), opaque = true))
    List(
      "null",
      "3",
      s"""[{"columns":[],"id":"${id.toUpperCase}","kind":"COMPARE_EQUAL"}]""",
      s"""[{"columns":[],"id":"${id}0","kind":"COMPARE_EQUAL"}]""",
      s"""[{"columns":[],"id":"$id","kind":"equal"}]""",
      s"""[{"columns":[1],"id":"$id","kind":"COMPARE_EQUAL"}]""",
      s"""[{"id":"$id","kind":"COMPARE_EQUAL"}]""",
      s"""[{"columns":[],"id":"$id","kind":"COMPARE_EQUAL","opaque":null}]""",
      s"""[{"columns":[],"id":"$id","kind":"COMPARE_EQUAL","opaque":"true"}]"""
    ).foreach(bad =>
      withClue(bad)(TaskReports.parse(report(s""","unwritten":$bad""")) shouldBe Left("unreadable"))
    )
    List(one, opaque).foreach(r =>
      TaskReports.parse(TaskReportFixture.json(List(TaskEntry.Reported(r)))) shouldBe
        Right(List(TaskEntry.Reported(r)))
    )
  }

  it should "refuse a malformed term, or an operator no conjunct is written with" in {
    def report(term: String) =
      s"""[{"stage":0,"task":0,"report":{"ops":[
         |{"kind":"get","physical":"TABLE_SCAN","children":0,"rows":2,"terms":[$term]}]}},
         |{"stage":0,"task":1,"unreported":"mismatch"}]""".stripMargin
    val refused = List(
      """{"column":"k","op":"<=","type":"BIGINT"}""",
      """{"column":"k","op":"<=","value":"1"}""",
      """{"op":"<=","type":"BIGINT","value":"1"}""",
      """{"column":"k","op":"<=","type":"BIGINT","value":1}""",
      """{"column":"k","op":"in","type":"BIGINT","value":"1"}""",
      """{"column":"k","op":"in","type":"BIGINT","values":[]}""",
      """{"column":"k","op":"<>","type":"BIGINT","value":"1"}""",
      """{"column":"k","op":"like","type":"VARCHAR","value":"a%"}""",
      """"k <= 1""""
    )
    refused.filterNot(term => TaskReports.parse(report(term)) == Left("unreadable")) shouldBe Nil
    TaskReports
      .parse(report("""{"column":"k","op":"=","type":"BIGINT","value":"1"}"""))
      .map(_.size) shouldBe Right(2)
    val notAList =
      """[{"stage":0,"task":0,"report":{"ops":[
        |{"kind":"get","physical":"TABLE_SCAN","children":0,"rows":2,"terms":{}}]}}]""".stripMargin
    TaskReports.parse(notAList) shouldBe Left("unreadable")
  }

  it should "refuse text nested past the facts' bound without parsing it" in {
    val deep = "[" * (PlanFacts.MaxNesting + 1) + "]" * (PlanFacts.MaxNesting + 1)
    TaskReports.parse(deep) shouldBe Left("unreadable")
  }

  it should "refuse a report whose child counts make no tree" in {
    val broken =
      """[{"stage":0,"task":0,"report":{"ops":[
        |{"kind":"pass","physical":"PROJECTION","children":2,"rows":1},
        |{"kind":"pass","physical":"PROJECTION","children":0,"rows":1}]}}]""".stripMargin
    TaskReports.parse(broken) shouldBe Left("unreadable")
  }

  it should "answer only fixed words, never the text it refuses" in {
    val secret   = "s3://some-bucket/path"
    val refusals = List(
      TaskReports.parse(secret)                                                 -> "unreadable",
      TaskReports.parse(s"""[{"stage":"$secret","task":0,"unreported":"x"}]""") -> "unreadable",
      TaskReports.parse(secret + " " * TaskReports.MaxTextBytes)                -> "too_large"
    )
    refusals.foreach((refusal, word) => refusal shouldBe Left(word))
  }

  "a report's tree" should "follow its pre-order child counts, and refuse counts that make none" in {
    def op(children: Int) = ReportedOp("pass", "PROJECTION", children, 1)
    TaskReports.tree(Vector(op(2), op(1), op(0), op(0))) shouldBe
      Some(Vector(List(1, 3), List(2), Nil, Nil))
    TaskReports.tree(Vector(op(2), op(0))) shouldBe None
    TaskReports.tree(Vector(op(0), op(0))) shouldBe None
  }

  it should "hold at most MaxDepth levels and refuse a negative count or no operator" in {
    def op(children: Int)  = ReportedOp("pass", "PROJECTION", children, 1)
    def chain(levels: Int) = Vector.fill(levels - 1)(op(1)) :+ op(0)
    TaskReports.tree(chain(TaskReports.MaxDepth)).map(_.size) shouldBe Some(TaskReports.MaxDepth)
    TaskReports.tree(chain(TaskReports.MaxDepth + 1)) shouldBe None
    TaskReports.tree(Vector(op(-1))) shouldBe None
    TaskReports.tree(Vector.empty) shouldBe None
  }

  it should "collect a wide fan-out without copying a root's children once per child" in {
    // `tree` takes any number of operators; at this width, copying a root's children list once per
    // child takes about a minute, where one pass takes milliseconds. The bound leaves a loaded
    // host room and still fails that copy.
    def op(children: Int) = ReportedOp("pass", "PROJECTION", children, 1)
    val leaves            = 200000
    val start             = System.nanoTime()
    val kids              = TaskReports.tree(op(leaves) +: Vector.fill(leaves)(op(0)))
    val seconds           = (System.nanoTime() - start) / 1e9
    kids.map(_.head) shouldBe Some((1 to leaves).toList)
    kids.map(_.tail.forall(_.isEmpty)) shouldBe Some(true)
    seconds should be < 30.0
  }
