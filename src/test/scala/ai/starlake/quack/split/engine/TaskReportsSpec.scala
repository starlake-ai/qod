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

  it should "read a negative filteredBy as none and leave absent members at their defaults" in {
    val TaskEntry.Reported(r) = TaskReports.parse(text).toOption.get.head: @unchecked
    r.ops(2).filteredBy shouldBe None
    r.ops(2).columns shouldBe List("g")
    r.ops(2).filtered shouldBe Nil
    r.ops(1).streamed shouldBe false
    r.ops(1).early shouldBe false
    r.ops(0).join shouldBe None
  }

  it should "refuse text past its bound, unreadable text, and a report past its operators" in {
    TaskReports.parse("x" * (TaskReports.MaxTextBytes + 1)).isLeft shouldBe true
    TaskReports.parse("{").isLeft shouldBe true
    val many = (0 until TaskReports.MaxOps + 1)
      .map(_ => """{"kind":"pass","physical":"PROJECTION","children":0,"rows":1}""")
      .mkString(",")
    TaskReports.parse(s"""[{"stage":0,"task":0,"report":{"ops":[$many]}}]""").isLeft shouldBe true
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
      TaskReports.parse(secret),
      TaskReports.parse(s"""[{"stage":"$secret","task":0,"unreported":"x"}]"""),
      TaskReports.parse(secret + " " * TaskReports.MaxTextBytes)
    )
    refusals.foreach { r =>
      r.isLeft shouldBe true
      Set("too_large", "unreadable") should contain(r.swap.toOption.get)
    }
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
