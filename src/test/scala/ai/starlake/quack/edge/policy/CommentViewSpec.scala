package ai.starlake.quack.edge.policy

import ai.starlake.quack.ondemand.state.RoleColumnPolicy
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class CommentViewSpec extends AnyFlatSpec with Matchers:

  private def policy(
      catalog: String,
      schema: String,
      table: String,
      column: String,
      action: String = "mask"
  ) =
    RoleColumnPolicy("rcp-1", "r-1", catalog, schema, table, column, action, Some("'***'"))

  "forMember" should "read nothing in an OPA tenant, whatever the policies" in {
    CommentView.forMember(Nil, opaTenant = true) shouldBe CommentView.HideAll
    CommentView.forMember(List(policy("*", "s", "t", "c")), opaTenant = true) shouldBe
      CommentView.HideAll
  }

  it should "read everything without a column policy, and all but the covered ones with one" in {
    CommentView.forMember(Nil, opaTenant = false) shouldBe CommentView.ShowAll
    val ps = List(policy("*", "s", "t", "c"))
    CommentView.forMember(ps, opaTenant = false) shouldBe CommentView.HideUnder(ps)
  }

  "hidesColumn" should "match a deny and a mask alike, with wildcards and ASCII folding" in {
    val view = CommentView.HideUnder(
      List(policy("*", "Sales", "orders", "Email"), policy("lake", "*", "*", "ssn", "deny"))
    )
    view.hidesColumn("lake", "sales", "ORDERS", "email") shouldBe true
    view.hidesColumn("other", "sales", "orders", "email") shouldBe true
    view.hidesColumn("lake", "sales", "orders", "note") shouldBe false
    view.hidesColumn("lake", "hr", "people", "SSN") shouldBe true
    view.hidesColumn("other", "hr", "people", "ssn") shouldBe false
  }

  it should "fold ASCII letters only, as DuckDB binds names" in {
    val view = CommentView.HideUnder(List(policy("*", "s", "Clés", "c")))
    view.hidesColumn("lake", "s", "clés", "c") shouldBe true
    view.hidesColumn("lake", "s", "clÉs", "c") shouldBe false
  }

  it should "read a policy column of * as every column" in {
    val view = CommentView.HideUnder(List(policy("*", "s", "t", "*")))
    view.hidesColumn("x", "s", "t", "any") shouldBe true
  }

  "ShowAll and HideAll" should "hide no comment, and every comment" in {
    CommentView.ShowAll.hidesTable shouldBe false
    CommentView.ShowAll.hidesColumn("a", "b", "c", "d") shouldBe false
    CommentView.HideAll.hidesTable shouldBe true
    CommentView.HideAll.hidesColumn("a", "b", "c", "d") shouldBe true
    CommentView.HideUnder(List(policy("*", "*", "*", "*"))).hidesTable shouldBe false
  }
