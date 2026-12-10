package ai.starlake.quack.split.engine

import java.nio.charset.StandardCharsets
import java.security.MessageDigest

/** Each operator's signature (design: Phase 5, D4): a SHA-256, in hex, of what the operator
  * computes, its output types and its inputs' signatures, with no constant, IN list length, LIMIT
  * count, estimate or column id. The same operator of two statements of one shape signs alike
  * whatever their literals; an operator that computes differently signs apart, and so does every
  * operator above it. [[LearnedSizes]] keeps what runs measured by it. A column is named by where
  * it comes from: its position in input i's output (`i.k`) or in the operator's own (`o.k`). A get
  * names its schema, its table and the columns it reads, in output order, by name and type, every
  * name quoted, so that names holding a dot or a separator never sign like others.
  */
object OperatorSignature:

  /** A get's column with no name: every name is written quoted, so none writes like it. */
  private val Unnamed = "-"

  /** `name` in double quotes, its quotes and backslashes escaped: two names never write alike. */
  private def quoted(name: String): String =
    "\"" + name.replace("\\", "\\\\").replace("\"", "\\\"") + "\""

  /** The signature of every operator of `facts`, by id. */
  def of(facts: PlanFacts): Vector[String] =
    val signs = new Array[String](facts.operators.size)
    facts.operators.foreach(op => signs(op.id) = sha256(describe(facts, op, signs)))
    signs.toVector

  private def describe(facts: PlanFacts, op: FactOp, signs: Array[String]): String =
    val inputs: Map[Int, String] = op.children.zipWithIndex.flatMap { (c, i) =>
      facts.op(c).output.zipWithIndex.map((col, k) => col -> s"$i.$k")
    }.toMap
    val own: Map[Int, String]   = op.output.zipWithIndex.map((col, k) => col -> s"o.$k").toMap
    def col(c: Int): String     = inputs.get(c).orElse(own.get(c)).getOrElse("?")
    def key(k: FactKey): String = k match
      case FactKey.Col(c, cast)  => col(c) + cast.fold("")(t => s"::$t")
      case FactKey.Expr(cols, t) => s"expr(${cols.map(col).mkString(",")}):$t"
    def keys(ks: List[FactKey]): String     = ks.map(key).mkString("[", ",", "]")
    def orders(os: List[FactOrder]): String =
      os.map(o => s"${key(o.key)} ${o.order} ${o.nulls}").mkString("[", ",", "]")
    def condition(c: Condition): String =
      s"${c.left.fold("-")(key)} ${c.op} ${c.right.fold("-")(key)} " +
        s"${c.hashType.getOrElse("-")} ${c.cols.map(col).mkString(",")}"
    def sign(id: Int): String = if id < op.id then Option(signs(id)).getOrElse("?") else "?"
    def flags(named: (String, Boolean)*): String =
      named.collect { case (n, true) => n }.mkString(" ")
    val body = op.body match
      case OpBody.Get(_, schema, table, kind, masked, filters, keyColumns, rowFiltered) =>
        val pushed = filters.map(f => s"${quoted(f.column)} ${f.op} ${f.typeName}").sorted
        val read   = op.output.map { c =>
          val column = facts.column(c)
          s"${column.name.filter(_.nonEmpty).fold(Unnamed)(quoted)}:${column.typeName}"
        }
        s"get $kind ${quoted(schema)}.${quoted(table)} columns${read.mkString("[", ",", "]")} " +
          s"${keyColumns.map(quoted).mkString("[", ",", "]")} " +
          s"masked${masked.sorted.map(quoted).mkString("[", ",", "]")} rowFiltered=$rowFiltered " +
          s"filters${pushed.mkString("[", ";", "]")}"
      case OpBody.Filter(terms) =>
        s"filter${terms.map(t => s"${col(t.column)} ${t.op} ${t.typeName}").mkString("[", ";", "]")}"
      case OpBody.Projection =>
        val lineage = op.output.map { c =>
          val column = facts.column(c)
          if column.merge.nonEmpty then s"merge(${column.merge.map(col).mkString(",")})"
          else column.from.fold(s"expr:${column.typeName}")(col)
        }
        s"projection${lineage.mkString("[", ",", "]")}"
      case OpBody.Aggregate(groups, aggregates, sets, groupingCalls) =>
        val calls = aggregates.map { a =>
          val f = flags("distinct" -> a.distinct, "filter" -> a.filter, "ordered" -> a.orderBy)
          s"${a.function}($f ${keys(a.args)})"
        }
        s"aggregate groups${keys(groups.map(_.key))} calls${calls.mkString("[", ",", "]")} " +
          s"sets$sets grouping${groupingCalls.map(_.groups).mkString("[", ",", "]")}"
      case OpBody.Join(t, conditions, mark, nullAware) =>
        s"join $t ${conditions.map(condition).mkString("[", ";", "]")} " +
          s"mark=${mark.isDefined} nullAware=$nullAware"
      case OpBody.DelimJoin(t, conditions, _, flipped, delimKeys) =>
        s"delim_join $t ${conditions.map(condition).mkString("[", ";", "]")} " +
          s"flipped=$flipped ${keys(delimKeys)}"
      case OpBody.DelimGet(_)      => "delim_get"
      case OpBody.AnyJoin(t, cols) => s"any_join $t ${cols.map(col).mkString("[", ",", "]")}"
      case OpBody.CrossProduct     => "cross_product"
      case OpBody.Window(windows)  =>
        val calls = windows.map { w =>
          val f = flags("distinct" -> w.distinct, "filter" -> w.filter)
          s"${w.function}($f ${keys(w.partitions)} ${orders(w.orders)})"
        }
        s"window${calls.mkString("[", ",", "]")}"
      case OpBody.Order(os)                => s"order${orders(os)}"
      case OpBody.TopN(os, _, offset)      => s"top_n${orders(os)} offset=${offset > 0}"
      case OpBody.Limit(limit, offset)     => s"limit ${limit.isDefined} offset=${offset.isDefined}"
      case OpBody.Distinct(t, on, os)      => s"distinct $t ${keys(on)} ${orders(os)}"
      case OpBody.SetOperation(setOp, all) => s"set_operation $setOp all=$all"
      case OpBody.MaterializedCte(_)       => "materialized_cte"
      case OpBody.CteRef(cteId) => s"cte_ref ${facts.cteDefinition(cteId).fold("?")(sign)}"
      case OpBody.EmptyResult   => "empty_result"
      case OpBody.DummyScan     => "dummy_scan"
    val types = op.output.map(c => facts.column(c).typeName).mkString("[", ",", "]")
    s"$body types$types inputs${op.children.map(sign).mkString("[", ",", "]")}"

  private def sha256(text: String): String =
    MessageDigest
      .getInstance("SHA-256")
      .digest(text.getBytes(StandardCharsets.UTF_8))
      .map(b => f"${b & 0xff}%02x")
      .mkString
