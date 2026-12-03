#include "split_write.hpp"

#include "authz.hpp"
#include "screen_rules.hpp"

#include "json.hpp"
#include "split_combine.hpp"
#include "json_writer.hpp"
#include "split_ast.hpp"

#include "duckdb/common/types/value.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/comparison_expression.hpp"
#include "duckdb/parser/expression/conjunction_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/operator_expression.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/parser/common_table_expression_info.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/result_modifier.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/at_clause.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/planner/binder.hpp"

#include <map>
#include <set>
#include <stdexcept>
#include <vector>

namespace qod {

using namespace duckdb;

namespace {

using Kind = JsonValue::Kind;

struct Range {
	bool has_lo = false;
	bool has_hi = false;
	Value lo;
	Value hi;
	bool nulls = false;
};

struct Cut {
	idx_t ref = 0;
	std::string column;
	LogicalType type;
	std::vector<Range> ranges;
	//! The columns the subquery selects (the planning call's "columns"), when the spec names them.
	bool has_columns = false;
	std::vector<std::string> columns;
};

[[noreturn]] void Refuse(const std::string &member, const std::string &why) {
	throw std::invalid_argument(member + ": " + why);
}

//! `text` as a value of `type`, as DuckDB casts a string to it.
Value Typed(ClientContext &context, const std::string &text, const LogicalType &type, const std::string &member) {
	try {
		return Value(text).DefaultCastAs(type, true);
	} catch (std::exception &) {
		Refuse(member, "not a " + type.ToString());
	}
}

Cut ReadCut(ClientContext &context, const JsonValue &cut, idx_t index, idx_t refs, int64_t fragments) {
	auto member = "cuts[" + std::to_string(index) + "]";
	Cut out;
	auto &ref = cut.Get("ref", Kind::INTEGER).integer;
	if (ref < 0 || static_cast<idx_t>(ref) >= refs) {
		Refuse(member + ".ref", "the statement has " + std::to_string(refs) + " table references");
	}
	out.ref = static_cast<idx_t>(ref);
	out.column = cut.Get("column", Kind::STRING).string;
	if (out.column.empty()) {
		Refuse(member + ".column", "empty");
	}
	try {
		out.type = TransformStringToLogicalType(cut.Get("type", Kind::STRING).string, context);
	} catch (std::exception &) {
		Refuse(member + ".type", "not a type");
	}
	if (auto columns = cut.GetOptional("columns", Kind::ARRAY)) {
		out.has_columns = true;
		for (idx_t i = 0; i < columns->array.size(); i++) {
			auto &column = columns->array[i];
			if (column.kind != Kind::STRING || column.string.empty()) {
				Refuse(member + ".columns[" + std::to_string(i) + "]", "not a column name");
			}
			out.columns.push_back(column.string);
		}
	}
	auto &ranges = cut.Get("ranges", Kind::ARRAY).array;
	if (static_cast<int64_t>(ranges.size()) != fragments) {
		Refuse(member + ".ranges", "one range per fragment");
	}
	idx_t with_nulls = 0;
	for (idx_t i = 0; i < ranges.size(); i++) {
		auto range_member = member + ".ranges[" + std::to_string(i) + "]";
		Range range;
		if (auto lo = ranges[i].GetOptional("lo", Kind::STRING)) {
			range.has_lo = true;
			range.lo = Typed(context, lo->string, out.type, range_member + ".lo");
		}
		if (auto hi = ranges[i].GetOptional("hi", Kind::STRING)) {
			range.has_hi = true;
			range.hi = Typed(context, hi->string, out.type, range_member + ".hi");
		}
		range.nulls = ranges[i].Get("nulls", Kind::BOOLEAN).boolean;
		with_nulls += range.nulls ? 1 : 0;
		if (range.has_lo && range.has_hi && !(range.lo < range.hi)) {
			Refuse(range_member, "lo is not below hi");
		}
		out.ranges.push_back(std::move(range));
	}
	// The ranges partition the column: open at both ends, each one starting where the previous one ends,
	// and the NULLs in exactly one.
	if (out.ranges.front().has_lo || out.ranges.back().has_hi) {
		Refuse(member + ".ranges", "the first range has no lo and the last no hi");
	}
	for (idx_t i = 0; i + 1 < out.ranges.size(); i++) {
		if (!out.ranges[i].has_hi || !out.ranges[i + 1].has_lo || !(out.ranges[i].hi == out.ranges[i + 1].lo)) {
			Refuse(member + ".ranges[" + std::to_string(i + 1) + "]", "does not start where the previous range ends");
		}
	}
	if (with_nulls != 1) {
		Refuse(member + ".ranges", "exactly one range holds the NULLs");
	}
	return out;
}

unique_ptr<ParsedExpression> Column(const Cut &cut) {
	return make_uniq<ColumnRefExpression>(Identifier(cut.column));
}

//! lo <= column < hi, OR column IS NULL with "nulls"; nullptr for a range that holds every row.
unique_ptr<ParsedExpression> RangePredicate(const Cut &cut, const Range &range) {
	vector<unique_ptr<ParsedExpression>> bounds;
	if (range.has_lo) {
		bounds.push_back(make_uniq<ComparisonExpression>(ExpressionType::COMPARE_GREATERTHANOREQUALTO, Column(cut),
		                                                 ConstantExpression::FromValue(range.lo)));
	}
	if (range.has_hi) {
		bounds.push_back(make_uniq<ComparisonExpression>(ExpressionType::COMPARE_LESSTHAN, Column(cut),
		                                                 ConstantExpression::FromValue(range.hi)));
	}
	if (bounds.empty() && range.nulls) {
		return nullptr;
	}
	unique_ptr<ParsedExpression> in_range;
	if (bounds.empty()) {
		in_range = make_uniq<OperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL, Column(cut));
	} else if (bounds.size() == 1) {
		in_range = std::move(bounds[0]);
	} else {
		in_range = make_uniq<ConjunctionExpression>(ExpressionType::CONJUNCTION_AND, std::move(bounds));
	}
	if (!range.nulls) {
		return in_range;
	}
	return make_uniq<ConjunctionExpression>(ExpressionType::CONJUNCTION_OR, std::move(in_range),
	                                        make_uniq<OperatorExpression>(ExpressionType::OPERATOR_IS_NULL, Column(cut)));
}

//! `(SELECT <columns> FROM <ref> WHERE <range>) AS <ref's alias or table name>(<ref's column aliases>)`:
//! the outer statement sees the same name and columns, and the range reads the table's own column names.
//! The columns are the cut's (the ones the statement reads, in the table's order; the cut column alone
//! when it reads none, as count(*) does), `*` when the spec names none, and `*` whenever the reference
//! renames columns, since its aliases apply by position. A statement that reads a reference by its
//! layout (`#2`, `* EXCLUDE (...)`) is refused before this (AstWalk::layout_dependent).
void Wrap(unique_ptr<TableRef> &slot, const Cut &cut, const Range &range) {
	auto predicate = RangePredicate(cut, range);
	if (!predicate) {
		return;
	}
	auto &base = slot->Cast<BaseTableRef>();
	auto alias = base.alias.empty() ? base.GetQualifiedName().Name() : base.alias;
	auto column_aliases = std::move(base.column_name_alias);
	base.alias = Identifier();
	base.column_name_alias.clear();
	auto select = make_uniq<SelectNode>();
	if (!cut.has_columns || !column_aliases.empty()) {
		select->select_list.push_back(make_uniq<StarExpression>());
	} else if (cut.columns.empty()) {
		select->select_list.push_back(Column(cut));
	} else {
		for (auto &column : cut.columns) {
			select->select_list.push_back(make_uniq<ColumnRefExpression>(Identifier(column)));
		}
	}
	select->from_table = std::move(slot);
	select->where_clause = std::move(predicate);
	auto statement = make_uniq<SelectStatement>();
	statement->node = std::move(select);
	auto subquery = make_uniq<SubqueryRef>(std::move(statement), alias);
	subquery->column_name_alias = std::move(column_aliases);
	slot = std::move(subquery);
}

//! A cut column the rows of a FROM item, a CTE or a subquery show, under the name a query over them
//! reads it by.
struct Visible {
	std::string binding;
	std::string column;
	//! The cut reference, when the column is read from it directly.
	const BaseTableRef *ref = nullptr;
};

//! How the rows of a FROM item, a CTE or a subquery lie across the fragments: the same in every one
//! (whole), or each in exactly one (partitioned), with the cut columns that tell them apart.
struct Placed {
	bool partitioned = false;
	std::vector<Visible> visible;
	//! One table and nothing joined to it: a * over it shows its cut column under that column's name.
	bool lone = false;
};

//! Whether `expr` names one of `visible`: `binding.column`, or `column` alone, which binds only when no
//! other table in reach has a column of that name.
bool Shows(const std::vector<Visible> &visible, const ParsedExpression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::COLUMN_REF) {
		return false;
	}
	auto &names = expr.Cast<ColumnRefExpression>().ColumnNames();
	auto column = FoldIdentifier(names.back().GetIdentifierName());
	for (auto &entry : visible) {
		if (entry.column == column &&
		    (names.size() == 1 || entry.binding == FoldIdentifier(names[names.size() - 2].GetIdentifierName()))) {
			return true;
		}
	}
	return false;
}

bool HasColumn(const std::vector<Visible> &visible, const std::string &column) {
	for (auto &entry : visible) {
		if (entry.column == column) {
			return true;
		}
	}
	return false;
}

bool HasWindow(const ParsedExpression &expr) {
	auto found = expr.GetExpressionClass() == ExpressionClass::WINDOW;
	ParsedExpressionIterator::EnumerateChildren(
	    expr, [&](const ParsedExpression &child) { found = found || HasWindow(child); });
	return found;
}

void Conjuncts(const ParsedExpression &expr, std::vector<const ParsedExpression *> &out) {
	if (expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
		for (auto &child : expr.Cast<ConjunctionExpression>().GetChildren()) {
			Conjuncts(*child, out);
		}
		return;
	}
	out.push_back(&expr);
}

//! Where the cuts sit, and whether the fragments together produce each row of the statement's FROM
//! exactly once. A cut reads its table in ranges, so its rows are partitioned. A join keeps them so when
//! the other side is read whole and the join keeps the cut side's rows as they are (either side of an
//! INNER JOIN, the left of a LEFT, SEMI or ANTI one, the right of a RIGHT one), or when both sides are
//! cut and an equality of their cut columns joins them: the ranges being the same, a row and its
//! partners lie in one fragment. A query nested in the statement (a CTE, a subquery in FROM) keeps them
//! so when it works row by row, or groups on a cut column; a subquery in an expression (WHERE k IN
//! (...), a scalar subquery) may read no cut table, since each fragment would see only its slice of it.
//! Anything else is refused: the fragments' union would not be the statement's answer.
class Placement {
public:
	Placement(ClientContext &context, std::map<const BaseTableRef *, const Cut *> cuts)
	    : context_(context), cuts_(std::move(cuts)) {
	}

	//! The statement's top query: how its FROM lies across the fragments. Refuses unless every cut was
	//! placed.
	Placed Top(QueryNode &node) {
		auto placed = Node(node, false);
		if (placed_.size() != cuts_.size()) {
			Refuse("cuts", "a cut the writer cannot place");
		}
		return placed;
	}

private:
	Placed Node(QueryNode &node, bool nested) {
		scopes_.emplace_back();
		for (auto &entry : node.cte_map.map) {
			Placed body;
			if (entry.second && entry.second->query_node) {
				body = Node(*entry.second->query_node, true);
				if (!entry.second->aliases.empty()) {
					body.visible.clear();
				}
			}
			scopes_.back()[FoldIdentifier(entry.first.GetIdentifierName())] = std::move(body);
		}
		Placed placed;
		if (node.type == QueryNodeType::SELECT_NODE) {
			placed = Select(node.Cast<SelectNode>(), nested);
		}
		for (auto &modifier : node.modifiers) {
			if (modifier->type == ResultModifierType::ORDER_MODIFIER) {
				for (auto &order : modifier->Cast<OrderModifier>().orders) {
					Expressions(*order.expression);
				}
			}
		}
		scopes_.pop_back();
		return placed;
	}

	Placed Select(SelectNode &select, bool nested) {
		Placed from;
		if (select.from_table) {
			from = From(*select.from_table);
		}
		if (select.where_clause) {
			Expressions(*select.where_clause);
		}
		for (auto &item : select.select_list) {
			Expressions(*item);
		}
		for (auto &group : select.groups.group_expressions) {
			Expressions(*group);
		}
		if (select.having) {
			Expressions(*select.having);
		}
		if (select.qualify) {
			Expressions(*select.qualify);
		}
		if (!nested) {
			return from;
		}
		if (!from.partitioned) {
			return Placed {};
		}
		auto window = select.qualify != nullptr;
		auto grouped = !select.groups.group_expressions.empty() || select.having ||
		               select.aggregate_handling == AggregateHandling::FORCE_AGGREGATES;
		for (auto &item : select.select_list) {
			window = window || HasWindow(*item);
			grouped = grouped || MayAggregate(context_, *item);
		}
		if (window) {
			Refuse("cuts", "a window over a cut table in a nested query");
		}
		if (grouped) {
			auto on_cut = false;
			for (auto &group : select.groups.group_expressions) {
				on_cut = on_cut || Shows(from.visible, *group);
			}
			if (!on_cut || select.groups.grouping_sets.size() > 1 ||
			    select.aggregate_handling == AggregateHandling::FORCE_AGGREGATES) {
				Refuse("cuts", "a nested aggregate over a cut table, not grouped by its cut column");
			}
		}
		Placed out;
		out.partitioned = true;
		for (auto &item : select.select_list) {
			Pass(*item, from, out.visible);
		}
		return out;
	}

	//! The cut columns a select item passes through to the query over it, by the name it gives them.
	static void Pass(const ParsedExpression &item, const Placed &from, std::vector<Visible> &out) {
		if (item.GetExpressionClass() == ExpressionClass::STAR) {
			auto &star = item.Cast<StarExpression>();
			auto relation = FoldIdentifier(star.RelationName().GetIdentifierName());
			if (star.IsColumns() || star.Expression() || (relation.empty() && !from.lone)) {
				// COLUMNS(...) picks by name or by lambda, and a * over a join may show two columns of a name.
				return;
			}
			for (auto &entry : from.visible) {
				if (relation.empty() || entry.binding == relation) {
					out.push_back({std::string(), entry.column, nullptr});
				}
			}
			return;
		}
		if (Shows(from.visible, item)) {
			Identifier name = item.HasAlias() ? item.GetAlias() : item.Cast<ColumnRefExpression>().GetColumnName();
			out.push_back({std::string(), FoldIdentifier(name.GetIdentifierName()), nullptr});
		}
	}

	//! Refuses a cut table read by a subquery in an expression.
	void Expressions(ParsedExpression &expr) {
		if (expr.GetExpressionClass() == ExpressionClass::SUBQUERY) {
			auto &subquery = expr.Cast<SubqueryExpression>();
			if (subquery.Subquery() && subquery.Subquery()->node &&
			    Node(*subquery.SubqueryMutable()->node, true).partitioned) {
				Refuse("cuts", "a cut table read by a subquery in an expression");
			}
		}
		ParsedExpressionIterator::EnumerateChildren(expr, [&](ParsedExpression &child) { Expressions(child); });
	}

	Placed From(TableRef &ref) {
		switch (ref.type) {
		case TableReferenceType::BASE_TABLE:
			return Base(ref.Cast<BaseTableRef>());
		case TableReferenceType::JOIN: {
			auto &join = ref.Cast<JoinRef>();
			auto left = join.left ? From(*join.left) : Placed {};
			auto right = join.right ? From(*join.right) : Placed {};
			if (join.condition) {
				Expressions(*join.condition);
			}
			return Join(join, std::move(left), std::move(right));
		}
		case TableReferenceType::SUBQUERY: {
			auto &subquery = ref.Cast<SubqueryRef>();
			Placed placed;
			if (subquery.subquery && subquery.subquery->node) {
				placed = Node(*subquery.subquery->node, true);
			}
			Rename(placed, FoldIdentifier(subquery.alias.GetIdentifierName()), !subquery.column_name_alias.empty());
			return placed;
		}
		default:
			// Table functions and the like are refused by the walk; VALUES and an empty FROM are read whole.
			return Placed {};
		}
	}

	//! A CTE's rows, or a cut table's, or whole.
	Placed Base(BaseTableRef &base) {
		auto &name = base.GetQualifiedName();
		auto binding = FoldIdentifier((base.alias.empty() ? name.Name() : base.alias).GetIdentifierName());
		if (name.Catalog().empty() && name.Schema().empty()) {
			auto folded = FoldIdentifier(name.Name().GetIdentifierName());
			for (auto scope = scopes_.rbegin(); scope != scopes_.rend(); ++scope) {
				auto found = scope->find(folded);
				if (found != scope->end()) {
					auto placed = found->second;
					Rename(placed, binding, !base.column_name_alias.empty());
					return placed;
				}
			}
		}
		Placed placed;
		placed.lone = true;
		auto cut = cuts_.find(&base);
		if (cut == cuts_.end()) {
			return placed;
		}
		placed_.insert(&base);
		placed.partitioned = true;
		if (base.column_name_alias.empty()) {
			// Column aliases rename by position, which the text does not tell.
			placed.visible.push_back({binding, FoldIdentifier(cut->second->column), &base});
		}
		return placed;
	}

	static void Rename(Placed &placed, const std::string &binding, bool column_aliases) {
		placed.lone = false;
		if (column_aliases) {
			placed.visible.clear();
		}
		for (auto &entry : placed.visible) {
			entry.binding = binding;
			entry.ref = nullptr;
		}
	}

	Placed Join(const JoinRef &join, Placed left, Placed right) {
		if (!left.partitioned && !right.partitioned) {
			return Placed {};
		}
		Placed out;
		out.partitioned = true;
		auto keep = [&](const Placed &side) {
			out.visible.insert(out.visible.end(), side.visible.begin(), side.visible.end());
		};
		if (left.partitioned && right.partitioned) {
			if (join.ref_type != JoinRefType::REGULAR) {
				Refuse("cuts", "a NATURAL or CROSS JOIN of two cut sides");
			}
			if (!CoPartitioned(join, left.visible, right.visible)) {
				Refuse("cuts", "two cut sides joined on no equality of their cut columns");
			}
			// A side an outer join may extend with NULLs shows its cut column NULL in every fragment.
			switch (join.type) {
			case JoinType::INNER:
				keep(left);
				keep(right);
				break;
			case JoinType::LEFT:
			case JoinType::SEMI:
			case JoinType::ANTI:
				keep(left);
				break;
			case JoinType::RIGHT:
				keep(right);
				break;
			case JoinType::OUTER:
				break;
			default:
				Refuse("cuts", "a join the writer cannot place a cut in");
			}
			return out;
		}
		// One side cut, the other read whole by every fragment: the join must keep the cut side's rows as
		// they are, never extend the whole side's with NULLs or test them against a slice.
		auto on_left = left.partitioned;
		switch (join.type) {
		case JoinType::INNER:
			break;
		case JoinType::LEFT:
		case JoinType::SEMI:
		case JoinType::ANTI:
			if (!on_left) {
				Refuse("cuts", "a LEFT, SEMI or ANTI JOIN cut on its right side alone");
			}
			break;
		case JoinType::RIGHT:
			if (on_left) {
				Refuse("cuts", "a RIGHT JOIN cut on its left side alone");
			}
			break;
		case JoinType::OUTER:
			Refuse("cuts", "a FULL JOIN cut on one side alone");
		default:
			Refuse("cuts", "a join the writer cannot place a cut in");
		}
		keep(on_left ? left : right);
		return out;
	}

	//! An equality of a cut column of each side among the join's conjuncts, or a USING column both cut.
	static bool CoPartitioned(const JoinRef &join, const std::vector<Visible> &left, const std::vector<Visible> &right) {
		for (auto &column : join.using_columns) {
			auto name = FoldIdentifier(column.GetIdentifierName());
			if (HasColumn(left, name) && HasColumn(right, name)) {
				return true;
			}
		}
		if (!join.condition) {
			return false;
		}
		std::vector<const ParsedExpression *> conjuncts;
		Conjuncts(*join.condition, conjuncts);
		for (auto *conjunct : conjuncts) {
			// `=`, never IS NOT DISTINCT FROM: a NULL key an outer join made matches nothing.
			if (conjunct->GetExpressionType() != ExpressionType::COMPARE_EQUAL) {
				continue;
			}
			auto &comparison = conjunct->Cast<ComparisonExpression>();
			if ((Shows(left, comparison.Left()) && Shows(right, comparison.Right())) ||
			    (Shows(left, comparison.Right()) && Shows(right, comparison.Left()))) {
				return true;
			}
		}
		return false;
	}

	ClientContext &context_;
	std::map<const BaseTableRef *, const Cut *> cuts_;
	std::set<const BaseTableRef *> placed_;
	//! Per query node, its CTEs' rows by folded name.
	std::vector<std::map<std::string, Placed>> scopes_;
};

//! Holds a fragment's top SELECT to at most cap + 1 rows, so no partial carries more than one row past the
//! cap: a constant LIMIT the combine left there (concatenate's) is kept when it is no larger.
void Cap(SelectNode &top, int64_t cap) {
	for (auto &modifier : top.modifiers) {
		if (modifier->type != ResultModifierType::LIMIT_MODIFIER) {
			continue;
		}
		auto &limit = modifier->Cast<LimitModifier>();
		int64_t value = 0;
		if (limit.limit && limit.limit->GetExpressionClass() == ExpressionClass::CONSTANT &&
		    limit.limit->Cast<ConstantExpression>().GetLiteral().TryGetInt64(value) && value <= cap) {
			return;
		}
		limit.limit = ConstantExpression::Integer(cap + 1);
		return;
	}
	auto limit = make_uniq<LimitModifier>();
	limit->limit = ConstantExpression::Integer(cap + 1);
	top.modifiers.push_back(std::move(limit));
}

//! The table of fragment `f` of `run` in the internal catalog, and its SEND_DATA stream.
std::string PartialStream(const std::string &run, int64_t f) {
	return "p_" + run + "_" + std::to_string(f);
}

std::string PartialTable(const std::string &run, int64_t f) {
	return std::string(kSplitCatalog) + ".main." + PartialStream(run, f);
}

//! A run's fragment, its columns cast to the partial table's declared types: a worker then answers the
//! table's types by construction, whatever its own bind of the fragment gives (plan E: the coordinator
//! reads the relayed bytes as the table's types, unchecked). The cap's LIMIT stays inside.
std::string Typed(const std::string &fragment, const std::vector<std::string> &types) {
	std::string columns;
	std::string casts;
	for (size_t i = 0; i < types.size(); i++) {
		auto c = "c" + std::to_string(i);
		columns += (i == 0 ? "" : ", ") + c;
		casts += (i == 0 ? "" : ", ") + std::string("CAST(") + c + " AS " + types[i] + ") AS col" + std::to_string(i);
	}
	return "SELECT " + casts + " FROM (" + fragment + ") AS qod_fragment(" + columns + ")";
}

//! The result columns of `statement` as DuckDB binds it on `context`: the binder alone, so no planner
//! hook or optimizer runs and nothing executes. Refuses `member` when it does not bind, without the
//! binder's message, which may name what only the system principal reaches.
void Bind(ClientContext &context, const SQLStatement &statement, const std::string &member, const std::string &what,
          vector<LogicalType> &types, vector<Identifier> &names) {
	auto copy = statement.Copy();
	try {
		auto binder = Binder::CreateBinder(context);
		auto bound = binder->Bind(*copy);
		types = bound.types;
		names = bound.names;
	} catch (std::exception &) {
		Refuse(member, what + " does not bind");
	}
}

//! Refuses `member` unless the columns bound are the planning call's, by name and type.
void Compare(const vector<LogicalType> &types, const vector<Identifier> &names, const std::vector<SplitColumn> &schema,
             const std::vector<LogicalType> &planned, const std::string &member, const std::string &what) {
	if (types.size() != schema.size()) {
		Refuse(member, what + " answers " + std::to_string(types.size()) + " columns, the planning call " +
		                   std::to_string(schema.size()));
	}
	for (idx_t i = 0; i < types.size(); i++) {
		if (names[i].GetIdentifierName() != schema[i].name || types[i] != planned[i]) {
			Refuse(member, what + "'s column " + std::to_string(i + 1) + " is not the planning call's");
		}
	}
}

//! The functions whose answer is the session's: in the run combine they would answer for the system
//! principal's session, not the caller's (decision 1). Matched by a name's last part, so the pg_catalog
//! macros of the same names too.
const std::set<std::string> kSessionFunctions = {
    "current_user",          "session_user",      "user",          "current_role",          "current_catalog",
    "current_database",      "current_schema",    "current_schemas", "in_search_path",      "getvariable",
    "current_query",         "current_query_id",  "current_connection_id", "current_transaction_id",
    "txid_current",          "pg_my_temp_schema"};

//! `combined` parsed with qod_partials bound as the CTE `body`, its columns renamed to `names` when any: the
//! one builder of the run combine's text, of its typed stand-in and of plan D's check, so the schema check
//! binds what the answer returns apart from the body.
unique_ptr<SQLStatement> WithPartials(ClientContext &context, const std::string &combined, unique_ptr<QueryNode> body,
                                      const vector<Identifier> &names) {
	Parser parser(context);
	parser.ParseQuery(combined);
	auto cte = make_uniq<CommonTableExpressionInfo>();
	cte->query_node = std::move(body);
	cte->aliases = names;
	parser.statements[0]->Cast<SelectStatement>().node->cte_map.map.insert(Identifier(kSplitPartials), std::move(cte));
	return std::move(parser.statements[0]);
}

} // namespace

//! `combined` with qod_partials the union of the run's tables, their columns renamed to `names`, refused
//! unless every table it reads is one of them, it holds nothing the planning call refuses but that union, it
//! reads nothing of the session, the parse screen admits every name it calls for a user, and, over a typed
//! empty stand-in of the partials (`types`), it answers the planning call's columns: what the system
//! principal runs on the coordinator (decisions 1 and 8).
std::string RunCombine(ClientContext &context, const std::string &combined, const std::string &run, int64_t fragments,
                       const vector<Identifier> &names, const std::vector<std::string> &types,
                       const std::vector<SplitColumn> &schema, const std::vector<LogicalType> &planned) {
	std::string partials;
	std::set<std::string> tables;
	for (int64_t f = 0; f < fragments; f++) {
		partials += (f == 0 ? "" : " UNION ALL ") + std::string("SELECT * FROM ") + PartialTable(run, f);
		tables.insert(PartialStream(run, f));
	}
	Parser union_parser(context);
	union_parser.ParseQuery(partials);
	auto select = WithPartials(context, combined, std::move(union_parser.statements[0]->Cast<SelectStatement>().node),
	                           names);
	auto text = select->ToString();

	AstWalk walk;
	try {
		walk = WalkSelect(context, text);
	} catch (std::exception &) {
		Refuse("combine", "the run combine does not parse");
	}
	if (!walk.lone_select || walk.recursive_cte || walk.table_function || walk.positional_or_asof || walk.unknown ||
	    walk.time_travel || walk.refs.size() != static_cast<size_t>(fragments)) {
		Refuse("combine", "the run combine reads more than the run's partials");
	}
	for (auto &ref : walk.refs) {
		if (FoldIdentifier(ref.catalog) != kSplitCatalog || FoldIdentifier(ref.schema) != "main" ||
		    tables.count(FoldIdentifier(ref.table)) == 0) {
			Refuse("combine", "the run combine reads more than the run's partials");
		}
	}
	for (auto &reached : ReachedNames(context, *walk.statements[0])) {
		auto call = reached.kind == ReachedName::Kind::CALL || reached.kind == ReachedName::Kind::TABLE_CALL ||
		            reached.kind == ReachedName::Kind::WINDOW_CALL;
		if (call && kSessionFunctions.count(FoldIdentifier(reached.name.Name().GetIdentifierName())) > 0) {
			Refuse("combine", "the run combine reads the session");
		}
	}
	// The combine runs as the system principal over the statement's own expressions (its select list,
	// HAVING and ORDER BY, rebuilt over the partials), which no fragment evaluated as the caller: it may call
	// only what the parse screen admits for a principal that is neither superuser nor system, so the system
	// principal runs nothing the caller could not (decision 1).
	if (!ScreenStatement(context, text).refusal.empty()) {
		Refuse("combine", "the run combine calls a function only a superuser may call");
	}
	// Over typed empty partials, the run combine answers the planning call's columns, which the client was
	// told at prepare time (spec, step 3).
	std::string stand_in;
	for (size_t i = 0; i < types.size(); i++) {
		stand_in += (i == 0 ? "" : ", ") + std::string("CAST(NULL AS ") + types[i] + ") AS col" + std::to_string(i);
	}
	Parser stand_in_parser(context);
	stand_in_parser.ParseQuery("SELECT " + stand_in + " WHERE false");
	auto bound = WithPartials(context, combined, std::move(stand_in_parser.statements[0]->Cast<SelectStatement>().node),
	                          names);
	vector<LogicalType> bound_types;
	vector<Identifier> bound_names;
	Bind(context, *bound, "combine", "the run combine", bound_types, bound_names);
	Compare(bound_types, bound_names, schema, planned, "combine", "the run combine");
	return text;
}

std::string WriteSplit(ClientContext &context, const std::string &spec_json) {
	JsonValue spec;
	try {
		spec = ParseJson(spec_json);
	} catch (std::invalid_argument &error) {
		Refuse("spec", error.what());
	}
	if (spec.kind != Kind::OBJECT) {
		Refuse("spec", "not an object");
	}
	if (spec.Get("v", Kind::INTEGER).integer != kSplitWriteVersion) {
		Refuse("v", "not " + std::to_string(kSplitWriteVersion));
	}
	auto &sql = spec.Get("sql", Kind::STRING).string;
	auto fragments = spec.Get("fragments", Kind::INTEGER).integer;
	if (fragments < 1 || fragments > kMaxSplitFragments) {
		Refuse("fragments", "from 1 to " + std::to_string(kMaxSplitFragments));
	}
	auto snapshot = spec.GetOptional("snapshot", Kind::INTEGER);
	if (snapshot && snapshot->integer < 0) {
		Refuse("snapshot", "negative");
	}
	std::string run;
	if (auto given = spec.GetOptional("run", Kind::STRING)) {
		run = given->string;
		auto hex = run.size() == 32;
		for (auto c : run) {
			hex = hex && ((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'));
		}
		if (!hex) {
			Refuse("run", "not 32 lowercase hex digits");
		}
	}
	int64_t cap = 0;
	if (auto given = spec.GetOptional("cap", Kind::INTEGER)) {
		cap = given->integer;
		if (cap < 1 || cap > kMaxSplitCap) {
			Refuse("cap", "from 1 to " + std::to_string(kMaxSplitCap));
		}
	}

	AstWalk probe;
	try {
		probe = WalkSelect(context, sql);
	} catch (std::exception &) {
		Refuse("sql", "does not parse");
	}
	if (!probe.lone_select) {
		Refuse("sql", "not a lone SELECT");
	}
	if (probe.set_operation || probe.recursive_cte || probe.table_function || probe.positional_or_asof ||
	    probe.unknown || probe.time_travel || probe.unused_cte || probe.nested_modifiers || probe.layout_dependent) {
		Refuse("sql", "a shape the planning call refuses");
	}

	std::string mode;
	if (auto combine = spec.GetOptional("combine", Kind::STRING)) {
		mode = combine->string;
	}
	std::vector<SplitColumn> schema;
	if (auto columns = spec.GetOptional("schema", Kind::ARRAY)) {
		for (auto &column : columns->array) {
			schema.push_back({column.Get("name", Kind::STRING).string, column.Get("type", Kind::STRING).string});
		}
	}

	std::vector<Cut> cuts;
	std::set<idx_t> cut_refs;
	auto &specified = spec.Get("cuts", Kind::ARRAY).array;
	for (idx_t i = 0; i < specified.size(); i++) {
		cuts.push_back(ReadCut(context, specified[i], i, probe.refs.size(), fragments));
		if (!cut_refs.insert(cuts.back().ref).second) {
			Refuse("cuts[" + std::to_string(i) + "].ref", "cut twice");
		}
		// Several cuts are a co-partition: the same ranges of one type, so that a row of one table and
		// the rows of another it joins on the cut columns fall in the same fragment.
		if (i > 0) {
			auto &first = cuts.front();
			auto &cut = cuts.back();
			auto same = cut.type == first.type;
			for (idx_t r = 0; same && r < cut.ranges.size(); r++) {
				auto &a = cut.ranges[r];
				auto &b = first.ranges[r];
				same = a.has_lo == b.has_lo && a.has_hi == b.has_hi && a.nulls == b.nulls &&
				       (!a.has_lo || a.lo == b.lo) && (!a.has_hi || a.hi == b.hi);
			}
			if (!same) {
				Refuse("cuts[" + std::to_string(i) + "]", "not the type and ranges of cuts[0]");
			}
		}
	}

	// Each row of the statement's FROM in exactly one fragment, and the cut columns its top SELECT reads.
	std::map<const BaseTableRef *, const Cut *> by_ref;
	for (auto &cut : cuts) {
		by_ref[probe.refs[cut.ref].ref] = &cut;
	}
	auto &statement = probe.statements[0]->Cast<SelectStatement>();
	auto top = Placement(context, std::move(by_ref)).Top(*statement.node);
	if (fragments > 1 && !top.partitioned) {
		Refuse("cuts", "none splits the rows of the statement's FROM, so every fragment would answer it whole");
	}
	std::vector<CutColumn> cut_columns;
	for (auto &visible : top.visible) {
		cut_columns.push_back({visible.binding, visible.column, visible.ref});
	}

	std::unique_ptr<SplitCombine> combine;
	if (!mode.empty()) {
		combine = MakeSplitCombine(context, mode, statement, schema, cut_columns);
	}
	if (!run.empty() && !combine) {
		Refuse("run", "needs a combine");
	}
	if (run.empty() && cap > 0) {
		Refuse("cap", "needs a run");
	}
	auto capped = cap > 0 && combine && combine->Capped();

	// Fragment f; `pin` sets the snapshot's AT clauses. A fresh parse each time: the same text walks to the
	// same references.
	auto build = [&](int64_t f, bool pin) {
		auto walk = WalkSelect(context, sql);
		if (pin && snapshot) {
			for (auto &ref : walk.refs) {
				ref.ref->at_clause =
				    make_uniq<AtClause>(Identifier("version"), ConstantExpression::Integer(snapshot->integer));
			}
		}
		for (auto &cut : cuts) {
			Wrap(*walk.refs[cut.ref].slot, cut, cut.ranges[static_cast<idx_t>(f)]);
		}
		if (combine) {
			auto &top = walk.statements[0]->Cast<SelectStatement>().node->Cast<SelectNode>();
			combine->Fragment(top);
			if (capped) {
				Cap(top, cap);
			}
		}
		return walk;
	};
	// Fragment 0 as a worker runs it, at the run's snapshot (its AT pins set): its result columns type the
	// partial tables and name qod_partials' columns (plan E). Bound without the pins, a column whose type
	// changed since the snapshot would declare its new type, and the coordinator would read the relayed
	// bytes as a type they are not. Each type is written by its name, so a name that does not read back as
	// the type (a collated VARCHAR prints VARCHAR, and the combine would regroup without the collation) is
	// refused. The comparison is EqualsIncludingCollation, never ==: in DuckDB 2.0.1 LogicalType's == holds
	// a VARCHAR equal to a collated one (StringTypeInfo::EqualsInternal ignores the collation), and
	// EqualsIncludingCollation also walks a STRUCT's, a LIST's or a MAP's children.
	vector<LogicalType> partial_types;
	vector<Identifier> partial_names;
	std::vector<std::string> partial_type_text;
	if (!run.empty()) {
		auto pinned = build(0, true);
		Bind(context, *pinned.statements[0], "fragments", "fragment 0 at the run's snapshot", partial_types,
		     partial_names);
		for (idx_t i = 0; i < partial_types.size(); i++) {
			auto text = partial_types[i].ToString();
			auto same = false;
			try {
				same = TransformStringToLogicalType(text, context).EqualsIncludingCollation(partial_types[i]);
			} catch (std::exception &) {
			}
			if (!same) {
				Refuse("schema", "column " + std::to_string(i + 1) + "'s type does not survive its name (a collation)");
			}
			partial_type_text.push_back(text);
		}
	}
	std::vector<JsonValue> written;
	for (int64_t f = 0; f < fragments; f++) {
		auto text = build(f, true).statements[0]->ToString();
		written.push_back(JsonString(run.empty() ? text : Typed(text, partial_type_text)));
	}
	auto combined = combine ? combine->Combine() : std::string();

	// Every statement written binds, with the planning call's result columns (spec, step 3): a fragment
	// as written but for its AT pins, which only a DuckLake table takes and which a worker binds anyway;
	// the combine over the first fragment's rows as qod_partials. Fragments differ only in their bounds,
	// so one of each shape of range (which bounds, whether it holds the NULLs) stands for the others.
	std::vector<LogicalType> planned;
	for (idx_t i = 0; i < schema.size(); i++) {
		try {
			planned.push_back(TransformStringToLogicalType(schema[i].type, context));
		} catch (std::exception &) {
			Refuse("schema[" + std::to_string(i) + "].type", "not a type");
		}
	}
	std::set<std::string> shapes;
	for (int64_t f = 0; f < fragments; f++) {
		std::string shape;
		for (auto &cut : cuts) {
			auto &range = cut.ranges[static_cast<idx_t>(f)];
			shape += std::string(range.has_lo ? "l" : "-") + (range.has_hi ? "h" : "-") + (range.nulls ? "n" : "-");
		}
		if (!shapes.insert(shape).second) {
			continue;
		}
		auto walk = build(f, false);
		auto &fragment = *walk.statements[0];
		auto what = "fragment " + std::to_string(f);
		vector<LogicalType> types;
		vector<Identifier> names;
		Bind(context, fragment, "fragments", what, types, names);
		if (mode != "reaggregate" && !schema.empty()) {
			Compare(types, names, schema, planned, "fragments", what);
		}
		if (combine && f == 0 && run.empty()) {
			auto select =
			    WithPartials(context, combined, fragment.Cast<SelectStatement>().node->Copy(), vector<Identifier>());
			Bind(context, *select, "combine", "the combine", types, names);
			Compare(types, names, schema, planned, "combine", "the combine");
		}
	}

	std::map<std::string, JsonValue> answer = {{"v", JsonInt(kSplitWriteVersion)},
	                                           {"fragments", JsonArray(std::move(written))},
	                                           {"combine", JsonString(combined)}};
	if (!run.empty()) {
		std::string columns;
		std::string prototype;
		for (idx_t i = 0; i < partial_type_text.size(); i++) {
			columns += (i == 0 ? "" : ", ") + std::string("col") + std::to_string(i) + " " + partial_type_text[i];
		}
		prototype = "STRUCT(" + columns + ")";
		std::vector<JsonValue> create;
		std::vector<JsonValue> load;
		std::vector<JsonValue> drop;
		std::string counts;
		for (int64_t f = 0; f < fragments; f++) {
			auto table = PartialTable(run, f);
			create.push_back(JsonString("CREATE TABLE " + table + " (" + columns + ")"));
			load.push_back(JsonString("INSERT INTO " + table + " SELECT * FROM scan_data_from_quack_client('" +
			                          PartialStream(run, f) + "', NULL::" + prototype + ", ordered := false)"));
			drop.push_back(JsonString("DROP TABLE IF EXISTS " + table));
			counts += (f == 0 ? "" : " UNION ALL ") + std::string("SELECT count(*) AS n FROM ") + table;
		}
		answer["create"] = JsonArray(std::move(create));
		answer["load"] = JsonArray(std::move(load));
		answer["drop"] = JsonArray(std::move(drop));
		answer["combine"] = JsonString(
		    RunCombine(context, combined, run, fragments, partial_names, partial_type_text, schema, planned));
		if (capped) {
			answer["over"] = JsonString("SELECT max(n) > " + std::to_string(cap) + " AS qod_over FROM (" + counts + ")");
		}
	}
	return CanonicalJson(JsonObject(std::move(answer)));
}

} // namespace qod
