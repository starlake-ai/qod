#include "split_combine.hpp"

#include "split_ast.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/macro_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry_retriever.hpp"
#include "duckdb/parser/expression/cast_expression.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/window_expression.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/result_modifier.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/function/scalar_macro_function.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "duckdb/planner/binder.hpp"

#include <limits>
#include <set>
#include <stdexcept>

namespace qod {

using namespace duckdb;

namespace {

[[noreturn]] void Refuse(const std::string &why) {
	throw std::invalid_argument("combine: " + why);
}

std::string NameOf(const Identifier &identifier) {
	return FoldIdentifier(identifier.GetIdentifierName());
}

//! The aggregates whose partials merge, as the planning call reads them.
const std::set<std::string> &Decomposable() {
	static const std::set<std::string> names = {"sum", "count", "count_star", "min", "max", "avg", "bool_and", "bool_or"};
	return names;
}

//! What a call names, as far as the writer can tell from the system catalog.
enum class CallKind { Scalar, Aggregate, Unknown };

//! Macros calling macros, followed this deep before the writer gives up on telling.
constexpr int kMacroDepth = 8;

bool ContainsAggregate(ClientContext &context, const ParsedExpression &expr, int depth = 0);

//! `name` in `schema` of the system catalog: an aggregate function, a scalar function, or a macro whose
//! body calls an aggregate (geomean is exp(avg(ln(x)))), which the binder binds as that aggregate.
//! Anything else (a macro of the caller's, a table function, a name DuckDB binds itself such as
//! unnest) is Unknown: the writer then reads it as a possible aggregate, which only ever refuses.
CallKind SystemCallKind(ClientContext &context, const std::string &schema, const std::string &name, int depth) {
	optional_ptr<CatalogEntry> entry;
	try {
		entry = Catalog::GetEntry(context,
		                          EntryLookupInfo(CatalogType::SCALAR_FUNCTION_ENTRY,
		                                          QualifiedName(Identifier(SYSTEM_CATALOG), Identifier(schema),
		                                                        Identifier(name))),
		                          OnEntryNotFound::RETURN_NULL);
	} catch (std::exception &) {
		return CallKind::Unknown;
	}
	if (!entry) {
		return CallKind::Unknown;
	}
	if (entry->type == CatalogType::AGGREGATE_FUNCTION_ENTRY) {
		return CallKind::Aggregate;
	}
	if (entry->type == CatalogType::SCALAR_FUNCTION_ENTRY) {
		return CallKind::Scalar;
	}
	if (entry->type != CatalogType::MACRO_ENTRY || depth >= kMacroDepth) {
		return CallKind::Unknown;
	}
	for (auto &macro : entry->Cast<MacroCatalogEntry>().macros) {
		if (!macro || macro->type != MacroType::SCALAR_MACRO) {
			return CallKind::Unknown;
		}
		auto &body = macro->Cast<ScalarMacroFunction>().expression;
		if (!body || ContainsAggregate(context, *body, depth + 1)) {
			return CallKind::Aggregate;
		}
	}
	return CallKind::Scalar;
}

//! What `call` names, as the binder resolves a function written with no schema (system main, then
//! pg_catalog) or one written in the system catalog. Any other qualifier is Unknown.
CallKind KindOf(ClientContext &context, const FunctionExpression &call, int depth) {
	if (call.IsOperator()) {
		return CallKind::Scalar;
	}
	auto name = NameOf(call.FunctionName());
	if (Decomposable().count(name)) {
		return CallKind::Aggregate;
	}
	auto &qualified = call.GetQualifiedName();
	auto catalog = NameOf(qualified.Catalog());
	auto schema = NameOf(qualified.Schema());
	if (!catalog.empty() && catalog != SYSTEM_CATALOG) {
		return CallKind::Unknown;
	}
	if (!schema.empty()) {
		if (schema != DEFAULT_SCHEMA && schema != "pg_catalog") {
			return CallKind::Unknown;
		}
		return SystemCallKind(context, schema, name, depth);
	}
	auto kind = SystemCallKind(context, DEFAULT_SCHEMA, name, depth);
	return kind == CallKind::Unknown ? SystemCallKind(context, "pg_catalog", name, depth) : kind;
}

//! A call that may aggregate: an aggregate function, a macro over one, or a name the writer cannot place.
bool IsAggregateCall(ClientContext &context, const ParsedExpression &expr, int depth = 0) {
	return expr.GetExpressionClass() == ExpressionClass::FUNCTION &&
	       KindOf(context, expr.Cast<FunctionExpression>(), depth) != CallKind::Scalar;
}

bool ContainsAggregate(ClientContext &context, const ParsedExpression &expr, int depth) {
	if (IsAggregateCall(context, expr, depth)) {
		return true;
	}
	auto found = false;
	ParsedExpressionIterator::EnumerateChildren(
	    expr, [&](const ParsedExpression &child) { found = found || ContainsAggregate(context, child, depth); });
	return found;
}

//! The shapes neither mode reproduces in the top SELECT's items, groups, HAVING and ORDER BY.
void Screen(const ParsedExpression &expr, const std::string &where) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::SUBQUERY:
		Refuse("a subquery in " + where);
	case ExpressionClass::WINDOW:
		Refuse("a window function in " + where);
	case ExpressionClass::STAR:
		Refuse("a * in " + where);
	default:
		break;
	}
	ParsedExpressionIterator::EnumerateChildren(expr, [&](const ParsedExpression &child) { Screen(child, where); });
}

//! `expr` with no alias and every column name folded; with `strip`, column references lose their
//! qualifier, so `t.k` reads as `k`.
void Normalize(unique_ptr<ParsedExpression> &expr, bool strip) {
	expr->SetAlias(Identifier());
	if (expr->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
		auto &names = expr->Cast<ColumnRefExpression>().ColumnNamesMutable();
		vector<Identifier> folded;
		for (idx_t i = strip && names.size() > 1 ? names.size() - 1 : 0; i < names.size(); i++) {
			folded.emplace_back(FoldIdentifier(names[i].GetIdentifierName()));
		}
		names = std::move(folded);
	}
	ParsedExpressionIterator::EnumerateChildren(*expr,
	                                            [&](unique_ptr<ParsedExpression> &child) { Normalize(child, strip); });
}

bool Same(const ParsedExpression &a, const ParsedExpression &b, bool strip) {
	auto x = a.Copy();
	auto y = b.Copy();
	Normalize(x, strip);
	Normalize(y, strip);
	return x->Equals(*y);
}

bool Ordinal(const ParsedExpression &expr, int64_t &ordinal) {
	return expr.GetExpressionClass() == ExpressionClass::CONSTANT &&
	       expr.Cast<ConstantExpression>().GetLiteral().TryGetInt64(ordinal);
}

unique_ptr<ParsedExpression> Column(const std::string &name) {
	return make_uniq<ColumnRefExpression>(Identifier(name));
}

unique_ptr<ParsedExpression> Call(const std::string &name, unique_ptr<ParsedExpression> argument) {
	vector<unique_ptr<ParsedExpression>> arguments;
	if (argument) {
		arguments.push_back(std::move(argument));
	}
	return make_uniq<FunctionExpression>(Identifier(name), std::move(arguments));
}

//! A parsed `SELECT * FROM qod_partials`, whose top node the combine fills in.
unique_ptr<SelectStatement> PartialsQuery(ClientContext &context) {
	Parser parser(context);
	parser.ParseQuery(std::string("SELECT * FROM ") + kSplitPartials);
	return unique_ptr_cast<SQLStatement, SelectStatement>(std::move(parser.statements[0]));
}

//! A base table the top FROM reads, with the name the statement reads it under.
struct FromTable {
	const BaseTableRef *ref = nullptr;
	std::string binding;
	optional_ptr<TableCatalogEntry> table;
};

//! The base tables of the top FROM, resolved as the binder resolves them; false when the FROM holds
//! anything else (a subquery, a CTE, a table function, a view, a reference with column aliases), whose
//! columns the writer cannot place from the text.
bool FromTables(ClientContext &context, const SelectNode &top, std::vector<FromTable> &out) {
	if (!top.from_table) {
		return true;
	}
	std::vector<const BaseTableRef *> tables;
	auto known = true;
	std::function<void(const TableRef &)> walk = [&](const TableRef &ref) {
		if (ref.type == TableReferenceType::BASE_TABLE) {
			tables.push_back(&ref.Cast<BaseTableRef>());
		} else if (ref.type == TableReferenceType::JOIN) {
			auto &join = ref.Cast<JoinRef>();
			if (join.left) {
				walk(*join.left);
			}
			if (join.right) {
				walk(*join.right);
			}
		} else if (ref.type != TableReferenceType::EMPTY_FROM) {
			known = false;
		}
	};
	walk(*top.from_table);
	for (auto *base : tables) {
		auto &qualified = base->GetQualifiedName();
		if (!base->column_name_alias.empty()) {
			known = false;
			continue;
		}
		if (qualified.Catalog().empty() && qualified.Schema().empty()) {
			for (auto &cte : top.cte_map.map) {
				if (NameOf(cte.first) == NameOf(qualified.Name())) {
					known = false;
				}
			}
		}
		try {
			CatalogEntryRetriever retriever(context);
			auto entry = retriever.GetEntry(
			    EntryLookupInfo(CatalogType::TABLE_ENTRY, Binder::BindTableName(retriever, qualified)),
			    OnEntryNotFound::RETURN_NULL);
			if (!entry || entry->type != CatalogType::TABLE_ENTRY) {
				known = false;
				continue;
			}
			auto binding = base->alias.empty() ? qualified.Name() : base->alias;
			out.push_back({base, binding.GetIdentifierName(), &entry->Cast<TableCatalogEntry>()});
		} catch (std::exception &) {
			known = false;
		}
	}
	return known;
}

enum class Knows { Yes, No, Unknown };

//! Whether `name` is a column of a base table the top FROM reads: DuckDB binds a GROUP BY name to such
//! a column before a select alias. Unknown when the FROM holds anything FromTables cannot place.
Knows IsColumn(ClientContext &context, const SelectNode &top, const std::string &name) {
	std::vector<FromTable> tables;
	auto known = FromTables(context, top, tables);
	for (auto &table : tables) {
		if (table.table->ColumnExists(Identifier(name))) {
			return Knows::Yes;
		}
	}
	return known ? Knows::No : Knows::Unknown;
}

bool ContainsColumn(const ParsedExpression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
		return true;
	}
	auto found = false;
	ParsedExpressionIterator::EnumerateChildren(expr,
	                                            [&](const ParsedExpression &child) { found = found || ContainsColumn(child); });
	return found;
}

//! Refuses what keeps the text from telling which columns an item with no aggregate reads, as the
//! binder decides GROUP BY ALL by the columns it bound: a lambda's parameters and another item's alias
//! (a lateral alias) read as columns but bind none, a subquery binds its own, a * expands.
void ScreenGroupByAll(const ParsedExpression &expr, const std::set<std::string> &other_aliases) {
	auto kind = expr.GetExpressionClass();
	if (kind == ExpressionClass::LAMBDA) {
		Refuse("GROUP BY ALL over a lambda");
	}
	if (kind == ExpressionClass::SUBQUERY) {
		Refuse("GROUP BY ALL over a subquery");
	}
	if (kind == ExpressionClass::STAR) {
		Refuse("GROUP BY ALL over a *");
	}
	if (kind == ExpressionClass::WINDOW) {
		Refuse("GROUP BY ALL over a window function");
	}
	if (kind == ExpressionClass::COLUMN_REF) {
		auto &ref = expr.Cast<ColumnRefExpression>();
		if (!ref.IsQualified() && other_aliases.count(NameOf(ref.GetColumnName()))) {
			Refuse("GROUP BY ALL over another item's alias");
		}
	}
	ParsedExpressionIterator::EnumerateChildren(
	    expr, [&](const ParsedExpression &child) { ScreenGroupByAll(child, other_aliases); });
}

//! The items GROUP BY ALL groups by, as the binder picks them: each item with no aggregate that reads a
//! column (a constant is not grouped).
std::vector<const ParsedExpression *> GroupByAllItems(ClientContext &context, const SelectNode &top) {
	std::vector<const ParsedExpression *> items;
	for (idx_t i = 0; i < top.select_list.size(); i++) {
		auto &item = *top.select_list[i];
		if (ContainsAggregate(context, item)) {
			continue;
		}
		std::set<std::string> other_aliases;
		for (idx_t j = 0; j < top.select_list.size(); j++) {
			if (j != i && top.select_list[j]->HasAlias()) {
				other_aliases.insert(NameOf(top.select_list[j]->GetAlias()));
			}
		}
		ScreenGroupByAll(item, other_aliases);
		if (ContainsColumn(item)) {
			items.push_back(&item);
		}
	}
	return items;
}

//! The group keys as the binder reads them, each with no alias: an ordinal is its select item; a name
//! that is a select alias and no column of the FROM's tables is that item; GROUP BY ALL is
//! GroupByAllItems. Empty when the statement does not group.
std::vector<unique_ptr<ParsedExpression>> GroupKeys(ClientContext &context, const SelectNode &top) {
	std::vector<unique_ptr<ParsedExpression>> keys;
	auto add = [&](const ParsedExpression &expr) {
		auto copy = expr.Copy();
		copy->SetAlias(Identifier());
		keys.push_back(std::move(copy));
	};
	if (top.aggregate_handling == AggregateHandling::FORCE_AGGREGATES) {
		for (auto *item : GroupByAllItems(context, top)) {
			add(*item);
		}
		return keys;
	}
	for (auto &group : top.groups.group_expressions) {
		int64_t ordinal = 0;
		if (Ordinal(*group, ordinal)) {
			if (ordinal < 1 || static_cast<idx_t>(ordinal) > top.select_list.size()) {
				Refuse("GROUP BY " + std::to_string(ordinal) + " is past the select list");
			}
			add(*top.select_list[static_cast<idx_t>(ordinal - 1)]);
			continue;
		}
		if (group->GetExpressionClass() == ExpressionClass::COLUMN_REF &&
		    !group->Cast<ColumnRefExpression>().IsQualified()) {
			auto name = NameOf(group->Cast<ColumnRefExpression>().GetColumnName());
			const ParsedExpression *aliased = nullptr;
			for (auto &item : top.select_list) {
				if (item->HasAlias() && NameOf(item->GetAlias()) == name) {
					aliased = item.get();
				}
			}
			if (aliased) {
				auto column = IsColumn(context, top, name);
				if (column == Knows::Unknown) {
					Refuse("GROUP BY " + name + " may name a column or a select alias");
				}
				add(column == Knows::Yes ? *group : *aliased);
				continue;
			}
		}
		add(*group);
	}
	return keys;
}

//! Whether `expr` is a cut column the top SELECT reads, as it names it: `binding.column`, or `column`
//! alone (which binds only when no other table of the FROM has a column of that name).
bool IsCutColumn(const ParsedExpression &expr, const std::vector<CutColumn> &cuts) {
	if (expr.GetExpressionClass() != ExpressionClass::COLUMN_REF) {
		return false;
	}
	auto &names = expr.Cast<ColumnRefExpression>().ColumnNames();
	auto column = NameOf(names.back());
	for (auto &cut : cuts) {
		if (FoldIdentifier(cut.column) != column) {
			continue;
		}
		if (names.size() == 1 || FoldIdentifier(cut.binding) == NameOf(names[names.size() - 2])) {
			return true;
		}
	}
	return false;
}

//! Refuses a window whose rows may lie in several fragments: one with no PARTITION BY on a cut column.
void ScreenWindows(const ParsedExpression &expr, const std::vector<CutColumn> &cuts) {
	if (expr.GetExpressionClass() == ExpressionClass::WINDOW) {
		auto on_cut = false;
		for (auto &partition : expr.Cast<WindowExpression>().Partitions()) {
			on_cut = on_cut || IsCutColumn(*partition, cuts);
		}
		if (!on_cut) {
			Refuse("a window not partitioned by a cut column spans fragments");
		}
	}
	ParsedExpressionIterator::EnumerateChildren(expr,
	                                            [&](const ParsedExpression &child) { ScreenWindows(child, cuts); });
}

class Reaggregate : public SplitCombine {
public:
	Reaggregate(ClientContext &context, SelectNode &top, const std::vector<SplitColumn> &schema,
	            const std::vector<CutColumn> &cuts)
	    : context_(context), cuts_(cuts) {
		from_known_ = FromTables(context, top, from_);
		if (top.qualify) {
			Refuse("QUALIFY");
		}
		if (top.sample) {
			Refuse("a sample");
		}
		if (top.groups.grouping_sets.size() > 1) {
			Refuse("grouping sets");
		}
		for (auto &item : top.select_list) {
			Screen(*item, "the select list");
			if (item->HasAlias()) {
				aliases_.insert(NameOf(item->GetAlias()));
			}
		}
		for (auto &group : top.groups.group_expressions) {
			Screen(*group, "GROUP BY");
		}
		if (top.having) {
			Screen(*top.having, "HAVING");
		}
		for (auto &modifier : top.modifiers) {
			if (modifier->type == ResultModifierType::ORDER_MODIFIER) {
				for (auto &order : modifier->Cast<OrderModifier>().orders) {
					Screen(*order.expression, "ORDER BY");
				}
			} else if (modifier->type != ResultModifierType::LIMIT_MODIFIER) {
				Refuse("SELECT DISTINCT or a LIMIT in percent");
			}
		}
		if (schema.size() != top.select_list.size()) {
			Refuse("the schema has " + std::to_string(schema.size()) + " columns, the statement " +
			       std::to_string(top.select_list.size()));
		}

		groups_ = GroupKeys(context_, top);
		for (auto &item : top.select_list) {
			Collect(*item);
		}
		if (top.having) {
			Collect(*top.having);
		}
		for (auto &modifier : top.modifiers) {
			if (modifier->type == ResultModifierType::ORDER_MODIFIER) {
				for (auto &order : modifier->Cast<OrderModifier>().orders) {
					Collect(*order.expression);
				}
			}
		}
		if (groups_.empty() && partials_.empty()) {
			Refuse("nothing to aggregate");
		}

		auto combine = PartialsQuery(context);
		auto &node = combine->node->Cast<SelectNode>();
		node.select_list.clear();
		for (idx_t i = 0; i < top.select_list.size(); i++) {
			LogicalType type;
			try {
				type = TransformStringToLogicalType(schema[i].type, context);
			} catch (std::exception &) {
				Refuse("schema[" + std::to_string(i) + "].type is not a type");
			}
			auto item = top.select_list[i]->Copy();
			item->SetAlias(Identifier());
			auto cast = make_uniq<CastExpression>(type, Rebuild(*item));
			cast->SetAlias(Identifier(schema[i].name));
			node.select_list.push_back(std::move(cast));
		}
		GroupingSet all;
		for (idx_t i = 0; i < groups_.size(); i++) {
			node.groups.group_expressions.push_back(Column("qod_g" + std::to_string(i)));
			all.insert(ProjectionIndex(i));
		}
		if (!groups_.empty()) {
			node.groups.grouping_sets.push_back(all);
		}
		if (top.having) {
			node.having = Rebuild(*top.having);
		}
		for (auto &modifier : top.modifiers) {
			if (modifier->type == ResultModifierType::ORDER_MODIFIER) {
				auto order = make_uniq<OrderModifier>();
				for (auto &item : modifier->Cast<OrderModifier>().orders) {
					order->orders.emplace_back(item.type, item.null_order, Rebuild(*item.expression));
				}
				node.modifiers.push_back(std::move(order));
			} else {
				node.modifiers.push_back(modifier->Copy());
			}
		}
		combine_ = combine->ToString();
	}

	void Fragment(SelectNode &top) const override {
		top.select_list.clear();
		top.groups.group_expressions.clear();
		top.groups.grouping_sets.clear();
		GroupingSet all;
		for (idx_t i = 0; i < groups_.size(); i++) {
			auto key = groups_[i]->Copy();
			key->SetAlias(Identifier("qod_g" + std::to_string(i)));
			top.select_list.push_back(std::move(key));
			top.groups.group_expressions.push_back(groups_[i]->Copy());
			all.insert(ProjectionIndex(i));
		}
		if (!groups_.empty()) {
			top.groups.grouping_sets.push_back(all);
		}
		for (idx_t i = 0; i < partials_.size(); i++) {
			auto partial = partials_[i]->Copy();
			partial->SetAlias(Identifier("qod_p" + std::to_string(i)));
			top.select_list.push_back(std::move(partial));
		}
		top.aggregate_handling = AggregateHandling::STANDARD_HANDLING;
		top.having = nullptr;
		top.modifiers.clear();
	}

	bool Capped() const override {
		return true;
	}

	std::string Combine() const override {
		return combine_;
	}

private:
	void Collect(const ParsedExpression &expr) {
		if (IsAggregateCall(context_, expr)) {
			Register(expr.Cast<FunctionExpression>());
			return;
		}
		ParsedExpressionIterator::EnumerateChildren(expr, [&](const ParsedExpression &child) { Collect(child); });
	}

	unique_ptr<ParsedExpression> Partial(unique_ptr<ParsedExpression> expr) {
		auto name = "qod_p" + std::to_string(partials_.size());
		partials_.push_back(std::move(expr));
		return Column(name);
	}

	//! A count(DISTINCT x) adds up across fragments only when x is a cut column: then each value lies in
	//! one fragment. x must be that column of a cut reference of the top FROM, as the binder places it:
	//! by its qualifier, or else as the one FROM table that has a column of that name.
	bool OnCutColumn(const ParsedExpression &expr) const {
		if (!from_known_ || expr.GetExpressionClass() != ExpressionClass::COLUMN_REF) {
			return false;
		}
		auto &names = expr.Cast<ColumnRefExpression>().ColumnNames();
		if (names.size() > 2) {
			return false;
		}
		auto column = NameOf(names.back());
		const FromTable *owner = nullptr;
		idx_t owners = 0;
		for (auto &table : from_) {
			auto named = names.size() == 2 ? NameOf(names[0]) == NameOf(Identifier(table.binding))
			                               : table.table->ColumnExists(Identifier(column));
			if (named) {
				owner = &table;
				owners++;
			}
		}
		if (owners != 1) {
			return false;
		}
		for (auto &cut : cuts_) {
			if (cut.ref == owner->ref && FoldIdentifier(cut.column) == column) {
				return true;
			}
		}
		return false;
	}

	void Register(const FunctionExpression &call) {
		for (auto &slot : slots_) {
			if (Same(*slot.first, call, false)) {
				return;
			}
		}
		auto name = NameOf(call.FunctionName());
		auto &qualified = call.GetQualifiedName();
		if (!qualified.Catalog().empty() || !qualified.Schema().empty()) {
			Refuse("a qualified aggregate " + name);
		}
		if (!Decomposable().count(name)) {
			Refuse(name + " does not combine");
		}
		if (call.Filter() || (call.OrderBy() && !call.OrderBy()->orders.empty())) {
			Refuse(name + " with FILTER or ORDER BY");
		}
		auto &arguments = call.GetArguments();
		for (auto &argument : arguments) {
			if (!argument.GetName().empty()) {
				Refuse(name + " with a named argument");
			}
		}
		auto argument = [&]() { return arguments[0].GetExpression().Copy(); };
		unique_ptr<ParsedExpression> combine;
		if (call.Distinct()) {
			if (name != "count" || arguments.size() != 1 || !OnCutColumn(arguments[0].GetExpression())) {
				Refuse(name + "(DISTINCT ...) on anything but a cut column");
			}
			auto partial = call.Copy();
			partial->SetAlias(Identifier());
			combine = make_uniq<CastExpression>(LogicalType::BIGINT, Call("sum", Partial(std::move(partial))));
		} else if (name == "count_star" || (name == "count" && arguments.empty())) {
			if (!arguments.empty()) {
				Refuse("count_star with an argument");
			}
			combine = make_uniq<CastExpression>(LogicalType::BIGINT, Call("sum", Partial(Call("count_star", nullptr))));
		} else if (arguments.size() != 1) {
			Refuse(name + " with " + std::to_string(arguments.size()) + " arguments");
		} else if (name == "count") {
			combine = make_uniq<CastExpression>(LogicalType::BIGINT, Call("sum", Partial(Call("count", argument()))));
		} else if (name == "sum") {
			combine = Call("sum", Partial(Call("sum", argument())));
		} else if (name == "avg") {
			auto sum = make_uniq<CastExpression>(LogicalType::DOUBLE, Call("sum", Partial(Call("sum", argument()))));
			auto count = Call("sum", Partial(Call("count", argument())));
			vector<unique_ptr<ParsedExpression>> operands;
			operands.push_back(std::move(sum));
			operands.push_back(std::move(count));
			combine = make_uniq<FunctionExpression>(Identifier("/"), std::move(operands), nullptr, nullptr, false, true);
		} else {
			// min, max, bool_and, bool_or: the same aggregate over the partials.
			combine = Call(name, Partial(Call(name, argument())));
		}
		auto original = call.Copy();
		slots_.emplace_back(std::move(original), std::move(combine));
	}

	//! The group key `expr` is: an exact match, else the one key that matches it with qualifiers dropped.
	int64_t MatchGroup(const ParsedExpression &expr) const {
		if (expr.GetExpressionClass() == ExpressionClass::CONSTANT) {
			return -1;
		}
		for (idx_t i = 0; i < groups_.size(); i++) {
			if (Same(*groups_[i], expr, false)) {
				return static_cast<int64_t>(i);
			}
		}
		int64_t found = -1;
		idx_t matches = 0;
		for (idx_t i = 0; i < groups_.size(); i++) {
			if (Same(*groups_[i], expr, true)) {
				found = static_cast<int64_t>(i);
				matches++;
			}
		}
		return matches == 1 ? found : -1;
	}

	//! `expr` over qod_partials: group keys become their qod_g column, aggregates their combine, a select
	//! alias stays (HAVING and ORDER BY name it); any other column is neither grouped nor aggregated.
	unique_ptr<ParsedExpression> Rebuild(const ParsedExpression &expr) const {
		auto group = MatchGroup(expr);
		if (group >= 0) {
			return Column("qod_g" + std::to_string(group));
		}
		if (IsAggregateCall(context_, expr)) {
			for (auto &slot : slots_) {
				if (Same(*slot.first, expr, false)) {
					return slot.second->Copy();
				}
			}
			Refuse("an aggregate the walk did not meet");
		}
		if (expr.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
			auto &ref = expr.Cast<ColumnRefExpression>();
			if (!ref.IsQualified() && aliases_.count(NameOf(ref.GetColumnName()))) {
				return expr.Copy();
			}
			Refuse("column " + ref.ToString() + " is neither grouped nor aggregated");
		}
		auto copy = expr.Copy();
		ParsedExpressionIterator::EnumerateChildren(
		    *copy, [&](unique_ptr<ParsedExpression> &child) { child = Rebuild(*child); });
		return copy;
	}

	ClientContext &context_;
	std::vector<CutColumn> cuts_;
	std::vector<FromTable> from_;
	bool from_known_ = false;
	std::set<std::string> aliases_;
	std::vector<unique_ptr<ParsedExpression>> groups_;
	std::vector<unique_ptr<ParsedExpression>> partials_;
	//! Each aggregate of the statement and what the combine computes in its place.
	std::vector<std::pair<unique_ptr<ParsedExpression>, unique_ptr<ParsedExpression>>> slots_;
	std::string combine_;
};

int64_t LimitValue(const unique_ptr<ParsedExpression> &expr, const std::string &what) {
	int64_t value = 0;
	if (!expr) {
		return 0;
	}
	if (!Ordinal(*expr, value) || value < 0 || value > std::numeric_limits<int64_t>::max() / 2) {
		Refuse(what + " that is not a constant count");
	}
	return value;
}

class Concatenate : public SplitCombine {
public:
	Concatenate(ClientContext &context, SelectNode &top, const std::vector<SplitColumn> &schema,
	            const std::vector<CutColumn> &cuts)
	    : context_(context) {
		if (top.groups.grouping_sets.size() > 1) {
			Refuse("grouping sets");
		}
		// GROUP BY ALL groups nothing when its only items with no aggregate are constants. A group lies in
		// one fragment only when a key is a cut column: a constant key, or an expression over the cut
		// column (date_trunc of it), gathers rows of several.
		auto keys = GroupKeys(context, top);
		grouped_ = !keys.empty();
		if (grouped_) {
			auto on_cut = false;
			for (auto &key : keys) {
				on_cut = on_cut || IsCutColumn(*key, cuts);
			}
			if (!on_cut) {
				Refuse("no GROUP BY key is a cut column, so a group may span fragments");
			}
		}
		for (auto &item : top.select_list) {
			ScreenWindows(*item, cuts);
		}
		if (top.qualify) {
			ScreenWindows(*top.qualify, cuts);
		}
		for (auto &modifier : top.modifiers) {
			if (modifier->type == ResultModifierType::ORDER_MODIFIER) {
				for (auto &order : modifier->Cast<OrderModifier>().orders) {
					ScreenWindows(*order.expression, cuts);
				}
			}
		}
		if (!grouped_) {
			auto aggregate = top.having != nullptr;
			for (auto &item : top.select_list) {
				aggregate = aggregate || ContainsAggregate(context, *item);
			}
			for (auto &modifier : top.modifiers) {
				if (modifier->type == ResultModifierType::ORDER_MODIFIER) {
					for (auto &order : modifier->Cast<OrderModifier>().orders) {
						aggregate = aggregate || ContainsAggregate(context, *order.expression);
					}
				}
			}
			if (aggregate) {
				Refuse("an aggregate with no GROUP BY answers one row per fragment");
			}
		}
		for (auto &modifier : top.modifiers) {
			if (modifier->type == ResultModifierType::ORDER_MODIFIER) {
				for (auto &order : modifier->Cast<OrderModifier>().orders) {
					orders_.emplace_back(order.type, order.null_order, OutputPosition(*order.expression, schema));
				}
			} else if (modifier->type == ResultModifierType::LIMIT_MODIFIER) {
				auto &limit = modifier->Cast<LimitModifier>();
				has_limit_ = limit.limit != nullptr;
				limit_ = LimitValue(limit.limit, "a LIMIT");
				offset_ = LimitValue(limit.offset, "an OFFSET");
			} else {
				Refuse("SELECT DISTINCT or a LIMIT in percent");
			}
		}
	}

	void Fragment(SelectNode &top) const override {
		vector<unique_ptr<ResultModifier>> kept;
		for (auto &modifier : top.modifiers) {
			if (modifier->type == ResultModifierType::ORDER_MODIFIER && has_limit_) {
				kept.push_back(std::move(modifier));
			} else if (modifier->type == ResultModifierType::LIMIT_MODIFIER && has_limit_) {
				auto limit = make_uniq<LimitModifier>();
				limit->limit = ConstantExpression::Integer(limit_ + offset_);
				kept.push_back(std::move(limit));
			}
		}
		top.modifiers = std::move(kept);
	}

	bool Capped() const override {
		return !grouped_;
	}

	std::string Combine() const override {
		auto combine = PartialsQuery(context_);
		auto &node = combine->node->Cast<SelectNode>();
		if (!orders_.empty()) {
			auto order = make_uniq<OrderModifier>();
			for (auto &item : orders_) {
				order->orders.emplace_back(std::get<0>(item), std::get<1>(item),
				                           ConstantExpression::Integer(static_cast<int64_t>(std::get<2>(item))));
			}
			node.modifiers.push_back(std::move(order));
		}
		if (has_limit_ || offset_ > 0) {
			auto limit = make_uniq<LimitModifier>();
			if (has_limit_) {
				limit->limit = ConstantExpression::Integer(limit_);
			}
			if (offset_ > 0) {
				limit->offset = ConstantExpression::Integer(offset_);
			}
			node.modifiers.push_back(std::move(limit));
		}
		return combine->ToString();
	}

private:
	//! The 1-based output column an ORDER BY item names: an ordinal, or a name exactly one output
	//! column has. Anything else is not in qod_partials.
	static idx_t OutputPosition(const ParsedExpression &expr, const std::vector<SplitColumn> &schema) {
		int64_t ordinal = 0;
		if (Ordinal(expr, ordinal)) {
			if (ordinal < 1 || static_cast<idx_t>(ordinal) > schema.size()) {
				Refuse("ORDER BY " + std::to_string(ordinal) + " is past the output");
			}
			return static_cast<idx_t>(ordinal);
		}
		if (expr.GetExpressionClass() == ExpressionClass::COLUMN_REF &&
		    !expr.Cast<ColumnRefExpression>().IsQualified()) {
			auto name = NameOf(expr.Cast<ColumnRefExpression>().GetColumnName());
			idx_t found = 0;
			idx_t matches = 0;
			for (idx_t i = 0; i < schema.size(); i++) {
				if (FoldIdentifier(schema[i].name) == name) {
					found = i + 1;
					matches++;
				}
			}
			if (matches == 1) {
				return found;
			}
		}
		Refuse("an ORDER BY on something the statement does not output once");
	}

	ClientContext &context_;
	std::vector<std::tuple<OrderType, OrderByNullType, idx_t>> orders_;
	bool has_limit_ = false;
	bool grouped_ = false;
	int64_t limit_ = 0;
	int64_t offset_ = 0;
};

} // namespace

std::unique_ptr<SplitCombine> MakeSplitCombine(ClientContext &context, const std::string &mode,
                                               SelectStatement &statement, const std::vector<SplitColumn> &schema,
                                               const std::vector<CutColumn> &cuts) {
	if (!statement.node || statement.node->type != QueryNodeType::SELECT_NODE) {
		Refuse("the statement's top is not a SELECT");
	}
	auto &top = statement.node->Cast<SelectNode>();
	if (mode == "reaggregate") {
		return std::make_unique<Reaggregate>(context, top, schema, cuts);
	}
	if (mode == "concatenate") {
		return std::make_unique<Concatenate>(context, top, schema, cuts);
	}
	Refuse("\"" + mode + "\" is neither concatenate nor reaggregate");
}

bool MayAggregate(ClientContext &context, const ParsedExpression &expr) {
	return ContainsAggregate(context, expr);
}

} // namespace qod
