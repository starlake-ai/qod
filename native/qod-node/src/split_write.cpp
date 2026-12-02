#include "split_write.hpp"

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
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/at_clause.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"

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

} // namespace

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

	std::unique_ptr<SplitCombine> combine;
	if (!mode.empty()) {
		std::vector<CutColumn> cut_columns;
		for (auto &cut : cuts) {
			auto &base = *probe.refs[cut.ref].ref;
			auto binding = base.alias.empty() ? base.GetQualifiedName().Name() : base.alias;
			cut_columns.push_back({binding.GetIdentifierName(), cut.column, &base});
		}
		combine = MakeSplitCombine(context, mode, probe.statements[0]->Cast<SelectStatement>(), schema, cut_columns);
	}

	std::vector<JsonValue> written;
	for (int64_t f = 0; f < fragments; f++) {
		// A fresh parse per fragment: the same text walks to the same references.
		auto walk = WalkSelect(context, sql);
		if (snapshot) {
			for (auto &ref : walk.refs) {
				ref.ref->at_clause =
				    make_uniq<AtClause>(Identifier("version"), ConstantExpression::Integer(snapshot->integer));
			}
		}
		for (auto &cut : cuts) {
			Wrap(*walk.refs[cut.ref].slot, cut, cut.ranges[static_cast<idx_t>(f)]);
		}
		if (combine) {
			combine->Fragment(walk.statements[0]->Cast<SelectStatement>().node->Cast<SelectNode>());
		}
		written.push_back(JsonString(walk.statements[0]->ToString()));
	}
	return CanonicalJson(JsonObject({{"v", JsonInt(kSplitWriteVersion)},
	                                 {"fragments", JsonArray(std::move(written))},
	                                 {"combine", JsonString(combine ? combine->Combine() : std::string())}}));
}

} // namespace qod
