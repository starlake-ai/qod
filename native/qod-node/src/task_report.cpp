#include "task_report.hpp"

#include "json_writer.hpp"
#include "plan_facts.hpp"
#include "stage_functions.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/execution/operator/aggregate/physical_hash_aggregate.hpp"
#include "duckdb/execution/operator/aggregate/physical_perfecthash_aggregate.hpp"
#include "duckdb/execution/operator/filter/physical_filter.hpp"
#include "duckdb/execution/operator/helper/physical_limit.hpp"
#include "duckdb/execution/operator/helper/physical_streaming_limit.hpp"
#include "duckdb/execution/operator/join/physical_comparison_join.hpp"
#include "duckdb/execution/operator/join/physical_join.hpp"
#include "duckdb/execution/operator/order/physical_top_n.hpp"
#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/execution/operator/set/physical_cte.hpp"
#include "duckdb/parallel/pipeline_broadcast_exchange.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/table_filter_set.hpp"

#include <algorithm>
#include <limits>
#include <map>
#include <optional>
#include <stdexcept>

namespace qod {

namespace {

using duckdb::BoundLimitNode;
using duckdb::idx_t;
using duckdb::LimitNodeType;
using duckdb::PhysicalOperator;
using duckdb::PhysicalOperatorType;

//! The plan as it is walked: each operator's description, the operator itself, its parent and the end of its subtree
//! ([index, end) in pre-order).
struct Walk {
	std::vector<ReportOp> ops;
	std::vector<const PhysicalOperator *> nodes;
	std::vector<int64_t> parent;
	std::vector<size_t> end;
};

int64_t Clamp(idx_t value) {
	return value > static_cast<idx_t>(std::numeric_limits<int64_t>::max()) ? std::numeric_limits<int64_t>::max()
	                                                                       : static_cast<int64_t>(value);
}

//! A limit's or an offset's constant: `unset` when it has none, -1 when it is not a constant.
int64_t ConstantOf(const BoundLimitNode &node, int64_t unset) {
	switch (node.Type()) {
	case LimitNodeType::UNSET:
		return unset;
	case LimitNodeType::CONSTANT_VALUE:
		return Clamp(node.GetConstantValue());
	default:
		return -1;
	}
}

void DescribeScan(const duckdb::PhysicalTableScan &scan, ReportOp &out) {
	out.kind = "get";
	auto exchange = InputExchangeOf(scan.bind_data.get());
	if (exchange) {
		// The manager reads an exchange as an Int: one past it names no exchange.
		if (*exchange >= 0 && *exchange <= std::numeric_limits<int32_t>::max()) {
			out.exchange = *exchange;
		}
	} else if (scan.function.get_table_entry) {
		auto table = scan.function.get_table_entry(scan.bind_data.get());
		if (table) {
			out.table = table->ParentCatalog().GetName().GetIdentifierName() + "." +
			            table->ParentSchema().name.GetIdentifierName() + "." + table->name.GetIdentifierName();
		}
	}
	auto name_of = [&](idx_t slot, std::string &name) {
		if (slot >= scan.column_ids.size()) {
			return false;
		}
		auto &column = scan.column_ids[slot];
		if (column.IsVirtualColumn() || column.GetPrimaryIndex() >= scan.names.size()) {
			return false;
		}
		name = scan.names[column.GetPrimaryIndex()];
		return true;
	};
	for (idx_t slot = 0; slot < scan.column_ids.size(); slot++) {
		std::string name;
		if (name_of(slot, name)) {
			out.columns.push_back(name);
		}
	}
	if (scan.table_filters) {
		for (auto &entry : *scan.table_filters) {
			std::string name;
			if (name_of(entry.GetIndex(), name) &&
			    std::find(out.filtered.begin(), out.filtered.end(), name) == out.filtered.end()) {
				out.filtered.push_back(name);
			}
		}
		// Its static filters' terms, as the facts write a get's: what DuckDB added in the task (a join's statistics
		// range) shows beside the facts' own. A join's or a top-n's dynamic filter is no term (filteredBy says it), and
		// an exchange's scan is no table's: its filters name no column, so each is listed as unwritten.
		auto written = ScanFilterTerms(
		    *scan.table_filters, scan.column_ids,
		    [&scan, exchange](const duckdb::ColumnIndex &column) -> std::optional<std::string> {
			    if (exchange || column.GetPrimaryIndex() >= scan.names.size()) {
				    return std::nullopt;
			    }
			    return scan.names[column.GetPrimaryIndex()];
		    },
		    [](const std::string &) { return false; });
		out.terms = std::move(written.terms);
		out.unwritten = std::move(written.unwritten);
	}
}

//! The name a table scan gives column `index` of its output when that column is a whole column of its table: none for
//! a virtual column, a struct field the scan extracts, or any column of an exchange's read.
std::optional<std::string> ScanColumnName(const duckdb::PhysicalTableScan &scan, idx_t index) {
	if (InputExchangeOf(scan.bind_data.get())) {
		return std::nullopt;
	}
	if (!scan.function.projection_pushdown) {
		// The scan answers every column of its function, in order (PhysicalPlanGenerator::CreatePlan(LogicalGet &)).
		if (index >= scan.names.size() || index >= scan.returned_types.size()) {
			return std::nullopt;
		}
		return scan.names[index];
	}
	// Its output is column_ids, or column_ids[projection_ids[i]] when it projects (LogicalGet::ResolveTypes).
	auto slot = index;
	if (!scan.projection_ids.empty()) {
		if (index >= scan.projection_ids.size()) {
			return std::nullopt;
		}
		slot = scan.projection_ids[index];
	}
	if (slot >= scan.column_ids.size()) {
		return std::nullopt;
	}
	auto &column = scan.column_ids[slot];
	if (column.IsVirtualColumn() || column.HasChildren() || column.GetPrimaryIndex() >= scan.names.size()) {
		return std::nullopt;
	}
	return scan.names[column.GetPrimaryIndex()];
}

//! The bare reference under `expr` when `expr` is one, or a cast of one from an integral type to a wider integral type
//! that holds every value of it (compressed materialization's decompress cast, rule G2): such a cast keeps the
//! column's values and their order, so a term on it is a term on the column. None otherwise.
const duckdb::BoundReferenceExpression *ReferenceUnder(const duckdb::Expression &expr) {
	if (expr.GetExpressionClass() == duckdb::ExpressionClass::BOUND_REF) {
		return &expr.Cast<duckdb::BoundReferenceExpression>();
	}
	if (!duckdb::BoundCastExpression::IsCast(expr)) {
		return nullptr;
	}
	auto &cast = expr.Cast<duckdb::BoundFunctionExpression>();
	auto &child = duckdb::BoundCastExpression::Child(cast);
	auto &source = child.GetReturnType();
	auto &target = duckdb::BoundCastExpression::TargetType(cast);
	if (child.GetExpressionClass() != duckdb::ExpressionClass::BOUND_REF || !source.IsIntegral() ||
	    !target.IsIntegral() || (source.IsSigned() && !target.IsSigned()) ||
	    duckdb::GetTypeIdSize(target.InternalType()) <= duckdb::GetTypeIdSize(source.InternalType())) {
		return nullptr;
	}
	return &child.Cast<duckdb::BoundReferenceExpression>();
}

//! The name of column `index` of `op`'s output, traced down through filters (which answer their input's columns) and
//! projections that pass it on as a bare reference (or a widening cast of one, ReferenceUnder) to the table scan that
//! reads it, as that scan names it; none when it does not trace to one.
std::optional<std::string> TracedColumnName(const PhysicalOperator &op, idx_t index) {
	const PhysicalOperator *at = &op;
	for (size_t hops = 0; hops <= kMaxReportDepth; hops++) {
		auto children = at->GetChildren();
		switch (at->type) {
		case PhysicalOperatorType::TABLE_SCAN:
			return ScanColumnName(at->Cast<duckdb::PhysicalTableScan>(), index);
		case PhysicalOperatorType::FILTER:
			if (children.size() != 1) {
				return std::nullopt;
			}
			break;
		case PhysicalOperatorType::PROJECTION: {
			auto &list = at->Cast<duckdb::PhysicalProjection>().select_list;
			auto *reference =
			    children.size() == 1 && index < list.size() && list[index] ? ReferenceUnder(*list[index]) : nullptr;
			if (!reference) {
				return std::nullopt;
			}
			index = reference->Index();
			break;
		}
		default:
			return std::nullopt;
		}
		at = &children[0].get();
	}
	return std::nullopt;
}

//! A filter operator's terms: the column-against-constant conjuncts of its expression, each column named as the table
//! scan below it names it when the column (or a widening cast of it, ReferenceUnder) traces there, else left out and
//! listed as unwritten (past a limit, a join, an exchange's read); an unwritten conjunct's text names each column the
//! same way.
WrittenTerms FilterTerms(const duckdb::PhysicalFilter &filter) {
	auto children = filter.GetChildren();
	if (!filter.expression || children.size() != 1) {
		return {};
	}
	auto &input = children[0].get();
	return ColumnTerms(*filter.expression, [&input](const duckdb::Expression &e) -> std::optional<std::string> {
		auto *reference = ReferenceUnder(e);
		if (!reference) {
			return std::nullopt;
		}
		return TracedColumnName(input, reference->Index());
	});
}

void Describe(const PhysicalOperator &op, int64_t parent, size_t depth, Walk &walk) {
	if (walk.ops.size() >= kMaxReportOps) {
		throw std::length_error("task report: more than " + std::to_string(kMaxReportOps) + " operators");
	}
	if (depth > kMaxReportDepth) {
		throw std::length_error("task report: more than " + std::to_string(kMaxReportDepth) + " levels");
	}
	auto index = walk.ops.size();
	walk.ops.emplace_back();
	walk.nodes.push_back(&op);
	walk.parent.push_back(parent);
	walk.end.push_back(index + 1);
	auto children = op.GetChildren();
	{
		auto &out = walk.ops[index];
		out.physical = duckdb::EnumUtil::ToChars<PhysicalOperatorType>(op.type);
		out.children = static_cast<int64_t>(children.size());
		switch (op.type) {
		case PhysicalOperatorType::TABLE_SCAN:
			DescribeScan(op.Cast<duckdb::PhysicalTableScan>(), out);
			break;
		case PhysicalOperatorType::FILTER:
			out.kind = "filter";
			{
				auto written = FilterTerms(op.Cast<duckdb::PhysicalFilter>());
				out.terms = std::move(written.terms);
				out.unwritten = std::move(written.unwritten);
			}
			break;
		case PhysicalOperatorType::PROJECTION:
			out.kind = "pass";
			break;
		case PhysicalOperatorType::CROSS_PRODUCT:
			out.kind = "cross";
			break;
		case PhysicalOperatorType::HASH_GROUP_BY: {
			auto &aggregate = op.Cast<duckdb::PhysicalHashAggregate>();
			out.kind = "aggregate";
			out.groups = static_cast<int64_t>(aggregate.grouped_aggregate_data.groups.size());
			out.sets = std::max<int64_t>(1, static_cast<int64_t>(aggregate.grouping_sets.size()));
			break;
		}
		case PhysicalOperatorType::PERFECT_HASH_GROUP_BY:
			out.kind = "aggregate";
			out.groups = static_cast<int64_t>(op.Cast<duckdb::PhysicalPerfectHashAggregate>().groups.size());
			out.sets = 1;
			break;
		case PhysicalOperatorType::UNGROUPED_AGGREGATE:
			out.kind = "aggregate";
			out.groups = 0;
			out.sets = 1;
			break;
		case PhysicalOperatorType::LIMIT: {
			auto &limit = op.Cast<duckdb::PhysicalLimit>();
			out.kind = "limit";
			out.limit = ConstantOf(limit.limit_val, -1);
			out.offset = ConstantOf(limit.offset_val, 0);
			out.early = true;
			break;
		}
		case PhysicalOperatorType::STREAMING_LIMIT: {
			auto &limit = op.Cast<duckdb::PhysicalStreamingLimit>();
			out.kind = "limit";
			out.limit = ConstantOf(limit.limit_val, -1);
			out.offset = ConstantOf(limit.offset_val, 0);
			out.early = true;
			break;
		}
		case PhysicalOperatorType::TOP_N: {
			auto &top = op.Cast<duckdb::PhysicalTopN>();
			out.kind = "topn";
			out.limit = Clamp(top.limit);
			out.offset = Clamp(top.offset);
			break;
		}
		case PhysicalOperatorType::ORDER_BY:
			out.kind = "order";
			break;
		case PhysicalOperatorType::WINDOW:
		case PhysicalOperatorType::STREAMING_WINDOW:
			out.kind = "window";
			break;
		case PhysicalOperatorType::UNION:
			out.kind = "union";
			break;
		case PhysicalOperatorType::INOUT_FUNCTION:
			out.kind = IsExchangeSend(op) ? "send" : "other";
			break;
		case PhysicalOperatorType::HASH_JOIN:
		case PhysicalOperatorType::NESTED_LOOP_JOIN:
		case PhysicalOperatorType::PIECEWISE_MERGE_JOIN:
		case PhysicalOperatorType::BLOCKWISE_NL_JOIN:
		case PhysicalOperatorType::IE_JOIN: {
			auto join = dynamic_cast<const duckdb::PhysicalJoin *>(&op);
			out.kind = join ? "join" : "other";
			if (join) {
				out.join = duckdb::EnumUtil::ToChars<duckdb::JoinType>(join->join_type);
			}
			break;
		}
		default:
			out.kind = "other";
			break;
		}
	}
	for (auto &child : children) {
		Describe(child.get(), static_cast<int64_t>(index), depth + 1, walk);
	}
	walk.end[index] = walk.ops.size();
}

//! The pre-order index of each child of the operator at `index`.
std::vector<size_t> ChildrenOf(const Walk &walk, size_t index) {
	std::vector<size_t> out;
	auto next = index + 1;
	for (int64_t c = 0; c < walk.ops[index].children; c++) {
		out.push_back(next);
		next = walk.end[next];
	}
	return out;
}

//! Marks the operators of the pipeline that the operator at `index` is on, as DuckDB 2.0.1 builds pipelines
//! (PhysicalOperator::BuildPipelines and its overrides): an operator is on its parent's pipeline; a sink is the
//! source of that pipeline and its children feed pipelines of their own, except where an override continues one.
void MarkStreamed(Walk &walk, size_t index) {
	walk.ops[index].streamed = true;
	auto &op = *walk.nodes[index];
	auto children = ChildrenOf(walk, index);
	switch (op.type) {
	case PhysicalOperatorType::UNION:
		// PhysicalUnion: child 0 continues the pipeline. Every later child is built into a union pipeline whose sinks'
		// pipelines only that union pipeline waits for, so the root can stream, and a client's close cancel them,
		// before they finish: each later child is marked whole (A2).
		for (size_t c = 0; c < children.size(); c++) {
			if (c == 0) {
				MarkStreamed(walk, children[c]);
				continue;
			}
			for (auto at = children[c]; at < walk.end[children[c]]; at++) {
				walk.ops[at].streamed = true;
			}
		}
		return;
	case PhysicalOperatorType::CTE:
		// PhysicalCTE: its definition (child 0) sinks into it; its body (child 1) continues the pipeline.
		if (children.size() == 2) {
			MarkStreamed(walk, children[1]);
		}
		return;
	case PhysicalOperatorType::LEFT_DELIM_JOIN:
		// PhysicalLeftDelimJoin: its own children sink into it; its join (GetChildren: children, join, distinct)
		// continues the pipeline under its own rule.
		if (children.size() >= 2) {
			MarkStreamed(walk, children[children.size() - 2]);
		}
		return;
	case PhysicalOperatorType::RIGHT_DELIM_JOIN:
		// PhysicalRightDelimJoin: its join is on the pipeline, and that join's child 0 only (BuildJoinPipelines).
		if (children.size() >= 2) {
			auto join = children[children.size() - 2];
			walk.ops[join].streamed = true;
			auto join_children = ChildrenOf(walk, join);
			if (!join_children.empty()) {
				MarkStreamed(walk, join_children[0]);
			}
		}
		return;
	case PhysicalOperatorType::IE_JOIN:
	case PhysicalOperatorType::ASOF_JOIN:
		// Both children sink into the join.
		return;
	case PhysicalOperatorType::HASH_JOIN:
	case PhysicalOperatorType::NESTED_LOOP_JOIN:
	case PhysicalOperatorType::PIECEWISE_MERGE_JOIN:
	case PhysicalOperatorType::BLOCKWISE_NL_JOIN:
	case PhysicalOperatorType::CROSS_PRODUCT:
	case PhysicalOperatorType::POSITIONAL_JOIN:
		// PhysicalJoin::BuildJoinPipelines: child 0 continues the pipeline, child 1 sinks into the join.
		if (!children.empty()) {
			MarkStreamed(walk, children[0]);
		}
		return;
	default:
		if (op.IsSink()) {
			return;
		}
		for (auto child : children) {
			MarkStreamed(walk, child);
		}
		return;
	}
}

bool Holds(const Walk &walk, size_t ancestor, size_t index) {
	return index >= ancestor && index < walk.end[ancestor];
}

//! The operators that may cut each operator's rows while it runs: a join's filter pushdown into a scan's own dynamic
//! filter set or into one of its disjunction alternatives (a CTE runtime filter), a top-n's dynamic filter (its
//! scans), a materialized CTE whose exchange stops its definition once no consumer reads it (every operator of the
//! definition, B2).
std::vector<std::vector<size_t>> MarkersOf(const Walk &walk) {
	std::vector<std::vector<size_t>> markers(walk.ops.size());
	std::vector<size_t> scans;
	for (size_t i = 0; i < walk.ops.size(); i++) {
		if (walk.ops[i].kind == "get") {
			scans.push_back(i);
		}
	}
	auto mark_gets_in = [&](size_t marker, size_t from, size_t to) {
		for (auto scan : scans) {
			if (scan >= from && scan < to) {
				markers[scan].push_back(marker);
			}
		}
	};
	for (size_t i = 0; i < walk.ops.size(); i++) {
		auto &op = *walk.nodes[i];
		if (op.type == PhysicalOperatorType::TOP_N && op.Cast<duckdb::PhysicalTopN>().dynamic_filter) {
			mark_gets_in(i, i + 1, walk.end[i]);
		}
		if (op.type == PhysicalOperatorType::CTE) {
			auto &cte = op.Cast<duckdb::PhysicalCTE>();
			auto children = ChildrenOf(walk, i);
			if (cte.exchange && !cte.exchange->RunToCompletion() && !children.empty()) {
				for (auto at = children[0]; at < walk.end[children[0]]; at++) {
					markers[at].push_back(i);
				}
			}
		}
		auto join = dynamic_cast<const duckdb::PhysicalComparisonJoin *>(&op);
		if (!join || !join->filter_pushdown) {
			continue;
		}
		for (auto &probe : join->filter_pushdown->probe_info) {
			if (!probe.dynamic_filters) {
				continue;
			}
			for (auto scan : scans) {
				if (walk.nodes[scan]->type != PhysicalOperatorType::TABLE_SCAN) {
					continue;
				}
				auto &filters = walk.nodes[scan]->Cast<duckdb::PhysicalTableScan>().dynamic_filters;
				if (!filters) {
					continue;
				}
				auto filtered = filters.get() == probe.dynamic_filters.get();
				if (!filtered) {
					for (auto &alternative : filters->GetDisjunctionFilters()) {
						filtered = filtered || &alternative.get() == probe.dynamic_filters.get();
					}
				}
				if (filtered) {
					markers[scan].push_back(i);
				}
			}
		}
	}
	return markers;
}

//! Of the operators that cut an operator's rows, the one that stops the most keys teaching. A key holding the operator
//! teaches nothing unless the marking operator lies in its subtree, so a mark stops the operator's ancestors strictly
//! below where the marker meets the operator (the marker itself when it is an ancestor): the mark meeting it highest
//! stops every key any of the others stops. Among marks meeting it as high, one that is not an ancestor of the
//! operator is kept, then the first.
int64_t ChosenMark(const Walk &walk, size_t marked, const std::vector<size_t> &markers) {
	int64_t chosen = -1;
	size_t chosen_meet = 0;
	bool chosen_ancestor = false;
	for (auto marker : markers) {
		auto ancestor = Holds(walk, marker, marked);
		// Where the marker meets the operator: the deepest ancestor of the operator whose subtree holds the marker.
		size_t meet = marker;
		if (!ancestor) {
			auto at = walk.parent[marked];
			while (at >= 0 && !Holds(walk, static_cast<size_t>(at), marker)) {
				at = walk.parent[static_cast<size_t>(at)];
			}
			if (at < 0) {
				continue;
			}
			meet = static_cast<size_t>(at);
		}
		auto better = chosen < 0 || meet < chosen_meet || (meet == chosen_meet && chosen_ancestor && !ancestor);
		if (better) {
			chosen = static_cast<int64_t>(marker);
			chosen_meet = meet;
			chosen_ancestor = ancestor;
		}
	}
	return chosen;
}

bool Align(const duckdb::ProfilingNode &node, std::vector<ReportOp> &ops, size_t &at) {
	if (at >= ops.size()) {
		return false;
	}
	auto &metrics = node.GetOperatorMetrics();
	auto &op = ops[at];
	std::string physical;
	try {
		physical = duckdb::EnumUtil::ToChars<PhysicalOperatorType>(metrics.operator_type);
	} catch (...) {
		return false;
	}
	if (physical != op.physical || static_cast<int64_t>(node.children.size()) != op.children) {
		return false;
	}
	op.rows = Clamp(metrics.elements_returned);
	at++;
	for (auto &child : node.children) {
		if (!child || !Align(*child, ops, at)) {
			return false;
		}
	}
	return true;
}

} // namespace

std::vector<ReportOp> DescribePlan(const PhysicalOperator &root) {
	Walk walk;
	Describe(root, -1, 1, walk);
	MarkStreamed(walk, 0);
	auto markers = MarkersOf(walk);
	for (size_t marked = 0; marked < walk.ops.size(); marked++) {
		walk.ops[marked].filtered_by = ChosenMark(walk, marked, markers[marked]);
	}
	return std::move(walk.ops);
}

bool ReadCounts(const duckdb::ProfilingNode &profile, std::vector<ReportOp> &ops) {
	if (ops.empty()) {
		return false;
	}
	auto root = &profile;
	if (profile.GetOperatorMetrics().operator_type == PhysicalOperatorType::RESULT_COLLECTOR &&
	    profile.children.size() == 1 && profile.children[0] &&
	    ops[0].physical != duckdb::EnumUtil::ToChars<PhysicalOperatorType>(PhysicalOperatorType::RESULT_COLLECTOR)) {
		root = profile.children[0].get();
	}
	auto counted = ops;
	size_t at = 0;
	if (!Align(*root, counted, at) || at != counted.size()) {
		return false;
	}
	ops = std::move(counted);
	return true;
}

std::string ReportJson(const std::vector<ReportOp> &ops) {
	std::vector<JsonValue> items;
	items.reserve(ops.size());
	auto strings = [](const std::vector<std::string> &values) {
		std::vector<JsonValue> out;
		for (auto &value : values) {
			out.push_back(JsonString(value));
		}
		return JsonArray(std::move(out));
	};
	for (auto &op : ops) {
		if (op.rows < 0) {
			throw std::invalid_argument("task report: an operator's rows were not read");
		}
		std::map<std::string, JsonValue> out;
		out["kind"] = JsonString(op.kind);
		out["physical"] = JsonString(op.physical);
		out["children"] = JsonInt(std::max<int64_t>(0, op.children));
		out["rows"] = JsonInt(op.rows);
		if (!op.join.empty()) {
			out["join"] = JsonString(op.join);
		}
		if (!op.table.empty()) {
			out["table"] = JsonString(op.table);
		}
		if (!op.columns.empty()) {
			out["columns"] = strings(op.columns);
		}
		if (!op.filtered.empty()) {
			out["filtered"] = strings(op.filtered);
		}
		if (!op.terms.empty()) {
			out["terms"] = JsonArray(op.terms);
		}
		if (!op.unwritten.empty()) {
			out["unwritten"] = JsonArray(op.unwritten);
		}
		if (op.exchange >= 0) {
			out["exchange"] = JsonInt(op.exchange);
		}
		if (op.groups >= 0) {
			out["groups"] = JsonInt(op.groups);
		}
		if (op.sets >= 0) {
			out["sets"] = JsonInt(op.sets);
		}
		if (op.kind == "limit" || op.kind == "topn") {
			out["limit"] = JsonInt(std::max<int64_t>(-1, op.limit));
			out["offset"] = JsonInt(std::max<int64_t>(-1, op.offset));
		}
		if (op.early) {
			out["early"] = JsonBool(true);
		}
		if (op.filtered_by >= 0) {
			out["filteredBy"] = JsonInt(op.filtered_by);
		}
		if (op.streamed) {
			out["streamed"] = JsonBool(true);
		}
		items.push_back(JsonObject(std::move(out)));
	}
	std::map<std::string, JsonValue> report;
	report["ops"] = JsonArray(std::move(items));
	return CanonicalJson(JsonObject(std::move(report)));
}

} // namespace qod
