#include "split_plan.hpp"

#include "column_policies.hpp"
#include "json_writer.hpp"
#include "split_ast.hpp"

#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry_retriever.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_between_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_dependent_join.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_join.hpp"
#include "duckdb/planner/operator/logical_window.hpp"

#include <algorithm>
#include <array>
#include <map>
#include <functional>
#include <set>
#include <string>
#include <vector>

namespace qod {

using namespace duckdb;

namespace {

//! The aggregates whose partials merge (spec, "Partial aggregates and the combine"), by bound name.
const std::set<std::string> &Decomposable() {
	static const std::set<std::string> names = {"sum", "sum_no_overflow", "count", "count_star", "min",
	                                            "max", "avg",             "bool_and", "bool_or"};
	return names;
}

//! What the walk over the bound plan found.
struct PlanFacts {
	bool unsupported = false;
	int aggregates = 0;
	bool grouping_sets = false;
	bool inconsistent = false;
	bool unpartitioned_window = false;
	//! An ORDER BY on the top chain with no LIMIT above it.
	bool order_without_limit = false;
	//! An ORDER BY, a LIMIT on the top chain.
	bool order_by = false;
	bool limit = false;
	//! The one aggregate's group count, and whether each of its aggregates decomposes.
	idx_t groups = 0;
	bool all_decomposable = true;
	bool lone_count_distinct = false;
	//! The tables the plan reads, as (catalog, schema, table).
	std::vector<std::array<std::string, 3>> tables;
	//! The MARK joins whose mark can be NULL (an IN, not an EXISTS), by mark index.
	std::set<idx_t> nullable_marks;
	//! A nullable mark used other than as a positive filter conjunct.
	std::set<idx_t> misused_marks;
	//! How many times each CTE is read: a CTE read twice is its tables read twice, which no range cut
	//! of one reference reproduces.
	std::map<idx_t, idx_t> cte_reads;
};

//! The operators a split reproduces below the top chain of projections, ORDER BY and LIMIT.
bool AllowedBelowTop(LogicalOperatorType type) {
	switch (type) {
	case LogicalOperatorType::LOGICAL_PROJECTION:
	case LogicalOperatorType::LOGICAL_FILTER:
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
	case LogicalOperatorType::LOGICAL_WINDOW:
	case LogicalOperatorType::LOGICAL_GET:
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
	case LogicalOperatorType::LOGICAL_ANY_JOIN:
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
	case LogicalOperatorType::LOGICAL_DEPENDENT_JOIN:
	case LogicalOperatorType::LOGICAL_DELIM_JOIN:
	case LogicalOperatorType::LOGICAL_DELIM_GET:
	case LogicalOperatorType::LOGICAL_EMPTY_RESULT:
	case LogicalOperatorType::LOGICAL_DUMMY_SCAN:
	case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
	case LogicalOperatorType::LOGICAL_CTE_REF:
		return true;
	default:
		return false;
	}
}

class PlanWalker {
public:
	explicit PlanWalker(PlanFacts &facts) : facts_(facts) {
	}

	//! The top chain: projections, ORDER BY and LIMIT above everything else.
	void Top(LogicalOperator &op, bool limit_above) {
		switch (op.type) {
		case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
			// DuckDB 2.0 binds every CTE materialized: its body below, its main query still the top.
			if (op.children.size() != 2) {
				facts_.unsupported = true;
				return;
			}
			Expressions(op);
			Below(*op.children[0]);
			Top(*op.children[1], limit_above);
			return;
		case LogicalOperatorType::LOGICAL_PROJECTION:
		case LogicalOperatorType::LOGICAL_ORDER_BY:
		case LogicalOperatorType::LOGICAL_LIMIT: {
			Expressions(op);
			if (op.type == LogicalOperatorType::LOGICAL_ORDER_BY) {
				facts_.order_by = true;
				order_on_top_ = order_on_top_ || !limit_above;
			}
			if (op.type == LogicalOperatorType::LOGICAL_LIMIT) {
				facts_.limit = true;
			}
			if (op.children.size() != 1) {
				facts_.unsupported = true;
				return;
			}
			Top(*op.children[0], limit_above || op.type == LogicalOperatorType::LOGICAL_LIMIT);
			return;
		}
		default:
			Below(op);
			return;
		}
	}

	void Finish() {
		facts_.order_without_limit = order_on_top_ && facts_.aggregates == 0;
	}

private:
	void Below(LogicalOperator &op) {
		if (!AllowedBelowTop(op.type)) {
			facts_.unsupported = true;
		}
		switch (op.type) {
		case LogicalOperatorType::LOGICAL_GET: {
			auto table = op.Cast<LogicalGet>().GetTable();
			if (!table) {
				// A table function: read_parquet(...), range(...).
				facts_.unsupported = true;
			} else {
				facts_.tables.push_back({table->ParentCatalog().GetName().GetIdentifierName(),
				                         table->ParentSchema().name.GetIdentifierName(),
				                         table->name.GetIdentifierName()});
			}
			break;
		}
		case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
			auto &aggregate = op.Cast<LogicalAggregate>();
			facts_.aggregates++;
			facts_.groups = aggregate.groups.size();
			if (aggregate.grouping_sets.size() > 1) {
				facts_.grouping_sets = true;
			}
			idx_t distinct_counts = 0;
			for (auto &expr : aggregate.expressions) {
				if (expr->GetExpressionClass() != ExpressionClass::BOUND_AGGREGATE) {
					facts_.all_decomposable = false;
					continue;
				}
				auto &bound = expr->Cast<BoundAggregateExpression>();
				auto name = bound.Function().GetName().GetIdentifierName();
				if (name == "count" && bound.IsDistinct() && !bound.GetFilter() && !bound.GetOrderBys()) {
					distinct_counts++;
				}
				if (!Decomposable().count(name) || bound.IsDistinct() || bound.GetFilter() || bound.GetOrderBys()) {
					facts_.all_decomposable = false;
				}
			}
			facts_.lone_count_distinct = aggregate.groups.empty() && aggregate.expressions.size() == 1 && distinct_counts == 1;
			break;
		}
		case LogicalOperatorType::LOGICAL_CTE_REF:
			facts_.cte_reads[op.Cast<LogicalCTERef>().cte_index.index]++;
			break;
		case LogicalOperatorType::LOGICAL_WINDOW:
			for (auto &expr : op.expressions) {
				if (expr->GetExpressionClass() == ExpressionClass::BOUND_WINDOW &&
				    expr->Cast<BoundWindowExpression>().Partitions().empty()) {
					facts_.unpartitioned_window = true;
				}
			}
			break;
		case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
		case LogicalOperatorType::LOGICAL_DEPENDENT_JOIN:
		case LogicalOperatorType::LOGICAL_ANY_JOIN: {
			auto &join = op.Cast<LogicalJoin>();
			if (join.join_type == JoinType::MARK) {
				// An EXISTS never marks NULL; an IN does, and then only a positive filter on its mark gives
				// what one node gives.
				// An EXISTS binds as a dependent join with no condition; an IN carries its comparison.
				auto exists = op.type == LogicalOperatorType::LOGICAL_DEPENDENT_JOIN &&
				              !op.Cast<LogicalDependentJoin>().condition;
				if (!exists) {
					facts_.nullable_marks.insert(join.mark_index.index);
				}
			}
			break;
		}
		default:
			break;
		}
		if (op.type == LogicalOperatorType::LOGICAL_FILTER) {
			FilterExpressions(op.Cast<LogicalFilter>());
		} else {
			Expressions(op);
		}
		for (auto &child : op.children) {
			Below(*child);
		}
	}

	//! A filter's conjuncts: a bare mark is the one use of a mark that stays what one node gives.
	void FilterExpressions(LogicalFilter &filter) {
		std::function<void(duckdb::Expression &)> conjunct = [&](duckdb::Expression &expr) {
			if (expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
				for (auto &child : expr.Cast<BoundConjunctionExpression>().GetChildren()) {
					conjunct(*child);
				}
				return;
			}
			if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
				Functions(expr);
				return;
			}
			Visit(expr);
		};
		for (auto &expr : filter.expressions) {
			conjunct(*expr);
		}
	}

	void Expressions(LogicalOperator &op) {
		LogicalOperatorVisitor::EnumerateExpressions(op, [&](unique_ptr<duckdb::Expression> *expr) {
			Visit(**expr);
		});
	}

	//! An expression anywhere but as a filter conjunct: any mark it reads is misused.
	void Visit(duckdb::Expression &expr) {
		if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			marks_read_.push_back(expr.Cast<BoundColumnRefExpression>().Binding().table_index.index);
		}
		Functions(expr);
		ExpressionIterator::EnumerateChildren(expr, [&](duckdb::Expression &child) { Visit(child); });
	}

	//! The stability of every function `expr` calls.
	void Functions(duckdb::Expression &expr) {
		switch (expr.GetExpressionClass()) {
		case ExpressionClass::BOUND_FUNCTION:
			if (expr.Cast<BoundFunctionExpression>().Function().GetStability() != FunctionStability::CONSISTENT) {
				facts_.inconsistent = true;
			}
			break;
		case ExpressionClass::BOUND_AGGREGATE:
			if (expr.Cast<BoundAggregateExpression>().Function().GetStability() != FunctionStability::CONSISTENT) {
				facts_.inconsistent = true;
			}
			break;
		case ExpressionClass::BOUND_WINDOW: {
			auto &window = expr.Cast<BoundWindowExpression>();
			if (window.AggregateFunction() && window.AggregateFunction()->GetStability() != FunctionStability::CONSISTENT) {
				facts_.inconsistent = true;
			}
			break;
		}
		default:
			break;
		}
	}

public:
	//! The marks read anywhere but as a bare filter conjunct, by table index (checked once the walk
	//! has seen every MARK join).
	std::vector<idx_t> marks_read_;

private:
	PlanFacts &facts_;
	bool order_on_top_ = false;
};

//! Where a column binding comes from: a column of a table scan, traced down through projections and
//! CTEs (never through an aggregate or a window, whose outputs are new values).
struct ColumnOrigin {
	LogicalGet *get = nullptr;
	std::string column;
};

class Bindings {
public:
	void Build(LogicalOperator &op) {
		if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE && op.children.size() == 2) {
			// The body first, its outputs registered, then the main query that reads them.
			Build(*op.children[0]);
			auto &cte = op.Cast<LogicalMaterializedCTE>();
			bodies_[cte.table_index.index] = op.children[0].get();
			std::vector<ColumnOrigin> outputs;
			for (auto &binding : op.children[0]->GetColumnBindings()) {
				outputs.push_back(Resolve(binding));
			}
			cte_outputs_[cte.table_index.index] = std::move(outputs);
			Build(*op.children[1]);
			return;
		}
		for (auto &child : op.children) {
			Build(*child);
		}
		switch (op.type) {
		case LogicalOperatorType::LOGICAL_GET: {
			auto &get = op.Cast<LogicalGet>();
			if (!get.GetTable()) {
				break;
			}
			gets.push_back(&get);
			auto &ids = get.GetColumnIds();
			for (idx_t i = 0; i < ids.size(); i++) {
				if (ids[i].IsRowIdColumn()) {
					continue;
				}
				origins_[{get.table_index.index, i}] = ColumnOrigin {&get, get.GetColumnName(ids[i]).GetIdentifierName()};
			}
			break;
		}
		case LogicalOperatorType::LOGICAL_PROJECTION: {
			auto &projection = op.Cast<LogicalProjection>();
			for (idx_t i = 0; i < projection.expressions.size(); i++) {
				auto origin = Resolve(*projection.expressions[i]);
				if (origin.get) {
					origins_[{projection.table_index.index, i}] = origin;
				}
			}
			break;
		}
		case LogicalOperatorType::LOGICAL_CTE_REF: {
			auto &ref = op.Cast<LogicalCTERef>();
			auto outputs = cte_outputs_.find(ref.cte_index.index);
			if (outputs != cte_outputs_.end()) {
				for (idx_t i = 0; i < outputs->second.size(); i++) {
					if (outputs->second[i].get) {
						origins_[{ref.table_index.index, i}] = outputs->second[i];
					}
				}
			}
			break;
		}
		default:
			break;
		}
	}

	ColumnOrigin Resolve(const ColumnBinding &binding) const {
		auto found = origins_.find({binding.table_index.index, binding.column_index.GetIndex()});
		return found == origins_.end() ? ColumnOrigin() : found->second;
	}

	//! The origin of `expr` when it is a bare column reference.
	ColumnOrigin Resolve(const duckdb::Expression &expr) const {
		if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			return Resolve(expr.Cast<BoundColumnRefExpression>().Binding());
		}
		return ColumnOrigin();
	}

	//! The CTE body a CTE reference reads.
	LogicalOperator *Body(idx_t cte_index) const {
		auto found = bodies_.find(cte_index);
		return found == bodies_.end() ? nullptr : found->second;
	}

	//! The table scans, in the order the walk met them (children first, left to right).
	std::vector<LogicalGet *> gets;

private:
	std::map<std::pair<idx_t, idx_t>, ColumnOrigin> origins_;
	std::map<idx_t, std::vector<ColumnOrigin>> cte_outputs_;
	std::map<idx_t, LogicalOperator *> bodies_;
};

//! Whether `target` lies under `op`, and if so whether an aggregate or a window stands between them:
//! a filter above one does not prune the rows it reads (a window over d, filtered on d after it, still
//! reads every d).
bool PathTo(const Bindings &bindings, LogicalOperator &op, LogicalGet *target, bool &crosses) {
	if (&op == static_cast<LogicalOperator *>(target)) {
		return true;
	}
	auto through = op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY ||
	               op.type == LogicalOperatorType::LOGICAL_WINDOW;
	std::vector<LogicalOperator *> next;
	for (auto &child : op.children) {
		next.push_back(child.get());
	}
	if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
		auto body = bindings.Body(op.Cast<LogicalCTERef>().cte_index.index);
		if (body) {
			next.push_back(body);
		}
	}
	for (auto *child : next) {
		bool below = false;
		if (PathTo(bindings, *child, target, below)) {
			crosses = below || through;
			return true;
		}
	}
	return false;
}

//! One conjunct that compares a column of one scan with constants: what the manager prunes files with.
struct ColumnFilter {
	ColumnOrigin origin;
	std::string op;
	//! Copies of the constant sides, evaluated only by AnswerSplit.
	std::vector<unique_ptr<duckdb::Expression>> constants;
};

ColumnFilter MakeFilter(const ColumnOrigin &origin, std::string op, const duckdb::Expression &constant) {
	ColumnFilter filter {origin, std::move(op), {}};
	filter.constants.push_back(constant.Copy());
	return filter;
}

std::string ComparisonText(ExpressionType type) {
	switch (type) {
	case ExpressionType::COMPARE_EQUAL:
		return "=";
	case ExpressionType::COMPARE_LESSTHAN:
		return "<";
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		return "<=";
	case ExpressionType::COMPARE_GREATERTHAN:
		return ">";
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		return ">=";
	default:
		return "";
	}
}

ExpressionType Flipped(ExpressionType type) {
	switch (type) {
	case ExpressionType::COMPARE_LESSTHAN:
		return ExpressionType::COMPARE_GREATERTHAN;
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		return ExpressionType::COMPARE_GREATERTHANOREQUALTO;
	case ExpressionType::COMPARE_GREATERTHAN:
		return ExpressionType::COMPARE_LESSTHAN;
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		return ExpressionType::COMPARE_LESSTHANOREQUALTO;
	default:
		return type;
	}
}

//! A side DuckDB can fold into a constant (a literal, a cast, a date expression): no column, nothing
//! volatile. Evaluated later, by AnswerSplit, never here.
bool IsConstant(const duckdb::Expression &expr) {
	return expr.IsFoldable();
}

std::vector<ColumnFilter> FiltersOf(const Bindings &bindings, const duckdb::Expression &expr) {
	std::vector<ColumnFilter> out;
	auto type = expr.GetExpressionType();
	if (type == ExpressionType::CONJUNCTION_AND) {
		for (auto &child : expr.Cast<BoundConjunctionExpression>().GetChildren()) {
			for (auto &filter : FiltersOf(bindings, *child)) {
				out.push_back(std::move(filter));
			}
		}
		return out;
	}
	if (type == ExpressionType::COMPARE_BETWEEN && expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
		auto &between = expr.Cast<BoundFunctionExpression>();
		auto origin = bindings.Resolve(BoundBetweenExpression::Input(between));
		auto &lower = BoundBetweenExpression::LowerBound(between);
		auto &upper = BoundBetweenExpression::UpperBound(between);
		if (origin.get && IsConstant(lower) && IsConstant(upper)) {
			out.push_back(MakeFilter(origin, BoundBetweenExpression::LowerInclusive(between) ? ">=" : ">", lower));
			out.push_back(MakeFilter(origin, BoundBetweenExpression::UpperInclusive(between) ? "<=" : "<", upper));
		}
		return out;
	}
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION && BoundComparisonExpression::IsComparison(expr)) {
		auto &comparison = expr.Cast<BoundFunctionExpression>();
		auto &left = BoundComparisonExpression::Left(comparison);
		auto &right = BoundComparisonExpression::Right(comparison);
		auto origin = bindings.Resolve(left);
		if (origin.get && IsConstant(right) && !ComparisonText(type).empty()) {
			out.push_back(MakeFilter(origin, ComparisonText(type), right));
			return out;
		}
		origin = bindings.Resolve(right);
		if (origin.get && IsConstant(left) && !ComparisonText(Flipped(type)).empty()) {
			out.push_back(MakeFilter(origin, ComparisonText(Flipped(type)), left));
		}
		return out;
	}
	if (type == ExpressionType::COMPARE_IN && expr.GetExpressionClass() == ExpressionClass::BOUND_OPERATOR) {
		auto &children = expr.Cast<BoundOperatorExpression>().GetChildren();
		if (children.empty()) {
			return out;
		}
		auto origin = bindings.Resolve(*children[0]);
		if (!origin.get) {
			return out;
		}
		ColumnFilter in {origin, "in", {}};
		for (idx_t i = 1; i < children.size(); i++) {
			if (!IsConstant(*children[i])) {
				return out;
			}
			in.constants.push_back(children[i]->Copy());
		}
		out.push_back(std::move(in));
	}
	return out;
}

//! Every column of a scan `expr` reads, through the bindings.
void ColumnsOf(const Bindings &bindings, const duckdb::Expression &expr, std::vector<ColumnOrigin> &out) {
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
		auto origin = bindings.Resolve(expr);
		if (origin.get) {
			out.push_back(origin);
		}
	}
	ExpressionIterator::EnumerateChildren(expr,
	                                      [&](const duckdb::Expression &child) { ColumnsOf(bindings, child, out); });
}

//! Per scan: its filters and the columns its conditions use (WHERE, GROUP BY, equality joins).
struct ScanFacts {
	std::vector<ColumnFilter> filters;
	std::set<std::string> keys;
};

void CollectScanFacts(const Bindings &bindings, LogicalOperator &op, std::map<LogicalGet *, ScanFacts> &out) {
	if (op.type == LogicalOperatorType::LOGICAL_FILTER) {
		for (auto &expr : op.expressions) {
			std::vector<ColumnOrigin> used;
			ColumnsOf(bindings, *expr, used);
			for (auto &origin : used) {
				out[origin.get].keys.insert(origin.column);
			}
			for (auto &filter : FiltersOf(bindings, *expr)) {
				bool crosses = false;
				if (PathTo(bindings, op, filter.origin.get, crosses) && !crosses) {
					out[filter.origin.get].filters.push_back(std::move(filter));
				}
			}
		}
	} else if (op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		for (auto &group : op.Cast<LogicalAggregate>().groups) {
			auto origin = bindings.Resolve(*group);
			if (origin.get) {
				out[origin.get].keys.insert(origin.column);
			}
		}
	} else if (op.type == LogicalOperatorType::LOGICAL_WINDOW) {
		for (auto &expr : op.expressions) {
			if (expr->GetExpressionClass() != ExpressionClass::BOUND_WINDOW) {
				continue;
			}
			for (auto &key : expr->Cast<BoundWindowExpression>().Partitions()) {
				auto origin = bindings.Resolve(*key);
				if (origin.get) {
					out[origin.get].keys.insert(origin.column);
				}
			}
		}
	} else if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		for (auto &condition : op.Cast<LogicalComparisonJoin>().conditions) {
			if (!condition.IsComparison() || condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL) {
				continue;
			}
			for (auto *side : {&condition.GetLHS(), &condition.GetRHS()}) {
				auto origin = bindings.Resolve(*side);
				if (origin.get) {
					out[origin.get].keys.insert(origin.column);
				}
			}
		}
	}
	for (auto &child : op.children) {
		CollectScanFacts(bindings, *child, out);
	}
}

//! `filter` with its constants evaluated, or false when one does not evaluate to a non-NULL value (the
//! filter is then left out: it only narrows the files the manager reads).
bool FilterJson(ClientContext &context, const SplitFilter &filter, JsonValue &out) {
	std::vector<Value> values;
	for (auto &constant : filter.constants) {
		Value value;
		if (!ExpressionExecutor::TryEvaluateScalar(context, *constant, value) || value.IsNull()) {
			return false;
		}
		values.push_back(value);
	}
	if (values.empty()) {
		return false;
	}
	std::map<std::string, JsonValue> members = {{"column", JsonString(filter.column)},
	                                            {"op", JsonString(filter.op)},
	                                            {"type", JsonString(values[0].type().ToString())}};
	if (filter.op == "in") {
		std::vector<JsonValue> texts;
		for (auto &value : values) {
			texts.push_back(JsonString(value.ToString()));
		}
		members["values"] = JsonArray(std::move(texts));
	} else {
		members["value"] = JsonString(values[0].ToString());
	}
	out = JsonObject(std::move(members));
	return true;
}

//! The table `ref` names, as the binder resolves it (the describer's Lookup): a table entry, or null for
//! a view (`view` set) or a name that finds nothing.
optional_ptr<TableCatalogEntry> ResolveRef(ClientContext &context, const AstRef &ref, bool &view) {
	CatalogEntryRetriever retriever(context);
	auto entry = retriever.GetEntry(
	    EntryLookupInfo(CatalogType::TABLE_ENTRY, Binder::BindTableName(retriever, ref.ref->GetQualifiedName())),
	    OnEntryNotFound::RETURN_NULL);
	if (entry && entry->type == CatalogType::VIEW_ENTRY) {
		view = true;
	}
	if (!entry || entry->type != CatalogType::TABLE_ENTRY) {
		return nullptr;
	}
	return &entry->Cast<TableCatalogEntry>();
}

std::string JoinTypeText(JoinType type) {
	switch (type) {
	case JoinType::LEFT:
		return "left";
	case JoinType::RIGHT:
		return "right";
	case JoinType::INNER:
		return "inner";
	case JoinType::OUTER:
		return "full";
	case JoinType::SEMI:
		return "semi";
	case JoinType::ANTI:
		return "anti";
	case JoinType::MARK:
		return "mark";
	case JoinType::SINGLE:
		return "single";
	case JoinType::RIGHT_SEMI:
		return "right_semi";
	case JoinType::RIGHT_ANTI:
		return "right_anti";
	default:
		return "other";
	}
}

//! The plan's shape: its joins, its aggregate's groups, its windows' partitions (Task 6 of plan D).
class ShapeCollector {
public:
	ShapeCollector(const Bindings &bindings, const std::map<LogicalGet *, int64_t> &ref_of)
	    : bindings_(bindings), ref_of_(ref_of) {
	}

	void Walk(LogicalOperator &op) {
		for (auto &child : op.children) {
			Walk(*child);
		}
		switch (op.type) {
		case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
		case LogicalOperatorType::LOGICAL_ANY_JOIN:
		case LogicalOperatorType::LOGICAL_DEPENDENT_JOIN:
		case LogicalOperatorType::LOGICAL_DELIM_JOIN:
		case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
			Join(op);
			break;
		case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
			for (auto &group : op.Cast<LogicalAggregate>().groups) {
				groups.push_back(ColumnJson(bindings_.Resolve(*group)));
			}
			break;
		case LogicalOperatorType::LOGICAL_WINDOW:
			for (auto &expr : op.expressions) {
				if (expr->GetExpressionClass() != ExpressionClass::BOUND_WINDOW) {
					continue;
				}
				std::vector<JsonValue> partition;
				for (auto &key : expr->Cast<BoundWindowExpression>().Partitions()) {
					partition.push_back(ColumnJson(bindings_.Resolve(*key)));
				}
				windows.push_back(JsonArray(std::move(partition)));
			}
			break;
		default:
			break;
		}
	}

	std::vector<JsonValue> joins;
	std::vector<JsonValue> groups;
	std::vector<JsonValue> windows;

private:
	//! {"ref": r, "column": c} for a column of a reference's scan, {"ref": -1, "column": ""} otherwise.
	JsonValue ColumnJson(const ColumnOrigin &origin) const {
		auto found = origin.get ? ref_of_.find(origin.get) : ref_of_.end();
		if (found == ref_of_.end()) {
			return JsonObject({{"ref", JsonInt(-1)}, {"column", JsonString("")}});
		}
		return JsonObject({{"ref", JsonInt(found->second)}, {"column", JsonString(origin.column)}});
	}

	void RefsUnder(LogicalOperator &op, std::set<int64_t> &out) const {
		if (op.type == LogicalOperatorType::LOGICAL_GET) {
			auto found = ref_of_.find(&op.Cast<LogicalGet>());
			if (found != ref_of_.end()) {
				out.insert(found->second);
			}
		} else if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
			auto body = bindings_.Body(op.Cast<LogicalCTERef>().cte_index.index);
			if (body) {
				RefsUnder(*body, out);
			}
		}
		for (auto &child : op.children) {
			RefsUnder(*child, out);
		}
	}

	//! `a = b` between a column of a reference on the left and one on the right, oriented left to right.
	void Key(const duckdb::Expression &a, const duckdb::Expression &b, const std::set<int64_t> &left,
	         const std::set<int64_t> &right, std::vector<JsonValue> &keys) const {
		auto first = bindings_.Resolve(a);
		auto second = bindings_.Resolve(b);
		auto first_ref = first.get && ref_of_.count(first.get) ? ref_of_.at(first.get) : -1;
		auto second_ref = second.get && ref_of_.count(second.get) ? ref_of_.at(second.get) : -1;
		if (first_ref < 0 || second_ref < 0) {
			return;
		}
		auto type = a.GetReturnType().ToString();
		if (left.count(first_ref) && right.count(second_ref)) {
			keys.push_back(JsonObject({{"left", JsonArray({JsonInt(first_ref), JsonString(first.column)})},
			                           {"right", JsonArray({JsonInt(second_ref), JsonString(second.column)})},
			                           {"type", JsonString(type)}}));
		} else if (left.count(second_ref) && right.count(first_ref)) {
			keys.push_back(JsonObject({{"left", JsonArray({JsonInt(second_ref), JsonString(second.column)})},
			                           {"right", JsonArray({JsonInt(first_ref), JsonString(first.column)})},
			                           {"type", JsonString(type)}}));
		}
	}

	//! The equality conjuncts of `expr` between the two sides.
	void Equalities(const duckdb::Expression &expr, const std::set<int64_t> &left, const std::set<int64_t> &right,
	                std::vector<JsonValue> &keys) const {
		if (expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
			for (auto &child : expr.Cast<BoundConjunctionExpression>().GetChildren()) {
				Equalities(*child, left, right, keys);
			}
			return;
		}
		if (expr.GetExpressionType() == ExpressionType::COMPARE_EQUAL &&
		    expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
		    BoundComparisonExpression::IsComparison(expr)) {
			auto &comparison = expr.Cast<BoundFunctionExpression>();
			Key(BoundComparisonExpression::Left(comparison), BoundComparisonExpression::Right(comparison), left, right,
			    keys);
		}
	}

	//! A correlated subquery's correlation: the equality conjuncts of the filters under its right side.
	void CorrelatedEqualities(LogicalOperator &op, const std::set<int64_t> &left, const std::set<int64_t> &right,
	                          std::vector<JsonValue> &keys) const {
		if (op.type == LogicalOperatorType::LOGICAL_FILTER) {
			for (auto &expr : op.expressions) {
				Equalities(*expr, left, right, keys);
			}
		}
		for (auto &child : op.children) {
			CorrelatedEqualities(*child, left, right, keys);
		}
	}

	void Join(LogicalOperator &op) {
		if (op.children.size() != 2) {
			return;
		}
		std::set<int64_t> left, right;
		RefsUnder(*op.children[0], left);
		RefsUnder(*op.children[1], right);
		std::vector<JsonValue> keys;
		std::string type = "cross";
		if (op.type != LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
			type = JoinTypeText(op.Cast<LogicalJoin>().join_type);
		}
		if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
		    op.type == LogicalOperatorType::LOGICAL_DELIM_JOIN) {
			for (auto &condition : op.Cast<LogicalComparisonJoin>().conditions) {
				if (condition.IsComparison() && condition.GetComparisonType() == ExpressionType::COMPARE_EQUAL) {
					Key(condition.GetLHS(), condition.GetRHS(), left, right, keys);
				}
			}
		} else if (op.type == LogicalOperatorType::LOGICAL_DEPENDENT_JOIN) {
			auto &dependent = op.Cast<LogicalDependentJoin>();
			if (dependent.condition) {
				Equalities(*dependent.condition, left, right, keys);
			}
			CorrelatedEqualities(*op.children[1], left, right, keys);
		}
		std::vector<JsonValue> left_refs, right_refs;
		for (auto ref : left) {
			left_refs.push_back(JsonInt(ref));
		}
		for (auto ref : right) {
			right_refs.push_back(JsonInt(ref));
		}
		joins.push_back(JsonObject({{"type", JsonString(type)},
		                            {"left", JsonArray(std::move(left_refs))},
		                            {"right", JsonArray(std::move(right_refs))},
		                            {"keys", JsonArray(std::move(keys))}}));
	}

	const Bindings &bindings_;
	const std::map<LogicalGet *, int64_t> &ref_of_;
};

} // namespace

std::unique_ptr<SplitAnalysis> AnalyzeSplit(ClientContext &context, LogicalOperator &plan,
                                            const vector<LogicalType> &types, const vector<Identifier> &names,
                                            const std::string &sql, const Installed &installed) {
	auto analysis = std::make_unique<SplitAnalysis>();
	for (idx_t i = 0; i < types.size(); i++) {
		auto name = i < names.size() ? names[i].GetIdentifierName() : std::string();
		analysis->schema.emplace_back(name, types[i].ToString());
	}

	AstWalk walk;
	auto parsed = true;
	try {
		walk = WalkSelect(context, sql);
	} catch (std::exception &) {
		parsed = false;
	}
	PlanFacts facts;
	PlanWalker walker(facts);
	walker.Top(plan, false);
	walker.Finish();
	for (auto mark : walker.marks_read_) {
		if (facts.nullable_marks.count(mark)) {
			facts.misused_marks.insert(mark);
		}
	}

	// The caller's own text first, from the parse tree alone: before any catalog lookup, and before
	// anything is read from the bound plan, which a view's body is part of.
	std::string refusal;
	if (!parsed || !walk.lone_select) {
		refusal = "not_a_lone_select";
	} else if (walk.set_operation || walk.recursive_cte || walk.table_function || walk.positional_or_asof ||
	           walk.unknown || walk.unused_cte || walk.nested_modifiers || walk.layout_dependent) {
		refusal = "unsupported_shape";
	} else if (walk.time_travel) {
		refusal = "caller_time_travel";
	}

	// Each reference resolved as the binder would resolve it. Not every one was bound: no CTE goes
	// unused, but a macro may drop an argument holding a subquery, whose references the plan then lacks
	// and the verdict did not judge. Such a reference is refused like the rest (a missing name or a
	// view as table_in_view, a table as unsupported_shape), and which of the two answers tells the
	// caller only whether the name exists as a table, as binding `SELECT * FROM <name>` already does: a
	// missing table's error is DuckDB's own "does not exist", an ungranted one's a QoD refusal. A view
	// named in the statement, or a table the plan reads that no reference names (a table macro, a stored
	// expression), is out of reach of the writer: neither the range nor the snapshot pin can be written
	// into a stored definition.
	std::vector<optional_ptr<TableCatalogEntry>> resolved;
	std::map<std::array<std::string, 3>, idx_t> named;
	std::map<std::array<std::string, 3>, idx_t> read;
	std::set<std::string> catalogs;
	if (refusal.empty()) {
		auto through_view = false;
		for (auto &ref : walk.refs) {
			bool view = false;
			auto table = ResolveRef(context, ref, view);
			through_view = through_view || view || !table;
			resolved.push_back(table);
			if (table) {
				named[{table->ParentCatalog().GetName().GetIdentifierName(),
				       table->ParentSchema().name.GetIdentifierName(), table->name.GetIdentifierName()}]++;
			}
		}
		for (auto &table : facts.tables) {
			read[table]++;
			catalogs.insert(table[0]);
		}
		for (auto &entry : read) {
			auto found = named.find(entry.first);
			if (found == named.end() || found->second < entry.second) {
				through_view = true;
			}
		}
		// The facts below go to a reference by its table: the one link between the text and the bound
		// plan that holds whatever order the binder planned them in (a RIGHT JOIN's sides swapped, a
		// HAVING's subqueries before the select list's). So each table is named once and scanned once.
		auto repeated = false;
		auto unscanned = false;
		for (auto &entry : named) {
			repeated = repeated || entry.second > 1;
			unscanned = unscanned || read.find(entry.first) == read.end();
		}
		for (auto &reads : facts.cte_reads) {
			repeated = repeated || reads.second > 1;
		}
		if (through_view) {
			refusal = "table_in_view";
		} else if (repeated) {
			refusal = "table_repeated";
		} else if (unscanned || facts.unsupported || facts.aggregates > 1) {
			refusal = "unsupported_shape";
		}
	}

	if (!refusal.empty()) {
		// Refused above.
	} else if (catalogs.size() > 1) {
		refusal = "multi_catalog";
	} else if (facts.grouping_sets) {
		refusal = "grouping_sets";
	} else if (facts.inconsistent) {
		refusal = "inconsistent_function";
	} else if (!facts.misused_marks.empty()) {
		refusal = "null_aware_in";
	} else if (facts.unpartitioned_window || facts.order_without_limit) {
		refusal = "distributed_sort";
	} else if (facts.aggregates == 1 && facts.groups == 0 && !facts.all_decomposable && !facts.lone_count_distinct) {
		refusal = "not_combinable";
	}

	analysis->refusal = refusal;
	// Per reference: its table, the filters on it, the columns its conditions use and the columns the
	// caller's column policies cover; only for a plan that qualifies.
	if (refusal.empty()) {
		Bindings bindings;
		bindings.Build(plan);
		std::map<LogicalGet *, ScanFacts> scans;
		CollectScanFacts(bindings, plan, scans);
		// Each reference takes the one scan of its table.
		std::map<TableCatalogEntry *, LogicalGet *> scan_of;
		for (auto *get : bindings.gets) {
			scan_of[&*get->GetTable()] = get;
		}
		std::map<LogicalGet *, int64_t> ref_of;
		for (idx_t i = 0; i < walk.refs.size(); i++) {
			auto &table = *resolved[i];
			SplitTable facts_of;
			facts_of.ref = static_cast<int64_t>(i);
			facts_of.catalog = table.ParentCatalog().GetName().GetIdentifierName();
			facts_of.schema = table.ParentSchema().name.GetIdentifierName();
			facts_of.table = table.name.GetIdentifierName();
			facts_of.kind = table.ParentCatalog().GetCatalogType();
			auto found = scan_of.find(&table);
			LogicalGet *get = found == scan_of.end() ? nullptr : found->second;
			std::set<std::string> masked;
			for (auto &policy : installed.column_policies) {
				if (ColumnPolicyMatches(policy, facts_of.catalog, facts_of.schema, facts_of.table)) {
					masked.insert(policy.column);
				}
			}
			facts_of.masked.assign(masked.begin(), masked.end());
			auto is_masked = [&](const std::string &column) {
				for (auto &name : masked) {
					if (StringUtil::CIEquals(name, column)) {
						return true;
					}
				}
				return false;
			};
			if (get) {
				ref_of[get] = static_cast<int64_t>(i);
				// A filter on a masked column compares the caller's constant with the masked value, while
				// the manager prunes files by the raw column's statistics: it is never reported, else a file
				// holding rows that match could be skipped.
				for (auto &filter : scans[get].filters) {
					if (!is_masked(filter.origin.column)) {
						facts_of.filters.push_back(
						    SplitFilter {filter.origin.column, filter.op, std::move(filter.constants)});
					}
				}
				facts_of.keys.assign(scans[get].keys.begin(), scans[get].keys.end());
				// The columns the statement reads, in the table's order: what a cut reference's subquery
				// selects, so that it reads no column the statement does not (a column a deny policy
				// covers, for one).
				std::vector<std::pair<idx_t, std::string>> columns;
				for (auto &id : get->GetColumnIds()) {
					if (!id.IsRowIdColumn() && !id.IsVirtualColumn() && !id.IsEmptyColumn()) {
						columns.emplace_back(id.GetPrimaryIndex(), get->GetColumnName(id).GetIdentifierName());
					}
				}
				std::sort(columns.begin(), columns.end());
				for (auto &column : columns) {
					if (facts_of.columns.empty() || facts_of.columns.back() != column.second) {
						facts_of.columns.push_back(column.second);
					}
				}
			}
			analysis->tables.push_back(std::move(facts_of));
		}
		ShapeCollector shape(bindings, ref_of);
		shape.Walk(plan);
		analysis->shape["joins"] = JsonArray(std::move(shape.joins));
		analysis->shape["aggregate"] =
		    JsonString(facts.aggregates == 0 ? "none" : (facts.all_decomposable ? "decomposable" : "other"));
		analysis->shape["groups"] = JsonArray(std::move(shape.groups));
		analysis->shape["countDistinct"] = JsonBool(facts.lone_count_distinct);
		analysis->shape["windows"] = JsonString(shape.windows.empty() ? "none" : "partitioned");
		analysis->shape["windowPartitions"] = JsonArray(std::move(shape.windows));
		analysis->shape["orderBy"] = JsonBool(facts.order_by);
		analysis->shape["limit"] = JsonBool(facts.limit);
	}
	return analysis;
}

std::string AnswerSplit(ClientContext &context, SplitAnalysis &analysis) {
	std::vector<JsonValue> schema;
	for (auto &column : analysis.schema) {
		schema.push_back(JsonObject({{"name", JsonString(column.first)}, {"type", JsonString(column.second)}}));
	}
	std::vector<JsonValue> tables;
	for (auto &table : analysis.tables) {
		std::vector<JsonValue> filters;
		for (auto &filter : table.filters) {
			JsonValue rendered;
			if (FilterJson(context, filter, rendered)) {
				filters.push_back(std::move(rendered));
			}
		}
		std::vector<JsonValue> keys;
		for (auto &key : table.keys) {
			keys.push_back(JsonString(key));
		}
		std::vector<JsonValue> masked;
		for (auto &column : table.masked) {
			masked.push_back(JsonString(column));
		}
		std::vector<JsonValue> columns;
		for (auto &column : table.columns) {
			columns.push_back(JsonString(column));
		}
		tables.push_back(JsonObject({{"ref", JsonInt(table.ref)},
		                             {"columns", JsonArray(std::move(columns))},
		                             {"catalog", JsonString(table.catalog)},
		                             {"schema", JsonString(table.schema)},
		                             {"table", JsonString(table.table)},
		                             {"kind", JsonString(table.kind)},
		                             {"masked", JsonArray(std::move(masked))},
		                             {"filters", JsonArray(std::move(filters))},
		                             {"keys", JsonArray(std::move(keys))}}));
	}
	std::map<std::string, JsonValue> members = analysis.shape;
	members["v"] = JsonInt(kSplitPlanVersion);
	members["refusal"] = JsonString(analysis.refusal);
	members["schema"] = JsonArray(std::move(schema));
	members["tables"] = JsonArray(std::move(tables));
	return CanonicalJson(JsonObject(std::move(members)));
}

} // namespace qod
