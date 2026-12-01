#include "split_plan.hpp"

#include "json_writer.hpp"
#include "split_ast.hpp"

#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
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
			if (op.type == LogicalOperatorType::LOGICAL_ORDER_BY && !limit_above) {
				order_on_top_ = true;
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

} // namespace

std::string AnalyzeSplit(ClientContext &context, LogicalOperator &plan, const vector<LogicalType> &types,
                         const vector<Identifier> &names, const std::string &sql, const Installed &installed) {
	std::vector<JsonValue> schema;
	for (idx_t i = 0; i < types.size(); i++) {
		auto name = i < names.size() ? names[i].GetIdentifierName() : std::string();
		schema.push_back(JsonObject({{"name", JsonString(name)}, {"type", JsonString(types[i].ToString())}}));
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

	// A table the plan reads that no reference of the statement names was reached through a view, a
	// table macro or a stored expression: neither its range nor its snapshot pin can be written there.
	std::set<std::string> written;
	for (auto &ref : walk.refs) {
		written.insert(FoldIdentifier(ref.table));
	}
	auto through_view = false;
	std::set<std::string> catalogs;
	for (auto &table : facts.tables) {
		if (!written.count(FoldIdentifier(table[2]))) {
			through_view = true;
		}
		catalogs.insert(table[0]);
	}

	auto repeated_cte = false;
	for (auto &reads : facts.cte_reads) {
		repeated_cte = repeated_cte || reads.second > 1;
	}

	std::string refusal;
	if (!parsed || !walk.lone_select) {
		refusal = "not_a_lone_select";
	} else if (facts.unsupported || walk.set_operation || walk.recursive_cte || walk.table_function ||
	           walk.positional_or_asof || walk.unknown || facts.aggregates > 1) {
		refusal = "unsupported_shape";
	} else if (walk.time_travel) {
		refusal = "caller_time_travel";
	} else if (through_view) {
		refusal = "table_in_view";
	} else if (repeated_cte) {
		refusal = "table_repeated";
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

	return CanonicalJson(JsonObject({{"v", JsonInt(kSplitPlanVersion)},
	                                 {"refusal", JsonString(refusal)},
	                                 {"schema", JsonArray(std::move(schema))}}));
}

} // namespace qod
