#include "facts_plan.hpp"

#include "duckdb/common/enum_util.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/lambda_functions.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/optimizer/build_probe_side_optimizer.hpp"
#include "duckdb/optimizer/constant_or_null_simplification.hpp"
#include "duckdb/optimizer/cte_filter_pusher.hpp"
#include "duckdb/optimizer/cte_inlining.hpp"
#include "duckdb/optimizer/deliminator.hpp"
#include "duckdb/optimizer/empty_result_pullup.hpp"
#include "duckdb/optimizer/filter_pullup.hpp"
#include "duckdb/optimizer/filter_pushdown.hpp"
#include "duckdb/optimizer/join_order/join_order_optimizer.hpp"
#include "duckdb/optimizer/limit_pushdown.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/optimizer/outer_join_simplification.hpp"
#include "duckdb/optimizer/remove_duplicate_groups.hpp"
#include "duckdb/optimizer/remove_unused_columns.hpp"
#include "duckdb/optimizer/topn_optimizer.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_secure_view.hpp"
#include "duckdb/planner/subquery/flatten_dependent_join.hpp"
#include "duckdb/planner/subquery/recursive_dependent_join_planner.hpp"

#include <functional>
#include <stdexcept>

namespace qod {

using namespace duckdb;

FactsOptimizer FactsOptimizerHandling(OptimizerType type) {
	switch (type) {
	// Rewrites that hold for any data and leave a plan SQL can express.
	case OptimizerType::EXPRESSION_REWRITER:
	case OptimizerType::CTE_INLINING:
	case OptimizerType::FILTER_PULLUP:
	case OptimizerType::FILTER_PUSHDOWN:
	case OptimizerType::CTE_FILTER_PUSHER:
	case OptimizerType::DELIMINATOR:
	case OptimizerType::EMPTY_RESULT_PULLUP:
	case OptimizerType::OUTER_JOIN_SIMPLIFICATION:
	case OptimizerType::UNUSED_COLUMNS:
	case OptimizerType::DUPLICATE_GROUPS:
	case OptimizerType::LIMIT_PUSHDOWN:
	case OptimizerType::TOP_N:
	// Read estimates, never change an answer.
	case OptimizerType::JOIN_ORDER:
	case OptimizerType::BUILD_SIDE_PROBE_SIDE:
		return FactsOptimizer::INCLUDED;
	// Not an optimizer.
	case OptimizerType::INVALID:
	// Decided by statistics: raw min and max could fold a filter on a masked column away, and reveal them.
	case OptimizerType::STATISTICS_PROPAGATION:
	case OptimizerType::ROW_GROUP_PRUNER:
	case OptimizerType::TOP_N_WINDOW_ELIMINATION:
	case OptimizerType::PROJECTION_PLACEMENT:
	// Physical or execution-time: projection maps, partitioned pipelines, dynamic filters, reader pushdowns.
	case OptimizerType::COLUMN_LIFETIME:
	case OptimizerType::COMPRESSED_MATERIALIZATION:
	case OptimizerType::JOIN_FILTER_PUSHDOWN:
	case OptimizerType::PARTITIONED_EXECUTION:
	case OptimizerType::TYPE_PUSHDOWN:
	case OptimizerType::SCALAR_FN_PUSHDOWN:
	case OptimizerType::SAMPLING_PUSHDOWN:
	case OptimizerType::REMOTE_PUSHDOWN:
	// A rowid self-join, or plans the stage writer would have to undo.
	case OptimizerType::LATE_MATERIALIZATION:
	case OptimizerType::ROW_NUMBER_REWRITER:
	case OptimizerType::WINDOW_SELF_JOIN:
	case OptimizerType::SELF_JOIN_AGGREGATE:
	case OptimizerType::COMMON_SUBPLAN:
	case OptimizerType::MATERIALIZED_CTE:
	case OptimizerType::AGGREGATE_REUSE:
	case OptimizerType::PROJECTION_PULLUP:
	case OptimizerType::COMMON_SUBEXPRESSIONS:
	case OptimizerType::REORDER_FILTER:
	case OptimizerType::REDUNDANT_ORDER_KEYS:
	case OptimizerType::JOIN_ELIMINATION:
	case OptimizerType::UNNEST_REWRITER:
	case OptimizerType::REGEX_RANGE:
	// A long IN list becomes a mark join over a chunk scan, outside the closed operator list.
	case OptimizerType::IN_CLAUSE:
	// The planner places and decomposes aggregates itself, and grouping sets are refused.
	case OptimizerType::AGGREGATE_FUNCTION_REWRITER:
	case OptimizerType::PARTIAL_AGGREGATE_PUSHDOWN:
	case OptimizerType::COMMON_AGGREGATE:
	case OptimizerType::DISTINCT_AGGREGATE_REWRITE:
	case OptimizerType::GROUPING_SETS:
	// Extensions never run on a facts plan.
	case OptimizerType::EXTENSION:
		return FactsOptimizer::EXCLUDED;
	default:
		return FactsOptimizer::UNKNOWN;
	}
}

unique_ptr<LogicalOperator> OptimizeForFacts(Binder &binder, ClientContext &context, unique_ptr<LogicalOperator> plan) {
	// The optimizer object only holds the context, the binder and the expression rewriter's rules: nothing here
	// goes through Optimizer::Optimize, whose disabled_optimizers check reads the database's global setting.
	Optimizer optimizer(binder, context);
	auto run = [&](OptimizerType type, const std::function<void()> &step) {
		if (FactsOptimizerHandling(type) != FactsOptimizer::INCLUDED) {
			throw std::logic_error("plan facts: optimizer " + EnumUtil::ToString(type) + " is not allowlisted");
		}
		context.InterruptCheck();
		step();
	};
	LogicalSecureView::AnalyzeStatistics(*plan);
	run(OptimizerType::EXPRESSION_REWRITER, [&] {
		optimizer.rewriter.VisitOperator(*plan);
		ConstantOrNullSimplification constant_or_null(context);
		plan = constant_or_null.Optimize(std::move(plan));
	});
	run(OptimizerType::CTE_INLINING, [&] {
		CTEInlining inlining(optimizer);
		plan = inlining.Optimize(std::move(plan));
	});
	run(OptimizerType::FILTER_PULLUP, [&] {
		FilterPullup pullup;
		plan = pullup.Rewrite(std::move(plan));
	});
	run(OptimizerType::FILTER_PUSHDOWN, [&] {
		FilterPushdown pushdown(optimizer);
		unordered_set<TableIndex> top_bindings;
		pushdown.CheckMarkToSemi(*plan, top_bindings);
		plan = pushdown.Rewrite(std::move(plan));
	});
	run(OptimizerType::CTE_FILTER_PUSHER, [&] {
		CTEFilterPusher pusher(optimizer);
		plan = pusher.Optimize(std::move(plan));
	});
	CTEFilterPusher::ClearDependencies(*plan);
	run(OptimizerType::DELIMINATOR, [&] {
		Deliminator deliminator(context);
		plan = deliminator.Optimize(std::move(plan));
	});
	run(OptimizerType::CTE_INLINING, [&] {
		CTEInlining inlining(optimizer);
		plan = inlining.Optimize(std::move(plan));
	});
	run(OptimizerType::EMPTY_RESULT_PULLUP, [&] {
		EmptyResultPullup pullup;
		plan = pullup.Optimize(std::move(plan));
	});
	run(OptimizerType::OUTER_JOIN_SIMPLIFICATION, [&] {
		OuterJoinSimplification simplification;
		simplification.VisitOperator(*plan);
	});
	run(OptimizerType::JOIN_ORDER, [&] {
		JoinOrderOptimizer join_order(context);
		plan = join_order.Optimize(std::move(plan));
	});
	run(OptimizerType::UNUSED_COLUMNS, [&] {
		RemoveUnusedColumns unused(optimizer);
		unused.VisitOperator(plan);
	});
	run(OptimizerType::DUPLICATE_GROUPS, [&] {
		RemoveDuplicateGroups remove(optimizer);
		remove.VisitOperator(*plan);
	});
	run(OptimizerType::BUILD_SIDE_PROBE_SIDE, [&] {
		BuildProbeSideOptimizer build_probe(context, *plan);
		build_probe.VisitOperator(*plan);
	});
	run(OptimizerType::LIMIT_PUSHDOWN, [&] {
		LimitPushdown limit_pushdown;
		plan = limit_pushdown.Optimize(std::move(plan));
	});
	run(OptimizerType::TOP_N, [&] {
		TopN topn(context);
		plan = topn.Optimize(std::move(plan));
	});
	return plan;
}

namespace {

bool IsStatementText(const std::string &name) {
	return name == "current_query" || name == "duckdb_prepared_statements";
}

//! What the bound plan calls: statement-text, VOLATILE and session-dependent functions, and the value of every
//! CONSISTENT_WITHIN_QUERY call over constants, evaluated once, here.
class FunctionFacts {
public:
	explicit FunctionFacts(ClientContext &context) : context_(context) {
	}

	void Walk(LogicalOperator &op) {
		if (op.type == LogicalOperatorType::LOGICAL_GET) {
			auto &get = op.Cast<LogicalGet>();
			if (IsStatementText(get.function.GetQualifiedName().Name().GetIdentifierName())) {
				statement_text = true;
			}
		}
		LogicalOperatorVisitor::EnumerateExpressions(op, [&](unique_ptr<Expression> *expr) { Visit(**expr); });
		for (auto &child : op.children) {
			Walk(*child);
		}
	}

	std::string Refusal() const {
		if (statement_text) {
			return "statement_text_function";
		}
		if (volatile_call) {
			return "volatile_function";
		}
		if (session_dependent) {
			return "session_dependent_function";
		}
		return "";
	}

	//! Evaluates, once, the foldable CONSISTENT_WITHIN_QUERY calls the walk found: only when the statement has
	//! facts, so that nothing a refused statement names is evaluated. A failed evaluation is a refusal.
	void Evaluate() {
		for (auto *call : candidates_) {
			Record(*call);
		}
	}

	std::vector<TimeValue> values;

private:
	void Visit(Expression &expr) {
		switch (expr.GetExpressionClass()) {
		case ExpressionClass::BOUND_FUNCTION: {
			auto &call = expr.Cast<BoundFunctionExpression>();
			auto name = call.Function().GetName().GetIdentifierName();
			if (IsStatementText(name)) {
				statement_text = true;
			}
			auto stability = call.Function().GetStability();
			if (stability == FunctionStability::VOLATILE) {
				volatile_call = true;
			} else if (stability == FunctionStability::CONSISTENT_WITHIN_QUERY) {
				// Constant folding does not reach a lambda's body, so a call there cannot become a time value.
				if (call.IsFoldable() && lambda_depth_ == 0) {
					candidates_.push_back(&call);
					return;
				}
				session_dependent = true;
			}
			// EnumerateChildren does not visit a lambda's body, which the call's bind info holds.
			if (call.Function().HasBindLambdaCallback() && call.BindInfo()) {
				auto *data = dynamic_cast<LambdaFunctionData *>(call.BindInfo().get());
				if (!data) {
					// Bind info of another type holds a body this walk cannot read: fail closed, as for a value
					// the walk cannot evaluate.
					session_dependent = true;
				}
				auto body = data ? data->GetLambdaExpression() : nullptr;
				if (body) {
					lambda_depth_++;
					Visit(const_cast<Expression &>(*body));
					lambda_depth_--;
				}
			}
			break;
		}
		case ExpressionClass::BOUND_AGGREGATE:
			Stability(expr.Cast<BoundAggregateExpression>().Function().GetStability());
			break;
		case ExpressionClass::BOUND_WINDOW: {
			auto &window = expr.Cast<BoundWindowExpression>();
			if (window.AggregateFunction()) {
				Stability(window.AggregateFunction()->GetStability());
			} else if (window.WindowFunction()) {
				Stability(window.WindowFunction()->GetStability());
			}
			break;
		}
		default:
			break;
		}
		ExpressionIterator::EnumerateChildren(expr, [&](Expression &child) { Visit(child); });
	}

	void Stability(FunctionStability stability) {
		if (stability == FunctionStability::VOLATILE) {
			volatile_call = true;
		} else if (stability == FunctionStability::CONSISTENT_WITHIN_QUERY) {
			session_dependent = true;
		}
	}

	void Record(BoundFunctionExpression &call) {
		TimeValue value;
		value.function = call.Function().GetName().GetIdentifierName();
		value.type = call.GetReturnType().ToString();
		for (auto &child : call.GetChildren()) {
			Value arg;
			if (!ExpressionExecutor::TryEvaluateScalar(context_, *child, arg)) {
				session_dependent = true;
				return;
			}
			value.args.push_back(arg.ToString());
		}
		Value result;
		if (!ExpressionExecutor::TryEvaluateScalar(context_, call, result)) {
			session_dependent = true;
			return;
		}
		value.value = result.ToString();
		for (auto &seen : values) {
			if (seen.function == value.function && seen.type == value.type && seen.args == value.args) {
				return;
			}
		}
		values.push_back(std::move(value));
	}

	ClientContext &context_;
	std::vector<BoundFunctionExpression *> candidates_;
	int lambda_depth_ = 0;
	bool statement_text = false;
	bool volatile_call = false;
	bool session_dependent = false;
};

} // namespace

FactsPlan PlanForFacts(ClientContext &context, const std::string &sql) {
	FactsPlan facts;
	Parser parser(context);
	parser.ParseQuery(sql);
	if (parser.statements.size() != 1 || parser.statements[0]->type != StatementType::SELECT_STATEMENT) {
		facts.refusal = "not_a_lone_select";
		return facts;
	}
	auto &statement = *parser.statements[0];
	if (!statement.named_param_map.empty()) {
		facts.refusal = "parameters";
		return facts;
	}
	facts.binder = Binder::CreateBinder(context);
	auto bound = facts.binder->Bind(statement);
	facts.names = bound.names;
	facts.types = bound.types;
	FunctionFacts functions(context);
	functions.Walk(*bound.plan);
	facts.refusal = functions.Refusal();
	if (facts.refusal.empty()) {
		functions.Evaluate();
		facts.refusal = functions.Refusal();
	}
	if (!facts.refusal.empty()) {
		return facts;
	}
	facts.time_values = std::move(functions.values);
	auto plan = std::move(bound.plan);
	// As Planner::CreatePlan does after its post-bind extensions, which this bind never ran.
	RecursiveDependentJoinPlanner::Plan(*facts.binder, plan);
	plan = FlattenDependentJoins::DecorrelateIndependent(*facts.binder, std::move(plan));
	facts.plan = OptimizeForFacts(*facts.binder, context, std::move(plan));
	facts.plan->ResolveOperatorTypes();
	return facts;
}

} // namespace qod
