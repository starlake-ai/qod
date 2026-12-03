#include "facts_plan.hpp"

#include "describer.hpp"

#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/lambda_functions.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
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
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "duckdb/planner/operator/logical_secure_view.hpp"
#include "duckdb/planner/subquery/flatten_dependent_join.hpp"
#include "duckdb/planner/subquery/recursive_dependent_join_planner.hpp"
#include "duckdb/transaction/meta_transaction.hpp"

#include <functional>
#include <map>
#include <set>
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
//! CONSISTENT_WITHIN_QUERY call over constants, evaluated once, here. It also lists every constant it reads
//! outside such a call and inside one, for the session read checks (SessionReadRefusal).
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
			// A table function's arguments are folded while binding, as a call's are.
			for (auto &parameter : get.parameters) {
				Constant(parameter);
			}
			for (auto &named : get.named_parameters) {
				Constant(named.second);
			}
		}
		if (op.type == LogicalOperatorType::LOGICAL_LIMIT) {
			auto &limit = op.Cast<LogicalLimit>();
			for (auto *node : {&limit.limit_val, &limit.offset_val}) {
				if (node->Type() == LimitNodeType::CONSTANT_VALUE) {
					constants.push_back(std::to_string(node->GetConstantValue()));
				} else if (node->Type() == LimitNodeType::CONSTANT_PERCENTAGE) {
					constants.push_back(std::to_string(node->GetConstantPercentage()) + "%");
				}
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
	//! Every constant the walk read outside a call Evaluate reports, typed, in walk order.
	std::vector<std::string> constants;
	//! Inside the calls Evaluate reports: every constant, typed, in walk order, and how many calls name each
	//! function (the reported call itself included).
	std::vector<std::string> reported_constants;
	std::map<std::string, idx_t> reported_calls;

private:
	static std::string Typed(const Value &value) {
		return value.type().ToString() + " " + value.ToString();
	}

	void Constant(const Value &value) {
		constants.push_back(Typed(value));
	}

	//! What a reported call holds, which its time value carries whole.
	void Reported(const Expression &expr) {
		if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
			reported_constants.push_back(Typed(expr.Cast<BoundConstantExpression>().GetValue()));
		} else if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
			reported_calls[expr.Cast<BoundFunctionExpression>().Function().GetName().GetIdentifierName()]++;
		}
		ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) { Reported(child); });
	}

	void Visit(Expression &expr) {
		switch (expr.GetExpressionClass()) {
		case ExpressionClass::BOUND_CONSTANT:
			Constant(expr.Cast<BoundConstantExpression>().GetValue());
			break;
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
					Reported(call);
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

//! How a SessionShift moves what clock, time zone and calendar reads fold from. A zone or a calendar is the first
//! of its pair, or the second when the session already reads the first; none leaves the setting alone.
struct ShiftSpec {
	//! Added to the transaction's start, which every clock function reads (now(), current_date, localtimestamp).
	int64_t micros;
	const char *zone[2];
	const char *calendar[2];
};

constexpr int64_t kShiftTime = 11231013017LL; // 3:07:11.013017
//! The clock alone, 405906 days and 3:07:11.013017 ahead: every calendar field from the millennium down to the
//! microsecond moves, the quarter and the weekday included.
constexpr ShiftSpec kClockShift {405906LL * Interval::MICROS_PER_DAY + kShiftTime,
                                 {nullptr, nullptr},
                                 {nullptr, nullptr}};
//! The clock as far back, and then elsewhere ahead, under two zones more than a day apart (Chatham's +12:45 or
//! +13:45, and -12:00), so that the local date and hour of any instant differ between them, and so from the
//! caller's under one of them at least, and Chatham's moves the minute; and under calendars whose year, month and
//! day are not the Gregorian ones (of twelve months: DuckDB refuses an INTERVAL under a calendar of thirteen).
constexpr ShiftSpec kBackShift {-(405906LL * Interval::MICROS_PER_DAY + kShiftTime),
                                {"Pacific/Chatham", "Etc/GMT+12"},
                                {"persian", "gregorian"}};
constexpr ShiftSpec kAheadShift {222223LL * Interval::MICROS_PER_DAY + 27683411009LL, // 7:41:23.411009
                                 {"Etc/GMT+12", "Pacific/Chatham"},
                                 {"indian", "gregorian"}};

//! For one bind, what clock, time zone and calendar reads fold from, moved as `spec` says (zones and calendars
//! only when ICU is loaded). All put back as they were when it ends.
class SessionShift {
public:
	SessionShift(ClientContext &context, const ShiftSpec &spec)
	    : context_(context), transaction_(MetaTransaction::Get(context)), start_(transaction_.start_timestamp) {
		transaction_.start_timestamp = timestamp_t(start_.value + spec.micros);
		Set("TimeZone", spec.zone);
		Set("Calendar", spec.calendar);
	}

	~SessionShift() {
		auto &local = ClientConfig::GetConfig(context_).user_settings;
		for (auto &saved : saved_) {
			if (saved.was_set) {
				local.SetUserSetting(saved.index, saved.value);
			} else {
				local.ClearSetting(saved.index);
			}
		}
		transaction_.start_timestamp = start_;
	}

	SessionShift(const SessionShift &) = delete;
	SessionShift &operator=(const SessionShift &) = delete;

private:
	struct Saved {
		idx_t index;
		bool was_set;
		Value value;
	};

	//! The session's `name` set to `values[0]`, or to `values[1]` when it already reads `values[0]`; nothing
	//! when `values` is empty or no loaded extension declares `name`.
	void Set(const char *name, const char *const (&values)[2]) {
		auto &global = DBConfig::GetConfig(context_).user_settings;
		ExtensionOption option;
		if (!values[0] || !global.TryGetExtensionOption(Identifier(name), option) ||
		    !option.setting_index.IsValid()) {
			return;
		}
		Value current;
		context_.TryGetCurrentSetting(Identifier(name), current);
		auto index = option.setting_index.GetIndex();
		auto &local = ClientConfig::GetConfig(context_).user_settings;
		Saved saved {index, local.IsSet(index), Value()};
		if (saved.was_set) {
			local.TryGetSetting(global, index, saved.value);
		}
		saved_.push_back(saved);
		auto now = current.IsNull() ? std::string() : current.ToString();
		local.SetUserSetting(index, Value(StringUtil::CIEquals(now, values[0]) ? values[1] : values[0]));
	}

	ClientContext &context_;
	MetaTransaction &transaction_;
	timestamp_t start_;
	std::vector<Saved> saved_;
};

//! Whether an error is one the facts call answers with a refusal: anything but an interrupt or a fault.
bool Refusable(std::exception &error) {
	auto type = ErrorData(error).Type();
	return type != ExceptionType::INTERRUPT && type != ExceptionType::FATAL && type != ExceptionType::INTERNAL;
}

//! `sql` bound again under a SessionShift of `spec`, walked as PlanForFacts walks it; false when that bind fails
//! (an overflow the shift causes is a read too). Only what the walk listed is read afterwards: the plan is gone.
bool BindShifted(ClientContext &context, const std::string &sql, const ShiftSpec &spec, FunctionFacts &shifted) {
	Parser parser(context);
	parser.ParseQuery(sql);
	try {
		SessionShift shift(context, spec);
		auto binder = Binder::CreateBinder(context);
		auto bound = binder->Bind(*parser.statements[0]);
		shifted.Walk(*bound.plan);
	} catch (std::exception &error) {
		if (!Refusable(error)) {
			throw;
		}
		return false;
	}
	return true;
}

//! DuckDB 2.0.1's reads of the transaction's start, under every name the parser or the catalog gives them: the
//! zero-argument CONSISTENT_WITHIN_QUERY clock functions.
const std::set<std::string> kClockReads = {"current_date",
                                           "today",
                                           "now",
                                           "current_timestamp",
                                           "get_current_timestamp",
                                           "transaction_timestamp",
                                           "current_time",
                                           "get_current_time",
                                           "localtime",
                                           "current_localtime",
                                           "localtimestamp",
                                           "current_localtimestamp"};

//! The zero-argument CONSISTENT_WITHIN_QUERY reads of the session's state, which no shift moves.
const std::set<std::string> kSessionReads = {"current_schema", "current_database", "txid_current"};

//! A call the statement reaches that the facts refuse whatever the plan shows. current_setting(): its value can be
//! a secret, and time values are rendered into SQL. getvariable(): folded to the variable's value while binding,
//! even alone. current_schemas() and in_search_path(): one value per argument, which a name does not tell apart.
//! age(x): DuckDB classes it CONSISTENT, and it reads the current date.
bool RefusedRead(const ReachedCall &call) {
	auto &name = call.name;
	return name == "current_setting" || name == "getvariable" || name == "current_schemas" ||
	       name == "in_search_path" || (name == "age" && call.arguments == 1);
}

idx_t Count(const std::map<std::string, idx_t> &calls, const std::string &name) {
	auto found = calls.find(name);
	return found == calls.end() ? 0 : found->second;
}

//! "session_dependent_function" when `sql` makes a clock or session read that no reported call carries, else "".
//! DuckDB folds a foldable argument of a scalar function to a constant while binding, so a read inside a call
//! that is not itself reported (`ts > localtimestamp - INTERVAL 1 HOUR`) leaves only its value in the plan. The
//! node's name walk (ReachedCalls) counts the reads the statement reaches, in its own text and in every view,
//! built-in macro and stored expression; a walk that cannot name every call is a refusal, as is a read refused by
//! name (RefusedRead). Each session read needs a reported call of its name. The clock reads need as many reported
//! clock calls and reported constants the clock moves (bound again under kClockShift) as the walk counts. And no
//! constant outside a reported call may move when the clock, the time zone or the calendar does (bound again
//! under each shift), which catches a time zone read over a constant (ICU's TIMESTAMPTZ casts and date parts).
std::string SessionReadRefusal(ClientContext &context, const std::string &sql, const FunctionFacts &functions) {
	const std::string refused = "session_dependent_function";
	std::vector<ReachedCall> calls;
	try {
		calls = ReachedCalls(context, sql);
	} catch (std::exception &error) {
		if (!Refusable(error)) {
			throw;
		}
		return refused;
	}
	idx_t clock_reads = 0;
	std::map<std::string, idx_t> session_reads;
	for (auto &call : calls) {
		if (RefusedRead(call)) {
			return refused;
		}
		if (kClockReads.count(call.name) != 0) {
			clock_reads++;
		}
		if (kSessionReads.count(call.name) != 0) {
			session_reads[call.name]++;
		}
	}
	for (auto &read : session_reads) {
		if (Count(functions.reported_calls, read.first) < read.second) {
			return refused;
		}
	}
	FunctionFacts clock(context);
	if (!BindShifted(context, sql, kClockShift, clock) || clock.constants != functions.constants ||
	    clock.reported_constants.size() != functions.reported_constants.size()) {
		return refused;
	}
	idx_t carried = 0;
	for (auto &name : kClockReads) {
		carried += Count(functions.reported_calls, name);
	}
	for (idx_t i = 0; i < clock.reported_constants.size(); i++) {
		if (clock.reported_constants[i] != functions.reported_constants[i]) {
			carried++;
		}
	}
	if (carried < clock_reads) {
		return refused;
	}
	for (auto *spec : {&kBackShift, &kAheadShift}) {
		FunctionFacts shifted(context);
		if (!BindShifted(context, sql, *spec, shifted) || shifted.constants != functions.constants) {
			return refused;
		}
	}
	return "";
}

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
	// Every clock or session read the statement reaches is reported as a time value or refused: what the
	// walk cannot see (a value folded while binding, a read DuckDB does not class) is judged here.
	if (facts.refusal.empty()) {
		facts.refusal = SessionReadRefusal(context, sql, functions);
	}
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
