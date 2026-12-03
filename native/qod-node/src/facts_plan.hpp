#pragma once

// The caller's statement planned again for its plan facts (plan facts v2, the distributed SELECT engine's
// plan 1): parsed and bound with a fresh binder, so none of the node's planner hooks runs and the plan holds
// no policy boundary, decorrelated as DuckDB's planner does, then optimized by an allowlist of DuckDB's own
// optimizers called directly, in RunBuiltInOptimizers' order. Only rewrites that hold for any data and leave a
// plan SQL can express are run: statistics never change an answer here (the two
// optimizers that read estimates only choose an order).

#include "duckdb.hpp"
#include "duckdb/common/enums/optimizer_type.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/logical_operator.hpp"

#include <string>
#include <vector>

namespace qod {

//! A CONSISTENT_WITHIN_QUERY call over constants (current_date, now(), ...) as the facts call evaluated it:
//! the value every stage renders, so that each task sees the planning call's.
struct TimeValue {
	std::string function;
	std::vector<std::string> args;
	std::string type;
	std::string value;
};

struct FactsPlan {
	//! Empty, or why the statement has no facts: not_a_lone_select, parameters, statement_text_function,
	//! volatile_function, session_dependent_function.
	std::string refusal;
	//! The binder that bound `plan`: kept as long as the plan.
	duckdb::shared_ptr<duckdb::Binder> binder;
	//! Non-null exactly when `refusal` is empty; its operator types are resolved.
	duckdb::unique_ptr<duckdb::LogicalOperator> plan;
	duckdb::vector<duckdb::Identifier> names;
	duckdb::vector<duckdb::LogicalType> types;
	std::vector<TimeValue> time_values;
};

enum class FactsOptimizer { INCLUDED, EXCLUDED, UNKNOWN };

//! Whether OptimizeForFacts runs `type`: UNKNOWN for a member this build does not know, so a DuckDB bump that
//! adds an optimizer fails facts_plan_test until it is classified here.
FactsOptimizer FactsOptimizerHandling(duckdb::OptimizerType type);

//! `plan` (bound and decorrelated) through the allowlisted optimizers, in DuckDB 2.0.1's order.
duckdb::unique_ptr<duckdb::LogicalOperator> OptimizeForFacts(duckdb::Binder &binder, duckdb::ClientContext &context,
                                                            duckdb::unique_ptr<duckdb::LogicalOperator> plan);

//! `sql` planned again for its facts on `context`, inside its current transaction. A statement that is not one
//! SELECT, or holds a parameter or a function that keeps it on one node, is answered with a refusal and no plan.
//! Throws what binding throws.
FactsPlan PlanForFacts(duckdb::ClientContext &context, const std::string &sql);

} // namespace qod
