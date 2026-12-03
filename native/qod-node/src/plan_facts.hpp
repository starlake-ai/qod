#pragma once

// Plan facts v2: the optimized logical plan of a facts call's statement (facts_plan.hpp) as the JSON the
// manager's planner reads, its operators in post-order, their output columns by stable id, the keys the planner
// needs and nothing else of their expressions, which stay on the node. The format is fixed by the distributed
// SELECT engine's plan 1 ("Plan facts v2: the format").

#include "column_policies.hpp"
#include "facts_plan.hpp"
#include "json.hpp"

#include <cstdint>
#include <string>
#include <vector>

namespace qod {

constexpr int64_t kPlanFactsVersion = 2;

//! The one column a facts call answers under.
constexpr const char *kPlanFactsColumn = "plan_facts";

//! The facts `type` of an operator of the closed list; otherwise "" with `refusal` set to its code (sampling,
//! recursive_cte, positional_join, asof_join, secure_view, unknown_operator).
std::string PlanFactsOperatorName(duckdb::LogicalOperatorType type, std::string &refusal);

//! The facts of `facts` as plan facts v2; `column_policies` are the caller's (masked columns).
JsonValue DescribePlanFacts(duckdb::ClientContext &context, FactsPlan &facts,
                            const std::vector<ColumnPolicy> &column_policies);

//! `facts` without what the hash leaves out: its "hash", its "timeValues", its "clock" and every "estimate"
//! member. The TPC-H goldens are written through it too, so they carry no clock.
JsonValue WithoutUnhashed(const JsonValue &facts);

//! A facts call's answer: `sql` planned again (PlanForFacts) and described, as canonical JSON. Call inside the
//! statement's transaction, only once the statement was decided.
std::string AnswerPlanFacts(duckdb::ClientContext &context, const std::string &sql,
                            const std::vector<ColumnPolicy> &column_policies);

} // namespace qod
