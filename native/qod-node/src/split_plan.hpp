#pragma once

// The planning call of a distributed query (spec: docs/todo/Spec QoD distributed queries.md, "How a
// distributed query runs", step 3). The manager sends the caller's statement under a handle whose task
// is "plan": the node screens, binds, polices and decides it like any statement, then answers one row
// of JSON, the facts the manager needs to split it, instead of running it (node_hooks.cpp, PostBind).

#include "authz.hpp"
#include "duckdb.hpp"
#include "duckdb/planner/logical_operator.hpp"

#include <string>

namespace qod {

//! The version of the analysis the manager reads; bumped with any change to its members.
constexpr int64_t kSplitPlanVersion = 1;

//! The one column a planning call answers, holding the analysis.
constexpr const char *kSplitPlanColumn = "split_plan";

//! The analysis of `plan` (the caller's statement as DuckDB bound it, before the node applies the
//! caller's policies), whose result columns are `types` and `names` and whose text is `sql`, for the
//! session `installed`: canonical JSON, {"v":1,"refusal":"","schema":[{"name":..,"type":..}],...}.
//! It reads the plan and the text; it never runs anything.
std::string AnalyzeSplit(duckdb::ClientContext &context, duckdb::LogicalOperator &plan,
                         const duckdb::vector<duckdb::LogicalType> &types,
                         const duckdb::vector<duckdb::Identifier> &names, const std::string &sql,
                         const Installed &installed);

} // namespace qod
