#pragma once

// The planning call of a distributed query (spec: docs/todo/Spec QoD distributed queries.md, "How a
// distributed query runs", step 3). The manager sends the caller's statement under a handle whose task
// is "plan": the node screens, binds, polices and decides it like any statement, then answers one row
// of JSON, the facts the manager needs to split it, instead of running it (node_hooks.cpp, PostBind).
//
// Two steps, so that nothing the statement names is evaluated before the node has decided it:
// AnalyzeSplit reads the caller's bound plan and its text before the node applies the caller's
// policies, and evaluates nothing; AnswerSplit, called only once the statement is allowed, evaluates
// the constants the filters compare with and renders the answer.

#include "authz.hpp"
#include "duckdb.hpp"
#include "duckdb/planner/expression.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "json.hpp"

#include <map>
#include <memory>
#include <string>
#include <utility>
#include <vector>

namespace qod {

//! The version of the analysis the manager reads; bumped with any change to its members.
constexpr int64_t kSplitPlanVersion = 1;

//! The one column a planning call answers, holding the analysis.
constexpr const char *kSplitPlanColumn = "split_plan";

//! A column of one table compared with constants: `op` is =, <, <=, >, >= (one constant) or in.
struct SplitFilter {
	std::string column;
	std::string op;
	//! Copies of the constant sides as DuckDB bound them, evaluated by AnswerSplit.
	std::vector<duckdb::unique_ptr<duckdb::Expression>> constants;
};

//! What the analysis says about one base-table reference of the statement.
struct SplitTable {
	//! The reference's position in the walk over the text (split_ast.hpp).
	int64_t ref = 0;
	std::string catalog;
	std::string schema;
	std::string table;
	//! The catalog's type: ducklake for a DuckLake table.
	std::string kind;
	//! The columns the caller's column policies cover.
	std::vector<std::string> masked;
	std::vector<SplitFilter> filters;
	//! The columns its WHERE, GROUP BY, equality joins and window partitions use.
	std::vector<std::string> keys;
	//! Every column of the table the statement reads, in the table's order.
	std::vector<std::string> columns;
};

struct SplitAnalysis {
	//! Empty when the statement can be split; otherwise why not (the spec's refusal table).
	std::string refusal;
	//! The result columns, name and type.
	std::vector<std::pair<std::string, std::string>> schema;
	//! One per reference, in walk order; empty when refused.
	std::vector<SplitTable> tables;
	//! The joins, the aggregate and its groups, the windows, ORDER BY and LIMIT: facts about the plan's
	//! shape that hold no value of the statement's, rendered as they are; empty when refused.
	std::map<std::string, JsonValue> shape;
};

//! The analysis of `plan` (the caller's statement as DuckDB bound it, before the node applies the
//! caller's policies), whose result columns are `types` and `names` and whose text is `sql`, for the
//! session `installed`. It reads the plan and the text; it evaluates nothing.
std::unique_ptr<SplitAnalysis> AnalyzeSplit(duckdb::ClientContext &context, duckdb::LogicalOperator &plan,
                                            const duckdb::vector<duckdb::LogicalType> &types,
                                            const duckdb::vector<duckdb::Identifier> &names,
                                            const std::string &sql, const Installed &installed);

//! The answer: canonical JSON, {"v":1,"refusal":"","schema":[{"name":..,"type":..}],"tables":[...]}.
//! Evaluates the filters' constants (a filter whose constant does not evaluate to a non-NULL value is
//! left out), so only for a statement the node allowed.
std::string AnswerSplit(duckdb::ClientContext &context, SplitAnalysis &analysis);

} // namespace qod
