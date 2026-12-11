#pragma once

// The report of a measured stage task (node protocol 15): the task statement's physical plan described operator by
// operator, in pre-order over PhysicalOperator::GetChildren(), each with the rows DuckDB's profiler counted for it.
// The profiler builds its tree over the same GetChildren() (QueryProfiler::CreateTree), under a RESULT_COLLECTOR
// root, so the two align operator by operator. The manager keys each operator by what it computes and teaches the
// rows to the planner; the flags say which rows may be cut short:
//   - `early`: a limit, which may stop reading its input before its end;
//   - `streamed`: on the statement's root pipeline, as DuckDB 2.0.1 builds pipelines (BuildPipelines), or anywhere in
//     a later child of a union on it, which the root does not wait for; its rows stop when the client stops reading;
//   - `filteredBy`: the pre-order index of an operator that cuts this one's rows while it runs (a join's filter
//     pushdown or a top-n's dynamic filter, on a scan; a materialized CTE whose exchange stops its definition once no
//     consumer reads it, on every operator of the definition).
// A table scan also carries `terms`, the column-against-constant conjuncts of its static table filters, written as the
// facts write a get's `filters` (ScanFilterTerms), so the manager can tell a filter DuckDB added in the task (a join's
// statistics range) from the facts' own. A filter operator carries the terms of its expression (ColumnTerms), each
// column named as the table scan below names it, as DuckDB places such a range there over a scan holding filters.
// Both carry `unwritten`, the identities of the conjuncts of those filters no term carries (another form, or a column
// that traces to no scan), listed as the facts list theirs (WrittenTerms, rules H1 and I1), omitted when empty.

#include "json.hpp"

#include "duckdb/execution/physical_operator.hpp"
#include "duckdb/main/profiler/profiling_node.hpp"

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

namespace qod {

//! The most operators one report describes.
constexpr size_t kMaxReportOps = 4096;
//! The most levels one report's tree has, its root counting as one (the manager reads no deeper tree).
constexpr size_t kMaxReportDepth = 256;

struct ReportOp {
	std::string kind;                  // get filter pass join cross aggregate limit topn order window union send other
	std::string physical;              // EnumUtil::ToString(PhysicalOperatorType)
	int64_t children = 0;              // its GetChildren() count
	std::string join;                  // a join's EnumUtil::ToString(JoinType)
	std::string table;                 // a table scan's catalog.schema.table
	std::vector<std::string> columns;  // a table scan's columns read
	std::vector<std::string> filtered; // the columns its pushed filters name
	std::vector<JsonValue> terms;      // a table scan's static filter terms, or a filter operator's, as facts terms
	std::vector<JsonValue> unwritten;  // the identities of those filters' conjuncts no term carries
	int64_t exchange = -1;             // a qod_input scan's exchange
	int64_t groups = -1, sets = -1;    // an aggregate's
	int64_t limit = -1, offset = -1;   // a limit's or a top-n's constants (-1: not constant)
	bool early = false;                // a limit, which may stop reading early
	int64_t filtered_by = -1;          // pre-order index of the operator that cuts this operator's rows while it runs
	bool streamed = false;             // on the statement's root pipeline, or in a later child of a union on it
	int64_t rows = -1;                 // the profiler's count
};

//! The plan under `root`, in pre-order over GetChildren(); throws std::length_error past kMaxReportOps operators or
//! kMaxReportDepth levels.
std::vector<ReportOp> DescribePlan(const duckdb::PhysicalOperator &root);
//! Fills each op's rows from the profiler's tree (its RESULT_COLLECTOR root skipped); false when the two trees do not
//! align: another operator type or child count at some position, or another operator count.
bool ReadCounts(const duckdb::ProfilingNode &profile, std::vector<ReportOp> &ops);
//! {"ops":[...]}, canonical JSON, members at their defaults left out, every value within what the manager reads.
//! Throws std::invalid_argument for an op whose rows were not read (ReadCounts first).
std::string ReportJson(const std::vector<ReportOp> &ops);

} // namespace qod
