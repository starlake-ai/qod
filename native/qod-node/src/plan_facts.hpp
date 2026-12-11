#pragma once

// Plan facts v2: the optimized logical plan of a facts call's statement (facts_plan.hpp) as the JSON the
// manager's planner reads, its operators in post-order, their output columns by stable id, the keys the planner
// needs and nothing else of their expressions, which stay on the node. The format is fixed by the distributed
// SELECT engine's plan 1 ("Plan facts v2: the format").

#include "column_policies.hpp"
#include "facts_plan.hpp"
#include "json.hpp"
#include "row_policies.hpp"

#include "duckdb/planner/table_filter_set.hpp"

#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <utility>
#include <string>
#include <vector>

namespace qod {

//! v5 adds `shares`: the shared-scan candidates of a second planning of the statement (FactsPlan::shares), each a
//! cover and its consumers' compensations, described after the statement's root (plan A, as v4 describes it), each
//! compensation's top answering its consumer's column ids. v6 adds a column's `"merge": [a, b]`, on a projection's
//! column that is the first non-NULL of columns a and b (COALESCE or its CASE forms), a first.
constexpr int64_t kPlanFactsVersion = 6;

//! The one column a facts call answers under.
constexpr const char *kPlanFactsColumn = "plan_facts";

//! The facts `type` of an operator of the closed list; otherwise "" with `refusal` set to its code (sampling,
//! recursive_cte, positional_join, asof_join, secure_view, unknown_operator).
std::string PlanFactsOperatorName(duckdb::LogicalOperatorType type, std::string &refusal);

//! What the ids of a facts answer name in its plan (a stage graph names operators and columns by them):
//! operator id i is `operators[i]`, and a column binding's id is `columns[{table index, column index}]`.
struct FactsIds {
	std::vector<duckdb::LogicalOperator *> operators;
	std::map<std::pair<duckdb::idx_t, duckdb::idx_t>, int64_t> columns;
	//! Every CTE definition by its cte index: a materialized CTE's child 0, and each share's cover.
	std::map<duckdb::idx_t, duckdb::LogicalOperator *> cte_definitions;
	//! The described shares, by share id (the facts' `shares[i].id` is i): their index in FactsPlan::shares.
	std::vector<size_t> shares;
};

//! The facts of `facts` as plan facts v6; `column_policies` are the caller's (masked columns) and `row_policies` the
//! caller's row policies (a get's "rowFiltered", which the hash leaves out). When `ids` is given and the facts are not
//! refused, it receives what their ids name in `facts.plan` and, past the root, in `facts.shared_plan`.
JsonValue DescribePlanFacts(duckdb::ClientContext &context, FactsPlan &facts,
                            const std::vector<ColumnPolicy> &column_policies,
                            const std::vector<RowPolicy> &row_policies, FactsIds *ids = nullptr);

//! What a term writer answers: the terms it wrote, and the identity of each conjunct no term carries (rules G1, H1 and
//! I1): the top-level ANDs split, each conjunct it could not write (another form, a column it cannot name) listed, an
//! optional or a runtime filter (dynamic, bloom, prefix range) never. An identity is {"id": the lowercase hex of the
//! first 16 bytes of the SHA-256 of the conjunct's DuckDB ToString, aliases cleared and every column reference printed
//! as the name the terms would use or, when the writer cannot name it, `?` followed by the reference's own DuckDB
//! alias (`?m`); "kind": the root's ExpressionType enum name; "columns": the names printed, distinct and sorted, empty
//! when the conjunct reads none}, plus "opaque": true when a reference it reads has neither (printed `?` alone) or a
//! legacy filter is listed: an opaque entry's id equals no other entry's (a per-process salt and count are hashed with
//! its text). A facts get or filter operator and a measured task's scan or filter op carry the list as
//! `unwritten`, omitted when empty; both sides list through the same writer. A get's multi-column filters are not
//! read: DuckDB 2.0.1 pushes one only beside the filter operator that keeps the conjunct.
struct WrittenTerms {
	std::vector<JsonValue> terms;
	std::vector<JsonValue> unwritten;
};

//! The column-against-constant conjuncts of `expr` as facts terms, {"column", "op", "type", "value"} ({"column", "op":
//! "in", "type", "values"} for an IN), each naming its column by `name_of` of the conjunct's column side: a conjunct
//! whose column side `name_of` names nothing for is left out, and so is an optional one. A measured task's filter
//! operator (task_report.hpp) writes its terms through it, and ScanFilterTerms a scan's.
WrittenTerms ColumnTerms(const duckdb::Expression &expr,
                         const std::function<std::optional<std::string>(const duckdb::Expression &)> &name_of);

//! A scan's table filters as a facts get's `filters` list them: the column-against-constant conjuncts of each filter,
//! {"column", "op", "type", "value"} ({"column", "op": "in", "type", "values"} for an IN), in the order the filters
//! appear, each naming its column by `name_of` of the filter's slot in `ids`, the scan's column ids. An optional filter
//! lists nothing, and neither does a filter on a slot past `ids`, a virtual slot (rowid, the placeholder a scan reads
//! when it reads nothing), a slot reading part of its column (a struct field, which DuckDB 2.0.1 filters through a
//! bare reference to the field, so the filter is the field's, not the column's), a slot `name_of` names nothing for,
//! or a column `skip` answers true for. The facts (a logical get) and a measured task's report (a physical scan,
//! task_report.hpp) both write a scan's terms through it, so the manager compares like with like. A filter left out
//! lists its conjuncts in `unwritten` like any conjunct no term carries (its column printed `?` and its alias), and a
//! legacy (non-expression) one is listed as an opaque entry of its filter type.
WrittenTerms ScanFilterTerms(const duckdb::TableFilterSet &filters, const duckdb::vector<duckdb::ColumnIndex> &ids,
                             const std::function<std::optional<std::string>(const duckdb::ColumnIndex &)> &name_of,
                             const std::function<bool(const std::string &)> &skip);

//! `facts` without what the hash leaves out: its "hash", its "timeValues", its "clock", every "estimate", every
//! get's "rowFiltered" member and every operator's "unwritten" list. The TPC-H goldens are written through it too, so
//! they carry no clock.
JsonValue WithoutUnhashed(const JsonValue &facts);

//! A facts call's answer: `sql` planned again (PlanForFacts) and described, as canonical JSON. Call inside the
//! statement's transaction, only once the statement was decided. `column_policies` and `row_policies` are the
//! caller's (none for a superuser): a grouped average of an exact type over a table one of them covers is refused
//! policy_average, since the node runs that table behind a policy boundary, through which DuckDB cannot prove a
//! column holds no NULL, so it may keep an average native that the facts, planned without the policies, rewrite
//! to SUM / COUNT, and the two give different doubles.
std::string AnswerPlanFacts(duckdb::ClientContext &context, const std::string &sql,
                            const std::vector<ColumnPolicy> &column_policies,
                            const std::vector<RowPolicy> &row_policies);

} // namespace qod
