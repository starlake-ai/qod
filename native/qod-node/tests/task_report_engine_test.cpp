// The report of a task's plan (task_report.hpp): each operator described in the profiler's pre-order, its rows the
// profiler's count, and the flags that say which rows may be cut short, on DuckDB 2.0.1's own plans: a join's filter
// pushdown, a limit and a top-n, the root pipeline through delim joins and materialized CTEs, a CTE's definition that
// its exchange may stop early, and a CTE runtime filter. It runs plain statements on a bare DuckDB (no qod-node
// hooks: the describer and the reader are pure over DuckDB objects), describing each plan when it is prepared and
// reading its profile when it ends, as a measured stage task does. Built with -DQOD_NODE_TESTS=ON.

#include "json.hpp"
#include "stage_functions.hpp"
#include "stage_harness.hpp"
#include "task_report.hpp"

#include "duckdb.hpp"
#include "duckdb/execution/operator/helper/physical_prepare.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/prepared_statement_data.hpp"
#include "duckdb/main/query_profiler.hpp"

#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

using namespace stage_test;

namespace {

using Ops = std::vector<qod::ReportOp>;

//! Describes the plan of the next statement when it is prepared and reads its profile when it ends.
struct Measurer : public duckdb::ClientContextState {
	bool armed = false;
	std::optional<Ops> described;
	std::optional<Ops> measured;
	std::string describe_error;
	//! Whether ReadCounts refused the profile against the description with one operator's type changed, and with
	//! one operator fewer.
	bool refuses_other_type = false;
	bool refuses_fewer = false;

	bool CanRequestRebind() override {
		// Arms OnFinalizePrepare: DuckDB calls it only when a state can request a rebind.
		return true;
	}
	duckdb::RebindQueryInfo OnFinalizePrepare(duckdb::ClientContext &, duckdb::PreparedStatementData &prepared,
	                                          duckdb::PreparedStatementMode) override {
		if (armed) {
			// A prepared statement (Connection::Prepare) is planned as a PREPARE holding the statement's own plan.
			auto root = &prepared.physical_plan->Root();
			if (root->type == duckdb::PhysicalOperatorType::PREPARE) {
				auto &inner = root->Cast<duckdb::PhysicalPrepare>().prepared;
				root = inner && inner->physical_plan ? &inner->physical_plan->Root() : nullptr;
			}
			try {
				if (root) {
					described = qod::DescribePlan(*root);
				}
			} catch (std::exception &ex) {
				describe_error = ex.what();
			}
		}
		return duckdb::RebindQueryInfo::DO_NOT_REBIND;
	}
	void QueryEnd(duckdb::ClientContext &context, duckdb::optional_ptr<duckdb::ErrorData>) override {
		if (!armed) {
			return;
		}
		armed = false;
		if (!described) {
			return;
		}
		context.client_data->profiler->GetFinalizedProfileUnderLock(
		    [&](duckdb::optional_ptr<const duckdb::GatheredMetrics>,
		        duckdb::optional_ptr<const duckdb::ProfilingNode> root) {
			    if (!root) {
				    return;
			    }
			    auto ops = *described;
			    if (qod::ReadCounts(*root, ops)) {
				    measured = ops;
			    }
			    auto other_type = *described;
			    other_type.back().physical = "ORDER_BY";
			    refuses_other_type = !qod::ReadCounts(*root, other_type);
			    auto fewer = *described;
			    fewer.pop_back();
			    refuses_fewer = !qod::ReadCounts(*root, fewer);
		    });
	}
};

//! Runs `sql` profiled (no output) and answers its description with the profiler's counts, or nothing.
std::optional<Ops> Measured(duckdb::Connection &con, Measurer &measurer, const std::string &sql) {
	auto &config = con.context->config;
	auto format = config.profiler_print_format;
	auto metrics = config.tracked_metrics;
	config.enable_profiler = true;
	config.profiler_print_format = "no_output";
	config.tracked_metrics = {"operator.type", "operator.intermediate_rows"};
	measurer.armed = true;
	measurer.described.reset();
	measurer.measured.reset();
	measurer.describe_error.clear();
	measurer.refuses_other_type = false;
	measurer.refuses_fewer = false;
	auto shown = sql.size() > 120 ? sql.substr(0, 120) + "..." : sql;
	auto answer = Run(con, sql);
	Expect(answer.error.empty(), "ran: " + shown + ": " + answer.error);
	config.enable_profiler = false;
	config.profiler_print_format = format;
	config.tracked_metrics = metrics;
	measurer.armed = false;
	Expect(!measurer.described || (measurer.refuses_other_type && measurer.refuses_fewer),
	       "trees that do not align are refused: " + shown);
	return measurer.measured;
}

int64_t CountOf(duckdb::Connection &con, const std::string &sql) {
	auto answer = ExpectOk(con, "SELECT count(*) FROM (" + sql + ")", "count");
	return answer.rows.empty() ? -1 : std::stoll(answer.rows[0][0]);
}

//! The first op of `kind`, or -1.
int64_t FindKind(const Ops &ops, const std::string &kind) {
	for (size_t i = 0; i < ops.size(); i++) {
		if (ops[i].kind == kind) {
			return static_cast<int64_t>(i);
		}
	}
	return -1;
}

//! The first op of DuckDB type `physical`, or -1.
int64_t FindPhysical(const Ops &ops, const std::string &physical) {
	for (size_t i = 0; i < ops.size(); i++) {
		if (ops[i].physical == physical) {
			return static_cast<int64_t>(i);
		}
	}
	return -1;
}

//! The end of the subtree at `at`: [at, end).
size_t EndOf(const Ops &ops, size_t at) {
	auto end = at + 1;
	for (int64_t c = 0; c < ops[at].children; c++) {
		end = EndOf(ops, end);
	}
	return end;
}

//! The pre-order index of each child of the op at `at`.
std::vector<size_t> ChildrenOf(const Ops &ops, size_t at) {
	std::vector<size_t> out;
	auto next = at + 1;
	for (int64_t c = 0; c < ops[at].children; c++) {
		out.push_back(next);
		next = EndOf(ops, next);
	}
	return out;
}

//! `report` as JSON holds every op, each within what the manager's reader takes (TaskReports.parse).
void ExpectReadable(const Ops &report, const std::string &what) {
	qod::JsonValue json;
	try {
		json = qod::ParseJson(qod::ReportJson(report));
	} catch (std::exception &ex) {
		Expect(false, what + ": the report as JSON: " + ex.what());
		return;
	}
	auto &ops = json.Get("ops", qod::JsonValue::Kind::ARRAY).array;
	Expect(ops.size() == report.size(), what + ": every op in the JSON");
	auto in_range = [](const qod::JsonValue &op, const std::string &key, int64_t floor) {
		auto value = op.GetOptional(key, qod::JsonValue::Kind::INTEGER);
		return !value || value->integer >= floor;
	};
	bool readable = true;
	for (auto &op : ops) {
		readable = readable && !op.Get("kind", qod::JsonValue::Kind::STRING).string.empty() &&
		           !op.Get("physical", qod::JsonValue::Kind::STRING).string.empty() &&
		           op.Get("children", qod::JsonValue::Kind::INTEGER).integer >= 0 &&
		           op.Get("rows", qod::JsonValue::Kind::INTEGER).integer >= 0 && in_range(op, "exchange", 0) &&
		           in_range(op, "groups", 0) && in_range(op, "sets", 0) && in_range(op, "limit", -1) &&
		           in_range(op, "offset", -1) && in_range(op, "filteredBy", 0);
	}
	Expect(readable, what + ": every value within the reader's ranges");
}

//! A stage task's own relations, bound on a node under a StageCheck (prepared, never run): a qod_input scan names
//! the exchange it reads and no table, and qod_exchange_send's operator is a send.
void StageRelations() {
	Node node;
	duckdb::Connection system(node.db);
	TagAsQuackSession(system);
	auto measurer = duckdb::make_shared_ptr<Measurer>();
	system.context->registered_state->Insert("task_report_test", measurer);
	Install(system, HandleFor("system", false, true), "the system principal");
	qod::StageCheck check(*system.context);
	auto run = Quoted("00112233445566778899aabbccddeeff");
	auto sql = "SELECT * FROM system.main.qod_exchange_send((SELECT c0, c1, 0::BIGINT AS p FROM "
	           "system.main.qod_input(" +
	           run + ", 4, 0, CAST(NULL AS STRUCT(\"c0\" BIGINT, \"c1\" VARCHAR)))), " + run + ", [7])";
	measurer->armed = true;
	auto prepared = system.Prepare(sql);
	measurer->armed = false;
	Expect(!prepared->HasError(), "a stage task's send binds under a StageCheck: " + prepared->GetError());
	Expect(measurer->described.has_value(), "a stage task's plan described");
	if (measurer->described) {
		auto &ops = *measurer->described;
		auto send = FindKind(ops, "send");
		auto input = FindKind(ops, "get");
		Expect(send >= 0 && ops[send].physical == "INOUT_FUNCTION", "qod_exchange_send's operator is a send");
		Expect(input >= 0 && ops[input].exchange == 4 && ops[input].table.empty() && ops[input].columns.size() == 2,
		       "qod_input's scan names its exchange and its columns");
	}
}

} // namespace

int main() {
	StageRelations();

	duckdb::DuckDB db(nullptr);
	duckdb::Connection con(db);
	auto measurer = duckdb::make_shared_ptr<Measurer>();
	con.context->registered_state->Insert("task_report_test", measurer);
	ExpectOk(con, "CREATE TABLE f AS SELECT i AS k, i % 10 AS g FROM range(100000) t(i)", "fact");
	ExpectOk(con, "CREATE TABLE d AS SELECT i AS k, i % 3 AS c FROM range(1000) t(i)", "dimension");
	ExpectOk(con, "SET threads = 4", "threads");

	// A join, a filter and an aggregate: every operator's rows as the profiler counted them.
	{
		auto report =
		    Measured(con, *measurer, "SELECT g, count(*) FROM f JOIN d ON f.k = d.k WHERE d.c = 1 GROUP BY g");
		Expect(report.has_value(), "a report");
		if (report) {
			auto &ops = *report;
			auto join = FindKind(ops, "join");
			auto aggregate = FindKind(ops, "aggregate");
			Expect(join >= 0 && ops[join].join == "INNER", "the inner join described");
			Expect(join >= 0 && ops[join].rows == CountOf(con, "SELECT 1 FROM f JOIN d ON f.k = d.k WHERE d.c = 1"),
			       "the join's rows are its subtree's");
			Expect(aggregate >= 0 && ops[aggregate].groups == 1 && ops[aggregate].sets == 1 &&
			           ops[aggregate].rows == 10,
			       "the aggregate's groups and rows");
			bool tables = true;
			bool fact_columns = false;
			bool dimension_filter = false;
			for (auto &op : ops) {
				tables = tables && (op.kind != "get" || op.table == "memory.main.f" || op.table == "memory.main.d");
				fact_columns = fact_columns || (op.table == "memory.main.f" && op.columns.size() == 2);
				dimension_filter =
				    dimension_filter || (op.table == "memory.main.d" && op.filtered == std::vector<std::string> {"c"});
			}
			Expect(tables, "each scan names its table");
			Expect(fact_columns, "the fact's scan names the columns it reads");
			Expect(dimension_filter, "the dimension's scan names the column its pushed filter reads");
			// The join filters the fact's scan dynamically (join filter pushdown): marked with the join's index.
			bool marked = false;
			for (auto &op : ops) {
				marked = marked || (op.kind == "get" && op.table == "memory.main.f" && op.filtered_by == join);
			}
			Expect(marked, "the probe scan names the join that filters it");
			// The root pipeline: above the aggregate (a sink) streamed, below it not.
			Expect(ops[0].streamed && aggregate >= 0 && ops[aggregate].streamed && !ops[join].streamed,
			       "only the root pipeline is streamed");
			ExpectReadable(ops, "join and aggregate");
		}
	}

	// A limit may stop early; a top-n does not, and holds its constants.
	{
		auto limited = Measured(con, *measurer, "SELECT k FROM f WHERE g = 3 LIMIT 5");
		auto limit = limited ? FindKind(*limited, "limit") : -1;
		Expect(limit >= 0 && limited->at(limit).early && limited->at(limit).limit == 5 &&
		           limited->at(limit).offset == 0,
		       "a limit is early, with its constants");
		auto top = Measured(con, *measurer, "SELECT k FROM f ORDER BY g, k LIMIT 5 OFFSET 2");
		auto topn = top ? FindKind(*top, "topn") : -1;
		Expect(topn >= 0 && !top->at(topn).early && top->at(topn).limit == 5 && top->at(topn).offset == 2,
		       "a top-n's constants");
		if (limited && top) {
			ExpectReadable(*limited, "limit");
			ExpectReadable(*top, "top-n");
		}
	}

	// Delim joins (decorrelated subqueries planned without CTEs): a sink whose inner join is on the root pipeline.
	ExpectOk(con, "SET delim_join_as_cte = false", "delim joins");
	{
		// LEFT_DELIM_JOIN: its children (the duplicate-eliminated side) sink into it; its inner join continues the
		// pipeline and follows the join rule: its probe side (a scan of the cached rows) streams, its build does not.
		auto report =
		    Measured(con, *measurer, "SELECT k FROM f WHERE EXISTS (SELECT 1 FROM d WHERE d.k < f.k AND d.c = f.g)");
		auto delim = report ? FindPhysical(*report, "LEFT_DELIM_JOIN") : -1;
		Expect(delim >= 0, "a left delim join");
		if (delim >= 0) {
			auto &ops = *report;
			auto children = ChildrenOf(ops, delim);
			Expect(children.size() == 3, "a left delim join's children: its side, its join and its distinct");
			if (children.size() == 3) {
				auto join = ChildrenOf(ops, children[1]);
				Expect(ops[delim].streamed && !ops[children[0]].streamed && ops[children[1]].streamed &&
				           !ops[children[2]].streamed,
				       "a left delim join streams its inner join only");
				Expect(join.size() == 2 && ops[join[0]].streamed && !ops[join[1]].streamed,
				       "its inner join streams its probe side only");
			}
			ExpectReadable(ops, "left delim join");
		}
	}
	{
		// RIGHT_DELIM_JOIN: its inner join is on the pipeline, and that join's child 0 only.
		auto report =
		    Measured(con, *measurer,
		             "SELECT d.k, t.fk FROM d, LATERAL (SELECT f.k AS fk FROM f WHERE f.g = d.c AND f.k > d.k) t");
		auto delim = report ? FindPhysical(*report, "RIGHT_DELIM_JOIN") : -1;
		Expect(delim >= 0, "a right delim join");
		if (delim >= 0) {
			auto &ops = *report;
			auto children = ChildrenOf(ops, delim);
			Expect(children.size() == 3, "a right delim join's children: its side, its join and its distinct");
			if (children.size() == 3) {
				auto join = ChildrenOf(ops, children[1]);
				Expect(ops[delim].streamed && !ops[children[0]].streamed && ops[children[1]].streamed &&
				           !ops[children[2]].streamed,
				       "a right delim join streams its inner join only");
				Expect(join.size() == 2 && ops[join[0]].streamed && !ops[join[1]].streamed,
				       "its inner join streams its child 0 only");
			}
			ExpectReadable(ops, "right delim join");
		}
	}
	ExpectOk(con, "RESET delim_join_as_cte", "delim joins as CTEs");

	// A subplan repeated in one statement: DuckDB's CommonSubplanOptimizer makes it a materialized CTE whose exchange
	// stops its definition once no consumer reads it. The root pipeline runs through the CTE's body only, and every
	// scan of its definition is marked by the CTE. The fact's scan there is also filtered by the definition's join;
	// of the two marks the outermost (the CTE's) is kept, as it stops the most keys teaching.
	{
		auto report = Measured(con, *measurer,
		                       "SELECT x.g, y.n FROM (SELECT g, count(*) n FROM f JOIN d ON f.k = d.k WHERE d.c = 1 "
		                       "GROUP BY g) x JOIN (SELECT g, count(*) n FROM f JOIN d ON f.k = d.k WHERE d.c = 1 "
		                       "GROUP BY g) y ON x.g = y.g + 1");
		auto cte = report ? FindPhysical(*report, "CTE") : -1;
		Expect(cte >= 0, "a common subplan's CTE");
		if (cte >= 0) {
			auto &ops = *report;
			auto children = ChildrenOf(ops, cte);
			Expect(children.size() == 2 && ops[cte].streamed && !ops[children[0]].streamed && ops[children[1]].streamed,
			       "the root pipeline runs through the CTE's body, not its definition");
			bool every_scan = children.size() == 2;
			bool fact_filtered_by_join = false;
			for (size_t s = children[0]; every_scan && s < EndOf(ops, children[0]); s++) {
				if (ops[s].kind == "get") {
					every_scan = every_scan && ops[s].filtered_by == cte;
				}
				if (ops[s].kind == "join") {
					for (auto probe = ChildrenOf(ops, s)[0]; probe < EndOf(ops, ChildrenOf(ops, s)[0]); probe++) {
						fact_filtered_by_join = fact_filtered_by_join || ops[probe].table == "memory.main.f";
					}
				}
			}
			Expect(every_scan, "every scan of the definition is marked by the CTE");
			Expect(fact_filtered_by_join, "the definition's join probes the fact's scan, which keeps the CTE's mark");
			ExpectReadable(ops, "common subplan");
		}
	}

	// A CTE runtime filter: joins over a materialized CTE's consumers push their filters into its definition's scan
	// through alternatives of the scan's own set (a disjunction), so the scan reads fewer rows than its definition
	// would. The scan names one of those joins, which lie outside its subtree.
	{
		auto sql = "WITH c AS MATERIALIZED (SELECT k, g FROM f WHERE g < 5) SELECT a.k FROM c a JOIN d ON a.k = d.k "
		           "WHERE d.c = 1 UNION ALL SELECT b.k FROM c b JOIN d d2 ON b.k = d2.k WHERE d2.c = 2";
		auto report = Measured(con, *measurer, sql);
		auto cte = report ? FindPhysical(*report, "CTE") : -1;
		Expect(cte >= 0, "a materialized CTE");
		if (cte >= 0) {
			auto &ops = *report;
			auto children = ChildrenOf(ops, cte);
			int64_t scan = -1;
			for (size_t s = children[0]; s < EndOf(ops, children[0]); s++) {
				scan = ops[s].table == "memory.main.f" ? static_cast<int64_t>(s) : scan;
			}
			Expect(scan >= 0, "the definition scans the fact");
			if (scan >= 0) {
				auto by = ops[scan].filtered_by;
				auto in_body =
				    by >= static_cast<int64_t>(children[1]) && by < static_cast<int64_t>(EndOf(ops, children[1]));
				Expect(in_body && ops[by].kind == "join",
				       "the definition's scan names a join of the body that filters it");
				Expect(ops[scan].rows < CountOf(con, "SELECT k FROM f WHERE g < 5"), "the joins cut the scan's rows");
			}
			ExpectReadable(ops, "CTE runtime filter");
		}
	}

	// Past the bounds: more than kMaxReportOps operators, or more than kMaxReportDepth levels, describe nothing.
	{
		std::string wide;
		for (size_t i = 0; i < qod::kMaxReportOps + 4; i++) {
			wide += (i == 0 ? "" : " UNION ALL ") + std::string("SELECT k FROM f WHERE k = ") + std::to_string(i);
		}
		Expect(!Measured(con, *measurer, wide).has_value() && !measurer->described &&
		           measurer->describe_error.find("operators") != std::string::npos,
		       "too many operators");
		std::string deep = "SELECT k FROM f";
		for (int i = 0; i < 100; i++) {
			deep = "SELECT k + 1 AS k FROM (" + deep + " ORDER BY k LIMIT " + std::to_string(100000 - i) + ")";
		}
		Expect(!Measured(con, *measurer, deep).has_value() && !measurer->described &&
		           measurer->describe_error.find("levels") != std::string::npos,
		       "too many levels");
	}

	return failures == 0 ? 0 : 1;
}
