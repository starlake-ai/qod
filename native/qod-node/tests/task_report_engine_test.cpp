// The report of a task's plan (task_report.hpp): each operator described in the profiler's pre-order, its rows the
// profiler's count, and the flags that say which rows may be cut short, on DuckDB 2.0.1's own plans: a join's filter
// pushdown, a limit and a top-n, the root pipeline through delim joins and materialized CTEs, a CTE's definition that
// its exchange may stop early, and a CTE runtime filter. It runs plain statements on a bare DuckDB (no qod-node
// hooks: the describer and the reader are pure over DuckDB objects), describing each plan when it is prepared and
// reading its profile when it ends, as a measured stage task does. Built with -DQOD_NODE_TESTS=ON.
// A scan's static filters are reported as `terms`, checked against the facts' own filters of the same get.

#include "crypto.hpp"
#include "facts_plan.hpp"
#include "json.hpp"
#include "plan_facts.hpp"
#include "stage_functions.hpp"
#include "stage_harness.hpp"
#include "task_report.hpp"

#include "duckdb.hpp"
#include "duckdb/execution/operator/helper/physical_prepare.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/prepared_statement_data.hpp"
#include "duckdb/main/query_profiler.hpp"
#include "duckdb/main/query_result_stream.hpp"

#include <iostream>
#include <optional>
#include <stdexcept>
#include <string>
#include <tuple>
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

//! How a measured statement's client reads its answer: whole (materialized), streamed to its end, or its first chunk
//! only, closing it then, as a client that stops reading does.
enum class Reading { WHOLE, STREAMED, FIRST_CHUNK };

//! Runs `sql` profiled (no output) and answers its description with the profiler's counts, or nothing.
std::optional<Ops> Measured(duckdb::Connection &con, Measurer &measurer, const std::string &sql,
                            Reading reading = Reading::WHOLE) {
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
	if (reading != Reading::WHOLE) {
		auto result = con.Submit(sql);
		Expect(!result->HasError(), "submitted: " + shown);
		if (!result->HasError()) {
			duckdb::QueryResultStream<> stream(std::move(result));
			auto chunk = stream.Fetch();
			Expect(chunk && chunk->size() > 0, "a first chunk: " + shown);
			while (reading == Reading::STREAMED && chunk) {
				chunk = stream.Fetch();
			}
			stream.Close();
		}
	} else {
		auto answer = Run(con, sql);
		Expect(answer.error.empty(), "ran: " + shown + ": " + answer.error);
	}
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

//! Whether the op at `at` may teach, as the manager reads the flags: not streamed, below no early limit, and no op of
//! its subtree filtered by an operator outside the subtree.
bool Teaches(const Ops &ops, size_t at) {
	if (ops[at].streamed) {
		return false;
	}
	auto end = EndOf(ops, at);
	for (size_t i = at; i < end; i++) {
		auto by = ops[i].filtered_by;
		if (by >= 0 && (by < static_cast<int64_t>(at) || by >= static_cast<int64_t>(end))) {
			return false;
		}
	}
	for (size_t limit = 0; limit < at; limit++) {
		if (ops[limit].early && at < EndOf(ops, limit)) {
			return false;
		}
	}
	return true;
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
		// An unwritten conjunct is {"id": 32 lowercase hex digits, "kind", "columns": distinct, sorted, empty when it
		// reads no column}, plus "opaque": true exactly when a column it reads prints a bare `?` (rule I1).
		auto unwritten = op.GetOptional("unwritten", qod::JsonValue::Kind::ARRAY);
		readable = readable && (!unwritten || !unwritten->array.empty());
		for (size_t u = 0; readable && unwritten && u < unwritten->array.size(); u++) {
			auto &entry = unwritten->array[u];
			auto &id = entry.Get("id", qod::JsonValue::Kind::STRING).string;
			auto &columns = entry.Get("columns", qod::JsonValue::Kind::ARRAY).array;
			auto opaque = entry.GetOptional("opaque", qod::JsonValue::Kind::BOOLEAN);
			bool bare = false;
			readable = id.size() == 32 && id.find_first_not_of("0123456789abcdef") == std::string::npos &&
			           !entry.Get("kind", qod::JsonValue::Kind::STRING).string.empty() &&
			           entry.object.size() == (opaque ? 4u : 3u) && (!opaque || opaque->boolean);
			for (size_t k = 0; readable && k < columns.size(); k++) {
				readable = columns[k].kind == qod::JsonValue::Kind::STRING && !columns[k].string.empty() &&
				           (k == 0 || columns[k - 1].string < columns[k].string);
				bare = bare || (readable && columns[k].string == "?");
			}
			readable = readable && bare == (opaque != nullptr);
		}
		// A scan's terms, when it carries any, are facts terms: a column, an operator, a type and a value (or values).
		auto terms = op.GetOptional("terms", qod::JsonValue::Kind::ARRAY);
		readable = readable && (!terms || !terms->array.empty());
		for (size_t t = 0; readable && terms && t < terms->array.size(); t++) {
			auto &term = terms->array[t];
			auto value = term.GetOptional("value", qod::JsonValue::Kind::STRING);
			auto values = term.GetOptional("values", qod::JsonValue::Kind::ARRAY);
			readable = term.kind == qod::JsonValue::Kind::OBJECT &&
			           !term.Get("column", qod::JsonValue::Kind::STRING).string.empty() &&
			           !term.Get("op", qod::JsonValue::Kind::STRING).string.empty() &&
			           !term.Get("type", qod::JsonValue::Kind::STRING).string.empty() && (value || values);
		}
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
	           run + ", 4, 0, CAST(NULL AS STRUCT(\"c0\" BIGINT, \"c1\" VARCHAR))) WHERE c0 > 5), " + run + ", [7])";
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
		Expect(input >= 0 && ops[input].terms.empty(), "qod_input's scan lists no filter term");
		auto filter = FindKind(ops, "filter");
		Expect(filter >= 0 && ops[filter].terms.empty(), "a filter over qod_input's scan lists no term");
		Expect(filter >= 0 && ops[filter].unwritten.size() + (input >= 0 ? ops[input].unwritten.size() : 0) == 1,
		       "the stage input's filter is listed as unwritten once (rule H1)");
	}
}

//! An in-out function that passes its input through under qod_exchange_send's name, with bind data of its own.
duckdb::unique_ptr<duckdb::FunctionData> ImpostorBind(duckdb::ClientContext &, duckdb::TableFunctionBindInput &input,
                                                      duckdb::vector<duckdb::LogicalType> &types,
                                                      duckdb::vector<duckdb::Identifier> &names) {
	types = input.input_table_types;
	names = input.input_table_names;
	return duckdb::make_uniq<duckdb::TableFunctionData>();
}

duckdb::OperatorResultType ImpostorRows(duckdb::ExecutionContext &, duckdb::TableFunctionInput &,
                                        duckdb::DataChunk &input, duckdb::DataChunk &output) {
	output.Reference(input);
	return duckdb::OperatorResultType::NEED_MORE_INPUT;
}

//! A function that only bears the send's name is no send: the send is told by its bind data, not by its name.
void SendImpostor() {
	duckdb::DuckDB db(nullptr);
	duckdb::Connection con(db);
	duckdb::TableFunction impostor(qod::kExchangeSendFunction, {duckdb::LogicalType::TABLE}, nullptr, ImpostorBind);
	impostor.in_out_function = ImpostorRows;
	duckdb::ExtensionLoader loader(*db.instance, "impostor");
	loader.RegisterFunction(impostor);
	auto measurer = duckdb::make_shared_ptr<Measurer>();
	con.context->registered_state->Insert("task_report_test", measurer);
	auto report = Measured(con, *measurer, "SELECT * FROM qod_exchange_send((SELECT i FROM range(3) t(i)))");
	auto other = report ? FindPhysical(*report, "INOUT_FUNCTION") : -1;
	Expect(other >= 0 && report->at(other).kind == "other", "an in-out function named qod_exchange_send is no send");
}

// ---- through qod-node's hooks: a measured stage task, and the close that answers its report ----------------------

const std::string kMeasuredRun = "0123456789abcdef0123456789abcdef";
const std::string kFailedRun = "1123456789abcdef0123456789abcdef";
const std::string kPolicyRun = "2123456789abcdef0123456789abcdef";

//! A producer task: the rows of memory.main.t per group of g, sent to the 2 partitions of exchange `exchange`.
std::string GroupedSend(const std::string &run, int64_t exchange) {
	return "SELECT * FROM system.main.qod_exchange_send((SELECT g AS c0, count(*) AS c1, g % 2 AS p FROM "
	       "memory.main.t GROUP BY g), " +
	       Quoted(run) + ", [" + std::to_string(exchange) + "])";
}

std::string CloseReports(const std::string &run) {
	return "SELECT reports FROM system.main.qod_exchange_close(" + Quoted(run) + ")";
}

//! The entries of a close's `reports` cell, or none when it is not a JSON array.
std::vector<qod::JsonValue> EntriesOf(const Answer &closed) {
	if (closed.rows.size() != 1 || closed.rows[0].size() != 1 || closed.rows[0][0] == "NULL") {
		return {};
	}
	try {
		auto parsed = qod::ParseJson(closed.rows[0][0]);
		return parsed.kind == qod::JsonValue::Kind::ARRAY ? parsed.array : std::vector<qod::JsonValue> {};
	} catch (std::exception &) {
		return {};
	}
}

//! A node with memory.main.t, created by the system principal on `system`.
void TableOn(duckdb::Connection &system) {
	TagAsQuackSession(system);
	Install(system, HandleFor("system", false, true), "the system principal");
	ExpectOk(system, "CREATE TABLE memory.main.t AS SELECT i AS k, i % 7 AS g FROM range(5000) t(i)", "a table");
}

//! A measured producer task through qod-node's hooks: the install of its handle turns the profiler on (printing
//! nothing), the task's statement, the first after the session call and never the call itself, is described when it
//! is prepared and its rows read when it ends, after which the profiler settings are what they were; a later
//! statement under the same handle is not measured. The system principal's close answers the report once.
void MeasuredTask() {
	Node node;
	duckdb::Connection user(node.db);
	TagAsQuackSession(user);
	duckdb::Connection system(node.db);
	TableOn(system);
	auto &config = user.context->config;
	// Settings of the session's own, not DuckDB's defaults: the task's end puts back exactly these.
	config.profiler_print_format = "json";
	config.tracked_metrics = {"operator.timing", "query.latency"};
	auto format = config.profiler_print_format;
	auto tracked = config.tracked_metrics;
	auto directive = qod_test::StageDirectiveJson(kMeasuredRun, {{4, 2}}, {}, qod_test::DefaultStageClock(), "lz4",
	                                              "{\"stage\":0,\"task\":1}");
	Install(user, HandleFor("u-1", false, false, "stage", directive), "a measured producer");
	Expect(config.enable_profiler && config.profiler_print_format == "no_output",
	       "a measured handle's install turns the profiler on, printing nothing");
	auto answered = ExpectOk(user, GroupedSend(kMeasuredRun, 4), "the task");
	Expect(!config.enable_profiler && config.profiler_print_format == format && config.tracked_metrics == tracked,
	       "the task's end puts the profiler settings back as they were");
	ExpectOk(user, "SELECT count(*) FROM memory.main.t", "a second statement under the task's handle");
	Expect(!config.enable_profiler, "a second statement under the task's handle is not profiled");
	Install(user, HandleFor("u-1"), "an ordinary statement");
	ExpectOk(user, "SELECT 1", "an ordinary statement");
	Expect(!config.enable_profiler, "the profiler is off again");

	auto closed = ExpectOk(system, CloseReports(kMeasuredRun), "close");
	auto entries = EntriesOf(closed);
	Expect(entries.size() == 1, "the close answers one entry, the task's: " +
	                                (closed.rows.empty() ? std::string("no row") : closed.rows[0][0]));
	if (entries.size() == 1) {
		auto &entry = entries[0];
		auto stage = entry.GetOptional("stage", qod::JsonValue::Kind::INTEGER);
		auto task = entry.GetOptional("task", qod::JsonValue::Kind::INTEGER);
		auto report = entry.GetOptional("report", qod::JsonValue::Kind::OBJECT);
		Expect(stage && stage->integer == 0 && task && task->integer == 1, "the report names its task");
		Expect(report && !entry.GetOptional("unreported", qod::JsonValue::Kind::STRING), "the task reported");
		const qod::JsonValue *ops = report ? report->GetOptional("ops", qod::JsonValue::Kind::ARRAY) : nullptr;
		bool send = false, scan = false, groups = false;
		for (auto &op : ops ? ops->array : std::vector<qod::JsonValue> {}) {
			auto kind = op.Get("kind", qod::JsonValue::Kind::STRING).string;
			auto rows = op.Get("rows", qod::JsonValue::Kind::INTEGER).integer;
			auto table = op.GetOptional("table", qod::JsonValue::Kind::STRING);
			send = send || kind == "send";
			scan = scan || (kind == "get" && table && table->string == "memory.main.t" && rows == 5000);
			groups = groups || (kind == "aggregate" && rows == 7);
		}
		// The session call's plan is a scan of qod_session: it holds neither a send nor the table.
		Expect(send && scan, "the report describes the task's statement, not the session call");
		Expect(groups, "the aggregate's 7 groups");
		Expect(ops && !ops->array.empty() && ops->array[0].Get("kind", qod::JsonValue::Kind::STRING).string == "send" &&
		           ops->array[0].Get("rows", qod::JsonValue::Kind::INTEGER).integer ==
		               static_cast<int64_t>(answered.rows.size()),
		       "the send is the report's root, the result collector left out, with the rows of the task's answer");
	}
	auto again = ExpectOk(system, CloseReports(kMeasuredRun), "again");
	Expect(again.rows.size() == 1 && again.rows[0][0] == "NULL", "the entries went with the first close");
}

//! A measured task that fails while it runs reports nothing but why: `failed`.
void FailedTask() {
	Node node;
	duckdb::Connection user(node.db);
	TagAsQuackSession(user);
	duckdb::Connection system(node.db);
	TableOn(system);
	auto directive = qod_test::StageDirectiveJson(kFailedRun, {{5, 1}}, {}, qod_test::DefaultStageClock(), "lz4",
	                                              "{\"stage\":3,\"task\":2}");
	Install(user, HandleFor("u-1", false, false, "stage", directive), "a measured producer that fails");
	auto failed = Run(user, "SELECT * FROM system.main.qod_exchange_send((SELECT CAST('x' || k AS BIGINT) AS c0, "
	                        "0::BIGINT AS p FROM memory.main.t), " +
	                            Quoted(kFailedRun) + ", [5])");
	Expect(!failed.error.empty(), "the task fails while it runs");
	Expect(!user.context->config.enable_profiler, "a failed task's end puts the profiler settings back");
	auto closed = ExpectOk(system, CloseReports(kFailedRun), "close");
	Expect(closed.rows.size() == 1 && closed.rows[0][0] == "[{\"stage\":3,\"task\":2,\"unreported\":\"failed\"}]",
	       "a failed task's entry says why it has no report: " +
	           (closed.rows.empty() ? std::string("no row") : closed.rows[0][0]));
}

const std::string kUnmeasuredRun = "3123456789abcdef0123456789abcdef";
const std::string kDisarmedRun = "4123456789abcdef0123456789abcdef";
const std::string kNoProfileRun = "5123456789abcdef0123456789abcdef";
const std::string kRebindRun = "6123456789abcdef0123456789abcdef";

std::string Measure(int64_t stage, int64_t task) {
	return "{\"stage\":" + std::to_string(stage) + ",\"task\":" + std::to_string(task) + "}";
}

std::string MeasuredHandle(const std::string &principal_id, bool superuser, const std::string &run, int64_t exchange,
                           int64_t stage, int64_t task) {
	return HandleFor(principal_id, superuser, false, "stage",
	                 qod_test::StageDirectiveJson(run, {{exchange, 2}}, {}, qod_test::DefaultStageClock(), "lz4",
	                                              Measure(stage, task)));
}

//! Only the task's own statement is measured: a SELECT that binds a stage relation of the measured run. Any other
//! statement first after the measured handle's session call (a statement that is no SELECT, a SELECT that binds no
//! stage relation) ends the measuring unmeasured, so a later statement under the same handle is not measured either:
//! the run's close answers nothing for the task, never another statement's rows.
void OnlyTheTaskSelect() {
	Node node;
	duckdb::Connection user(node.db);
	TagAsQuackSession(user);
	duckdb::Connection system(node.db);
	TableOn(system);
	auto &config = user.context->config;
	// An unmeasured task first claims the run for u-1: the store keeps entries only for a run their principal holds,
	// so what follows would be kept if it were measured.
	Install(user, HandleFor("u-1", false, false, "stage", qod_test::StageDirectiveJson(kUnmeasuredRun, {{6, 2}}, {})),
	        "an unmeasured producer");
	ExpectOk(user, GroupedSend(kUnmeasuredRun, 6), "an unmeasured task claims the run");

	Install(user, MeasuredHandle("u-1", false, kUnmeasuredRun, 4, 0, 0), "a measured producer");
	ExpectOk(user, "CREATE TEMP TABLE first_statement AS SELECT 1 AS a", "a statement that is no SELECT, first");
	Expect(!config.enable_profiler, "a statement that is no SELECT ends the measuring");
	ExpectOk(user, GroupedSend(kUnmeasuredRun, 4), "the task after it");

	Install(user, MeasuredHandle("u-1", false, kUnmeasuredRun, 5, 0, 1), "another measured producer");
	ExpectOk(user, "SELECT count(*) FROM memory.main.t", "a SELECT that binds no stage relation, first");
	Expect(!config.enable_profiler, "a SELECT that binds no stage relation ends the measuring");
	ExpectOk(user, GroupedSend(kUnmeasuredRun, 5), "the task after it");

	Install(user, MeasuredHandle("u-1", false, kUnmeasuredRun, 7, 0, 2), "a measured producer of two statements");
	ExpectOk(user, "CREATE TEMP TABLE second_statement AS SELECT 1 AS a; " + GroupedSend(kUnmeasuredRun, 7),
	         "a task text whose first statement is no SELECT");
	Expect(!config.enable_profiler, "a task text of two statements ends the measuring");

	auto closed = ExpectOk(system, CloseReports(kUnmeasuredRun), "close");
	Expect(closed.rows.size() == 1 && closed.rows[0][0] == "NULL",
	       "no statement but the task's own select is measured: " +
	           (closed.rows.empty() ? std::string("no row") : closed.rows[0][0]));
}

//! A measured handle whose statement never ran (it did not parse) is ended by the next install: a measured one
//! measures its own task, an unmeasured one puts the profiler settings back, and nothing is stored for the first.
void DisarmedByInstall() {
	Node node;
	duckdb::Connection user(node.db);
	TagAsQuackSession(user);
	duckdb::Connection system(node.db);
	TableOn(system);
	auto &config = user.context->config;
	auto format = config.profiler_print_format;
	auto tracked = config.tracked_metrics;

	Install(user, MeasuredHandle("u-1", false, kDisarmedRun, 4, 0, 3), "a measured producer");
	Expect(!Run(user, "SELEC nothing").error.empty(), "a statement that does not parse");
	Install(user, MeasuredHandle("u-1", false, kDisarmedRun, 4, 0, 4), "the next measured producer");
	ExpectOk(user, GroupedSend(kDisarmedRun, 4), "the next task");

	Install(user, MeasuredHandle("u-1", false, kDisarmedRun, 5, 0, 5), "a measured producer whose task never runs");
	Install(user, HandleFor("u-1"), "an unmeasured handle");
	Expect(!config.enable_profiler && config.profiler_print_format == format && config.tracked_metrics == tracked,
	       "an install ends the measuring of a task that never ran: the profiler settings are back");

	auto closed = ExpectOk(system, CloseReports(kDisarmedRun), "close");
	auto entries = EntriesOf(closed);
	Expect(entries.size() == 1,
	       "only the task that ran reports: " + (closed.rows.empty() ? std::string("no row") : closed.rows[0][0]));
	if (entries.size() == 1) {
		auto task = entries[0].GetOptional("task", qod::JsonValue::Kind::INTEGER);
		Expect(task && task->integer == 4 && entries[0].GetOptional("report", qod::JsonValue::Kind::OBJECT),
		       "the report is the next task's");
	}
}

//! A measured statement whose profile is gone when it ends reads no_profile. A superuser's task turns the profiler off
//! while it runs (disable_profiling()): DuckDB then drops the query's tree at its end (QueryProfiler::EndQuery), and
//! the end puts the profiler setting back as it was before the install.
void NoProfile() {
	Node node;
	duckdb::Connection root(node.db);
	TagAsQuackSession(root);
	duckdb::Connection system(node.db);
	TableOn(system);
	Install(root, MeasuredHandle("root", true, kNoProfileRun, 4, 2, 0), "a superuser's measured producer");
	ExpectOk(root,
	         "SELECT * FROM system.main.qod_exchange_send((SELECT 1::BIGINT AS c0, 0::BIGINT AS p FROM "
	         "disable_profiling()), " +
	             Quoted(kNoProfileRun) + ", [4])",
	         "a task that turns the profiler off");
	Expect(!root.context->config.enable_profiler, "the profiler setting is back as it was");
	auto closed = ExpectOk(system, CloseReports(kNoProfileRun), "close");
	Expect(closed.rows.size() == 1 && closed.rows[0][0] == "[{\"stage\":2,\"task\":0,\"unreported\":\"no_profile\"}]",
	       "a task whose profile is gone reads no_profile: " +
	           (closed.rows.empty() ? std::string("no row") : closed.rows[0][0]));
}

//! Asks DuckDB once to plan the next prepared statement again (as another extension's state may).
struct RebindOnce : public duckdb::ClientContextState {
	int remaining = 0;
	bool CanRequestRebind() override {
		return true;
	}
	duckdb::RebindQueryInfo OnFinalizePrepare(duckdb::ClientContext &, duckdb::PreparedStatementData &,
	                                          duckdb::PreparedStatementMode) override {
		if (remaining > 0) {
			remaining--;
			return duckdb::RebindQueryInfo::ATTEMPT_TO_REBIND;
		}
		return duckdb::RebindQueryInfo::DO_NOT_REBIND;
	}
};

//! A measured statement planned again after its plan was described (another state asked DuckDB for a rebind at
//! OnFinalizePrepare, which DuckDB does not call for the new plan) runs a plan nobody described: mismatch, never the
//! rows of the plan thrown away.
void RebindMismatch() {
	Node node;
	duckdb::Connection user(node.db);
	TagAsQuackSession(user);
	duckdb::Connection system(node.db);
	TableOn(system);
	auto rebind = duckdb::make_shared_ptr<RebindOnce>();
	user.context->registered_state->Insert("qod_test_rebind_once", rebind);
	Install(user, MeasuredHandle("u-1", false, kRebindRun, 4, 1, 2), "a measured producer");
	rebind->remaining = 1;
	ExpectOk(user, GroupedSend(kRebindRun, 4), "a task planned twice");
	Expect(rebind->remaining == 0, "DuckDB was asked for the rebind");
	user.context->registered_state->Remove("qod_test_rebind_once");
	auto closed = ExpectOk(system, CloseReports(kRebindRun), "close");
	Expect(closed.rows.size() == 1 && closed.rows[0][0] == "[{\"stage\":1,\"task\":2,\"unreported\":\"mismatch\"}]",
	       "a task planned again reads mismatch: " + (closed.rows.empty() ? std::string("no row") : closed.rows[0][0]));
}

//! A principal holding row or column policies is never measured, whatever its directive says: the install leaves the
//! profiler off, the task runs as one node runs it, and the close answers no report.
void PolicyHoldersUnmeasured() {
	Node node;
	duckdb::Connection system(node.db);
	TableOn(system);
	// The node's own clock: a policy holder's task binds its policies only under it (stage_functions_engine_test).
	duckdb::Connection setup(node.db);
	auto own = ExpectOk(setup, "SELECT current_setting('TimeZone'), current_setting('Calendar')", "the node's clock");
	if (own.rows.size() != 1) {
		Expect(false, "the node's clock reads one row");
		return;
	}
	auto clock = qod_test::DefaultStageClock();
	clock.time_zone = own.rows[0][0];
	clock.calendar = own.rows[0][1];
	struct Holder {
		std::string what;
		std::vector<qod::RowPolicy> rows;
		std::vector<qod::ColumnPolicy> columns;
		int64_t exchange;
	};
	std::vector<Holder> holders {{"a row policy holder", {{"r1", "memory", "main", "t", "g < 3"}}, {}, 6},
	                             {"a column policy holder", {}, {{"c1", "memory", "main", "t", "k", "deny", ""}}, 7}};
	for (auto &h : holders) {
		duckdb::Connection user(node.db);
		TagAsQuackSession(user);
		qod_test::MintSpec spec;
		spec.principal_id = "u-2";
		spec.exp = now_ms + 60000;
		spec.task = "stage";
		spec.stage =
		    qod_test::StageDirectiveJson(kPolicyRun, {{h.exchange, 2}}, {}, clock, "lz4", "{\"stage\":0,\"task\":0}");
		spec.row_policies = h.rows;
		spec.column_policies = h.columns;
		Install(user, qod_test::MintWith(spec), h.what + "'s measured producer");
		Expect(!user.context->config.enable_profiler, h.what + "'s install leaves the profiler off");
		auto sent = ExpectOk(user, GroupedSend(kPolicyRun, h.exchange), h.what + "'s task");
		Expect(!sent.rows.empty(), h.what + "'s task sends its rows");
	}
	auto closed = ExpectOk(system, CloseReports(kPolicyRun), "close");
	Expect(closed.rows.size() == 1 && closed.rows[0][0] == "NULL", "a policy holder's task reports nothing");
}

} // namespace

//! The `terms` of the report's scan of `table` (catalog.schema.table) as canonical JSON: "" when it carries none, "?"
//! when no op scans it.
std::string TermsOf(const Ops &ops, const std::string &table) {
	qod::JsonValue json;
	try {
		json = qod::ParseJson(qod::ReportJson(ops));
	} catch (std::exception &ex) {
		return std::string("? ") + ex.what();
	}
	for (auto &op : json.Get("ops", qod::JsonValue::Kind::ARRAY).array) {
		auto scanned = op.GetOptional("table", qod::JsonValue::Kind::STRING);
		if (scanned && scanned->string == table) {
			auto terms = op.GetOptional("terms", qod::JsonValue::Kind::ARRAY);
			return terms ? qod::CanonicalJson(*terms) : "";
		}
	}
	return "?";
}

//! The `filters` of the facts' get of `table` (its own name) for `sql`, as canonical JSON, or "?".
std::string FactsFiltersOf(duckdb::Connection &con, const std::string &sql, const std::string &table) {
	std::string out = "?";
	try {
		con.context->RunFunctionInTransaction([&] {
			auto plan = qod::PlanForFacts(*con.context, sql);
			auto facts = qod::DescribePlanFacts(*con.context, plan, {}, {});
			for (auto &op : facts.Get("operators", qod::JsonValue::Kind::ARRAY).array) {
				auto name = op.GetOptional("table", qod::JsonValue::Kind::STRING);
				if (op.Get("type", qod::JsonValue::Kind::STRING).string == "get" && name && name->string == table) {
					out = qod::CanonicalJson(op.Get("filters", qod::JsonValue::Kind::ARRAY));
				}
			}
		});
	} catch (std::exception &ex) {
		Expect(false, "the facts of " + sql + ": " + ex.what());
	}
	return out;
}

//! A scan's static filters as `terms`, written as the facts write a get's `filters`: a user's filter, a range DuckDB's
//! statistics pass adds from a join (which the facts call does not run), and none for an optional filter or a dynamic
//! one (a join's filter pushdown, a top-n's), nor for a virtual or a struct-field slot.
void ScanTerms() {
	duckdb::DuckDB db(nullptr);
	duckdb::Connection con(db);
	auto measurer = duckdb::make_shared_ptr<Measurer>();
	con.context->registered_state->Insert("task_report_test", measurer);
	ExpectOk(con, "CREATE TABLE c AS SELECT i % 1000 AS k, i AS v FROM range(100000) t(i)", "c");
	ExpectOk(con, "CREATE TABLE d AS SELECT i * 100 AS k, i AS w FROM range(1000) t(i)", "d");
	ExpectOk(con, "CREATE TABLE s AS SELECT {'a': i} AS st, i AS v FROM range(100000) t(i)", "s");
	auto same_as_facts = [&](const std::string &sql, const std::string &table, const std::string &expected) {
		auto report = Measured(con, *measurer, sql);
		Expect(report.has_value(), "a report: " + sql);
		if (!report) {
			return;
		}
		auto terms = TermsOf(*report, "memory.main." + table);
		Expect(terms == expected, sql + ": the scan's terms: " + terms);
		auto filters = FactsFiltersOf(con, sql, table);
		Expect(terms == (filters == "[]" ? "" : filters), sql + ": as the facts' get filters: " + filters);
		ExpectReadable(*report, sql);
	};

	// A user's filter.
	same_as_facts("SELECT k FROM c WHERE v > 5", "c", R"([{"column":"v","op":">","type":"BIGINT","value":"5"}])");
	// BETWEEN as two comparisons and an equality, each filter's conjuncts in the order the scan's filters appear (by
	// their slot), as the facts list them.
	same_as_facts("SELECT k FROM c WHERE v BETWEEN 10 AND 20 AND k = 7", "c",
	              R"([{"column":"v","op":">=","type":"BIGINT","value":"10"},)"
	              R"({"column":"v","op":"<=","type":"BIGINT","value":"20"},)"
	              R"({"column":"k","op":"=","type":"BIGINT","value":"7"}])");
	// An IN list pushed as an optional filter (a filter operator above the scan keeps the rows) lists no term.
	same_as_facts("SELECT v FROM c WHERE v > 5 AND k IN (3, 70, 900)", "c",
	              R"([{"column":"v","op":">","type":"BIGINT","value":"5"}])");
	// A virtual slot (rowid) and a struct field's slot list no term.
	same_as_facts("SELECT v FROM c WHERE rowid < 10 AND v < 50", "c",
	              R"([{"column":"v","op":"<","type":"BIGINT","value":"50"}])");
	same_as_facts("SELECT v FROM s WHERE st.a > 5 AND v < 50", "s",
	              R"([{"column":"v","op":"<","type":"BIGINT","value":"50"}])");

	// An inner join of two integral keys: DuckDB 2.0.1's statistics pass (CreateFilterFromJoinStats) pushes the probe
	// side's range into the build side's scan, a term the facts do not hold; the probe side's scan is filtered by the
	// join only dynamically, which `filteredBy` says and `terms` leaves out.
	{
		auto sql = "SELECT count(*) FROM c JOIN d ON c.k = d.k";
		auto report = Measured(con, *measurer, sql);
		Expect(report.has_value(), "a report of the join");
		if (report) {
			auto &ops = *report;
			auto join = FindKind(ops, "join");
			auto built = TermsOf(ops, "memory.main.d");
			Expect(built == R"([{"column":"k","op":"<=","type":"BIGINT","value":"999"}])",
			       "the build side's scan carries the statistics range: " + built);
			Expect(FactsFiltersOf(con, sql, "d") == "[]", "the facts' get of d holds no filter");
			Expect(TermsOf(ops, "memory.main.c").empty(), "the probe side's scan lists no term");
			bool marked = false;
			for (auto &op : ops) {
				marked = marked || (op.table == "memory.main.c" && op.filtered_by == join);
			}
			Expect(join >= 0 && marked, "the probe side's scan is filtered by the join");
			ExpectReadable(ops, "statistics range");
		}
	}

	// A top-n's dynamic filter lists no term.
	{
		auto report = Measured(con, *measurer, "SELECT v FROM c ORDER BY v LIMIT 3");
		auto topn = report ? FindKind(*report, "topn") : -1;
		Expect(topn >= 0, "a top-n");
		if (topn >= 0) {
			bool marked = false;
			for (auto &op : *report) {
				marked = marked || (op.table == "memory.main.c" && op.filtered_by == topn && op.terms.empty());
			}
			Expect(marked, "the top-n's scan is filtered by it and lists no term");
		}
	}
}

//! The `terms` of op `at` as the report writes them, as canonical JSON: "" when it carries none.
std::string TermsAt(const Ops &ops, size_t at) {
	try {
		auto json = qod::ParseJson(qod::ReportJson(ops));
		auto terms =
		    json.Get("ops", qod::JsonValue::Kind::ARRAY).array.at(at).GetOptional("terms", qod::JsonValue::Kind::ARRAY);
		return terms ? qod::CanonicalJson(*terms) : "";
	} catch (std::exception &ex) {
		return std::string("? ") + ex.what();
	}
}

//! The op whose only child is the op at `at`, or -1.
int64_t ParentOf(const Ops &ops, size_t at) {
	for (size_t i = 0; i < at; i++) {
		auto children = ChildrenOf(ops, i);
		if (children.size() == 1 && children[0] == at) {
			return static_cast<int64_t>(i);
		}
	}
	return -1;
}

//! A filter operator's terms (F4): the column-against-constant conjuncts of its expression, each column named as the
//! table scan below names it when it traces there through filters and projections that pass it on, else left out.
void FilterTerms() {
	duckdb::DuckDB db(nullptr);
	duckdb::Connection con(db);
	auto measurer = duckdb::make_shared_ptr<Measurer>();
	con.context->registered_state->Insert("task_report_test", measurer);
	ExpectOk(con, "CREATE TABLE c AS SELECT i % 1000 AS k, i AS v FROM range(100000) t(i)", "c");
	ExpectOk(con, "CREATE TABLE d AS SELECT i * 100 AS k, i AS w FROM range(1000) t(i)", "d");
	auto scan_of = [](const Ops &ops, const std::string &table) {
		int64_t at = -1;
		for (size_t i = 0; i < ops.size(); i++) {
			at = ops[i].kind == "get" && ops[i].table == table ? static_cast<int64_t>(i) : at;
		}
		return at;
	};

	// The build side's scan already holds a filter, so DuckDB 2.0.1 places the join's statistics range in a FILTER
	// above it (pushdown_get.cpp: a get holding table filters takes no more): that FILTER reports the range.
	{
		auto report = Measured(con, *measurer, "SELECT count(*) FROM c JOIN d ON c.k = d.k WHERE d.w < 500");
		auto scan = report ? scan_of(*report, "memory.main.d") : -1;
		auto above = scan >= 0 ? ParentOf(*report, static_cast<size_t>(scan)) : -1;
		Expect(scan >= 0 && TermsAt(*report, static_cast<size_t>(scan)) ==
		                        R"([{"column":"w","op":"<","type":"BIGINT","value":"500"}])",
		       "the build side's scan holds the user's filter");
		Expect(above >= 0 && report->at(above).kind == "filter", "a filter above the build side's scan");
		if (above >= 0) {
			auto terms = TermsAt(*report, static_cast<size_t>(above));
			Expect(terms == R"([{"column":"k","op":"<=","type":"BIGINT","value":"999"}])",
			       "the filter above the scan reports the statistics range: " + terms);
			ExpectReadable(*report, "statistics range in a filter");
		}
	}

	// A filter DuckDB keeps above a function that takes no filter: the term only, the other conjunct left out.
	{
		auto report = Measured(con, *measurer, "SELECT i FROM range(100000) t(i) WHERE i > 5 AND i % 7 = 3");
		auto filter = report ? FindKind(*report, "filter") : -1;
		auto scan = report ? FindKind(*report, "get") : -1;
		Expect(filter >= 0 && scan >= 0 && report->at(scan).columns.size() == 1, "a filter over the range's scan");
		if (filter >= 0 && scan >= 0 && report->at(scan).columns.size() == 1) {
			auto terms = TermsAt(*report, static_cast<size_t>(filter));
			Expect(!report->at(scan).columns[0].empty() && terms == R"([{"column":")" + report->at(scan).columns[0] +
			                                                            R"(","op":">","type":"BIGINT","value":"5"}])",
			       "the filter reports its term only, named as the scan names it: " + terms);
			ExpectReadable(*report, "filter over a function");
		}
	}

	// A user's filter over a table: the term goes into the scan, the filter keeps the comparison of two columns and
	// lists none.
	{
		auto report = Measured(con, *measurer, "SELECT k FROM c WHERE v > 5 AND k < v");
		auto filter = report ? FindKind(*report, "filter") : -1;
		Expect(filter >= 0 && TermsAt(*report, static_cast<size_t>(filter)).empty(),
		       "a filter of no column-against-constant conjunct lists no term");
		Expect(report &&
		           TermsOf(*report, "memory.main.c") == R"([{"column":"v","op":">","type":"BIGINT","value":"5"}])",
		       "the scan holds the term");
	}

	// A column a projection computes traces to no scan and is left out; one it passes on is named as the scan names
	// it (filter pushdown off, so the filter stays above the projection).
	ExpectOk(con, "SET disabled_optimizers = 'filter_pushdown'", "filter pushdown off");
	{
		auto report = Measured(con, *measurer, "SELECT k FROM (SELECT k, v, v + 1 AS x FROM c) WHERE v > 5 AND x > 7");
		auto filter = report ? FindKind(*report, "filter") : -1;
		auto below = filter >= 0 ? ChildrenOf(*report, static_cast<size_t>(filter)) : std::vector<size_t> {};
		Expect(below.size() == 1 && report->at(below[0]).kind == "pass", "the filter sits above a projection");
		if (filter >= 0) {
			auto terms = TermsAt(*report, static_cast<size_t>(filter));
			Expect(terms == R"([{"column":"v","op":">","type":"BIGINT","value":"5"}])",
			       "the passed-on column is named, the computed one left out: " + terms);
		}
		report = Measured(con, *measurer, "SELECT k FROM (SELECT k, v FROM c) WHERE v > 5 AND k < 900");
		filter = report ? FindKind(*report, "filter") : -1;
		if (filter >= 0) {
			auto terms = TermsAt(*report, static_cast<size_t>(filter));
			Expect(terms == R"([{"column":"v","op":">","type":"BIGINT","value":"5"},)"
			                R"({"column":"k","op":"<","type":"BIGINT","value":"900"}])",
			       "every conjunct of a filter over the scan, in its order: " + terms);
		} else {
			Expect(false, "a filter over the scan with filter pushdown off");
		}
	}
	ExpectOk(con, "RESET disabled_optimizers", "filter pushdown back");

	// A qod_input read (StageRelations) traces to no table: covered there.
}

//! An unwritten conjunct's identity, where it was found: the table of its get (its last name part) or the op's kind.
struct Identity {
	std::string where;
	std::string id;
	std::string kind;
	std::string columns;
	bool opaque = false;
};

std::vector<Identity> IdentitiesOf(const qod::JsonValue &op, const std::string &where) {
	std::vector<Identity> out;
	auto unwritten = op.GetOptional("unwritten", qod::JsonValue::Kind::ARRAY);
	for (auto &entry : unwritten ? unwritten->array : std::vector<qod::JsonValue> {}) {
		auto opaque = entry.GetOptional("opaque", qod::JsonValue::Kind::BOOLEAN);
		out.push_back({where, entry.Get("id", qod::JsonValue::Kind::STRING).string,
		               entry.Get("kind", qod::JsonValue::Kind::STRING).string,
		               qod::CanonicalJson(entry.Get("columns", qod::JsonValue::Kind::ARRAY)),
		               opaque && opaque->boolean});
	}
	return out;
}

std::string LastPart(const std::string &name) {
	auto dot = name.rfind('.');
	return dot == std::string::npos ? name : name.substr(dot + 1);
}

//! The identities of a report's unwritten conjuncts, as the report writes them.
std::vector<Identity> ReportIdentities(const Ops &ops) {
	std::vector<Identity> out;
	try {
		auto json = qod::ParseJson(qod::ReportJson(ops));
		for (auto &op : json.Get("ops", qod::JsonValue::Kind::ARRAY).array) {
			auto table = op.GetOptional("table", qod::JsonValue::Kind::STRING);
			auto where = table ? LastPart(table->string) : op.Get("kind", qod::JsonValue::Kind::STRING).string;
			for (auto &identity : IdentitiesOf(op, where)) {
				out.push_back(identity);
			}
		}
	} catch (std::exception &ex) {
		Expect(false, std::string("the report as JSON: ") + ex.what());
	}
	return out;
}

//! The identities of the facts' unwritten conjuncts for `sql` (none when the facts are refused).
std::vector<Identity> FactsIdentities(duckdb::Connection &con, const std::string &sql) {
	std::vector<Identity> out;
	try {
		con.context->RunFunctionInTransaction([&] {
			auto plan = qod::PlanForFacts(*con.context, sql);
			auto facts = qod::DescribePlanFacts(*con.context, plan, {}, {});
			auto operators = facts.GetOptional("operators", qod::JsonValue::Kind::ARRAY);
			for (auto &op : operators ? operators->array : std::vector<qod::JsonValue> {}) {
				auto table = op.GetOptional("table", qod::JsonValue::Kind::STRING);
				auto where = table ? LastPart(table->string) : op.Get("type", qod::JsonValue::Kind::STRING).string;
				for (auto &identity : IdentitiesOf(op, where)) {
					out.push_back(identity);
				}
			}
		});
	} catch (std::exception &ex) {
		Expect(false, "the facts of " + sql + ": " + ex.what());
	}
	return out;
}

int64_t ReportUnwritten(const Ops &ops) {
	return static_cast<int64_t>(ReportIdentities(ops).size());
}

int64_t FactsUnwritten(duckdb::Connection &con, const std::string &sql) {
	return static_cast<int64_t>(FactsIdentities(con, sql).size());
}

//! The identities found at `where`.
std::vector<Identity> At(const std::vector<Identity> &identities, const std::string &where) {
	std::vector<Identity> out;
	for (auto &identity : identities) {
		if (identity.where == where) {
			out.push_back(identity);
		}
	}
	return out;
}

bool Holds(const std::vector<Identity> &identities, const std::string &id) {
	for (auto &identity : identities) {
		if (identity.id == id) {
			return true;
		}
	}
	return false;
}

std::string Shown(const std::vector<Identity> &identities) {
	std::string out = "[";
	for (auto &identity : identities) {
		out += (out.size() > 1 ? ", " : "") + identity.where + " " + identity.kind + " " + identity.columns + " " +
		       identity.id.substr(0, 8) + (identity.opaque ? " opaque" : "");
	}
	return out + "]";
}

//! The identity rule H1 gives a conjunct whose text (columns already named) is `text`.
std::string IdOfText(const std::string &text) {
	return qod::Hex(qod::Sha256(text).data(), 16);
}

//! G1, G2 and H1: each conjunct no term carries is identified, on a get and on a filter op, alike in the facts and in
//! the report, so a join's statistics range DuckDB 2.0.1 adds in a form no term carries shows as one the facts lack.
void UnwrittenConjuncts() {
	duckdb::DuckDB db(nullptr);
	duckdb::Connection con(db);
	auto measurer = duckdb::make_shared_ptr<Measurer>();
	con.context->registered_state->Insert("task_report_test", measurer);
	ExpectOk(con, "CREATE TABLE c AS SELECT i % 1000 AS k, i AS v FROM range(100000) t(i)", "c");
	ExpectOk(con, "CREATE TABLE d AS SELECT i * 100 AS k, i AS w FROM range(1000) t(i)", "d");
	ExpectOk(con, "CREATE TABLE e AS SELECT i AS x FROM range(100000) t(i)", "e");
	ExpectOk(con, "CREATE TABLE n AS SELECT i AS k, 'name ' || i AS name FROM range(1000) t(i)", "n");
	ExpectOk(con, "CREATE TABLE ps AS SELECT (i % 20000)::BIGINT AS pk FROM range(80000) t(i)", "ps");
	ExpectOk(con, "CREATE TABLE x AS SELECT (i * 3)::BIGINT AS pk FROM range(10000) t(i)", "x");
	ExpectOk(con, "CREATE TABLE y AS SELECT (i * 7)::BIGINT AS pk FROM range(3000) t(i)", "y");
	ExpectOk(con, "CREATE TABLE part AS SELECT i::BIGINT AS pk, (i % 50)::INTEGER AS sz FROM range(1000) t(i)", "part");
	ExpectOk(con, "CREATE TABLE f AS SELECT i % 500 AS k FROM range(100000) t(i)", "f");
	ExpectOk(con, "CREATE TABLE tt AS SELECT (i % 1000)::BIGINT AS k, i AS v FROM range(50000) t(i)", "tt");
	ExpectOk(con, "CREATE TABLE uu AS SELECT (i * 2)::BIGINT AS k FROM range(1000) t(i)", "uu");
	ExpectOk(con, "CREATE TABLE t AS SELECT i AS x, i % 97 AS y FROM range(100000) t(i)", "t");
	ExpectOk(con, "CREATE TABLE t2 AS SELECT i AS x, i - 50000 AS y FROM range(100000) t(i)", "t2");
	ExpectOk(con, "CREATE TABLE u AS SELECT 1000 + i AS x FROM range(1000) t(i)", "u");
	ExpectOk(con, "CREATE TABLE w AS SELECT CASE WHEN i % 10 = 0 THEN NULL ELSE i END AS x FROM range(100000) t(i)",
	         "w");

	// The statement's ranges in forms no term carries: an identity in the task the facts do not hold.
	auto beyond_facts = [&](const std::string &what, const std::string &sql) {
		auto report = Measured(con, *measurer, sql);
		Expect(report.has_value(), what + ": a report");
		if (!report) {
			return std::optional<Ops> {};
		}
		auto task = ReportIdentities(*report);
		auto facts = FactsIdentities(con, sql);
		bool beyond = false;
		for (auto &identity : task) {
			beyond = beyond || !Holds(facts, identity.id);
		}
		Expect(beyond, what + ": the task " + Shown(task) + ", the facts " + Shown(facts));
		ExpectReadable(*report, what);
		return report;
	};
	// (a) An expression key: the range lands in the scan as `(x + 1) <= 999`.
	auto keyed =
	    beyond_facts("an expression key", "SELECT count(*) FROM (SELECT x + 1 AS y FROM e) s JOIN c ON s.y = c.k");
	if (keyed) {
		auto scanned = At(ReportIdentities(*keyed), "e");
		Expect(scanned.size() == 1 && scanned[0].kind == "COMPARE_LESSTHANOREQUALTO" &&
		           scanned[0].columns == R"(["x"])" && scanned[0].id == IdOfText("((x + 1) <= 999)"),
		       "the expression key's scan lists its range: " + Shown(scanned));
	}
	// (b) A limit (late materialization keeps the range above a semi join), and (c), (d) compressed
	// materialization's decompress cast over a join under an aggregate: a filter whose column traces to no scan, so
	// it prints `?` and its own alias (rule I1). Over the limit the decompress cast reads a reference compressed
	// materialization built with no alias, so that entry is opaque (`column` "?"): its id is not its text's.
	auto untraced = [](const Ops &ops, const std::string &text, const std::string &column) {
		bool found = false;
		for (size_t i = 0; i < ops.size(); i++) {
			if (ops[i].kind != "filter" || !ops[i].terms.empty() || ops[i].unwritten.size() != 1) {
				continue;
			}
			auto below = ChildrenOf(ops, i);
			auto &entry = ops[i].unwritten[0];
			bool opaque = column == "?";
			found = found ||
			        (below.size() == 1 && ops[below[0]].kind == "pass" &&
			         (entry.Get("id", qod::JsonValue::Kind::STRING).string == IdOfText(text)) != opaque &&
			         entry.Get("kind", qod::JsonValue::Kind::STRING).string == "COMPARE_LESSTHANOREQUALTO" &&
			         qod::CanonicalJson(entry.Get("columns", qod::JsonValue::Kind::ARRAY)) == "[\"" + column + "\"]" &&
			         entry.object.count("opaque") == (opaque ? 1u : 0u));
		}
		return found;
	};
	auto limited = beyond_facts("a limit", "SELECT count(*) FROM (SELECT k FROM d LIMIT 900) s JOIN c ON s.k = c.k");
	Expect(limited && untraced(*limited, "(CAST(? AS BIGINT) <= 999)", "?"),
	       "the range above the limit's rewrite: " + (limited ? Shown(ReportIdentities(*limited)) : std::string()));
	auto compressed = beyond_facts(
	    "compressed materialization",
	    "SELECT count(*) FROM (SELECT g.pk FROM (SELECT ps.pk, count(*) c FROM ps JOIN x ON ps.pk = x.pk GROUP BY "
	    "ps.pk) g LEFT JOIN y ON g.pk = y.pk) p JOIN part ON p.pk = part.pk WHERE part.sz IN (1, 4, 9, 15, 23, 36, 45, "
	    "49)");
	Expect(compressed && untraced(*compressed, "(CAST(?pk AS BIGINT) <= 999)", "?pk"),
	       "the decompressed range over a join (d): " +
	           (compressed ? Shown(ReportIdentities(*compressed)) : std::string()));
	auto smaller = beyond_facts("the smaller form", "SELECT count(*) FROM f JOIN (SELECT tt.k, sum(tt.v) AS s FROM "
	                                                "tt JOIN uu ON tt.k = uu.k GROUP BY tt.k) a ON f.k = a.k");
	Expect(smaller && untraced(*smaller, "(CAST(?k AS BIGINT) <= 499)", "?k"),
	       "the decompressed range over a join, in the smaller form: " +
	           (smaller ? Shown(ReportIdentities(*smaller)) : std::string()));

	// The reviewer's repro: the facts' scan of t holds the user's `abs(y) < 1000`; the task's statistics drop it as
	// always true and add `(x + 1) BETWEEN 1000 AND 1999`. One each, so a count cancelled; the identities differ.
	{
		auto sql = "SELECT count(*) FROM (SELECT x + 1 AS k FROM t WHERE abs(y) < 1000) s JOIN u ON s.k = u.x";
		auto report = Measured(con, *measurer, sql);
		auto task = report ? At(ReportIdentities(*report), "t") : std::vector<Identity> {};
		auto facts = At(FactsIdentities(con, sql), "t");
		Expect(facts.size() == 1 && facts[0].id == IdOfText("(abs(y) < 1000)") && facts[0].columns == R"(["y"])",
		       "the facts' scan of t lists the user's conjunct: " + Shown(facts));
		Expect(task.size() == 1 && task[0].kind == "COMPARE_BETWEEN" && task[0].columns == R"(["x"])" &&
		           task[0].id == IdOfText("((x + 1) BETWEEN 1000 AND 1999)") && !Holds(facts, task[0].id),
		       "the task's scan of t lists the added range, which the facts do not hold: " + Shown(task));
	}
	// A user's conjunct both keep (y holding negative values, so no statistics turn abs(y) into y), and a LIKE, which
	// DuckDB rewrites to contains() on both sides, have the same identity on both sides.
	for (auto &[sql, table, text] : std::vector<std::tuple<std::string, std::string, std::string>> {
	         {"SELECT count(*) FROM t2 WHERE abs(y) < 1000", "t2", "(abs(y) < 1000)"},
	         {"SELECT k FROM n WHERE name LIKE '%7%'", "n", "contains(name, '7')"}}) {
		auto report = Measured(con, *measurer, sql);
		auto task = report ? At(ReportIdentities(*report), table) : std::vector<Identity> {};
		auto facts = At(FactsIdentities(con, sql), table);
		Expect(task.size() == 1 && facts.size() == 1 && task[0].id == facts[0].id && task[0].id == IdOfText(text),
		       sql + ": one identity, alike on both sides: task " + Shown(task) + ", facts " + Shown(facts));
	}
	// The stage writer's cut on a column holding a NULL, `(x < b OR x IS NULL)`: one OR on x. On a column holding
	// none, DuckDB's statistics fold it into the term `x < b`, with nothing unwritten.
	{
		auto report = Measured(con, *measurer, "SELECT count(*) FROM w WHERE (x < 50000 OR x IS NULL)");
		auto task = report ? At(ReportIdentities(*report), "w") : std::vector<Identity> {};
		Expect(task.size() == 1 && task[0].kind == "CONJUNCTION_OR" && task[0].columns == R"(["x"])",
		       "a NULL-holding cut is one OR on x: " + Shown(task));
		report = Measured(con, *measurer, "SELECT count(*) FROM t WHERE (x < 50000 OR x IS NULL)");
		auto terms = report ? TermsOf(*report, "memory.main.t") : std::string("?");
		task = report ? At(ReportIdentities(*report), "t") : std::vector<Identity> {};
		Expect(terms == R"([{"column":"x","op":"<","type":"BIGINT","value":"50000"}])" && task.empty(),
		       "a NULL-free cut folds into its term: " + terms + ", unwritten " + Shown(task));
	}
	// A HAVING term: the facts' filter operator writes it (its column by id) and also lists it as unwritten, its
	// column printed `?` and its alias as the task writer, which cannot trace past the aggregate, prints it: one
	// identity.
	{
		auto sql = "SELECT k, count(*) AS n FROM c GROUP BY k HAVING count(*) > 50";
		auto report = Measured(con, *measurer, sql);
		auto task = report ? At(ReportIdentities(*report), "filter") : std::vector<Identity> {};
		auto facts = At(FactsIdentities(con, sql), "filter");
		Expect(task.size() == 1 && facts.size() == 1 && task[0].id == facts[0].id &&
		           task[0].columns == R"j(["?count_star()"])j" && task[0].id == IdOfText("(?count_star() > 50)"),
		       "a HAVING term's identity, alike: task " + Shown(task) + ", facts " + Shown(facts));
	}
	// An optional IN in a scan lists nothing.
	{
		auto report = Measured(con, *measurer, "SELECT v FROM c WHERE v > 5 AND k IN (3, 70, 900)");
		auto scanned = report ? At(ReportIdentities(*report), "c") : std::vector<Identity> {};
		Expect(report && scanned.empty(), "an optional IN lists nothing in the scan: " + Shown(scanned));
	}

	// Rule I1, the reviewer's repro: above a limit, the facts keep the user's `m >= 50000`; the task's statistics
	// drop it (m lies in [50000, 50049]) and add the join's `k >= 50000` over the same limit. Neither column traces to
	// a scan, so each prints `?` and its own alias, and the identities differ.
	ExpectOk(con, "CREATE TABLE rd AS SELECT i AS k, 50000 + (i % 50) AS m, i % 3 AS z FROM range(100000) t(i)", "rd");
	ExpectOk(con, "CREATE TABLE rc AS SELECT 50000 + (i % 50000) AS k FROM range(200000) t(i)", "rc");
	auto above_limit = [&](const std::string &bound) {
		return "SELECT count(*) FROM (SELECT k, m FROM rd WHERE z < 2 LIMIT 90000) s JOIN rc ON s.k = rc.k WHERE s.m "
		       ">= " +
		       bound;
	};
	{
		auto report = Measured(con, *measurer, above_limit("50000"));
		auto task = report ? At(ReportIdentities(*report), "filter") : std::vector<Identity> {};
		auto facts = At(FactsIdentities(con, above_limit("50000")), "filter");
		Expect(facts.size() == 1 && facts[0].columns == R"(["?m"])" && facts[0].id == IdOfText("(?m >= 50000)") &&
		           !facts[0].opaque,
		       "the facts list the user's conjunct above the limit: " + Shown(facts));
		Expect(task.size() == 1 && task[0].columns == R"(["?k"])" && task[0].id == IdOfText("(?k >= 50000)") &&
		           !task[0].opaque && !Holds(facts, task[0].id),
		       "the task lists the join's range above the limit, which the facts do not hold: " + Shown(task));
		if (report) {
			ExpectReadable(*report, "the reviewer's repro");
		}
	}
	// A user's conjunct above a limit that both sides keep (m >= 50010 is not always true) has one identity on both
	// sides; the task adds the join's range beside it.
	{
		auto report = Measured(con, *measurer, above_limit("50010"));
		auto task = report ? At(ReportIdentities(*report), "filter") : std::vector<Identity> {};
		auto facts = At(FactsIdentities(con, above_limit("50010")), "filter");
		Expect(facts.size() == 1 && facts[0].id == IdOfText("(?m >= 50010)") && task.size() == 2 &&
		           Holds(task, facts[0].id) && Holds(task, IdOfText("(?k >= 50000)")),
		       "a user's conjunct kept above the limit, alike: task " + Shown(task) + ", facts " + Shown(facts));
	}
	// An opaque entry's id equals no other's: the limit's decompress range, measured again, gets another id.
	{
		auto again = Measured(con, *measurer, "SELECT count(*) FROM (SELECT k FROM d LIMIT 900) s JOIN c ON s.k = c.k");
		auto first = limited ? At(ReportIdentities(*limited), "filter") : std::vector<Identity> {};
		auto second = again ? At(ReportIdentities(*again), "filter") : std::vector<Identity> {};
		Expect(first.size() == 1 && second.size() == 1 && first[0].opaque && second[0].opaque &&
		           first[0].columns == R"(["?"])" && first[0].id != second[0].id,
		       "an opaque entry's id is its own: " + Shown(first) + ", " + Shown(second));
	}
	// M6.12: a conjunct that reads no column lists none. Only a task reaches one: DuckDB folds a constant conjunct
	// away (a writer's `false` included, below) and evaluates `current_date` while it plans, so what is left is a
	// volatile call, and the facts refuse a statement holding one (volatile_function), so no split runs it.
	{
		auto sql = "SELECT count(*) FROM c WHERE random() < 2";
		auto report = Measured(con, *measurer, sql);
		auto task = report ? ReportIdentities(*report) : std::vector<Identity> {};
		Expect(task.size() == 1 && task[0].columns == "[]" && !task[0].opaque &&
		           task[0].id == IdOfText("(random() < 2.0)"),
		       "a conjunct reading no column lists none: " + Shown(task));
		if (report) {
			ExpectReadable(*report, "a conjunct reading no column");
		}
		std::string refusal;
		con.context->RunFunctionInTransaction([&] {
			auto plan = qod::PlanForFacts(*con.context, sql);
			auto facts = qod::DescribePlanFacts(*con.context, plan, {}, {});
			auto why = facts.GetOptional("refusal", qod::JsonValue::Kind::STRING);
			refusal = why ? why->string : "";
		});
		Expect(refusal == "volatile_function", "the facts refuse a volatile conjunct: " + refusal);
		for (auto &folded : {"SELECT count(*) FROM c WHERE k < 10 AND current_date > DATE '2000-01-01'",
		                     "SELECT count(*) FROM c WHERE k < 10 AND false"}) {
			auto folded_report = Measured(con, *measurer, folded);
			auto listed = folded_report ? ReportIdentities(*folded_report) : std::vector<Identity> {};
			auto facts_listed = FactsIdentities(con, folded);
			Expect(folded_report && listed.empty() && facts_listed.empty(),
			       std::string(folded) + ": folded away on both sides: " + Shown(listed) + ", " + Shown(facts_listed));
		}
	}

	// G2: a widening cast of a bare integral column (compressed materialization's decompress cast) is seen through
	// in the task's filter ops, in the filter's own expression (a table function that takes no filter keeps it above
	// its read) and in a projection the filter reads through (filter pushdown off); the facts do not name it.
	auto filter_of = [&](const std::string &sql, int64_t &unwritten) {
		auto report = Measured(con, *measurer, sql);
		auto filter = report ? FindKind(*report, "filter") : -1;
		unwritten = filter >= 0 ? static_cast<int64_t>(report->at(static_cast<size_t>(filter)).unwritten.size()) : -1;
		return filter >= 0 ? TermsAt(*report, static_cast<size_t>(filter)) : std::string("?");
	};
	int64_t count = -1;
	auto terms = filter_of("SELECT kb FROM (SELECT CAST(x AS BIGINT) AS kb FROM unnest([1, 2, 3, 70]::SMALLINT[]) "
	                       "t(x)) WHERE kb <= 49",
	                       count);
	Expect(terms == R"([{"column":"x","op":"<=","type":"BIGINT","value":"49"}])" && count == 0,
	       "a widening cast in a filter names its column: " + terms + ", unwritten " + std::to_string(count));
	ExpectOk(con, "CREATE TABLE si AS SELECT (i % 100)::SMALLINT AS k FROM range(100000) t(i)", "si");
	ExpectOk(con, "SET disabled_optimizers = 'filter_pushdown'", "pushdown off");
	terms = filter_of("SELECT kb FROM (SELECT CAST(k AS BIGINT) AS kb FROM si) WHERE kb <= 49", count);
	Expect(terms == R"([{"column":"k","op":"<=","type":"BIGINT","value":"49"}])" && count == 0,
	       "a widening cast in a projection names its column: " + terms + ", unwritten " + std::to_string(count));
	terms = filter_of("SELECT kt FROM (SELECT CAST(k AS TINYINT) AS kt FROM si) WHERE kt <= 49", count);
	Expect(terms.empty() && count == 1,
	       "a narrowing cast names no column, and is listed: " + terms + ", unwritten " + std::to_string(count));
	// The facts push that filter into the get as `CAST(k AS BIGINT) <= 49` and name no column through the cast: one
	// unwritten, which the task, writing its term, does not list (H2 reads it as no difference).
	auto facts = FactsUnwritten(con, "SELECT kb FROM (SELECT CAST(k AS BIGINT) AS kb FROM si) WHERE kb <= 49");
	auto facts_filters =
	    FactsFiltersOf(con, "SELECT kb FROM (SELECT CAST(k AS BIGINT) AS kb FROM si) WHERE kb <= 49", "si");
	Expect(facts == 1 && facts_filters == "[]",
	       "the facts name no column through a cast: " + facts_filters + ", unwritten " + std::to_string(facts));
	ExpectOk(con, "RESET disabled_optimizers", "pushdown back");
}

int main() {
	StageRelations();
	SendImpostor();
	MeasuredTask();
	FailedTask();
	PolicyHoldersUnmeasured();
	OnlyTheTaskSelect();
	DisarmedByInstall();
	NoProfile();
	RebindMismatch();
	ScanTerms();
	FilterTerms();
	UnwrittenConjuncts();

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

	// A UNION's later children run in pipelines of their own that the root pipeline does not wait for (A2): every
	// operator of child 1 is streamed, the join and both scans below its aggregate included; child 0 keeps the usual
	// rule, its aggregate (a sink) streamed and the scan below it not.
	{
		auto report = Measured(
		    con, *measurer, "SELECT g::BIGINT FROM f GROUP BY g UNION ALL SELECT count(*) FROM f JOIN d ON f.k = d.k");
		auto unioned = report ? FindKind(*report, "union") : -1;
		Expect(unioned >= 0, "a union");
		if (unioned >= 0) {
			auto &ops = *report;
			auto children = ChildrenOf(ops, unioned);
			Expect(children.size() == 2, "a union of two children");
			if (children.size() == 2) {
				bool later_whole = true;
				int64_t scans = 0;
				bool join = false;
				for (size_t i = children[1]; i < EndOf(ops, children[1]); i++) {
					later_whole = later_whole && ops[i].streamed;
					scans += ops[i].kind == "get" ? 1 : 0;
					join = join || ops[i].kind == "join";
				}
				Expect(later_whole && join && scans == 2,
				       "every operator of a union's child 1 is streamed, its join and both scans included");
				int64_t aggregate = -1;
				int64_t scan = -1;
				for (size_t i = children[0]; i < EndOf(ops, children[0]); i++) {
					aggregate = aggregate < 0 && ops[i].kind == "aggregate" ? static_cast<int64_t>(i) : aggregate;
					scan = ops[i].kind == "get" ? static_cast<int64_t>(i) : scan;
				}
				Expect(aggregate >= 0 && ops[aggregate].streamed && scan >= 0 && !ops[scan].streamed,
				       "a union's child 0 keeps the usual rule");
			}
			ExpectReadable(ops, "union");
		}
	}

	// A client that stops reading: the root pipeline streams a union's child 0 (many row groups, so its first chunk
	// comes at once) while its child 1 still runs, and the close cancels it. Every operator that reports another count
	// than a run read to its end must be one that does not teach. Whether child 1 is cut depends on thread scheduling:
	// a close that cut nothing short is tried again, up to five times, so the check is never vacuous; the count of
	// operators cut short is shown.
	{
		ExpectOk(con, "CREATE TABLE big AS SELECT i AS k FROM range(3000000) t(i)", "a table of many row groups");
		auto sql = "SELECT k FROM big UNION ALL SELECT count(*) FROM range(30000000) b(v) JOIN range(20000000) c(v) "
		           "ON b.v = c.v";
		auto whole = Measured(con, *measurer, sql, Reading::STREAMED);
		bool reported = whole.has_value();
		int64_t cut_short = 0;
		for (int attempt = 0; attempt < 5 && reported && cut_short == 0; attempt++) {
			auto cut = Measured(con, *measurer, sql, Reading::FIRST_CHUNK);
			reported = cut.has_value() && cut->size() == whole->size();
			if (reported) {
				bool taught_cut = false;
				for (size_t i = 0; i < cut->size(); i++) {
					if (cut->at(i).rows != whole->at(i).rows) {
						cut_short++;
						taught_cut = taught_cut || Teaches(*cut, i);
					}
				}
				Expect(!taught_cut, "no operator that teaches reports a count the close cut short");
			}
		}
		Expect(reported, "an early close reports");
		Expect(cut_short > 0, "an early close cuts an operator short");
		std::cout << "early close: " << cut_short << " operator(s) cut short" << std::endl;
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

	// A cut-short CTE whose definition holds a leaf that is no table scan (VALUES): every operator of the definition is
	// marked by the CTE (B2), not only its scans.
	{
		auto report =
		    Measured(con, *measurer,
		             "WITH c AS MATERIALIZED (SELECT x FROM (VALUES (1), (2), (3)) v(x) UNION ALL SELECT k FROM d "
		             "WHERE c = 1) SELECT a.x FROM c a JOIN c b ON a.x = b.x");
		auto cte = report ? FindPhysical(*report, "CTE") : -1;
		Expect(cte >= 0, "a materialized CTE over VALUES");
		if (cte >= 0) {
			auto &ops = *report;
			auto definition = ChildrenOf(ops, cte)[0];
			bool whole = true;
			bool values = false;
			for (size_t i = definition; i < EndOf(ops, definition); i++) {
				whole = whole && ops[i].filtered_by == cte;
				values = values || ops[i].physical == "COLUMN_DATA_SCAN";
			}
			Expect(values, "the definition reads VALUES");
			Expect(whole, "every operator of a cut-short definition is marked by its CTE");
			ExpectReadable(ops, "CTE over VALUES");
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
