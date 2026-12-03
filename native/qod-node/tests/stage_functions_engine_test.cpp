// Engine tests for a distributed run's task relations (stage_functions.hpp) over the in-process exchange
// store (exchange_store.hpp): qod_exchange_send fills partitions and answers what it sent, qod_input gives a
// partition back with its declared columns, both only under a stage task's directive, and a partition
// holding other than what the directive counts is refused exchange_incomplete. The tasks run as a tenant
// user, so the node describes and decides them like any statement. Built with -DQOD_NODE_TESTS=ON.

#include "exchange_store.hpp"
#include "stage_functions.hpp"
#include "stage_harness.hpp"

#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/storage/buffer_manager.hpp"

#include <string>
#include <vector>

using namespace stage_test;

namespace {

const std::string kRun = "00112233445566778899aabbccddeeff";
const std::string kOtherRun = "ffeeddccbbaa99887766554433221100";

std::string Directive(const std::string &run, const std::vector<std::pair<int64_t, int64_t>> &sends,
                      const std::vector<std::vector<int64_t>> &reads) {
	return qod_test::StageDirectiveJson(run, sends, reads);
}

std::string Send(const std::string &run, const std::string &rows, const std::string &exchanges) {
	return "SELECT exchange, \"partition\", sum(rows)::BIGINT, sum(bytes) > 0 FROM system.main.qod_exchange_send((" +
	       rows + "), " + Quoted(run) + ", " + exchanges + ") GROUP BY ALL ORDER BY ALL";
}

std::string Input(const std::string &run, int64_t exchange, int64_t partition) {
	return "SELECT count(*), sum(c0), min(c1) FROM system.main.qod_input(" + Quoted(run) + ", " +
	       std::to_string(exchange) + ", " + std::to_string(partition) +
	       ", CAST(NULL AS STRUCT(\"c0\" BIGINT, \"c1\" VARCHAR)))";
}

void StoreUnit(duckdb::DuckDB &db) {
	qod::ExchangeStore store(*db.instance);
	auto &buffers = duckdb::BufferManager::GetBufferManager(*db.instance);
	duckdb::vector<duckdb::LogicalType> types {duckdb::LogicalType::BIGINT};
	duckdb::ColumnDataCollection rows(buffers, types);
	duckdb::DataChunk chunk;
	chunk.Initialize(duckdb::Allocator::DefaultAllocator(), types);
	for (int64_t i = 0; i < 5; i++) {
		chunk.data[0].Append(duckdb::Value::BIGINT(i));
	}
	chunk.CheckCardinality(5);
	rows.Append(chunk);
	store.Append(kRun, 0, 1, rows);
	Expect(rows.Count() == 0, "an append moves the rows");
	Expect(store.Rows(kRun, 0, 1) == 5 && store.Rows(kRun, 0, 0) == 0 && store.Rows(kOtherRun, 0, 1) == 0,
	       "rows are held per run, exchange and partition");
	duckdb::ColumnDataCollection more(buffers, types);
	more.Append(chunk);
	store.Append(kRun, 0, 1, more);
	Expect(store.Rows(kRun, 0, 1) == 10, "appends to one partition add up");
	duckdb::vector<duckdb::LogicalType> other_types {duckdb::LogicalType::VARCHAR};
	duckdb::ColumnDataCollection other(buffers, other_types);
	duckdb::DataChunk text;
	text.Initialize(duckdb::Allocator::DefaultAllocator(), other_types);
	text.data[0].Append(duckdb::Value("x"));
	text.CheckCardinality(1);
	other.Append(text);
	bool refused = false;
	try {
		store.Append(kRun, 0, 2, other);
	} catch (std::invalid_argument &) {
		refused = true;
	}
	Expect(refused && other.Count() == 1 && store.Rows(kRun, 0, 2) == 0,
	       "rows of other columns than the exchange's are refused and left with the caller");
	duckdb::ColumnDataCollection kept(buffers, types);
	kept.Append(chunk);
	store.Append(kOtherRun, 3, 0, kept);
	Expect(store.Close(kRun) == 1 && store.Rows(kRun, 0, 1) == 0 && store.Partition(kRun, 0, 1) == nullptr,
	       "closing a run drops its partitions");
	Expect(store.Rows(kOtherRun, 3, 0) == 5, "closing a run leaves the others");
	duckdb::ColumnDataCollection again(buffers, other_types);
	again.Append(text);
	store.Append(kRun, 0, 1, again);
	Expect(store.Rows(kRun, 0, 1) == 1, "a closed run's exchange takes new columns");
}

} // namespace

int main() {
	Node node;
	StoreUnit(node.db);

	duckdb::Connection user(node.db);
	TagAsQuackSession(user);
	duckdb::Connection system(node.db);
	TagAsQuackSession(system);
	duckdb::Connection superuser(node.db);
	TagAsQuackSession(superuser);

	auto rows = "SELECT i::BIGINT AS c0, 'v' || (i % 7)::VARCHAR AS c1, (i % 3)::BIGINT AS p FROM range(10000) t(i)";
	auto sent = Send(kRun, rows, "[4]");

	// Outside a stage task, nobody reaches either relation: a tenant user, a superuser, the system principal.
	Install(user, HandleFor("u-1"), "a tenant user");
	ExpectRefused(user, sent, "QoD: qod_exchange_send runs only in the stage task", "a tenant user's send");
	ExpectRefused(user, Input(kRun, 4, 0), "QoD: qod_input runs only in the stage task", "a tenant user's input");
	Install(superuser, HandleFor("root", true), "a superuser");
	ExpectRefused(superuser, sent, "QoD: qod_exchange_send runs only", "a superuser's send");
	ExpectRefused(superuser, Input(kRun, 4, 0), "QoD: qod_input runs only", "a superuser's input");
	Install(system, HandleFor("system", false, true), "the system principal");
	ExpectRefused(system, sent, "QoD: qod_exchange_send runs only", "the system principal's send");
	ExpectRefused(system, Input(kRun, 4, 0), "QoD: qod_input runs only", "the system principal's input");

	// A producer task: three partitions of exchange 4, one row of answer per partition.
	Install(user, HandleFor("u-1", false, false, "stage", Directive(kRun, {{4, 3}}, {})), "a producer");
	auto answer = ExpectOk(user, sent, "a producer task");
	Expect(answer.rows.size() == 3, "one answer per partition");
	int64_t total = 0;
	for (size_t p = 0; p < answer.rows.size(); p++) {
		Expect(answer.rows[p][0] == "4" && answer.rows[p][1] == std::to_string(p) && answer.rows[p][3] == "true",
		       "partition " + std::to_string(p) + "'s answer");
		total += std::stoll(answer.rows[p][2]);
	}
	Expect(total == 10000 && answer.rows[0][2] == "3334", "every row sent once, by its partition number");
	ExpectRefused(user, Send(kOtherRun, rows, "[4]"), "runs only in the stage task", "another run's send");
	ExpectRefused(user, Send(kRun, rows, "[5]"), "runs only in the stage task", "an exchange the directive omits");
	ExpectRefused(user, Input(kRun, 4, 0), "QoD: qod_input runs only", "a producer reads nothing");
	ExpectRefused(user,
	              Send(kRun, "SELECT i::BIGINT AS c0, 'x' AS c1, 3::BIGINT AS p FROM range(3) t(i)", "[4]"),
	              "partition number out of range", "a partition past the directive's count");

	// Two exchanges fed by one task (a CTE read in two distributions), and an empty input, which still
	// answers every partition.
	Install(user, HandleFor("u-1", false, false, "stage", Directive(kRun, {{6, 2}, {7, 1}}, {})), "a CTE producer");
	auto two = ExpectOk(user,
	                    Send(kRun, "SELECT i::BIGINT AS c0, 'w' AS c1, (i % 2)::BIGINT AS p, 0::BIGINT AS g "
	                               "FROM range(10) t(i)",
	                         "[6, 7]"),
	                    "a task feeding two exchanges");
	Expect(two.rows.size() == 3 && two.rows[0][2] == "5" && two.rows[1][2] == "5" && two.rows[2][0] == "7" &&
	           two.rows[2][2] == "10",
	       "each exchange gets every row, in its own partitions");
	Install(user, HandleFor("u-1", false, false, "stage", Directive(kRun, {{8, 2}}, {})), "an empty producer");
	auto empty = ExpectOk(user,
	                      Send(kRun, "SELECT i::BIGINT AS c0, 'w' AS c1, 0::BIGINT AS p FROM range(10) t(i) "
	                                 "WHERE i < 0",
	                           "[8]"),
	                      "a task sending nothing");
	Expect(empty.rows.size() == 2 && empty.rows[0][2] == "0" && empty.rows[1][2] == "0",
	       "an empty input answers every partition with no rows");

	// Consumer tasks: each reads its partition with the declared columns, counted by the directive.
	for (int64_t p = 0; p < 3; p++) {
		auto rows_sent = answer.rows[static_cast<size_t>(p)][2];
		Install(user,
		        HandleFor("u-1", false, false, "stage", Directive(kRun, {}, {{4, p, std::stoll(rows_sent)}})),
		        "a consumer");
		auto read = ExpectOk(user, Input(kRun, 4, p), "consumer " + std::to_string(p));
		Expect(read.rows.size() == 1 && read.rows[0][0] == rows_sent, "consumer " + std::to_string(p) + "'s rows");
		ExpectRefused(user, Input(kRun, 4, (p + 1) % 3), "QoD: qod_input runs only", "a partition not directed");
	}
	Install(user, HandleFor("u-1", false, false, "stage", Directive(kRun, {}, {{4, 0, 3333}})), "a short count");
	ExpectRefused(user, Input(kRun, 4, 0), "QoD: exchange_incomplete", "fewer rows directed than held");
	Install(user, HandleFor("u-1", false, false, "stage", Directive(kRun, {}, {{4, 0, 3335}})), "a long count");
	ExpectRefused(user, Input(kRun, 4, 0), "QoD: exchange_incomplete", "more rows directed than held");
	Install(user, HandleFor("u-1", false, false, "stage", Directive(kRun, {}, {{9, 0, 0}})), "an empty partition");
	auto none = ExpectOk(user, Input(kRun, 9, 0), "a partition nothing was sent to");
	Expect(none.rows.size() == 1 && none.rows[0][0] == "0", "a partition nothing was sent to reads empty");
	Install(user, HandleFor("u-1", false, false, "stage", Directive(kRun, {}, {{4, 1, 3333}})), "other columns");
	ExpectRefused(user,
	              "SELECT * FROM system.main.qod_input(" + Quoted(kRun) +
	                  ", 4, 1, CAST(NULL AS STRUCT(\"c0\" VARCHAR, \"c1\" VARCHAR)))",
	              "exchange_incomplete: the rows held differ in their columns", "declared columns the rows lack");

	// Every statement of a stage task runs under its directive's clock: now() at the facts call's instant, casts
	// under its TimeZone; the session's own settings come back once the statement ends.
	Install(superuser, HandleFor("root", true), "a superuser again");
	ExpectOk(superuser, "SET TimeZone = 'America/New_York'", "the session's own zone");
	auto clocked = qod_test::DefaultStageClock();
	clocked.start = 1700000000000000;
	clocked.time_zone = "Asia/Tokyo";
	auto clock_sql = "SELECT epoch_us(now()), CAST(CAST(TIMESTAMPTZ '2024-01-01 00:00:00+00' AS TIMESTAMP) AS VARCHAR)";
	Install(superuser, HandleFor("root", true, false, "stage", qod_test::StageDirectiveJson(kRun, {{10, 1}}, {}, clocked)),
	        "a stage task with a clock");
	auto pinned = ExpectOk(superuser, clock_sql, "a statement of a stage task");
	Expect(pinned.rows.size() == 1 && pinned.rows[0][0] == "1700000000000000" &&
	           pinned.rows[0][1] == "2024-01-01 09:00:00",
	       "a stage task reads its directive's instant and zone");
	auto again = ExpectOk(superuser, clock_sql, "a second statement of the stage task");
	Expect(again.rows.size() == 1 && again.rows[0][0] == "1700000000000000", "every statement of the task is pinned");
	Install(superuser, HandleFor("root", true), "a plain handle after the stage task");
	auto own = ExpectOk(superuser, clock_sql, "a statement after the stage task");
	Expect(own.rows.size() == 1 && own.rows[0][0] != "1700000000000000" && own.rows[0][1] == "2023-12-31 19:00:00",
	       "the session's own clock and zone come back");
	auto unknown = qod_test::DefaultStageClock();
	unknown.time_zone = "Not/AZone";
	ExpectRefused(superuser,
	              qod_test::Prelude(HandleFor("root", true, false, "stage",
	                                          qod_test::StageDirectiveJson(kRun, {{10, 1}}, {}, unknown))),
	              "its stage clock cannot be set", "a clock whose zone does not exist");
	ExpectRefused(superuser, "SELECT 1", "verified principal", "nothing runs after a refused clock");

	// Every statement of a stage task compares strings under no default collation, whatever the node's GLOBAL one or
	// the session's: the facts call refused every statement that reads a string under the caller's, so a worker's own
	// would collate a DISTINCT the caller's plan did not. The session's own value comes back after the statement.
	Install(superuser, HandleFor("root", true), "a superuser for the collation");
	auto distinct_sql = "SELECT DISTINCT s FROM (VALUES ('abc'), ('ABC')) AS v(s) ORDER BY s";
	ExpectOk(superuser, "SET GLOBAL default_collation = 'nocase'", "a node-wide default collation");
	auto global = ExpectOk(superuser, distinct_sql, "a DISTINCT under the node's default collation");
	Expect(global.rows.size() == 1, "outside a stage task the node's default collation applies: 1 row");
	Install(superuser, HandleFor("root", true, false, "stage", Directive(kRun, {{10, 1}}, {})), "a stage task");
	auto staged = ExpectOk(superuser, distinct_sql, "a DISTINCT in a stage task");
	Expect(staged.rows.size() == 2, "a stage task compares strings under no default collation: 2 rows, got " +
	                                    std::to_string(staged.rows.size()));
	ExpectOk(superuser, "SET default_collation = 'nocase'", "a session's own default collation");
	auto session_staged = ExpectOk(superuser, distinct_sql, "a DISTINCT in a stage task, the session's own set");
	Expect(session_staged.rows.size() == 2, "the session's own default collation is pinned too: 2 rows");
	Install(superuser, HandleFor("root", true), "a plain handle after the stage task");
	auto session_own = ExpectOk(superuser, distinct_sql, "a DISTINCT after the stage task");
	Expect(session_own.rows.size() == 1, "the session's own default collation comes back: 1 row");
	ExpectOk(superuser, "RESET default_collation", "the session's own default collation reset");
	ExpectOk(superuser, "SET GLOBAL default_collation = ''", "the node's default collation reset");

	// The writer's checks bind task statements with no directive; they never run.
	Install(system, HandleFor("system", false, true), "the system principal again");
	{
		qod::StageCheck check(*system.context);
		auto prepared = system.Prepare(Input(kRun, 4, 0));
		Expect(!prepared->HasError(), "a StageCheck binds qod_input without a directive");
		auto prepared_send = system.Prepare(sent);
		Expect(!prepared_send->HasError(), "a StageCheck binds qod_exchange_send without a directive");
	}
	ExpectRefused(system, Input(kRun, 4, 0), "QoD: qod_input runs only", "after the check, the rule again");

	if (failures != 0) {
		std::cerr << failures << " failure(s)" << std::endl;
		return 1;
	}
	std::cout << "stage_functions_engine: all passed" << std::endl;
	return 0;
}
