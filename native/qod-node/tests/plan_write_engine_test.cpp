// Engine tests for qod_plan_write (plan_write.hpp): the manager's facts call answers a statement's facts, a stage
// graph is written over their ids, the system principal's writer call answers every task's statement, and the
// tasks, run as the caller under their directives, answer what the statement answers. Also who may call it, and
// its refusals: plan_drift (another hash, statement, clock or mask), a bad spec or graph, a caller's time travel.
// DuckLake cases (a snapshot pin) need the ducklake extension: skipped when it does not load, a failure under
// QOD_NODE_REQUIRE_DUCKLAKE=1. Built with -DQOD_NODE_TESTS=ON.

#include "stage_runs.hpp"

#include "column_policies.hpp"
#include "json.hpp"
#include "plan_facts.hpp"
#include "plan_write.hpp"

#include <chrono>
#include <filesystem>
#include <string>
#include <vector>

using namespace stage_test;

namespace {

struct Facts {
	std::string text;
	qod::JsonValue json;
	//! Operator ids by type, in id order.
	std::map<std::string, std::vector<int64_t>> of;
};

Facts Read(const std::string &text) {
	Facts facts;
	facts.text = text;
	facts.json = qod::ParseJson(text);
	if (!facts.json.Get("refusal", qod::JsonValue::Kind::STRING).string.empty()) {
		return facts;
	}
	for (auto &op : facts.json.Get("operators", qod::JsonValue::Kind::ARRAY).array) {
		facts.of[op.Get("type", qod::JsonValue::Kind::STRING).string].push_back(
		    op.Get("id", qod::JsonValue::Kind::INTEGER).integer);
	}
	return facts;
}

//! The facts call: `sql` run under a facts handle answers its facts.
Facts FactsCall(duckdb::Connection &user, const std::string &sql, const std::string &what) {
	Install(user, HandleFor("u-1", false, false, "facts"), what + ": facts handle");
	auto answer = ExpectOk(user, sql, what + ": the facts call");
	if (answer.rows.size() != 1) {
		return Facts();
	}
	return Read(answer.rows[0][0]);
}

//! A chain of operators split at its aggregate (partial over three tasks cut on `column`, gathered, final).
std::string SplitGraph(const Facts &facts, const std::string &column, const std::string &bound) {
	auto get = facts.of.at("get")[0];
	auto aggregate = facts.of.at("aggregate")[0];
	auto root = facts.json.Get("root", qod::JsonValue::Kind::INTEGER).integer;
	std::string below;
	std::string above = "{\"mode\":\"final\",\"op\":" + std::to_string(aggregate) + "}";
	for (int64_t id = 0; id < aggregate; id++) {
		below += "{\"mode\":\"whole\",\"op\":" + std::to_string(id) + "},";
	}
	for (int64_t id = aggregate + 1; id <= root; id++) {
		above += ",{\"mode\":\"whole\",\"op\":" + std::to_string(id) + "}";
	}
	auto cut = "{\"column\":\"" + column + "\",\"ranges\":[{\"hi\":\"" + bound +
	           "\",\"lo\":null,\"nulls\":true},{\"hi\":null,\"lo\":\"" + bound + "\",\"nulls\":false}],\"type\":\"BIGINT\"}";
	return "{\"exchanges\":[{\"from\":0,\"id\":0,\"keys\":[],\"kind\":\"gather\",\"partitions\":1,\"readers\":[1]}],"
	       "\"final\":1,\"stages\":[{\"id\":0,\"inputs\":[],\"ops\":[" +
	       below + "{\"mode\":\"partial\",\"op\":" + std::to_string(aggregate) +
	       "}],\"outputs\":[0],\"reads\":[{\"cut\":" + cut + ",\"op\":" + std::to_string(get) +
	       "}],\"root\":" + std::to_string(aggregate) +
	       ",\"tasks\":2},{\"id\":1,\"inputs\":[{\"exchange\":0,\"op\":" + std::to_string(aggregate) +
	       ",\"slot\":0}],\"ops\":[" + above + "],\"outputs\":[],\"reads\":[],\"root\":" + std::to_string(root) +
	       ",\"tasks\":1}],\"v\":1}";
}

std::string ClockJson(const qod::JsonValue &facts, int64_t shift = 0) {
	auto &clock = facts.Get("clock", qod::JsonValue::Kind::OBJECT);
	return "{\"calendar\":\"" + clock.Get("calendar", qod::JsonValue::Kind::STRING).string +
	       "\",\"start\":" + std::to_string(clock.Get("start", qod::JsonValue::Kind::INTEGER).integer + shift) +
	       ",\"timeZone\":\"" + clock.Get("timeZone", qod::JsonValue::Kind::STRING).string + "\"}";
}

std::string JsonText(const std::string &text) {
	return qod::CanonicalJson(qod::JsonString(text));
}

struct Spec {
	std::string sql;
	std::string hash;
	std::string graph;
	std::string clock;
	std::string snapshot = "null";
	std::string policies = "[]";
	std::string run = NextRun();

	std::string Json() const {
		return "{\"clock\":" + clock + ",\"columnPolicies\":" + policies + ",\"graph\":" + graph +
		       ",\"hash\":" + JsonText(hash) + ",\"run\":\"" + run + "\",\"snapshot\":" + snapshot +
		       ",\"sql\":" + JsonText(sql) + ",\"v\":1}";
	}
};

Spec SpecFor(const std::string &sql, const Facts &facts, const std::string &graph) {
	Spec spec;
	spec.sql = sql;
	spec.hash = facts.json.Get("hash", qod::JsonValue::Kind::STRING).string;
	spec.graph = graph;
	spec.clock = ClockJson(facts.json);
	return spec;
}

std::string WriteCall(const Spec &spec) {
	return "SELECT stage, task, sql FROM system.main.qod_plan_write(" + Quoted(spec.Json()) + ")";
}

//! The writer's answer as tasks, then the tasks run as u-1; the final stage's rows.
Answer Compose(duckdb::Connection &system, duckdb::Connection &user, const Spec &spec, const std::string &what) {
	Install(system, HandleFor("system", false, true), what + ": the writer's handle");
	auto written = ExpectOk(system, WriteCall(spec), what + ": the writer call");
	std::vector<qod::StageTask> tasks;
	for (auto &row : written.rows) {
		tasks.push_back({std::stoll(row[0]), std::stoll(row[1]), row[2]});
	}
	auto graph = qod::ReadStageGraph(qod::ParseJson(spec.graph));
	auto clock = qod::JsonValue();
	auto parsed = qod::ParseJson(spec.clock);
	qod::StageClock stage_clock;
	stage_clock.start = parsed.Get("start", qod::JsonValue::Kind::INTEGER).integer;
	stage_clock.time_zone = parsed.Get("timeZone", qod::JsonValue::Kind::STRING).string;
	stage_clock.calendar = parsed.Get("calendar", qod::JsonValue::Kind::STRING).string;
	return RunStages(user, graph, tasks, spec.run, stage_clock, what);
}

void Drifts(duckdb::Connection &system, const Spec &spec, const std::string &needle, const std::string &what) {
	Install(system, HandleFor("system", false, true), what + ": the writer's handle");
	ExpectRefused(system, WriteCall(spec), needle, what);
}

} // namespace

int main() {
	Node node;
	duckdb::Connection setup(node.db);
	ExpectOk(setup,
	         "CREATE TABLE t AS SELECT i::BIGINT AS k, 'g' || (i % 5)::VARCHAR AS g, (i * 1.25)::DECIMAL(15,2) AS v, "
	         "TIMESTAMP '2024-01-01 00:00:00' + to_hours(i) AS ts FROM range(1000) r(i)",
	         "table t");
	duckdb::Connection user(node.db);
	TagAsQuackSession(user);
	duckdb::Connection system(node.db);
	TagAsQuackSession(system);
	duckdb::Connection superuser(node.db);
	TagAsQuackSession(superuser);

	auto sql = std::string("SELECT g, sum(v) AS s, count(*) AS c FROM t GROUP BY g ORDER BY g");
	auto facts = FactsCall(user, sql, "a grouped statement");
	auto spec = SpecFor(sql, facts, SplitGraph(facts, "k", "500"));
	auto expected = ExpectOk(setup, sql, "the statement alone");
	auto answer = Compose(system, user, spec, "the writer's tasks");
	Expect(!expected.rows.empty() && SameRows(answer.rows, expected.rows, true),
	       "the writer's tasks answer what the statement answers");

	// Only the system principal writes.
	Install(user, HandleFor("u-1"), "a tenant user");
	ExpectRefused(user, WriteCall(spec), "qod_plan_write", "a tenant user's writer call");
	Install(superuser, HandleFor("root", true), "a superuser");
	ExpectRefused(superuser, WriteCall(spec), qod::kPlanWriteRefused, "a superuser's writer call");

	// plan_drift: another hash, another statement, another clock where the statement reads it.
	auto other_hash = spec;
	other_hash.hash = std::string(64, '0');
	Drifts(system, other_hash, "QoD: plan_drift", "another hash");
	auto other_sql = spec;
	other_sql.sql = "SELECT g, sum(v) AS s, count(*) AS c FROM t WHERE k > 3 GROUP BY g ORDER BY g";
	Drifts(system, other_sql, "QoD: plan_drift", "another statement");
	auto clocked_sql = std::string("SELECT g, count(*) AS c FROM t WHERE ts < CAST(now() AS TIMESTAMP) - INTERVAL 600 "
	                               "DAYS GROUP BY g ORDER BY g");
	auto clocked = FactsCall(user, clocked_sql, "a statement reading the clock");
	auto clocked_spec = SpecFor(clocked_sql, clocked, SplitGraph(clocked, "k", "500"));
	auto clocked_answer = Compose(system, user, clocked_spec, "a statement reading the clock");
	Expect(!clocked_answer.rows.empty(), "a statement reading the clock composes under its own clock");
	auto shifted = clocked_spec;
	shifted.clock = ClockJson(clocked.json, 1000000);
	Drifts(system, shifted, "QoD: plan_drift", "another clock");

	// The caller's masked columns are part of the facts: the writer plans with them.
	{
		qod::ColumnPolicy mask;
		mask.catalog = "memory";
		mask.schema = "main";
		mask.table = "t";
		mask.column = "v";
		duckdb::Connection planner(node.db);
		planner.BeginTransaction();
		auto plan = qod::PlanForFacts(*planner.context, sql);
		auto masked = Read(qod::CanonicalJson(qod::DescribePlanFacts(*planner.context, plan, {mask})));
		planner.Rollback();
		auto masked_spec = SpecFor(sql, masked, spec.graph);
		Drifts(system, masked_spec, "QoD: plan_drift", "masked facts written without the masks");
		masked_spec.policies = "[{\"catalog\":\"memory\",\"column\":\"v\",\"schema\":\"main\",\"table\":\"t\"}]";
		masked_spec.run = NextRun();
		auto masked_answer = Compose(system, user, masked_spec, "masked facts written with the masks");
		Expect(SameRows(masked_answer.rows, expected.rows, true), "masked facts written with the masks compose");
	}

	// A bad spec, a bad graph, a stage the renderer refuses.
	auto no_run = spec;
	no_run.run = "short";
	Drifts(system, no_run, "QoD: bad spec: run", "a spec with a bad run");
	Install(system, HandleFor("system", false, true), "a spec that is no JSON");
	ExpectRefused(system, "SELECT * FROM system.main.qod_plan_write('{')", "QoD: bad spec", "a spec that is no JSON");
	auto bad_graph = spec;
	bad_graph.graph = "{\"exchanges\":[],\"final\":0,\"stages\":[],\"v\":1}";
	Drifts(system, bad_graph, "QoD: bad stage graph", "an empty graph");
	auto bad_cut = spec;
	bad_cut.graph = SplitGraph(facts, "nope", "500");
	Drifts(system, bad_cut, "QoD: unrenderable: a cut column the table lacks", "a cut on a column t lacks");

	// DuckLake: every table read is pinned to the run's snapshot; a caller's own time travel is refused.
	auto loaded = Run(setup, "LOAD ducklake");
	auto required = std::getenv("QOD_NODE_REQUIRE_DUCKLAKE");
	if (required && std::string(required) == "1") {
		Expect(loaded.error.empty(), "DuckLake loads (QOD_NODE_REQUIRE_DUCKLAKE=1): " + loaded.error);
	}
	if (loaded.error.empty()) {
		auto dir = std::filesystem::temp_directory_path() /
		           ("qod-plan-write-" + std::to_string(std::chrono::system_clock::now().time_since_epoch().count()));
		std::filesystem::remove_all(dir);
		std::filesystem::create_directories(dir);
		auto path = dir.generic_string();
		ExpectOk(setup, "ATTACH 'ducklake:" + path + "/catalog.duckdb' AS lake (DATA_PATH '" + path + "/data/')",
		         "DuckLake attach");
		ExpectOk(setup, "CREATE TABLE lake.main.l AS SELECT i::BIGINT AS k, (i % 3)::BIGINT AS g FROM range(100) r(i)",
		         "a DuckLake table");
		auto pinned = ExpectOk(setup, "SELECT max(snapshot_id) FROM ducklake_snapshots('lake')", "its snapshot");
		ExpectOk(setup, "INSERT INTO lake.main.l SELECT i::BIGINT, 7 FROM range(100, 150) r(i)", "a later insert");
		auto lake_sql = std::string("SELECT g, count(*) AS c, sum(k) AS s FROM lake.main.l GROUP BY g ORDER BY g");
		auto lake = FactsCall(user, lake_sql, "a DuckLake statement");
		auto lake_spec = SpecFor(lake_sql, lake, SplitGraph(lake, "k", "50"));
		lake_spec.snapshot = pinned.rows.empty() ? "null" : pinned.rows[0][0];
		Install(system, HandleFor("system", false, true), "the DuckLake writer's handle");
		auto written = ExpectOk(system, WriteCall(lake_spec), "the DuckLake writer call");
		Expect(!written.rows.empty() &&
		           written.rows[0][2].find("AT (VERSION => " + lake_spec.snapshot + ")") != std::string::npos,
		       "a DuckLake read is pinned to the run's snapshot");
		lake_spec.run = NextRun();
		auto lake_answer = Compose(system, user, lake_spec, "a DuckLake run at a snapshot");
		auto at = ExpectOk(setup,
		                   "SELECT g, count(*) AS c, sum(k) AS s FROM lake.main.l AT (VERSION => " + lake_spec.snapshot +
		                       ") GROUP BY g ORDER BY g",
		                   "the table at the snapshot");
		Expect(at.rows.size() == 3 && SameRows(lake_answer.rows, at.rows, true),
		       "the tasks read the table as it was at the run's snapshot");
		auto travel_sql = "SELECT g, count(*) AS c FROM lake.main.l AT (VERSION => " + lake_spec.snapshot +
		                  ") GROUP BY g ORDER BY g";
		auto travel = FactsCall(user, travel_sql, "a caller's time travel");
		Expect(travel.json.Get("refusal", qod::JsonValue::Kind::STRING).string == "caller_time_travel",
		       "the facts call refuses a caller's time travel");
		auto travel_spec = lake_spec;
		travel_spec.sql = travel_sql;
		Drifts(system, travel_spec, "QoD: caller_time_travel", "the writer refuses a caller's time travel");
		ExpectOk(setup, "DETACH lake", "DuckLake detach");
		std::filesystem::remove_all(dir);
	} else {
		std::cout << "plan_write_engine: DuckLake cases skipped: " << loaded.error << std::endl;
	}

	if (failures != 0) {
		std::cerr << failures << " failure(s)" << std::endl;
		return 1;
	}
	std::cout << "plan_write_engine: all passed" << std::endl;
	return 0;
}
