// Engine tests for the planning call of a distributed query (split_plan.hpp) on a real DuckDB instance:
// a statement sent under a handle whose task is "plan" is decided like any statement, then answered
// with its analysis, one row under the column split_plan, instead of running. A connection stands in
// for a quack client connection by carrying quack's session tag. Built with -DQOD_NODE_TESTS=ON, run by
// CTest.

#include "authz.hpp"
#include "decide_client.hpp"
#include "duckdb.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "json.hpp"
#include "node_hooks.hpp"
#include "split_plan.hpp"
#include "test_handles.hpp"

#include <iostream>
#include <memory>
#include <string>
#include <utility>
#include <vector>

namespace {

using qod_test::MintSpec;
using qod_test::MintWith;
using qod_test::Prelude;

int failures = 0;

void Expect(bool condition, const std::string &what) {
	if (!condition) {
		std::cerr << "FAIL: " << what << std::endl;
		failures++;
	}
}

void ExpectQuery(duckdb::Connection &con, const std::string &sql, const std::string &needle, const std::string &what) {
	auto result = con.Query(sql);
	if (needle.empty()) {
		if (result->HasError()) {
			std::cerr << "FAIL: " << what << ": " << result->GetError() << std::endl;
			failures++;
		}
	} else if (!result->HasError()) {
		std::cerr << "FAIL: accepted: " << what << std::endl;
		failures++;
	} else if (result->GetError().find(needle) == std::string::npos) {
		std::cerr << "FAIL: " << what << ": \"" << result->GetError() << "\" does not mention \"" << needle << "\""
		          << std::endl;
		failures++;
	}
}

//! What `sql` answers on `con`: its column names and its first row, or its error.
struct Answer {
	std::string error;
	std::vector<std::string> names;
	std::vector<std::string> first_row;
	size_t rows = 0;
};

Answer Run(duckdb::Connection &con, const std::string &sql) {
	Answer answer;
	auto result = con.Query(sql);
	if (result->HasError()) {
		answer.error = result->GetError();
		return answer;
	}
	for (auto &name : result->GetNames()) {
		answer.names.push_back(name.GetIdentifierName());
	}
	while (auto chunk = result->Fetch()) {
		if (chunk->size() == 0) {
			break;
		}
		if (answer.rows == 0) {
			for (duckdb::idx_t c = 0; c < chunk->ColumnCount(); c++) {
				answer.first_row.push_back(chunk->GetValue(c, 0).ToString());
			}
		}
		answer.rows += chunk->size();
	}
	return answer;
}

struct FakeQuackSession : public duckdb::ClientContextState {};

void TagAsQuackSession(duckdb::Connection &con) {
	con.context->registered_state->Insert(qod::kQuackSessionKey, duckdb::make_shared_ptr<FakeQuackSession>());
}

int64_t now_ms = 1761200000000;

int decide_calls = 0;

//! The stand-in for the manager's decision endpoint: refuses every plan that reads the table `secret`,
//! allows the rest for a minute.
qod::DecideResult Decide(const qod::DecideCall &call) {
	decide_calls++;
	qod::DecideResult result;
	if (call.description.find("\"secret\"") != std::string::npos) {
		result.status = qod::DecideResult::Status::Refuse;
		result.reason = "table secret is not granted";
		return result;
	}
	result.status = qod::DecideResult::Status::Allow;
	result.has_verdict = true;
	result.verdict.expires_at = now_ms + 60000;
	return result;
}

std::string HandleFor(const std::string &principal_id, const std::string &task, bool superuser = false) {
	MintSpec spec;
	spec.principal_id = principal_id;
	spec.exp = now_ms + 60000;
	spec.superuser = superuser;
	spec.task = task;
	return MintWith(spec);
}

//! The analysis a planning call answered, parsed; fails the test when it answered something else.
qod::JsonValue PlanOf(duckdb::Connection &con, const std::string &principal_id, const std::string &sql,
                      const std::string &what, bool superuser = false) {
	ExpectQuery(con, Prelude(HandleFor(principal_id, "plan", superuser)), "", what + ": the prelude");
	auto answer = Run(con, sql);
	if (!answer.error.empty()) {
		std::cerr << "FAIL: " << what << ": " << answer.error << std::endl;
		failures++;
		return qod::JsonValue();
	}
	Expect(answer.rows == 1, what + ": one row");
	Expect(answer.names == std::vector<std::string> {qod::kSplitPlanColumn}, what + ": one column split_plan");
	if (answer.first_row.size() != 1) {
		return qod::JsonValue();
	}
	try {
		return qod::ParseJson(answer.first_row[0]);
	} catch (std::exception &error) {
		std::cerr << "FAIL: " << what << ": not JSON: " << answer.first_row[0] << std::endl;
		failures++;
		return qod::JsonValue();
	}
}

} // namespace

int main() {
	duckdb::DuckDB db(nullptr);
	auto authz = std::make_shared<qod::NodeAuthz>(qod_test::kNode, qod_test::kKey, [] { return now_ms; });
	qod::RegisterNodeAuthz(*db.instance, authz, Decide);

	duckdb::Connection internal(db);
	ExpectQuery(internal, "CREATE TABLE t AS SELECT range::INTEGER AS k, DATE '2020-01-01' + range::INTEGER AS d, "
	                      "range * 0.5 AS v FROM range(100)",
	            "", "table t");
	ExpectQuery(internal, "CREATE TABLE secret AS SELECT 1 AS x", "", "table secret");

	duckdb::Connection alice(db);
	TagAsQuackSession(alice);

	// ---- a planning call answers one row, its analysis, instead of running
	auto before = decide_calls;
	auto plan = PlanOf(alice, "u-alice", "SELECT 42 AS answer", "a constant's planning call");
	Expect(decide_calls == before + 1, "a planning call is decided once, not again for its answer");
	if (plan.kind == qod::JsonValue::Kind::OBJECT) {
		Expect(plan.Get("v", qod::JsonValue::Kind::INTEGER).integer == qod::kSplitPlanVersion, "the analysis version");
		Expect(plan.Get("refusal", qod::JsonValue::Kind::STRING).string.empty(), "no refusal");
		auto &schema = plan.Get("schema", qod::JsonValue::Kind::ARRAY).array;
		Expect(schema.size() == 1, "one result column");
		if (schema.size() == 1) {
			Expect(schema[0].Get("name", qod::JsonValue::Kind::STRING).string == "answer", "its name");
			Expect(schema[0].Get("type", qod::JsonValue::Kind::STRING).string == "INTEGER", "its type");
		}
	}
	auto table_plan = PlanOf(alice, "u-alice", "SELECT k, sum(v) AS total FROM t GROUP BY k", "a table's planning call");
	if (table_plan.kind == qod::JsonValue::Kind::OBJECT) {
		auto &schema = table_plan.Get("schema", qod::JsonValue::Kind::ARRAY).array;
		Expect(schema.size() == 2 && schema[1].Get("name", qod::JsonValue::Kind::STRING).string == "total",
		       "the table's result columns");
	}

	// ---- the next statement, under an ordinary handle, runs
	ExpectQuery(alice, Prelude(HandleFor("u-alice", "")), "", "an ordinary handle");
	auto ran = Run(alice, "SELECT 42 AS answer");
	Expect(ran.error.empty() && ran.first_row == std::vector<std::string> {"42"}, "an ordinary statement runs");
	Expect(ran.names == std::vector<std::string> {"answer"}, "under its own column name");

	// ---- a statement the caller may not run answers its refusal, never an analysis
	ExpectQuery(alice, Prelude(HandleFor("u-alice", "plan")), "", "a planning handle");
	ExpectQuery(alice, "SELECT x FROM secret", "table secret is not granted", "a refused statement's planning call");

	// ---- a superuser's planning call is answered too (no decision is asked for)
	duckdb::Connection root(db);
	TagAsQuackSession(root);
	before = decide_calls;
	auto root_plan = PlanOf(root, "u-root", "SELECT x FROM secret", "a superuser's planning call", true);
	Expect(root_plan.kind == qod::JsonValue::Kind::OBJECT, "a superuser's analysis");
	Expect(decide_calls == before, "a superuser's planning call asks no decision");

	if (failures > 0) {
		std::cerr << failures << " failure(s)" << std::endl;
		return 1;
	}
	std::cout << "split_plan_engine: all passed" << std::endl;
	return 0;
}
