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
#include "split_ast.hpp"
#include "split_plan.hpp"
#include "test_handles.hpp"

#include <iostream>
#include <map>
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

//! The refs `sql` walks to, as "catalog.schema.table" with empty parts left out.
std::vector<std::string> RefsOf(qod::AstWalk &walk) {
	std::vector<std::string> refs;
	for (auto &ref : walk.refs) {
		std::string spelled;
		for (auto *part : {&ref.catalog, &ref.schema, &ref.table}) {
			if (!part->empty()) {
				spelled += (spelled.empty() ? "" : ".") + *part;
			}
		}
		refs.push_back(spelled);
	}
	return refs;
}

void ExpectWalk(duckdb::ClientContext &context, const std::string &sql, std::vector<std::string> refs,
                const std::string &flag) {
	qod::AstWalk walk;
	try {
		walk = qod::WalkSelect(context, sql);
	} catch (std::exception &error) {
		std::cerr << "FAIL: the walk of " << sql << " threw: " << error.what() << std::endl;
		failures++;
		return;
	}
	auto got = RefsOf(walk);
	if (got != refs) {
		std::string spelled;
		for (auto &r : got) {
			spelled += r + " ";
		}
		std::cerr << "FAIL: the refs of " << sql << ": " << spelled << std::endl;
		failures++;
	}
	std::map<std::string, bool> flags = {{"lone_select", walk.lone_select},
	                                     {"set_operation", walk.set_operation},
	                                     {"recursive_cte", walk.recursive_cte},
	                                     {"time_travel", walk.time_travel},
	                                     {"table_function", walk.table_function},
	                                     {"positional_or_asof", walk.positional_or_asof},
	                                     {"unknown", walk.unknown}};
	for (auto &entry : flags) {
		// Every flag is off but `flag`, and lone_select is on unless `flag` says otherwise.
		auto expected = entry.first == flag || (entry.first == "lone_select" && flag != "not_lone_select");
		if (entry.second != expected) {
			std::cerr << "FAIL: " << sql << ": " << entry.first << " is " << (entry.second ? "on" : "off")
			          << std::endl;
			failures++;
		}
	}
}

//! The refusal a planning call of `sql` answers.
std::string RefusalOf(duckdb::Connection &con, const std::string &sql) {
	auto plan = PlanOf(con, "u-alice", sql, sql);
	if (plan.kind != qod::JsonValue::Kind::OBJECT) {
		return "<no analysis>";
	}
	return plan.Get("refusal", qod::JsonValue::Kind::STRING).string;
}

void ExpectRefusal(duckdb::Connection &con, const std::string &sql, const std::string &refusal) {
	auto got = RefusalOf(con, sql);
	if (got != refusal) {
		std::cerr << "FAIL: " << sql << ": refusal \"" << got << "\", expected \"" << refusal << "\"" << std::endl;
		failures++;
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
	ExpectQuery(internal, "CREATE TABLE u AS SELECT range::INTEGER AS k, (range % 7)::INTEGER AS w FROM range(50)", "",
	            "table u");
	ExpectQuery(internal, "CREATE VIEW vw AS SELECT * FROM t", "", "view vw");
	ExpectQuery(internal, "ATTACH ':memory:' AS other", "", "attach other");
	ExpectQuery(internal, "CREATE TABLE other.main.o AS SELECT range::INTEGER AS k FROM range(5)", "", "table o");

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

	// ---- the shapes a split cannot reproduce, refused in the analysis
	ExpectRefusal(alice, "INSERT INTO u VALUES (1, 1)", "not_a_lone_select");
	ExpectRefusal(alice, "SELECT k FROM t UNION SELECT k FROM u", "unsupported_shape");
	ExpectRefusal(alice, "SELECT * FROM t USING SAMPLE 10", "unsupported_shape");
	ExpectRefusal(alice, "SELECT sum(v) FROM (SELECT * FROM t LIMIT 5)", "unsupported_shape");
	ExpectRefusal(alice, "SELECT * FROM t POSITIONAL JOIN u", "unsupported_shape");
	ExpectRefusal(alice, "SELECT * FROM range(3)", "unsupported_shape");
	ExpectRefusal(alice, "SELECT (SELECT max(w) FROM u), sum(v) FROM t", "unsupported_shape");
	ExpectRefusal(alice, "SELECT * FROM vw", "table_in_view");
	ExpectRefusal(alice, "SELECT * FROM t JOIN other.main.o USING (k)", "multi_catalog");
	ExpectRefusal(alice, "SELECT k, sum(v) FROM t GROUP BY ROLLUP (k)", "grouping_sets");
	ExpectRefusal(alice, "SELECT k, sum(v) FROM t GROUP BY CUBE (k, d)", "grouping_sets");
	ExpectRefusal(alice, "SELECT random() AS r FROM t", "inconsistent_function");
	ExpectRefusal(alice, "SELECT now() AS n, k FROM t", "inconsistent_function");
	ExpectRefusal(alice, "SELECT * FROM u WHERE k NOT IN (SELECT k FROM t)", "null_aware_in");
	ExpectRefusal(alice, "SELECT k IN (SELECT k FROM t) AS f FROM u", "null_aware_in");
	ExpectRefusal(alice, "SELECT * FROM u WHERE k NOT IN (SELECT k FROM t WHERE t.v > u.w)", "null_aware_in");
	ExpectRefusal(alice, "SELECT * FROM u WHERE NOT (k = ANY (SELECT k FROM t))", "null_aware_in");
	ExpectRefusal(alice, "SELECT row_number() OVER (ORDER BY d) AS n FROM t", "distributed_sort");
	ExpectRefusal(alice, "SELECT * FROM t ORDER BY d", "distributed_sort");
	ExpectRefusal(alice, "SELECT median(v) AS m FROM t", "not_combinable");
	ExpectRefusal(alice, "SELECT sum(DISTINCT v) AS s FROM t", "not_combinable");
	// ... and the nearest shapes that qualify
	ExpectRefusal(alice, "SELECT k, sum(v) FROM t WHERE d >= DATE '2020-01-01' GROUP BY k", "");
	ExpectRefusal(alice, "SELECT k, sum(v) FROM t GROUP BY k ORDER BY k", "");
	ExpectRefusal(alice, "SELECT * FROM t ORDER BY d LIMIT 10", "");
	ExpectRefusal(alice, "SELECT count(DISTINCT k) AS n FROM t", "");
	ExpectRefusal(alice, "SELECT k, count(DISTINCT w) FROM u GROUP BY k", "");
	ExpectRefusal(alice, "SELECT * FROM u WHERE k IN (SELECT k FROM t)", "");
	ExpectRefusal(alice, "SELECT * FROM u WHERE k IN (SELECT k FROM t WHERE t.v > u.w)", "");
	// An uncorrelated EXISTS binds as a LIMIT 1 and a count under the top: refused, which is safe.
	ExpectRefusal(alice, "SELECT * FROM u WHERE EXISTS (SELECT 1 FROM t)", "unsupported_shape");
	ExpectRefusal(alice, "SELECT * FROM u WHERE w > 2 AND k IN (SELECT k FROM t)", "");
	ExpectRefusal(alice, "SELECT * FROM u WHERE EXISTS (SELECT 1 FROM t WHERE t.k = u.k)", "");
	ExpectRefusal(alice, "SELECT * FROM u WHERE NOT EXISTS (SELECT 1 FROM t WHERE t.k = u.k)", "");
	ExpectRefusal(alice, "SELECT k, sum(v) OVER (PARTITION BY k) AS s FROM t", "");
	ExpectRefusal(alice, "WITH c AS (SELECT * FROM t WHERE k > 3) SELECT sum(v) FROM c", "");
	ExpectRefusal(alice, "WITH c AS (SELECT * FROM t) SELECT * FROM c ORDER BY k LIMIT 3", "");
	ExpectRefusal(alice, "WITH c AS (SELECT * FROM t) SELECT * FROM c a JOIN c b ON a.k = b.k", "table_repeated");
	ExpectRefusal(alice, "SELECT u.w, sum(t.v) FROM t JOIN u ON t.k = u.k GROUP BY u.w", "");
	ExpectRefusal(alice, "SELECT * FROM t LEFT JOIN u ON t.k = u.k", "");

	// ---- the walk over the parse tree the planning call and the writer share
	auto &ctx = *internal.context;
	ExpectWalk(ctx, "SELECT 1 FROM t", {"t"}, "");
	ExpectWalk(ctx, "SELECT 1 FROM a JOIN main.b ON a.k = b.k", {"a", "main.b"}, "");
	ExpectWalk(ctx, "WITH c AS (SELECT * FROM t) SELECT * FROM c JOIN u ON true", {"t", "u"}, "");
	ExpectWalk(ctx, "WITH c AS (SELECT * FROM t), d AS (SELECT * FROM c) SELECT * FROM d", {"t"}, "");
	ExpectWalk(ctx, "SELECT * FROM t WHERE k IN (SELECT k FROM u)", {"t", "u"}, "");
	ExpectWalk(ctx, "SELECT (SELECT max(k) FROM u), k FROM t", {"t", "u"}, "");
	ExpectWalk(ctx, "SELECT * FROM (SELECT * FROM t) s, memory.main.u", {"t", "memory.main.u"}, "");
	ExpectWalk(ctx, "SELECT * FROM lake.main.t AT (VERSION => 3)", {"lake.main.t"}, "time_travel");
	ExpectWalk(ctx, "SELECT k FROM t UNION SELECT k FROM u", {"t", "u"}, "set_operation");
	ExpectWalk(ctx, "WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT * FROM r", {},
	           "recursive_cte");
	ExpectWalk(ctx, "SELECT * FROM read_parquet('x.parquet')", {}, "table_function");
	ExpectWalk(ctx, "SELECT * FROM a POSITIONAL JOIN b", {"a", "b"}, "positional_or_asof");
	ExpectWalk(ctx, "SELECT * FROM a ASOF JOIN b ON a.k >= b.k", {"a", "b"}, "positional_or_asof");
	ExpectWalk(ctx, "INSERT INTO t VALUES (1, NULL, 1)", {}, "not_lone_select");
	ExpectWalk(ctx, "SELECT 1; SELECT 2", {}, "not_lone_select");

	if (failures > 0) {
		std::cerr << failures << " failure(s)" << std::endl;
		return 1;
	}
	std::cout << "split_plan_engine: all passed" << std::endl;
	return 0;
}
