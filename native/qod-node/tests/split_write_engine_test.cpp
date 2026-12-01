// Engine tests for the writer of a distributed query (split_write.hpp) on a real DuckDB instance: the
// system principal calls system.main.qod_split_write(spec) and gets the fragments; each fragment runs
// (as an ordinary user too, so the node screens and decides it like any statement) and the fragments'
// rows, recombined by hand, equal the single run. Built with -DQOD_NODE_TESTS=ON, run by CTest.

#include "authz.hpp"
#include "decide_client.hpp"
#include "duckdb.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "json.hpp"
#include "json_writer.hpp"
#include "node_hooks.hpp"
#include "split_write.hpp"
#include "test_handles.hpp"

#include <iostream>
#include <memory>
#include <string>
#include <utility>
#include <vector>

namespace {

using qod::JsonValue;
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

struct Answer {
	std::string error;
	std::vector<std::vector<std::string>> rows;
};

Answer Run(duckdb::Connection &con, const std::string &sql) {
	Answer answer;
	auto result = con.Query(sql);
	if (result->HasError()) {
		answer.error = result->GetError();
		return answer;
	}
	while (auto chunk = result->Fetch()) {
		if (chunk->size() == 0) {
			break;
		}
		for (duckdb::idx_t r = 0; r < chunk->size(); r++) {
			std::vector<std::string> row;
			for (duckdb::idx_t c = 0; c < chunk->ColumnCount(); c++) {
				row.push_back(chunk->GetValue(c, r).ToString());
			}
			answer.rows.push_back(std::move(row));
		}
	}
	return answer;
}

void ExpectOk(duckdb::Connection &con, const std::string &sql, const std::string &what) {
	auto answer = Run(con, sql);
	if (!answer.error.empty()) {
		std::cerr << "FAIL: " << what << ": " << answer.error << std::endl;
		failures++;
	}
}

struct FakeQuackSession : public duckdb::ClientContextState {};

void TagAsQuackSession(duckdb::Connection &con) {
	con.context->registered_state->Insert(qod::kQuackSessionKey, duckdb::make_shared_ptr<FakeQuackSession>());
}

int64_t now_ms = 1761200000000;

qod::DecideResult Decide(const qod::DecideCall &call) {
	qod::DecideResult result;
	result.status = qod::DecideResult::Status::Allow;
	result.has_verdict = true;
	result.verdict.expires_at = now_ms + 60000;
	return result;
}

std::string HandleFor(const std::string &principal_id, bool superuser = false, bool system = false) {
	MintSpec spec;
	spec.principal_id = principal_id;
	spec.exp = now_ms + 60000;
	spec.superuser = superuser;
	spec.system = system;
	return MintWith(spec);
}

std::string Quoted(const std::string &text) {
	std::string out = "'";
	for (auto c : text) {
		out += c;
		if (c == '\'') {
			out += '\'';
		}
	}
	return out + "'";
}

//! One range: a null pointer is an open bound.
struct R {
	const char *lo;
	const char *hi;
	bool nulls;
};

JsonValue Cut(int64_t ref, const std::string &column, const std::string &type, const std::vector<R> &ranges) {
	std::vector<JsonValue> out;
	for (auto &range : ranges) {
		out.push_back(qod::JsonObject({{"lo", range.lo ? qod::JsonString(range.lo) : qod::JsonNull()},
		                               {"hi", range.hi ? qod::JsonString(range.hi) : qod::JsonNull()},
		                               {"nulls", qod::JsonBool(range.nulls)}}));
	}
	return qod::JsonObject({{"ref", qod::JsonInt(ref)},
	                        {"column", qod::JsonString(column)},
	                        {"type", qod::JsonString(type)},
	                        {"ranges", qod::JsonArray(std::move(out))}});
}

std::string Spec(const std::string &sql, int64_t fragments, std::vector<JsonValue> cuts, int64_t snapshot = -1) {
	return qod::CanonicalJson(qod::JsonObject({{"v", qod::JsonInt(1)},
	                                           {"sql", qod::JsonString(sql)},
	                                           {"fragments", qod::JsonInt(fragments)},
	                                           {"snapshot", snapshot < 0 ? qod::JsonNull() : qod::JsonInt(snapshot)},
	                                           {"cuts", qod::JsonArray(std::move(cuts))}}));
}

//! What the writer answers `spec` with, as the system principal; its error otherwise.
struct Written {
	std::string error;
	std::vector<std::string> fragments;
	std::string combine;
};

Written Write(duckdb::Connection &system, const std::string &spec) {
	Written out;
	auto prelude = Run(system, Prelude(HandleFor("system", false, true)));
	if (!prelude.error.empty()) {
		out.error = "prelude: " + prelude.error;
		return out;
	}
	auto answer = Run(system, "FROM system.main.qod_split_write(" + Quoted(spec) + ")");
	if (!answer.error.empty()) {
		out.error = answer.error;
		return out;
	}
	if (answer.rows.size() != 1 || answer.rows[0].size() != 1) {
		out.error = "not one row of one column";
		return out;
	}
	auto parsed = qod::ParseJson(answer.rows[0][0]);
	for (auto &fragment : parsed.Get("fragments", JsonValue::Kind::ARRAY).array) {
		out.fragments.push_back(fragment.string);
	}
	out.combine = parsed.Get("combine", JsonValue::Kind::STRING).string;
	return out;
}

std::string UnionAll(const std::vector<std::string> &fragments) {
	std::string out;
	for (auto &fragment : fragments) {
		out += (out.empty() ? "" : " UNION ALL ") + std::string("(") + fragment + ")";
	}
	return out;
}

//! Whether `a` and `b` answer the same rows, as multisets.
void ExpectSameRows(duckdb::Connection &con, const std::string &a, const std::string &b, const std::string &what) {
	auto answer = Run(con, "SELECT (SELECT count(*) FROM ((" + a + ") EXCEPT ALL (" + b + "))) + (SELECT count(*) FROM ((" +
	                           b + ") EXCEPT ALL (" + a + ")))");
	if (!answer.error.empty() || answer.rows.size() != 1 || answer.rows[0][0] != "0") {
		std::cerr << "FAIL: " << what << ": " << (answer.error.empty() ? "the rows differ" : answer.error) << std::endl;
		failures++;
	}
}

//! Each fragment also runs as an ordinary user on a quack session: the node screens and decides it.
void ExpectFragmentsRun(duckdb::Connection &user, const Written &written, const std::string &what) {
	for (auto &fragment : written.fragments) {
		ExpectOk(user, Prelude(HandleFor("u-alice")), what + ": the prelude");
		ExpectOk(user, fragment, what + ": " + fragment);
	}
}

void ExpectRefused(duckdb::Connection &system, const std::string &spec, const std::string &needle,
                   const std::string &what) {
	auto written = Write(system, spec);
	if (written.error.find(needle) == std::string::npos) {
		std::cerr << "FAIL: " << what << ": \"" << written.error << "\" does not mention \"" << needle << "\""
		          << std::endl;
		failures++;
	}
}

} // namespace

int main() {
	duckdb::DuckDB db(nullptr);
	auto authz = std::make_shared<qod::NodeAuthz>(qod_test::kNode, qod_test::kKey, [] { return now_ms; });
	qod::RegisterNodeAuthz(*db.instance, authz, Decide);

	duckdb::Connection internal(db);
	ExpectOk(internal,
	         "CREATE TABLE t AS SELECT range::INTEGER AS k, DATE '2020-01-01' + range::INTEGER AS d, range * 0.5 AS v "
	         "FROM range(100)",
	         "table t");
	ExpectOk(internal, "CREATE TABLE u AS SELECT range::INTEGER AS k, (range % 7)::INTEGER AS w FROM range(50)", "table u");
	ExpectOk(internal,
	         "CREATE TABLE n AS SELECT range::INTEGER AS k, CASE WHEN range % 5 = 0 THEN NULL ELSE "
	         "DATE '2020-01-01' + range::INTEGER END AS d FROM range(60)",
	         "table n with NULLs");

	duckdb::Connection system(db);
	TagAsQuackSession(system);
	duckdb::Connection alice(db);
	TagAsQuackSession(alice);

	std::vector<R> thirds = {{nullptr, "2020-01-20", true}, {"2020-01-20", "2020-02-15", false}, {"2020-02-15", nullptr, false}};

	// ---- Q6: three ranges on d, each fragment a filtered subquery; their sums add up to the single sum
	auto q6 = "SELECT sum(v * k) AS revenue FROM t WHERE d >= DATE '2020-01-01' AND d < DATE '2020-03-15'";
	auto written = Write(system, Spec(q6, 3, {Cut(0, "d", "DATE", thirds)}));
	Expect(written.error.empty(), "Q6 is written: " + written.error);
	Expect(written.fragments.size() == 3, "three fragments");
	Expect(written.combine.empty(), "no combine yet");
	for (auto &fragment : written.fragments) {
		Expect(fragment.find("FROM (SELECT * FROM t WHERE") != std::string::npos, "a filtered subquery: " + fragment);
	}
	if (written.fragments.size() == 3) {
		Expect(written.fragments[0].find("IS NULL") != std::string::npos, "the first range holds the NULLs");
		Expect(written.fragments[1].find("IS NULL") == std::string::npos, "the second does not");
		ExpectSameRows(internal, "SELECT sum(revenue) FROM (" + UnionAll(written.fragments) + ")", q6, "Q6 adds up");
	}
	ExpectFragmentsRun(alice, written, "Q6");

	// ---- NULLs fall in exactly one fragment
	auto counts = "SELECT count(*) AS c, count(d) AS cd FROM n";
	written = Write(system, Spec(counts, 3, {Cut(0, "d", "DATE", thirds)}));
	Expect(written.error.empty(), "the NULL count is written: " + written.error);
	ExpectSameRows(internal, "SELECT sum(c), sum(cd) FROM (" + UnionAll(written.fragments) + ")", counts,
	               "every row counted once, NULLs included");

	// ---- a cut on an aliased reference keeps its name and its column aliases
	auto aliased = "SELECT x.k2, count(*) AS c FROM t AS x(k2) GROUP BY x.k2";
	written = Write(system, Spec(aliased, 2, {Cut(0, "k", "INTEGER", {{nullptr, "40", true}, {"40", nullptr, false}})}));
	Expect(written.error.empty(), "an aliased cut is written: " + written.error);
	ExpectSameRows(internal, UnionAll(written.fragments), aliased, "grouped on the cut column, the fragments concatenate");
	ExpectFragmentsRun(alice, written, "aliased");

	// ---- a join with the small side read whole: partial sums per group, added up
	auto joined = "SELECT u.w AS w, sum(t.v) AS s FROM t JOIN u ON t.k = u.k GROUP BY u.w";
	written = Write(system, Spec(joined, 3, {Cut(0, "k", "INTEGER", {{nullptr, "10", true}, {"10", "30", false}, {"30", nullptr, false}})}));
	Expect(written.error.empty(), "the join is written: " + written.error);
	ExpectSameRows(internal, "SELECT w, sum(s) FROM (" + UnionAll(written.fragments) + ") GROUP BY w", joined,
	               "the join's partial sums add up");
	ExpectFragmentsRun(alice, written, "joined");

	// ---- the snapshot pins every reference, cut or not, in a CTE or a subquery too
	auto pinned = "WITH c AS (SELECT k FROM u) SELECT count(*) FROM t WHERE k IN (SELECT k FROM c) AND v > "
	              "(SELECT min(w) FROM u)";
	written = Write(system, Spec(pinned, 2, {Cut(0, "k", "INTEGER", {{nullptr, "50", true}, {"50", nullptr, false}})}, 4812));
	Expect(written.error.empty(), "a pinned statement is written: " + written.error);
	for (auto &fragment : written.fragments) {
		size_t pins = 0;
		for (auto at = fragment.find("AT (version => 4812)"); at != std::string::npos;
		     at = fragment.find("AT (version => 4812)", at + 1)) {
			pins++;
		}
		Expect(pins == 3, "three references, three pins: " + fragment);
	}

	// ---- the writer is the manager's: refused to anyone else
	duckdb::Connection root(db);
	TagAsQuackSession(root);
	ExpectOk(root, Prelude(HandleFor("root", true)), "a superuser's prelude");
	Expect(Run(root, "FROM system.main.qod_split_write('{}')").error.find("QoD: function qod_split_write is internal") !=
	           std::string::npos,
	       "a superuser is refused");
	ExpectOk(alice, Prelude(HandleFor("u-alice")), "a user's prelude");
	Expect(Run(alice, "FROM system.main.qod_split_write('{}')").error.find("qod_split_write") != std::string::npos,
	       "a user is refused");
	Expect(Run(internal, "FROM system.main.qod_split_write('{}')").error.find("QoD: function qod_split_write is internal") !=
	           std::string::npos,
	       "a connection that is no quack session is refused");

	// ---- a spec it cannot honour is refused, naming the member
	ExpectRefused(system, Spec(q6, 3, {Cut(1, "d", "DATE", thirds)}), "cuts[0].ref", "a ref past the references");
	ExpectRefused(system, Spec(q6, 2, {Cut(0, "d", "DATE", thirds)}), "cuts[0].ranges", "one range per fragment");
	ExpectRefused(system, Spec("INSERT INTO t VALUES (1, NULL, 1)", 3, {Cut(0, "d", "DATE", thirds)}), "sql",
	              "not a SELECT");
	ExpectRefused(system, Spec("SELECT 1; SELECT 2", 3, {}), "sql: not a lone SELECT", "two statements");
	ExpectRefused(system,
	              Spec(q6, 3, {Cut(0, "d", "DATE", {{nullptr, "2020-01-20", true}, {"2020-01-21", "2020-02-15", false},
	                                                 {"2020-02-15", nullptr, false}})}),
	              "cuts[0].ranges[1]", "a gap between ranges");
	ExpectRefused(system,
	              Spec(q6, 3, {Cut(0, "d", "DATE", {{nullptr, "2020-01-20", true}, {"2020-01-20", "2020-02-15", true},
	                                                 {"2020-02-15", nullptr, false}})}),
	              "exactly one range holds the NULLs", "NULLs in two ranges");
	ExpectRefused(system,
	              Spec(q6, 2, {Cut(0, "d", "DATE", {{nullptr, "someday", true}, {"someday", nullptr, false}})}),
	              "cuts[0].ranges[0].hi", "a bound that is not a DATE");
	ExpectRefused(system, Spec(q6, 2, {Cut(0, "d", "DATE", {{nullptr, "2020-02-01", true}, {"2020-01-01", nullptr, false}})}),
	              "cuts[0].ranges[1]", "ranges that overlap");
	ExpectRefused(system, Spec(q6, 0, {}), "fragments", "no fragment");
	ExpectRefused(system, "{\"v\":2}", "v", "another version");

	if (failures == 0) {
		std::cout << "split_write_engine: all passed" << std::endl;
		return 0;
	}
	std::cerr << failures << " failure(s)" << std::endl;
	return 1;
}
