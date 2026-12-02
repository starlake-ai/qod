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

#include <algorithm>
#include <cmath>
#include <cstdlib>
#include <iostream>
#include <map>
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

std::string Spec(const std::string &sql, int64_t fragments, std::vector<JsonValue> cuts, int64_t snapshot = -1,
                 const std::string &combine = "", std::vector<JsonValue> schema = {}) {
	return qod::CanonicalJson(qod::JsonObject({{"v", qod::JsonInt(qod::kSplitWriteVersion)},
	                                           {"sql", qod::JsonString(sql)},
	                                           {"fragments", qod::JsonInt(fragments)},
	                                           {"snapshot", snapshot < 0 ? qod::JsonNull() : qod::JsonInt(snapshot)},
	                                           {"combine", qod::JsonString(combine)},
	                                           {"schema", qod::JsonArray(std::move(schema))},
	                                           {"cuts", qod::JsonArray(std::move(cuts))}}));
}

//! The result columns of `sql`, as the planning call reports them.
std::vector<JsonValue> SchemaOf(duckdb::Connection &con, const std::string &sql) {
	std::vector<JsonValue> schema;
	for (auto &row : Run(con, "DESCRIBE " + sql).rows) {
		schema.push_back(qod::JsonObject({{"name", qod::JsonString(row[0])}, {"type", qod::JsonString(row[1])}}));
	}
	return schema;
}

//! Whether two cells agree: the same text, or two numbers within 1e-9 of each other, relatively.
bool Close(const std::string &a, const std::string &b) {
	if (a == b) {
		return true;
	}
	try {
		size_t used_a = 0, used_b = 0;
		auto x = std::stod(a, &used_a);
		auto y = std::stod(b, &used_b);
		if (used_a != a.size() || used_b != b.size()) {
			return false;
		}
		auto scale = std::max({1.0, std::abs(x), std::abs(y)});
		return std::abs(x - y) <= 1e-9 * scale;
	} catch (std::exception &) {
		return false;
	}
}

void ExpectSameAnswer(duckdb::Connection &con, const std::string &got, const std::string &want, bool ordered,
                      const std::string &what) {
	auto wrap = [&](const std::string &sql) { return ordered ? sql : "SELECT * FROM (" + sql + ") ORDER BY ALL"; };
	auto a = Run(con, wrap(got));
	auto b = Run(con, wrap(want));
	if (!a.error.empty() || !b.error.empty()) {
		std::cerr << "FAIL: " << what << ": " << a.error << b.error << std::endl;
		failures++;
		return;
	}
	auto same = a.rows.size() == b.rows.size();
	for (size_t r = 0; same && r < a.rows.size(); r++) {
		same = a.rows[r].size() == b.rows[r].size();
		for (size_t c = 0; same && c < a.rows[r].size(); c++) {
			same = Close(a.rows[r][c], b.rows[r][c]);
		}
	}
	if (!same) {
		std::cerr << "FAIL: " << what << ": " << a.rows.size() << " rows against " << b.rows.size();
		for (size_t r = 0; r < std::min<size_t>(3, std::min(a.rows.size(), b.rows.size())); r++) {
			std::cerr << "\n  ";
			for (auto &cell : a.rows[r]) {
				std::cerr << cell << " ";
			}
			std::cerr << "| ";
			for (auto &cell : b.rows[r]) {
				std::cerr << cell << " ";
			}
		}
		std::cerr << std::endl;
		failures++;
	}
}

//! What the writer answers `spec` with, as the system principal; its error otherwise.
struct Written {
	std::string error;
	std::vector<std::string> fragments;
	std::string combine;
	//! A run's: one per fragment, and the cap's check (empty when absent).
	std::vector<std::string> create;
	std::vector<std::string> load;
	std::vector<std::string> drop;
	std::string over;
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
	for (auto key : {"create", "load", "drop"}) {
		if (auto members = parsed.GetOptional(key, JsonValue::Kind::ARRAY)) {
			auto &into = std::string(key) == "create" ? out.create : std::string(key) == "load" ? out.load : out.drop;
			for (auto &member : members->array) {
				into.push_back(member.string);
			}
		}
	}
	if (auto over = parsed.GetOptional("over", JsonValue::Kind::STRING)) {
		out.over = over->string;
	}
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

//! Splits `sql` on `cut` in `mode`, runs the fragments into qod_partials and the combine over it, on
//! `con`, and compares the combine's answer with the single run's.
void ExpectCombined(duckdb::Connection &system, duckdb::Connection &con, const std::string &sql,
                    std::vector<JsonValue> cuts, const std::string &mode, bool ordered, const std::string &what) {
	auto fragments = static_cast<int64_t>(cuts[0].Get("ranges", JsonValue::Kind::ARRAY).array.size());
	auto written = Write(system, Spec(sql, fragments, std::move(cuts), -1, mode, SchemaOf(con, sql)));
	if (!written.error.empty()) {
		std::cerr << "FAIL: " << what << ": " << written.error << std::endl;
		failures++;
		return;
	}
	if (std::getenv("QOD_SPLIT_PRINT")) {
		std::cout << what << "\n  fragment: " << written.fragments[0] << "\n  combine: " << written.combine << std::endl;
	}
	ExpectOk(con, "CREATE OR REPLACE TEMP TABLE qod_partials AS " + UnionAll(written.fragments), what + ": the partials");
	ExpectSameAnswer(con, written.combine, sql, ordered, what + " (combine: " + written.combine + ")");
}

void ExpectCombined(duckdb::Connection &system, duckdb::Connection &con, const std::string &sql, JsonValue cut,
                    const std::string &mode, bool ordered, const std::string &what) {
	std::vector<JsonValue> cuts;
	cuts.push_back(std::move(cut));
	ExpectCombined(system, con, sql, std::move(cuts), mode, ordered, what);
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

//! `sql` split on `cut` in `mode` for run `run`, capped at `cap` (0 sends no cap; a negative one is sent;
//! an empty `run` sends none).
std::string RunSpec(duckdb::Connection &con, const std::string &sql, JsonValue cut, const std::string &mode,
                    const std::string &run, int64_t cap) {
	auto fragments = static_cast<int64_t>(cut.Get("ranges", JsonValue::Kind::ARRAY).array.size());
	std::vector<JsonValue> cuts;
	cuts.push_back(std::move(cut));
	std::map<std::string, JsonValue> members = {{"v", qod::JsonInt(qod::kSplitWriteVersion)},
	                                            {"sql", qod::JsonString(sql)},
	                                            {"fragments", qod::JsonInt(fragments)},
	                                            {"snapshot", qod::JsonNull()},
	                                            {"combine", qod::JsonString(mode)},
	                                            {"schema", qod::JsonArray(SchemaOf(con, sql))},
	                                            {"cuts", qod::JsonArray(std::move(cuts))}};
	if (!run.empty()) {
		members["run"] = qod::JsonString(run);
	}
	if (cap != 0) {
		members["cap"] = qod::JsonInt(cap);
	}
	return qod::CanonicalJson(qod::JsonObject(std::move(members)));
}

//! What the manager does with a run's answer, on the system connection: each table created, each fragment's
//! rows loaded into it (here by INSERT ... <fragment>, as the engine test has no quack client to send them),
//! the combine compared with the single run, the check read, every table dropped.
void ExpectRun(duckdb::Connection &system, duckdb::Connection &con, const Written &ran, const std::string &run,
               const std::string &sql, bool ordered, const std::string &over, const std::string &what) {
	if (!ran.error.empty()) {
		std::cerr << "FAIL: " << what << ": " << ran.error << std::endl;
		failures++;
		return;
	}
	Expect(ran.create.size() == ran.fragments.size() && ran.load.size() == ran.fragments.size() &&
	           ran.drop.size() == ran.fragments.size(),
	       what + ": one table per fragment");
	for (size_t f = 0; f < ran.create.size(); f++) {
		auto table = "__qod_split.main.p_" + run + "_" + std::to_string(f);
		Expect(ran.create[f].rfind("CREATE TABLE " + table + " (col0 ", 0) == 0, what + ": " + ran.create[f]);
		Expect(ran.load[f].rfind("INSERT INTO " + table + " SELECT * FROM scan_data_from_quack_client('p_" + run +
		                             "_" + std::to_string(f) + "', NULL::STRUCT(col0 ",
		                         0) == 0,
		       what + ": " + ran.load[f]);
		Expect(ran.load[f].find("ordered := false") != std::string::npos, what + ": unordered");
		Expect(ran.drop[f] == "DROP TABLE IF EXISTS " + table, what + ": " + ran.drop[f]);
		Expect(ran.fragments[f].rfind("SELECT CAST(", 0) == 0, what + ": a typed fragment: " + ran.fragments[f]);
		ExpectOk(system, ran.create[f], what + ": create");
		// The fragment answers the table's declared types, column by column (plan E: the relayed bytes are
		// read as the table's types, unchecked).
		auto declared = Run(system, "DESCRIBE " + table);
		auto answered = Run(system, "DESCRIBE " + ran.fragments[f]);
		auto typed = declared.error.empty() && answered.error.empty() && declared.rows.size() == answered.rows.size();
		for (size_t c = 0; typed && c < declared.rows.size(); c++) {
			typed = declared.rows[c][1] == answered.rows[c][1];
		}
		Expect(typed, what + ": fragment " + std::to_string(f) + " answers its table's types");
		ExpectOk(system, "INSERT INTO " + table + " " + ran.fragments[f], what + ": load");
	}
	ExpectSameAnswer(system, ran.combine, sql, ordered, what + " (run combine: " + ran.combine + ")");
	// The client reads the run combine's column names as one node answers them.
	auto named = Run(system, "DESCRIBE " + ran.combine);
	auto wanted = Run(con, "DESCRIBE " + sql);
	auto same_names = named.error.empty() && wanted.error.empty() && named.rows.size() == wanted.rows.size();
	for (size_t c = 0; same_names && c < named.rows.size(); c++) {
		same_names = named.rows[c][0] == wanted.rows[c][0];
	}
	Expect(same_names, what + ": the run combine's column names");
	if (over.empty()) {
		Expect(ran.over.empty(), what + ": no cap check");
	} else {
		auto checked = Run(system, ran.over);
		Expect(checked.error.empty() && checked.rows.size() == 1 && checked.rows[0][0] == over,
		       what + ": the cap check answers " + over + " (" + checked.error + ")");
	}
	for (auto &drop : ran.drop) {
		ExpectOk(system, drop, what + ": drop");
	}
	auto left = Run(con, "SELECT count(*) FROM duckdb_tables() WHERE database_name = '__qod_split'");
	Expect(left.error.empty() && left.rows.size() == 1 && left.rows[0][0] == "0", what + ": nothing left");
}

//! The run combine's table guard (M2.1), which no combine split_combine.hpp writes ever reaches: a combine
//! reading anything but the run's own __qod_split.main tables is refused, whatever its count of references.
void ExpectRunCombineGuard(duckdb::Connection &system) {
	const std::string run = "0123456789abcdef0123456789abcdef";
	const std::string other = "fedcba9876543210fedcba9876543210";
	const duckdb::vector<duckdb::Identifier> names = {duckdb::Identifier("k")};
	const std::vector<std::string> types = {"INTEGER"};
	const std::vector<qod::SplitColumn> schema = {{"k", "INTEGER"}};
	const std::vector<duckdb::LogicalType> planned = {duckdb::LogicalType::INTEGER};
	auto combine = [&](const std::string &combined) {
		std::string refused;
		system.BeginTransaction();
		try {
			qod::RunCombine(*system.context, combined, run, 2, names, types, schema, planned);
		} catch (std::invalid_argument &e) {
			refused = e.what();
		}
		system.Rollback();
		return refused;
	};
	Expect(combine("SELECT k FROM qod_partials").empty(), "the run combine over its own partials is written");
	auto partials = [&](const std::string &a, const std::string &b) {
		return "WITH qod_partials AS (SELECT * FROM " + a + " UNION ALL SELECT * FROM " + b + ") SELECT k FROM qod_partials";
	};
	const std::string mine0 = "__qod_split.main.p_" + run + "_0";
	const std::string mine1 = "__qod_split.main.p_" + run + "_1";
	for (auto &hostile : std::vector<std::string> {
	         // one reference more than the run's tables
	         "SELECT k FROM qod_partials UNION ALL SELECT k FROM memory.main.t",
	         // the count of the run's tables, from another run, another schema or another catalog: a combine that
	         // names its own qod_partials keeps it (the writer's CTE does not replace it)
	         partials("__qod_split.main.p_" + other + "_0", "__qod_split.main.p_" + other + "_1"),
	         partials("__qod_split.other.p_" + run + "_0", mine1),
	         partials(mine0, "memory.main.p_" + run + "_1"),
	         partials(mine0, "memory.main.t"),
	     }) {
		auto refused = combine(hostile);
		Expect(refused.find("the run combine reads more than the run's partials") != std::string::npos,
		       "the run combine's table guard refuses: " + hostile + " (" + refused + ")");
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
	ExpectRunCombineGuard(system);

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

	// ---- the snapshot pins every reference, cut or not, in a CTE or a subquery too (the cut is t's:
	// the subqueries read u whole)
	auto pinned = "WITH c AS (SELECT k FROM u) SELECT count(*) FROM t WHERE k IN (SELECT k FROM c) AND v > "
	              "(SELECT min(w) FROM u)";
	written = Write(system, Spec(pinned, 2, {Cut(1, "k", "INTEGER", {{nullptr, "50", true}, {"50", nullptr, false}})}, 4812));
	Expect(written.error.empty(), "a pinned statement is written: " + written.error);
	for (auto &fragment : written.fragments) {
		size_t pins = 0;
		for (auto at = fragment.find("AT (version => 4812)"); at != std::string::npos;
		     at = fragment.find("AT (version => 4812)", at + 1)) {
			pins++;
		}
		Expect(pins == 3, "three references, three pins: " + fragment);
	}

	// ---- partial aggregates and the combine
	ExpectOk(internal,
	         "CREATE TABLE big AS SELECT range::INTEGER AS k, DATE '2020-01-01' + (range % 400)::INTEGER AS d, "
	         "(range % 97) * 0.25 AS v, (range % 13)::DOUBLE / 7 AS x, range % 2 = 0 AS b, "
	         "CASE WHEN range % 11 = 0 THEN NULL ELSE range % 5 END AS n FROM range(10000)",
	         "table big");
	auto by_d = Cut(0, "d", "DATE", {{nullptr, "2020-04-01", true}, {"2020-04-01", "2020-09-15", false}, {"2020-09-15", nullptr, false}});
	auto by_k = Cut(0, "k", "INTEGER", {{nullptr, "2500", true}, {"2500", "7000", false}, {"7000", nullptr, false}});
	ExpectCombined(system, internal,
	               "SELECT k % 7 AS g, sum(v) AS s, count(*) AS c, count(n) AS cn, min(v) AS mn, max(d) AS mx, "
	               "avg(v) AS a, avg(x) AS ax, bool_and(b) AS ba, bool_or(b) AS bo FROM big GROUP BY k % 7",
	               by_d, "reaggregate", false, "every decomposable aggregate");
	ExpectCombined(system, internal, "SELECT n, sum(v) / count(*) AS r, sum(v) * 2 + 1 AS t2, count(*) // 3 AS q FROM big GROUP BY n",
	               by_d, "reaggregate", false, "expressions over aggregates, a NULL group");
	ExpectCombined(system, internal,
	               "SELECT n, count(*) AS c FROM big GROUP BY n HAVING count(*) > 100 ORDER BY c DESC, n LIMIT 3", by_d,
	               "reaggregate", true, "HAVING, ORDER BY, LIMIT");
	ExpectCombined(system, internal, "SELECT date_trunc('month', d) AS m, count(*) AS c, sum(v) AS s FROM big GROUP BY 1",
	               by_k, "reaggregate", false, "a group key by ordinal");
	ExpectCombined(system, internal, "SELECT date_trunc('month', d) AS m, count(*) AS c FROM big GROUP BY m", by_k,
	               "reaggregate", false, "a group key by its alias");
	ExpectCombined(system, internal, "SELECT k % 3 AS k, count(*) AS c FROM big GROUP BY k", by_d, "reaggregate", false,
	               "a GROUP BY name that is a column and an alias groups by the column");
	ExpectCombined(system, internal, "SELECT n, b, sum(v) AS s FROM big GROUP BY ALL", by_d, "reaggregate", false,
	               "GROUP BY ALL");
	ExpectCombined(system, internal, "SELECT count(*) AS c, sum(v) AS s, avg(x) AS a, min(k) AS mn FROM big", by_d,
	               "reaggregate", false, "a global aggregate");
	ExpectCombined(system, internal, "SELECT big.n, sum(big.v) AS s, avg(u.w) AS a FROM big JOIN u ON big.k = u.k GROUP BY big.n",
	               by_d, "reaggregate", false, "a join, the small side read whole");
	ExpectCombined(system, internal, "SELECT count(DISTINCT k) AS dk FROM big", by_k, "reaggregate", false,
	               "count(DISTINCT) on the cut column");
	ExpectCombined(system, internal, "SELECT d, count(*) AS c, avg(v) AS a FROM big GROUP BY d ORDER BY c DESC, d LIMIT 5",
	               by_d, "concatenate", true, "groups within one fragment concatenate");
	ExpectCombined(system, internal, "SELECT k, d, v FROM big ORDER BY v DESC, k LIMIT 7 OFFSET 2", by_d, "concatenate",
	               true, "the top rows");
	ExpectCombined(system, internal, "SELECT k, v FROM big WHERE v > 20", by_d, "concatenate", false, "plain rows");

	// ---- co-partitioned cuts: both sides of a join cut on its key with the same ranges, so every pair that
	// joins lies in one fragment, and every row that joins none in exactly one
	ExpectOk(internal,
	         "CREATE TABLE w AS SELECT (range * 3)::INTEGER AS k, range % 4 AS z FROM range(4000) "
	         "UNION ALL SELECT NULL, 1 FROM range(10)",
	         "table w, with NULL keys");
	std::vector<R> by_key = {{nullptr, "2500", true}, {"2500", "7000", false}, {"7000", nullptr, false}};
	auto both = [&]() {
		return std::vector<JsonValue> {Cut(0, "k", "INTEGER", by_key), Cut(1, "k", "INTEGER", by_key)};
	};
	ExpectCombined(system, internal, "SELECT big.n, count(*) AS c, sum(w.z) AS s FROM big JOIN w ON big.k = w.k GROUP BY big.n",
	               both(), "reaggregate", false, "an inner join, co-partitioned");
	ExpectCombined(system, internal,
	               "SELECT big.n, count(w.z) AS c, count(*) AS cs FROM big LEFT JOIN w ON big.k = w.k GROUP BY big.n", both(),
	               "reaggregate", false, "a left join, co-partitioned");
	ExpectCombined(system, internal,
	               "SELECT count(*) AS c, count(big.k) AS ck, count(w.k) AS cw, sum(w.z) AS s FROM big FULL JOIN w ON big.k = w.k",
	               both(), "reaggregate", false, "a full join, co-partitioned, NULL keys unmatched");
	ExpectCombined(system, internal, "SELECT big.k, w.z FROM big JOIN w USING (k) WHERE w.z = 2", both(), "concatenate", false,
	               "a co-partitioned join's rows concatenate");
	written = Write(system, Spec("SELECT big.n, count(*) AS c FROM big JOIN w ON big.k = w.k GROUP BY big.n", 3, both()));
	for (auto &fragment : written.fragments) {
		Expect(fragment.find("FROM big WHERE") != std::string::npos && fragment.find("FROM w WHERE") != std::string::npos,
		       "both sides cut: " + fragment);
	}
	ExpectRefused(system, Spec("SELECT * FROM big JOIN w ON big.k = w.k", 3,
	                           {Cut(0, "k", "INTEGER", by_key), Cut(0, "k", "INTEGER", by_key)}),
	              "cut twice", "one reference cut twice");
	ExpectRefused(system,
	              Spec("SELECT * FROM big JOIN w ON big.k = w.k", 3,
	                   {Cut(0, "k", "INTEGER", by_key),
	                    Cut(1, "k", "INTEGER", {{nullptr, "2500", true}, {"2500", "6000", false}, {"6000", nullptr, false}})}),
	              "not the type and ranges of cuts[0]", "co-partitioned cuts on other ranges");

	// Every row of the FROM in exactly one fragment, or the writer refuses: two cut sides joined on
	// anything but their cut columns, a cut on the side an outer join extends with NULLs, a cut read by
	// a subquery in an expression, a cut under a nested aggregate on another key, or no cut at all.
	auto by_z = Cut(1, "z", "INTEGER", by_key);
	ExpectRefused(system, Spec("SELECT count(*) AS c FROM big JOIN w ON big.k = w.k", 3, {Cut(0, "k", "INTEGER", by_key), by_z}),
	              "joined on no equality of their cut columns", "two cut sides joined on another column");
	ExpectRefused(system, Spec("SELECT count(*) AS c FROM big JOIN w ON big.k < w.k", 3, both()),
	              "joined on no equality of their cut columns", "two cut sides joined on an inequality");
	ExpectRefused(system, Spec("SELECT count(*) AS c FROM big LEFT JOIN w ON big.k = w.k", 3, {Cut(1, "k", "INTEGER", by_key)}),
	              "cut on its right side alone", "a LEFT JOIN cut on its right side");
	ExpectRefused(system, Spec("SELECT count(*) AS c FROM big FULL JOIN w ON big.k = w.k", 3, {Cut(0, "k", "INTEGER", by_key)}),
	              "a FULL JOIN cut on one side alone", "a FULL JOIN cut on one side");
	ExpectRefused(system, Spec("SELECT count(*) AS c FROM big WHERE k IN (SELECT k FROM w)", 3, {Cut(1, "k", "INTEGER", by_key)}),
	              "a subquery in an expression", "a cut read by an IN subquery");
	ExpectRefused(system, Spec("SELECT count(*) AS c FROM big", 3, {}), "none splits", "no cut");
	ExpectRefused(system,
	              Spec("SELECT count(*) AS c FROM (SELECT n, sum(v) AS s FROM big GROUP BY n) g", 3, {Cut(0, "k", "INTEGER", by_key)}),
	              "not grouped by its cut column", "a nested aggregate on another key");
	ExpectRefused(system,
	              Spec("SELECT count(*) AS c FROM (SELECT k, row_number() OVER (ORDER BY v) AS r FROM big) g", 3,
	                   {Cut(0, "k", "INTEGER", by_key)}),
	              "a window over a cut table in a nested query", "a nested window");
	// A cut inside a CTE or a FROM subquery that works row by row, or groups on the cut column, keeps
	// each row in one fragment.
	ExpectCombined(system, internal, "WITH x AS (SELECT k, v FROM big WHERE v > 1) SELECT k % 7 AS g, sum(v) AS s FROM x GROUP BY k % 7",
	               Cut(0, "k", "INTEGER", by_key), "reaggregate", false, "a cut in a CTE body");
	ExpectCombined(system, internal, "SELECT count(*) AS groups, sum(s) AS total FROM (SELECT k, sum(v) AS s FROM big GROUP BY k) g",
	               Cut(0, "k", "INTEGER", by_key), "reaggregate", false, "a nested aggregate grouped by the cut column");

	// Concatenate keeps a group, or a window's partition, in one fragment only when it is keyed on a cut
	// column the top SELECT reads, a CTE's passing it through included.
	auto concatenated = [&](const std::string &sql, const std::string &needle, const std::string &what) {
		ExpectRefused(system, Spec(sql, 3, {by_d}, -1, "concatenate", SchemaOf(internal, sql)), needle, what);
	};
	concatenated("SELECT n, count(*) AS c FROM big GROUP BY n", "no GROUP BY key is a cut column",
	             "groups on another column do not concatenate");
	concatenated("SELECT date_trunc('month', d) AS m, count(*) AS c FROM big GROUP BY m",
	             "no GROUP BY key is a cut column", "groups on an expression of the cut column do not concatenate");
	concatenated("SELECT k, row_number() OVER (ORDER BY k) AS r FROM big", "a window not partitioned",
	             "a window over every row does not concatenate");
	ExpectCombined(system, internal, "SELECT d, k, sum(v) OVER (PARTITION BY d) AS s FROM big", by_d, "concatenate", false,
	               "a window partitioned by the cut column concatenates");
	ExpectCombined(system, internal, "WITH x AS (SELECT d, v FROM big) SELECT d, count(*) AS c, sum(v) AS s FROM x GROUP BY d",
	               by_d, "concatenate", false, "groups on the cut column a CTE passes through concatenate");

	// Every statement written binds with the planning call's columns, or the writer refuses: a cut on a
	// column the table lacks, a column qualified by its schema on a cut table (now a subquery), a schema
	// other than the one the statement answers.
	ExpectRefused(system, Spec("SELECT count(*) AS c FROM big", 3, {Cut(0, "nope", "INTEGER", by_key)}),
	              "fragment 0 does not bind", "a cut on no column of the table");
	ExpectRefused(system, Spec("SELECT main.big.k AS k FROM big WHERE k < 5", 3, {by_d}), "does not bind",
	              "a schema-qualified column of a cut table");
	auto plain_rows = "SELECT k, v FROM big WHERE v > 20";
	auto other_schema = SchemaOf(internal, plain_rows);
	other_schema[1].object["type"] = qod::JsonString("VARCHAR");
	ExpectRefused(system, Spec(plain_rows, 3, {by_d}, -1, "concatenate", other_schema),
	              "column 2 is not the planning call's", "a fragment answering other types than planned");
	auto renamed = SchemaOf(internal, plain_rows);
	renamed[0].object["name"] = qod::JsonString("kk");
	ExpectRefused(system, Spec(plain_rows, 3, {by_d}, -1, "", renamed), "column 1 is not the planning call's",
	              "a fragment answering other names than planned");

	// The fragments and the combine pass the node's screen as an ordinary user, the partials in a temp table.
	auto user_sql = "SELECT n, sum(v) AS s, count(*) AS c FROM big GROUP BY n HAVING sum(v) > 0 ORDER BY n LIMIT 4";
	written = Write(system, Spec(user_sql, 3, {by_d}, -1, "reaggregate", SchemaOf(internal, user_sql)));
	Expect(written.error.empty(), "the user's statement is written: " + written.error);
	ExpectOk(alice, Prelude(HandleFor("u-alice")), "the partials' prelude");
	ExpectOk(alice, "CREATE OR REPLACE TEMP TABLE qod_partials AS " + UnionAll(written.fragments), "the user's partials");
	ExpectOk(alice, Prelude(HandleFor("u-alice")), "the combine's prelude");
	auto combined = Run(alice, written.combine);
	auto single = Run(internal, user_sql);
	Expect(combined.error.empty() && combined.rows == single.rows, "the user's combine answers the single run: " + combined.error);

	auto refused = [&](const std::string &sql, JsonValue cut, const std::string &mode, const std::string &needle,
	                   const std::string &what) {
		ExpectRefused(system, Spec(sql, 3, {std::move(cut)}, -1, mode, SchemaOf(internal, sql)), needle, what);
	};
	refused("SELECT n, string_agg(k::VARCHAR, ',') AS s FROM big GROUP BY n", by_d, "reaggregate",
	        "combine: string_agg does not combine", "an aggregate that does not combine");
	refused("SELECT count(DISTINCT n) AS dn FROM big", by_d, "reaggregate", "on anything but a cut column",
	        "count(DISTINCT) off the cut column");
	refused("SELECT n, sum(v) OVER (PARTITION BY n) AS s FROM big", by_d, "reaggregate", "a window function",
	        "a window in the select list");
	refused("SELECT count(*) AS c FROM big", by_d, "concatenate", "one row per fragment",
	        "a global aggregate does not concatenate");
	refused("SELECT k FROM big ORDER BY v LIMIT 3", by_d, "concatenate", "does not output",
	        "an ORDER BY on a column the statement does not output");
	refused("SELECT x % 3 AS m, count(*) AS c FROM (SELECT k AS x FROM big) GROUP BY m", by_d, "reaggregate",
	        "may name a column or a select alias", "a GROUP BY name the writer cannot place");
	refused("SELECT n, sum(v) AS s FROM big GROUP BY n", by_d, "sideways", "neither concatenate nor reaggregate",
	        "an unknown mode");
	refused("SELECT 1 AS one FROM big HAVING count(*) > 0", by_d, "concatenate", "one row per fragment",
	        "an aggregate in HAVING alone does not concatenate");
	refused("SELECT 'all' AS a, count(*) AS c FROM big GROUP BY ALL", by_d, "concatenate", "one row per fragment",
	        "GROUP BY ALL over a constant groups nothing");
	refused("SELECT count(DISTINCT k) AS dk FROM (SELECT k FROM big) s", by_k, "reaggregate",
	        "on anything but a cut column", "count(DISTINCT) through a subquery");
	// GROUP BY ALL is decided by the columns the binder bound, which the text cannot always tell: a
	// lambda's parameter and another item's alias read as columns and bind none.
	refused("SELECT list_transform([1, 2], lambda y: y + 1) AS l, count(*) AS c FROM big WHERE k < 0 GROUP BY ALL",
	        by_d, "reaggregate", "GROUP BY ALL over a lambda", "a lambda item under GROUP BY ALL");
	refused("SELECT 1 AS one, one + 1 AS two, count(*) AS c FROM big GROUP BY ALL", by_d, "concatenate",
	        "GROUP BY ALL over another item's alias", "a lateral alias under GROUP BY ALL");
	// An aggregate macro (geomean is exp(avg(ln(x)))) aggregates like the function it calls, and a
	// macro the writer cannot place may aggregate.
	refused("SELECT geomean(v + 1) AS g FROM big", by_d, "concatenate", "one row per fragment",
	        "a built-in aggregate macro does not concatenate");
	refused("SELECT geomean(v + 1) AS g FROM big", by_d, "reaggregate", "geomean does not combine",
	        "nor reaggregate");
	ExpectOk(internal, "CREATE MACRO total_of(x) AS sum(x)", "a macro of the database's");
	refused("SELECT total_of(v) AS s FROM big", by_d, "concatenate", "one row per fragment",
	        "a macro outside the system catalog may aggregate");
	ExpectCombined(system, internal, "SELECT n, abs(n) AS an, count(*) AS c FROM big GROUP BY ALL", by_d, "reaggregate",
	               false, "GROUP BY ALL over scalar function calls");
	ExpectRefused(system,
	              Spec("SELECT count(DISTINCT w.k) AS dk FROM big JOIN w ON big.k = w.k", 3,
	                   {Cut(0, "k", "INTEGER", by_key)}, -1, "reaggregate",
	                   SchemaOf(internal, "SELECT count(DISTINCT w.k) AS dk FROM big JOIN w ON big.k = w.k")),
	              "on anything but a cut column", "count(DISTINCT) of the other table's column");
	ExpectCombined(system, internal, "SELECT count(DISTINCT big.k) AS dk FROM big JOIN w ON big.k = w.k",
	               Cut(0, "k", "INTEGER", by_key), "reaggregate", false, "count(DISTINCT) of the cut table's column");
	// GROUP BY ALL does not group by a constant: an empty input still answers one row.
	ExpectCombined(system, internal, "SELECT 'all' AS a, count(*) AS c, sum(v) AS s FROM big WHERE k < 0 GROUP BY ALL",
	               by_d, "reaggregate", false, "GROUP BY ALL over a constant, on no row");
	ExpectRefused(system, Spec("SELECT k, d FROM (SELECT * FROM big ORDER BY d LIMIT 3) s", 3, {by_d}), "sql",
	              "a nested LIMIT");
	ExpectRefused(system, Spec("WITH x AS (SELECT * FROM w) SELECT count(*) FROM big", 3, {by_d}), "sql",
	              "an unused CTE");

	// A cut naming the columns the statement reads selects only those, so a column the caller may not
	// read is not read; without them the subquery selects every column, and is refused.
	auto read_two = "SELECT k % 5 AS g, sum(v) AS s FROM big GROUP BY k % 5";
	auto two_columns = Cut(0, "d", "DATE", {{nullptr, "2020-04-01", true}, {"2020-04-01", "2020-09-15", false}, {"2020-09-15", nullptr, false}});
	two_columns.object["columns"] = qod::JsonArray({qod::JsonString("k"), qod::JsonString("v")});
	auto narrow = Write(system, Spec(read_two, 3, {two_columns}));
	auto wide = Write(system, Spec(read_two, 3, {by_d}));
	Expect(narrow.error.empty() && wide.error.empty(), "both are written: " + narrow.error + wide.error);
	MintSpec deny_x;
	deny_x.principal_id = "u-bob";
	deny_x.exp = now_ms + 60000;
	deny_x.column_policies.push_back(qod::ColumnPolicy {"cp-x", "memory", "main", "big", "x", "deny", ""});
	duckdb::Connection bob(db);
	TagAsQuackSession(bob);
	for (auto &fragment : narrow.fragments) {
		ExpectOk(bob, Prelude(MintWith(deny_x)), "bob's prelude");
		ExpectOk(bob, fragment, "a fragment reading only the statement's columns: " + fragment);
	}
	if (!wide.fragments.empty()) {
		ExpectOk(bob, Prelude(MintWith(deny_x)), "bob's prelude");
		Expect(!Run(bob, wide.fragments[0]).error.empty(), "a fragment selecting every column reads the denied one");
	}

	// A cut whose statement reads none of its columns (count(*)) selects the cut column alone, never
	// every column.
	auto counted = "SELECT count(*) AS c FROM big";
	auto no_columns = Cut(0, "d", "DATE", {{nullptr, "2020-04-01", true}, {"2020-04-01", "2020-09-15", false}, {"2020-09-15", nullptr, false}});
	no_columns.object["columns"] = qod::JsonArray({});
	auto none_read = Write(system, Spec(counted, 3, {no_columns}));
	Expect(none_read.error.empty(), "count(*) is written: " + none_read.error);
	for (auto &fragment : none_read.fragments) {
		Expect(fragment.find("(SELECT d FROM big WHERE") != std::string::npos, "the cut column alone: " + fragment);
		ExpectOk(bob, Prelude(MintWith(deny_x)), "bob's prelude");
		ExpectOk(bob, fragment, "a fragment reading no column of the statement's: " + fragment);
	}
	ExpectSameRows(internal, "SELECT sum(c) FROM (" + UnionAll(none_read.fragments) + ")", counted,
	               "the counts add up");

	// A statement that reads a reference by its layout is refused: narrowed, `#4` would name another
	// column and EXCLUDE one that is no longer there.
	ExpectRefused(system, Spec("SELECT #4 AS p FROM big JOIN u ON big.k = u.k", 3, {two_columns}), "sql",
	              "a positional reference");
	ExpectRefused(system, Spec("SELECT * EXCLUDE (x) FROM big", 3, {two_columns}), "sql", "a * EXCLUDE");
	ExpectRefused(system, Spec("SELECT * RENAME (x AS y) FROM big", 3, {two_columns}), "sql", "a * RENAME");

	// ---- the writer is the manager's: refused to anyone else
	duckdb::Connection root(db);
	TagAsQuackSession(root);
	ExpectOk(root, Prelude(HandleFor("root", true)), "a superuser's prelude");
	Expect(Run(root, "FROM system.main.qod_split_write('{}')").error.find("QoD: function qod_split_write is internal") !=
	           std::string::npos,
	       "a superuser is refused");
	ExpectOk(alice, Prelude(HandleFor("u-alice")), "a user's prelude");
	// On a real quack connection the parse screen refuses it first (it is classed superuser); these
	// connections run no screen, so the bind's own refusal answers.
	auto user_error = Run(alice, "FROM system.main.qod_split_write('{}')").error;
	Expect(user_error.find("QoD: function qod_split_write is internal") != std::string::npos,
	       "a user is refused: " + user_error);
	Expect(Run(internal, "FROM system.main.qod_split_write('{}')").error.find("QoD: function qod_split_write is internal") !=
	           std::string::npos,
	       "a connection that is no quack session is refused");

	// ---- plan E: a run's partial tables, loads, cap and combine
	ExpectOk(internal, "ATTACH ':memory:' AS __qod_split", "the internal catalog");
	std::string run = "0123456789abcdef0123456789abcdef";
	auto grouped = "SELECT k % 7 AS g, sum(v) AS s, count(*) AS c, avg(x) AS ax, max(d) AS mx FROM big GROUP BY k % 7";
	auto ran = Write(system, RunSpec(internal, grouped, by_d, "reaggregate", run, 1000));
	ExpectRun(system, internal, ran, run, grouped, false, "false", "a re-aggregate under the cap");
	ran = Write(system, RunSpec(internal, grouped, by_d, "reaggregate", run, 2));
	if (ran.error.empty()) {
		for (auto &fragment : ran.fragments) {
			Expect(fragment.find("LIMIT 3") != std::string::npos, "a capped fragment: " + fragment);
		}
		for (size_t f = 0; f < ran.fragments.size(); f++) {
			ExpectOk(system, ran.create[f], "over the cap: create");
			ExpectOk(system, "INSERT INTO __qod_split.main.p_" + run + "_" + std::to_string(f) + " " + ran.fragments[f],
			         "over the cap: load");
		}
		auto checked = Run(system, ran.over);
		Expect(checked.rows.size() == 1 && checked.rows[0][0] == "true", "seven groups pass a cap of 2");
		for (auto &drop : ran.drop) {
			ExpectOk(system, drop, "over the cap: drop");
		}
	} else {
		Expect(false, "a capped re-aggregate is written: " + ran.error);
	}
	auto top = "SELECT k, d, v FROM big ORDER BY v DESC, k LIMIT 7 OFFSET 2";
	ran = Write(system, RunSpec(internal, top, by_d, "concatenate", run, 1000));
	ExpectRun(system, internal, ran, run, top, true, "false", "a concatenate of rows with ORDER BY and LIMIT");
	// A cap below the fragments' own constant LIMIT (the statement's limit plus its offset, 9) replaces it:
	// each fragment holds cap + 1 rows, so the cap check reads true and the run would go to one node.
	ran = Write(system, RunSpec(internal, top, by_d, "concatenate", run, 5));
	if (ran.error.empty()) {
		for (auto &fragment : ran.fragments) {
			Expect(fragment.find("LIMIT 6") != std::string::npos && fragment.find("LIMIT 9") == std::string::npos,
			       "a cap under the LIMIT replaces it: " + fragment);
		}
		for (size_t f = 0; f < ran.fragments.size(); f++) {
			ExpectOk(system, ran.create[f], "a replaced LIMIT: create");
			ExpectOk(system, "INSERT INTO __qod_split.main.p_" + run + "_" + std::to_string(f) + " " + ran.fragments[f],
			         "a replaced LIMIT: load");
		}
		auto checked = Run(system, ran.over);
		Expect(checked.rows.size() == 1 && checked.rows[0][0] == "true", "more than 5 rows pass a cap of 5");
		for (auto &drop : ran.drop) {
			ExpectOk(system, drop, "a replaced LIMIT: drop");
		}
	} else {
		Expect(false, "a concatenate under a smaller cap is written: " + ran.error);
	}
	auto rows = "SELECT k, v FROM big WHERE v > 20";
	ran = Write(system, RunSpec(internal, rows, by_d, "concatenate", run, 1000000));
	ExpectRun(system, internal, ran, run, rows, false, "false", "a concatenate of plain rows is capped");
	auto by_day = "SELECT d, count(*) AS c, sum(v) AS s FROM big GROUP BY d";
	ran = Write(system, RunSpec(internal, by_day, by_d, "concatenate", run, 2));
	ExpectRun(system, internal, ran, run, by_day, false, "", "groups disjoint on the cut column are never capped");
	auto same_name = "SELECT k % 7 AS k, count(*) AS c FROM big GROUP BY k % 7";
	ran = Write(system, RunSpec(internal, same_name, by_d, "reaggregate", run, 0));
	ExpectRun(system, internal, ran, run, same_name, false, "", "no cap asked");
	ran = Write(system, RunSpec(internal,
	                            "SELECT k % 7 AS g, count(*) AS c FROM big GROUP BY k % 7 HAVING count(*) > "
	                            "(SELECT count(*) FROM u)",
	                            by_d, "reaggregate", run, 0));
	Expect(!ran.error.empty() && ran.combine.empty(), "a combine that would read another table is never answered");
	ran = Write(system, RunSpec(internal,
	                            "SELECT k % 7 AS g, sum(v) + length(current_setting('threads')::VARCHAR) AS s FROM big "
	                            "GROUP BY k % 7",
	                            by_d, "reaggregate", run, 0));
	Expect(ran.combine.empty() &&
	           ran.error.find("qod_split_write: combine: the run combine calls a function only a superuser may call") !=
	               std::string::npos,
	       "a combine that would call a superuser-class function as the system principal is never answered: " +
	           ran.error);
	// The system principal's session is not the caller's: a run combine that reads it is never answered.
	// Each is written as a call, which ReachedNames reports (a bare current_user parses as a column: below).
	for (auto call : {"current_database()", "current_schema()", "getvariable('qod')", "current_user()"}) {
		ran = Write(system, RunSpec(internal,
		                            std::string("SELECT k % 7 AS g, count(*)::VARCHAR || ") + call +
		                                " AS c FROM big GROUP BY k % 7",
		                            by_d, "reaggregate", run, 0));
		Expect(ran.combine.empty() && ran.error.find("combine: the run combine reads the session") != std::string::npos,
		       std::string("a run combine calling ") + call + " is refused: " + ran.error);
	}
	// A bare value function (current_user, session_user, user, current_role, ...) parses as a column and
	// binds to the function only at bind time: plan D's re-aggregate refuses it first, as a column neither
	// grouped nor aggregated, so it never reaches a run combine either.
	ran = Write(system, RunSpec(internal,
	                            "SELECT k % 7 AS g, count(*)::VARCHAR || current_user AS c FROM big GROUP BY k % 7",
	                            by_d, "reaggregate", run, 0));
	Expect(ran.combine.empty() && ran.error.find("qod_split_write: combine: ") != std::string::npos &&
	           ran.error.find("is neither grouped nor aggregated") != std::string::npos,
	       "a bare current_user is refused as a column: " + ran.error);
	// A collation is not in a type's name: a partial column of a collated type would regroup without it (more
	// groups than the 2 one node answers), so the run is refused, whether the collated key is a result column
	// or only a partial's group column. A type compare with == would pass both (it ignores collations).
	ExpectOk(internal,
	         "CREATE TABLE labels AS SELECT range::INTEGER AS k, DATE '2020-01-01' + (range % 400)::INTEGER AS d, "
	         "(['abc', 'ABC', 'Abc', 'xyz'])[range % 4 + 1] AS label FROM range(4000)",
	         "table labels");
	auto one_node = Run(internal, "SELECT count(*) FROM (SELECT count(*) FROM labels GROUP BY label COLLATE nocase)");
	Expect(one_node.rows.size() == 1 && one_node.rows[0][0] == "2", "one node groups the labels under nocase in 2");
	for (auto collated : {"SELECT count(*) AS c FROM labels GROUP BY label COLLATE nocase",
	                      "SELECT label COLLATE nocase AS l, count(*) AS c FROM labels GROUP BY label COLLATE nocase"}) {
		ran = Write(system, RunSpec(internal, collated, by_d, "reaggregate", run, 0));
		Expect(ran.combine.empty() && ran.create.empty() && ran.error.find("qod_split_write: schema: column ") != std::string::npos &&
		           ran.error.find("'s type does not survive its name (a collation)") != std::string::npos,
		       std::string("a collated partial column is refused under schema (") + collated + "): " + ran.error);
	}
	// Two result columns of one name: answered with the names one node gives, or refused.
	auto twice = "SELECT k, k FROM big WHERE v > 20";
	ran = Write(system, RunSpec(internal, twice, by_d, "concatenate", run, 0));
	if (ran.error.empty()) {
		ExpectRun(system, internal, ran, run, twice, false, "", "two columns of one name");
	} else {
		Expect(ran.combine.empty(), "two columns of one name are refused whole: " + ran.error);
	}
	ExpectRefused(system, RunSpec(internal, grouped, by_d, "reaggregate", "0123", 0), "run: not 32 lowercase hex digits",
	              "a short run id");
	ExpectRefused(system, RunSpec(internal, grouped, by_d, "reaggregate", "0123456789ABCDEF0123456789ABCDEF", 0),
	              "run: not 32 lowercase hex digits", "an upper-case run id");
	ExpectRefused(system, RunSpec(internal, grouped, by_d, "", run, 0), "run: needs a combine", "a run with no combine");
	ran = Write(system, RunSpec(internal, grouped, by_d, "reaggregate", "", 5));
	Expect(ran.fragments.empty() && ran.error.find("qod_split_write: cap: needs a run") != std::string::npos,
	       "a cap with no run is refused and answers no fragments: " + ran.error);
	ExpectRefused(system, RunSpec(internal, grouped, by_d, "reaggregate", run, -1), "cap: from 1 to 1000000000000",
	              "a negative cap");
	ExpectRefused(system, RunSpec(internal, grouped, by_d, "reaggregate", run, 1000000000001),
	              "cap: from 1 to 1000000000000", "a cap past the limit");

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
	ExpectRefused(system, "{\"v\":3}", "v", "another version");
	ExpectRefused(system, "{\"v\":1}", "v: not 2", "a plan D spec");

	if (failures == 0) {
		std::cout << "split_write_engine: all passed" << std::endl;
		return 0;
	}
	std::cerr << failures << " failure(s)" << std::endl;
	return 1;
}
