// Engine tests for plan E's internal catalog on a real DuckDB instance: `__qod_split`, where the manager
// loads a distributed query's partials, is named by the system principal's statements only. Every other
// principal, superusers included, is refused any statement that reads, writes, creates, drops, attaches
// or detaches in it, before any verdict is reused or asked for; other catalogs are untouched. A
// connection stands in for a quack client connection by carrying quack's session tag. Built with
// -DQOD_NODE_TESTS=ON, run by CTest.

#include "authz.hpp"
#include "decide_client.hpp"
#include "duckdb.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "node_hooks.hpp"
#include "test_handles.hpp"

#include <iostream>
#include <memory>
#include <string>

namespace {

using qod_test::kKey;
using qod_test::kNode;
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

//! Runs sql on con; expects success, or (needle non-empty) an error mentioning needle.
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

std::string FirstValue(duckdb::Connection &con, const std::string &sql) {
	auto result = con.Query(sql);
	if (result->HasError()) {
		return "error: " + result->GetError();
	}
	auto chunk = result->FetchRaw();
	return chunk && chunk->size() > 0 ? chunk->GetValue(0, 0).ToString() : "no row";
}

struct FakeQuackSession : public duckdb::ClientContextState {};

void TagAsQuackSession(duckdb::Connection &con) {
	con.context->registered_state->Insert(qod::kQuackSessionKey, duckdb::make_shared_ptr<FakeQuackSession>());
}

int64_t now_ms = 1761200000000;
int decide_calls = 0;

qod::DecideResult AllowAll(const qod::DecideCall &call) {
	decide_calls++;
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

const std::string kInternal = "QoD: catalog __qod_split is internal";

} // namespace

int main() {
	{
		duckdb::DuckDB db(nullptr);
		auto authz = std::make_shared<qod::NodeAuthz>(kNode, kKey, [] { return now_ms; });
		qod::RegisterNodeAuthz(*db.instance, authz, AllowAll);

		// What qod-node's start does (main.cpp), then a partial table and a table of the tenant's.
		duckdb::Connection internal(db);
		ExpectQuery(internal, std::string("ATTACH ':memory:' AS ") + qod::kSplitCatalog, "", "attach the catalog");
		ExpectQuery(internal, "CREATE TABLE __qod_split.main.p_run_0 (col0 BIGINT)", "", "a partial table");
		ExpectQuery(internal, "INSERT INTO __qod_split.main.p_run_0 VALUES (7)", "", "its row");
		ExpectQuery(internal, "CREATE TABLE memory.main.t AS SELECT 1 AS v", "", "a table of the tenant's");

		// ---- the manager (the system principal): it creates, loads, reads and drops the partials
		duckdb::Connection manager(db);
		TagAsQuackSession(manager);
		ExpectQuery(manager, Prelude(HandleFor("system", false, true)), "", "the system installs");
		ExpectQuery(manager, "CREATE TABLE __qod_split.main.p_run_1 (col0 BIGINT)", "", "the system creates one");
		ExpectQuery(manager, "INSERT INTO __qod_split.main.p_run_1 VALUES (8)", "", "and loads it");
		Expect(FirstValue(manager, "SELECT sum(col0) FROM (SELECT col0 FROM __qod_split.main.p_run_0 UNION ALL "
		                           "SELECT col0 FROM __qod_split.main.p_run_1)") == "15",
		       "the system reads the partials");
		ExpectQuery(manager, "DROP TABLE __qod_split.main.p_run_1", "", "and drops one");

		// ---- a superuser: refused everything there, before any verdict
		duckdb::Connection root(db);
		TagAsQuackSession(root);
		ExpectQuery(root, Prelude(HandleFor("u-root", true)), "", "a superuser installs");
		for (auto sql : {"SELECT * FROM __qod_split.main.p_run_0", "SELECT count(*) FROM __qod_split.main.p_run_0",
		                 "INSERT INTO __qod_split.main.p_run_0 VALUES (1)", "DELETE FROM __qod_split.main.p_run_0",
		                 "CREATE TABLE __qod_split.main.x (v INTEGER)", "DROP TABLE __qod_split.main.p_run_0",
		                 "DETACH __qod_split",
		                 "ATTACH OR REPLACE ':memory:' AS __qod_split",
		                 "SELECT * FROM memory.main.t WHERE v IN (SELECT col0 FROM __qod_split.main.p_run_0)"}) {
			ExpectQuery(root, sql, kInternal, std::string("a superuser: ") + sql);
		}
		// A view's body is not part of the plan of its CREATE (DuckDB binds the query only to name the
		// columns): the creation names no internal object, and every read through it expands the body.
		ExpectQuery(root, "CREATE VIEW memory.main.w AS SELECT * FROM __qod_split.main.p_run_0", "",
		            "a view is created, its body not walked");
		ExpectQuery(root, "SELECT * FROM memory.main.w", kInternal, "but a read through it is refused");
		ExpectQuery(root, "USE __qod_split.main", "", "a USE names no object");
		ExpectQuery(root, "SELECT * FROM p_run_0", kInternal, "nor does it open the catalog's tables");
		ExpectQuery(root, "USE memory.main", "", "back to memory");
		Expect(FirstValue(root, "SELECT v FROM memory.main.t") == "1", "a superuser reads another catalog");

		// ---- an ordinary principal: refused without asking for a verdict
		duckdb::Connection alice(db);
		TagAsQuackSession(alice);
		ExpectQuery(alice, Prelude(HandleFor("u-alice")), "", "alice installs");
		auto before = decide_calls;
		ExpectQuery(alice, "SELECT * FROM __qod_split.main.p_run_0", kInternal, "an ordinary principal's read");
		Expect(decide_calls == before, "refused without asking for a verdict");
		Expect(FirstValue(alice, "SELECT v FROM memory.main.t") == "1", "her read of another catalog");

		Expect(FirstValue(internal, "SELECT count(*) FROM __qod_split.main.p_run_0") == "1", "nothing landed");
		Expect(FirstValue(internal, "SELECT count(*) FROM duckdb_databases() WHERE database_name = '__qod_split'") ==
		           "1",
		       "the catalog is still attached");
	}
	if (failures == 0) {
		std::cout << "internal_catalog_engine_test: all passed" << std::endl;
	}
	return failures == 0 ? 0 : 1;
}
