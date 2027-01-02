// Engine test: an interrupt stops a statement that follows a COMMIT in one request, as it stops any other.
// DuckDB ignores interrupts from a COMMIT to the end of the request that holds it
// (ClientContext::SuppressInterrupts), so a kill or a time limit left the rest running on the node.

#include "duckdb.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "node_hooks.hpp"
#include "test_handles.hpp"

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <string>
#include <thread>

namespace {

int failures = 0;

void Expect(bool ok, const std::string &what) {
	if (!ok) {
		std::cerr << "FAIL: " << what << std::endl;
		failures++;
	}
}

struct FakeQuackSession : public duckdb::ClientContextState {};

constexpr int64_t kNow = 1761200000000;
const std::string kLong = "SELECT count(*) FROM range(100000000000000) t(i) WHERE hash(i) = 1";

//! While `armed`, interrupts the connection inside a commit, before the node's own state hears of it.
struct InterruptInCommit : public duckdb::ClientContextState {
	static bool armed;
	void TransactionCommit(duckdb::MetaTransaction &, duckdb::ClientContext &context) override {
		if (armed) {
			context.Interrupt();
		}
	}
};
bool InterruptInCommit::armed = false;

//! DuckDB calls a connection's states in the order of a hash map, which each standard library makes in its own
//! way: several, set before the node's and after it, so one comes first on every platform.
void AddInterruptsInCommit(duckdb::Connection &con, const std::string &when) {
	for (int i = 0; i < 8; i++) {
		con.context->registered_state->Insert("test_" + when + std::to_string(i),
		                                      duckdb::make_shared_ptr<InterruptInCommit>());
	}
}

struct Node {
	duckdb::DuckDB db {nullptr};
	std::shared_ptr<qod::NodeAuthz> authz =
	    std::make_shared<qod::NodeAuthz>(qod_test::kNode, qod_test::kKey, [] { return kNow; });
	Node() {
		qod::RegisterNodeAuthz(*db.instance, authz, [](const qod::DecideCall &) {
			qod::DecideResult allowed;
			allowed.status = qod::DecideResult::Status::Allow;
			allowed.has_verdict = true;
			allowed.verdict.expires_at = kNow + 60000;
			return allowed;
		});
	}
};

//! A client connection of quack's whose principal `prelude` installed.
std::unique_ptr<duckdb::Connection> Client(Node &node) {
	auto con = std::make_unique<duckdb::Connection>(node.db);
	AddInterruptsInCommit(*con, "before");
	con->context->registered_state->Insert(qod::kQuackSessionKey, duckdb::make_shared_ptr<FakeQuackSession>());
	qod_test::MintSpec spec;
	spec.principal_id = "tina";
	spec.exp = kNow + 60000;
	auto prelude = con->Query(qod_test::Prelude(qod_test::MintWith(spec)));
	Expect(!prelude->HasError(), "prelude: " + (prelude->HasError() ? prelude->GetError() : std::string()));
	AddInterruptsInCommit(*con, "after");
	return con;
}

//! Runs `sql`, interrupted once after half a second when `interrupt`, and returns its error. One that is
//! still running ten seconds later ends the test: nothing can stop it.
std::string ErrorOf(duckdb::Connection &con, const std::string &sql, bool interrupt) {
	std::atomic<bool> done {false};
	std::thread watch([&] {
		for (int tick = 0; tick < 105 && !done; tick++) {
			if (interrupt && tick == 5) {
				con.Interrupt();
			}
			std::this_thread::sleep_for(std::chrono::milliseconds(100));
		}
		if (!done) {
			std::cerr << "FAIL: still running after an interrupt: " << sql << std::endl;
			std::_Exit(1);
		}
	});
	auto result = con.Query(sql);
	done = true;
	watch.join();
	return result->HasError() ? result->GetError() : std::string();
}

bool Interrupted(const std::string &error) {
	return error.find("Interrupted") != std::string::npos;
}

} // namespace

int main() {
	Node node;
	auto con = Client(node);
	Expect(!con->Query("CREATE TABLE t (i INTEGER)")->HasError(), "create");

	for (const std::string &batch :
	     {kLong, "SELECT 1; " + kLong, "BEGIN; ROLLBACK; " + kLong, "BEGIN; COMMIT; " + kLong,
	      "BEGIN; INSERT INTO t VALUES (1); COMMIT; SELECT 1; " + kLong, "BEGIN; COMMIT; BEGIN; COMMIT; " + kLong}) {
		auto error = ErrorOf(*con, batch, true);
		Expect(Interrupted(error), "interrupted: " + batch + " answered: " + error);
		Expect(!con->Query("SELECT 1")->HasError(), "the connection goes on after: " + batch);
	}
	// A COMMIT sent alone in an open transaction, then the statement of the next request.
	Expect(!con->Query("BEGIN")->HasError(), "begin");
	auto led = ErrorOf(*con, "COMMIT; " + kLong, true);
	Expect(Interrupted(led), "interrupted: a request led by COMMIT answered: " + led);

	// One that lands inside the COMMIT stops what follows it, and the COMMIT stands.
	Expect(!con->Query("CREATE TABLE kept (i INTEGER)")->HasError(), "create kept");
	Expect(!con->Query("BEGIN; INSERT INTO kept VALUES (1)")->HasError(), "insert");
	InterruptInCommit::armed = true;
	auto inside = ErrorOf(*con, "COMMIT; " + kLong, false);
	InterruptInCommit::armed = false;
	Expect(Interrupted(inside), "an interrupt inside the COMMIT answered: " + inside);
	auto kept = con->Query("SELECT count(*) FROM kept");
	Expect(!kept->HasError() && kept->FetchRaw()->GetValue(0, 0).ToString() == "1", "the COMMIT stands");

	// Inside a COMMIT, or a commit of a statement's own, that ends its request: the next request is not stopped.
	for (const std::string &last : {"COMMIT", "INSERT INTO kept VALUES (4)"}) {
		if (last == "COMMIT") {
			Expect(!con->Query("BEGIN; INSERT INTO kept VALUES (4)")->HasError(), "insert before a lone COMMIT");
		}
		InterruptInCommit::armed = true;
		auto own = con->Query(last);
		InterruptInCommit::armed = false;
		Expect(last != "COMMIT" || !own->HasError(),
		       "a lone COMMIT that committed answered: " + (own->HasError() ? own->GetError() : ""));
		auto next = con->Query("SELECT count(*) FROM range(3000000) t(i) WHERE hash(i) = 1");
		Expect(!next->HasError(), "the request after " + last + " answered: " + (next->HasError() ? next->GetError() : ""));
		Expect(Interrupted(ErrorOf(*con, kLong, true)), "a later request still stops, after: " + last);
	}

	// Nobody interrupts: the request runs whole, and a statement that commits by itself changes nothing.
	Expect(ErrorOf(*con, "BEGIN; INSERT INTO kept VALUES (2); COMMIT; SELECT count(*) FROM kept", false).empty(),
	       "a request nobody interrupts");
	Expect(ErrorOf(*con, "INSERT INTO kept VALUES (3); SELECT count(*) FROM kept", false).empty(), "autocommit");

	if (failures == 0) {
		std::cout << "interrupt_after_commit_test: all passed" << std::endl;
	}
	return failures == 0 ? 0 : 1;
}
