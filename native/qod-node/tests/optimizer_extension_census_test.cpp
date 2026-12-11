// The optimizer extensions each extension a node may load registers (the census of rule G's minor M6.3). A task's
// report describes its plan after DuckDB's optimizers and every registered optimizer extension ran, while the facts
// plan under FactsOptimizerHandling's allowlist: an extension whose optimizer rewrites a plan would make a task's
// operators differ from the facts' for a reason no term or count explains. The test loads, one after the other, every
// extension of init-extensions.txt (which holds the node's own list: httpfs, ducklake, postgres_scanner, iceberg, avro,
// aws, json, parquet, icu, and the optional ones) that is installed here, never installing one (no network), and prints
// one line per extension: the optimizer extensions registered after its load, or that it is not installed here. It
// fails only when an installed extension does not load.

#include "duckdb.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/extension_callback_manager.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"

#include <iostream>
#include <set>
#include <string>
#include <vector>

namespace {

int failures = 0;

void Fail(const std::string &what) {
	std::cerr << "FAIL: " << what << std::endl;
	failures++;
}

//! The optimizer extensions registered in `con`'s database, and how many of them run before DuckDB's optimizers.
std::pair<size_t, size_t> OptimizerExtensions(duckdb::Connection &con) {
	size_t count = 0;
	size_t before = 0;
	for (auto &extension : duckdb::ExtensionCallbackManager::Get(*con.context).OptimizerExtensions()) {
		count++;
		before += extension.pre_optimize_function ? 1 : 0;
	}
	return {count, before};
}

} // namespace

int main() {
	// The names of init-extensions.txt, the extensions a node's initSql may load (a superuser's init SQL may load
	// others; these are the ones a node is shipped to load).
	const std::vector<std::string> names = {"httpfs",        "ducklake", "postgres_scanner",
	                                        "iceberg",       "avro",     "aws",
	                                        "json",          "parquet",  "icu",
	                                        "azure",         "delta",    "encodings",
	                                        "excel",         "fts",      "inet",
	                                        "mysql_scanner", "spatial",  "sqlite_scanner",
	                                        "tpcds",         "tpch",     "vss"};
	duckdb::DBConfig config;
	config.SetOptionByName("autoinstall_known_extensions", duckdb::Value::BOOLEAN(false));
	config.SetOptionByName("autoload_known_extensions", duckdb::Value::BOOLEAN(false));
	duckdb::DuckDB db(nullptr, &config);
	duckdb::Connection con(db);
	std::set<std::string> installed;
	auto listed = con.Query("SELECT extension_name FROM duckdb_extensions() WHERE installed");
	if (listed->HasError()) {
		Fail("duckdb_extensions(): " + listed->GetError());
		return 1;
	}
	for (auto &row : *listed) {
		installed.insert(row.GetValue<std::string>(0));
	}
	auto baseline = OptimizerExtensions(con);
	std::cout << "census: before any load, " << baseline.first << " optimizer extension(s)" << std::endl;
	std::vector<std::string> missing;
	for (auto &name : names) {
		if (!installed.count(name)) {
			missing.push_back(name);
			std::cout << "census: " << name << " not installed here" << std::endl;
			continue;
		}
		auto loaded = con.Query("LOAD " + name);
		if (loaded->HasError()) {
			Fail("LOAD " + name + ": " + loaded->GetError());
			continue;
		}
		auto counted = OptimizerExtensions(con);
		std::cout << "census: after LOAD " << name << ", " << counted.first << " optimizer extension(s), "
		          << counted.second << " running before DuckDB's optimizers" << std::endl;
	}
	std::cout << "census: not installed:";
	for (auto &name : missing) {
		std::cout << " " << name;
	}
	std::cout << std::endl;
	if (failures > 0) {
		std::cerr << failures << " failure(s)" << std::endl;
		return 1;
	}
	return 0;
}
