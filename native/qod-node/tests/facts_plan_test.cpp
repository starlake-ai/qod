// Tests for the re-plan of a facts call (facts_plan.hpp): the optimizer allowlist is pinned against every
// member of DuckDB's OptimizerType, and the plan it gives keeps what any data allows (no statistics folding,
// no late materialization, no IN list turned into a join) while doing the rewrites the planner relies on
// (pushdown, join order, decorrelation, TopN). Built with -DQOD_NODE_TESTS=ON, run by CTest.

#include "facts_plan.hpp"
#include "duckdb.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/operator/logical_get.hpp"

#include <functional>
#include <iostream>
#include <set>
#include <string>

namespace {

int failures = 0;

void Expect(bool condition, const std::string &what) {
	if (!condition) {
		std::cerr << "FAIL: " << what << std::endl;
		failures++;
	}
}

//! PlanForFacts(sql) inside a transaction of `con`, then `check` on it; a throw is a failure.
void WithFacts(duckdb::Connection &con, const std::string &sql, const std::function<void(qod::FactsPlan &)> &check) {
	try {
		con.context->RunFunctionInTransaction([&] {
			auto facts = qod::PlanForFacts(*con.context, sql);
			check(facts);
		});
	} catch (std::exception &error) {
		std::cerr << "FAIL: " << sql << " threw: " << error.what() << std::endl;
		failures++;
	}
}

void ExpectRefusal(duckdb::Connection &con, const std::string &sql, const std::string &refusal) {
	WithFacts(con, sql, [&](qod::FactsPlan &facts) {
		Expect(facts.refusal == refusal, sql + ": refusal \"" + facts.refusal + "\", expected \"" + refusal + "\"");
		Expect(!facts.plan, sql + ": a refused statement has no plan");
	});
}

int Count(duckdb::LogicalOperator &op, duckdb::LogicalOperatorType type) {
	int count = op.type == type ? 1 : 0;
	for (auto &child : op.children) {
		count += Count(*child, type);
	}
	return count;
}

duckdb::LogicalGet *FirstGet(duckdb::LogicalOperator &op) {
	if (op.type == duckdb::LogicalOperatorType::LOGICAL_GET) {
		return &op.Cast<duckdb::LogicalGet>();
	}
	for (auto &child : op.children) {
		if (auto get = FirstGet(*child)) {
			return get;
		}
	}
	return nullptr;
}

void NamesIn(const duckdb::Expression &expr, std::set<std::string> &out) {
	if (expr.GetExpressionClass() == duckdb::ExpressionClass::BOUND_FUNCTION) {
		out.insert(expr.Cast<duckdb::BoundFunctionExpression>().Function().GetName().GetIdentifierName());
	}
	duckdb::ExpressionIterator::EnumerateChildren(expr, [&](const duckdb::Expression &child) { NamesIn(child, out); });
}

//! Every scalar function name the plan's expressions call.
std::set<std::string> FunctionNames(duckdb::LogicalOperator &op) {
	std::set<std::string> out;
	duckdb::LogicalOperatorVisitor::EnumerateExpressions(
	    op, [&](duckdb::unique_ptr<duckdb::Expression> *expr) { NamesIn(**expr, out); });
	for (auto &child : op.children) {
		for (auto &name : FunctionNames(*child)) {
			out.insert(name);
		}
	}
	return out;
}

//! Every member of OptimizerType is classified, and the allowlist is exactly the one the design fixed.
void CheckOptimizerClassification() {
	std::set<std::string> included;
	for (int i = 0; i < 256; i++) {
		auto type = static_cast<duckdb::OptimizerType>(i);
		std::string name;
		try {
			name = duckdb::EnumUtil::ToString(type);
		} catch (std::exception &) {
			continue;
		}
		auto handling = qod::FactsOptimizerHandling(type);
		Expect(handling != qod::FactsOptimizer::UNKNOWN, "OptimizerType " + name + " is classified for plan facts");
		if (handling == qod::FactsOptimizer::INCLUDED) {
			included.insert(name);
		}
	}
	std::set<std::string> expected {"EXPRESSION_REWRITER",       "CTE_INLINING",   "FILTER_PULLUP",
	                                "FILTER_PUSHDOWN",           "CTE_FILTER_PUSHER", "DELIMINATOR",
	                                "EMPTY_RESULT_PULLUP",       "OUTER_JOIN_SIMPLIFICATION", "JOIN_ORDER",
	                                "UNUSED_COLUMNS",            "DUPLICATE_GROUPS", "BUILD_SIDE_PROBE_SIDE",
	                                "LIMIT_PUSHDOWN",            "TOP_N"};
	Expect(included == expected, "the plan facts optimizer allowlist");
}

} // namespace

int main() {
	CheckOptimizerClassification();

	duckdb::DuckDB db(nullptr);
	duckdb::Connection con(db);
	auto create_t =
	    con.Query("CREATE TABLE t AS SELECT range::INTEGER AS k, (range % 7)::INTEGER AS g, range * 0.5 AS v FROM range(100)");
	Expect(!create_t->HasError(), "setup: CREATE TABLE t: " + create_t->GetError());
	auto create_u = con.Query("CREATE TABLE u AS SELECT range::INTEGER AS k, (range % 7)::INTEGER AS w FROM range(50)");
	Expect(!create_u->HasError(), "setup: CREATE TABLE u: " + create_u->GetError());

	// ---- what any data allows: no statistics propagation, no late materialization, no IN join
	WithFacts(con, "SELECT k FROM t WHERE k > 1000", [&](qod::FactsPlan &facts) {
		Expect(facts.refusal.empty() && facts.plan, "a filter the statistics rule out is planned");
		if (facts.plan) {
			Expect(Count(*facts.plan, duckdb::LogicalOperatorType::LOGICAL_EMPTY_RESULT) == 0,
			       "statistics do not fold a filter to an empty result");
			Expect(Count(*facts.plan, duckdb::LogicalOperatorType::LOGICAL_GET) == 1, "one scan");
		}
	});
	WithFacts(con, "SELECT k, v FROM t ORDER BY v DESC LIMIT 5", [&](qod::FactsPlan &facts) {
		Expect(facts.plan && Count(*facts.plan, duckdb::LogicalOperatorType::LOGICAL_TOP_N) == 1, "ORDER BY LIMIT is a TopN");
		Expect(facts.plan && Count(*facts.plan, duckdb::LogicalOperatorType::LOGICAL_GET) == 1,
		       "no late materialization: the TopN reads one scan");
	});
	WithFacts(con, "SELECT (k % 10)::VARCHAR IN ('1', '2', '3', '4', '5', '6', '7') AS hit FROM t",
	          [&](qod::FactsPlan &facts) {
		          Expect(facts.plan && Count(*facts.plan, duckdb::LogicalOperatorType::LOGICAL_CHUNK_GET) == 0,
		                 "a long IN list is no chunk scan");
		          Expect(facts.plan && Count(*facts.plan, duckdb::LogicalOperatorType::LOGICAL_COMPARISON_JOIN) == 0,
		                 "a long IN list is no join");
	          });
	WithFacts(con, "SELECT DISTINCT g::VARCHAR AS s FROM t ORDER BY 1", [&](qod::FactsPlan &facts) {
		bool compressed = false;
		if (facts.plan) {
			for (auto &name : FunctionNames(*facts.plan)) {
				compressed = compressed || name.rfind("__internal_compress", 0) == 0;
			}
		}
		Expect(facts.plan && !compressed, "no compressed materialization");
	});

	// ---- the rewrites the planner relies on
	WithFacts(con, "SELECT k FROM t WHERE k < 10", [&](qod::FactsPlan &facts) {
		auto get = facts.plan ? FirstGet(*facts.plan) : nullptr;
		Expect(get && get->table_filters.HasFilters(), "a filter on a column is pushed into its scan");
	});
	WithFacts(con, "SELECT count(*) AS c FROM t, u WHERE t.k = u.k", [&](qod::FactsPlan &facts) {
		Expect(facts.plan && Count(*facts.plan, duckdb::LogicalOperatorType::LOGICAL_COMPARISON_JOIN) == 1,
		       "a comma join with an equality is a comparison join");
		Expect(facts.plan && Count(*facts.plan, duckdb::LogicalOperatorType::LOGICAL_CROSS_PRODUCT) == 0,
		       "no cross product left");
	});
	WithFacts(con, "SELECT k FROM t WHERE v > (SELECT avg(w) FROM u WHERE u.k = t.k)", [&](qod::FactsPlan &facts) {
		Expect(facts.plan && Count(*facts.plan, duckdb::LogicalOperatorType::LOGICAL_DEPENDENT_JOIN) == 0,
		       "a correlated subquery is decorrelated");
	});

	// ---- what has no facts
	ExpectRefusal(con, "SELECT 1; SELECT 2", "not_a_lone_select");
	ExpectRefusal(con, "INSERT INTO u VALUES (1, 1)", "not_a_lone_select");
	ExpectRefusal(con, "EXPLAIN SELECT 1", "not_a_lone_select");
	ExpectRefusal(con, "SELECT k FROM t WHERE k = $1", "parameters");
	ExpectRefusal(con, "SELECT k FROM t WHERE k = ?", "parameters");
	ExpectRefusal(con, "SELECT random() AS r", "volatile_function");
	ExpectRefusal(con, "SELECT k FROM t WHERE random() < 0.5", "volatile_function");
	ExpectRefusal(con, "SELECT current_query() AS q", "statement_text_function");
	ExpectRefusal(con, "SELECT * FROM duckdb_prepared_statements()", "statement_text_function");
	auto icu = con.Query("LOAD icu");
	Expect(!icu->HasError(), "LOAD icu: " + icu->GetError());
	ExpectRefusal(con, "SELECT TIMESTAMPTZ '2020-01-01 00:00:00+00' + to_hours(k) AS ts FROM t",
	              "session_dependent_function");
	ExpectRefusal(con, "SELECT now() AS n, random() AS r", "volatile_function");

	// ---- lambda bodies are walked
	ExpectRefusal(con, "SELECT list_transform([TIMESTAMP '2020-01-01'], lambda x: x < now()) AS l FROM t",
	              "session_dependent_function");
	ExpectRefusal(con, "SELECT list_transform([TIMESTAMP '2020-01-01' + to_hours(k)], lambda x: x::TIMESTAMPTZ) AS l FROM t",
	              "session_dependent_function");
	ExpectRefusal(con, "SELECT list_transform([k], lambda x: x::VARCHAR || current_query()) AS l FROM t",
	              "statement_text_function");
	WithFacts(con, "SELECT list_transform([k], lambda x: x + 1) AS l FROM t", [&](qod::FactsPlan &facts) {
		Expect(facts.refusal.empty() && facts.plan, "a lambda with no call is planned");
	});
	WithFacts(con,
	          "SELECT CAST(TIMESTAMP '2020-01-01 10:00' AS TIMESTAMPTZ) AS a, CAST(TIMESTAMP '2020-01-01 10:00' AS TIMETZ) AS b",
	          [&](qod::FactsPlan &facts) {
		          Expect(facts.refusal.empty(), "two casts: no refusal \"" + facts.refusal + "\"");
		          // DuckDB 2.0.1 folds the TIMETZ cast without a session call: only the TIMESTAMPTZ one is a time value.
		          Expect(facts.time_values.size() == 1 && facts.time_values[0].type == "TIMESTAMP WITH TIME ZONE",
			       "a cast to TIMESTAMPTZ is one time value, typed");
	          });

	// ---- time values: evaluated once, then folded into the plan
	WithFacts(con, "SELECT current_date AS a, current_date AS b", [&](qod::FactsPlan &facts) {
		Expect(facts.refusal.empty(), "current_date has facts");
		Expect(facts.time_values.size() == 1, "one time value for two calls with the same arguments");
		if (facts.time_values.size() == 1) {
			auto &value = facts.time_values[0];
			Expect(value.function == "current_date", "its function");
			Expect(value.args.empty(), "no arguments");
			Expect(value.type == "DATE", "its type");
			Expect(value.value.size() == 10, "a date value: " + value.value);
		}
		Expect(facts.plan && !FunctionNames(*facts.plan).count("current_date"),
		       "the facts plan holds the folded value, not the call");
	});
	WithFacts(con, "SELECT 42 AS answer", [&](qod::FactsPlan &facts) {
		Expect(facts.names.size() == 1 && facts.names[0].GetIdentifierName() == "answer", "the result's name");
		Expect(facts.types.size() == 1 && facts.types[0].ToString() == "INTEGER", "the result's type");
		Expect(facts.time_values.empty(), "no time value");
	});

	std::cout << "facts_plan_test: " << failures << " failures\n";
	return failures ? 1 : 0;
}
