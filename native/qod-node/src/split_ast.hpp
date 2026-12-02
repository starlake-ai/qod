#pragma once

// The deterministic walk over a statement's parse tree that the planning call (split_plan.hpp) and the
// writer (split_write.hpp) share: both parse the same text with DuckDB's parser and walk it the same
// way, so the k-th base-table reference one names is the k-th the other rewrites ("ref": k in their
// JSON). The walk also notes the shapes a split cannot reproduce at the text level.

#include "duckdb.hpp"
#include "duckdb/parser/sql_statement.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"

#include <string>
#include <vector>

namespace qod {

//! One base-table reference as the statement writes it (a CTE reference is not one).
struct AstRef {
	duckdb::BaseTableRef *ref = nullptr;
	//! The slot that owns it, for the writer to replace it.
	duckdb::unique_ptr<duckdb::TableRef> *slot = nullptr;
	//! The parts as written, empty when absent: `t` has only `table`, `s.t` has `schema` and `table`
	//! (DuckDB may still read the first part as a catalog), `c.s.t` all three.
	std::string catalog;
	std::string schema;
	std::string table;
};

struct AstWalk {
	//! The parsed statements; `refs` points into them.
	duckdb::vector<duckdb::unique_ptr<duckdb::SQLStatement>> statements;
	//! The base-table references, in walk order: in each query node, its CTE bodies in definition
	//! order, then FROM (a join's left side first), then WHERE, the select list, GROUP BY, HAVING,
	//! QUALIFY and the result modifiers, each subquery walked where its expression stands.
	std::vector<AstRef> refs;
	//! Exactly one statement, a SELECT.
	bool lone_select = false;
	//! UNION, INTERSECT or EXCEPT anywhere.
	bool set_operation = false;
	//! A recursive CTE anywhere.
	bool recursive_cte = false;
	//! A reference with an AT clause: a time travel the caller wrote.
	bool time_travel = false;
	//! A table function in a FROM (read_parquet(...), range(...)).
	bool table_function = false;
	//! A POSITIONAL, ASOF, NEAREST or lateral (DEPENDENT) join.
	bool positional_or_asof = false;
	//! Any other node or reference kind the walk does not know (PIVOT, SHOW, ...).
	bool unknown = false;
	//! A CTE the main query never reads, even through other CTEs: DuckDB does not bind it, so its
	//! references have no scan in the plan.
	bool unused_cte = false;
	//! An ORDER BY, LIMIT or DISTINCT on a query nested in the statement (a CTE body, a subquery).
	bool nested_modifiers = false;
	//! A column named by its position (`#2`) or a `*` with EXCLUDE, REPLACE or RENAME: both read the
	//! columns of a reference by its layout, which a cut reference, narrowed to the columns the
	//! statement reads, does not keep.
	bool layout_dependent = false;
};

//! Parses `sql` with DuckDB's parser on `context` and walks it. Throws what the parser throws.
AstWalk WalkSelect(duckdb::ClientContext &context, const std::string &sql);

//! `name` with ASCII letters lowercased and nothing else changed: how DuckDB compares identifiers.
std::string FoldIdentifier(const std::string &name);

} // namespace qod
