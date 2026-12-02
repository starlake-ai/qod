#pragma once

// The writer of a distributed query (spec: docs/todo/Spec QoD distributed queries.md, "How a distributed
// query runs", step 3). Once the manager has read the planning call's analysis (split_plan.hpp) and cut
// ranges, it calls system.main.qod_split_write(spec) on the same node as the system principal. The writer
// parses the caller's statement again with DuckDB's parser, walks it as the planning call did
// (split_ast.hpp), and writes every fragment, and the combine, from the AST: each cut reference becomes a
// subquery holding its range, bounds are typed constants DuckDB renders, and every reference is pinned to
// the snapshot. It runs nothing: the manager runs what it writes under the caller's own handle, so every
// fragment is screened, decided and policed like any statement.
//
// Which references to cut, and on which column, is the manager's choice, read from the analysis. The
// writer refuses a choice whose fragments would not reproduce one node's answer: ranges that do not
// partition the column (every row, NULL included, falls in exactly one range), several cuts on other
// ranges or joined on anything but an equality of their cut columns, a cut on the side an outer join
// extends with NULLs, a cut read by a subquery in an expression or under a nested aggregate on another
// key, and no cut with several fragments. A cut reference keeps only the columns its cut lists (the
// planning call's "columns"), so a statement that reads a reference by its layout (`#2`,
// `* EXCLUDE (...)`) is refused too.

#include "duckdb.hpp"

#include <string>

namespace qod {

//! The version of the spec the writer reads and of the answer it gives.
constexpr int64_t kSplitWriteVersion = 1;

//! The one column qod_split_write answers.
constexpr const char *kSplitWriteColumn = "split_write";

//! The most fragments one spec may ask for.
constexpr int64_t kMaxSplitFragments = 256;

//! The fragments and the combine of `spec_json`:
//!   {"v":1, "sql":"...", "snapshot":4812 | null, "fragments":N,
//!    "combine":"" | "concatenate" | "reaggregate", "schema":[{"name":..,"type":..}] (the planning call's),
//!    "cuts":[{"ref":0, "column":"d", "type":"DATE", "columns":["d", "v"] (optional),
//!             "ranges":[{"lo":null, "hi":"2020-06-01", "nulls":true}, ...N]}]}
//! answered as canonical JSON {"v":1,"fragments":["...", ...N],"combine":"..."}, the combine empty when
//! the spec names none (split_combine.hpp says what each mode writes). A range holds lo <= x < hi (an
//! absent bound is open) and, with "nulls", the rows where x is NULL. Throws std::invalid_argument naming
//! the member at fault.
std::string WriteSplit(duckdb::ClientContext &context, const std::string &spec_json);

} // namespace qod
