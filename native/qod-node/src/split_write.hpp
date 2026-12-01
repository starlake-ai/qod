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
// The writer checks that each cut's ranges partition the column (every row, NULL included, falls in
// exactly one range); which references may be cut, and how, is the manager's choice, read from the
// analysis (a cut on the null-supplying side of an outer join would not reproduce one node's answer).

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
//!    "cuts":[{"ref":0, "column":"d", "type":"DATE",
//!             "ranges":[{"lo":null, "hi":"2020-06-01", "nulls":true}, ...N]}]}
//! answered as canonical JSON {"v":1,"fragments":["...", ...N],"combine":"..."}, the combine empty when
//! the spec names none (split_combine.hpp says what each mode writes). A range holds lo <= x < hi (an
//! absent bound is open) and, with "nulls", the rows where x is NULL. Throws std::invalid_argument naming
//! the member at fault.
std::string WriteSplit(duckdb::ClientContext &context, const std::string &spec_json);

} // namespace qod
