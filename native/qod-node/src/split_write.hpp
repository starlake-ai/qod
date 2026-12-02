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
#include "split_combine.hpp"

#include <string>
#include <vector>

namespace qod {

//! The version of the spec the writer reads and of the answer it gives (2: plan E's run and cap).
constexpr int64_t kSplitWriteVersion = 2;

//! The one column qod_split_write answers.
constexpr const char *kSplitWriteColumn = "split_write";

//! The most fragments one spec may ask for.
constexpr int64_t kMaxSplitFragments = 256;

//! The largest partial-row cap one spec may ask for.
constexpr int64_t kMaxSplitCap = 1000000000000;

//! The fragments and the combine of `spec_json`:
//!   {"v":2, "sql":"...", "snapshot":4812 | null, "fragments":N,
//!    "combine":"" | "concatenate" | "reaggregate", "schema":[{"name":..,"type":..}] (the planning call's),
//!    "cuts":[{"ref":0, "column":"d", "type":"DATE", "columns":["d", "v"] (optional),
//!             "ranges":[{"lo":null, "hi":"2020-06-01", "nulls":true}, ...N]}],
//!    "run":"<32 lowercase hex digits>" (optional), "cap":1000000 (optional)}
//! answered as canonical JSON {"v":2,"fragments":["...", ...N],"combine":"..."}, the combine empty when
//! the spec names none (split_combine.hpp says what each mode writes). A range holds lo <= x < hi (an
//! absent bound is open) and, with "nulls", the rows where x is NULL.
//!
//! "cap" needs a "run" (refused without one). With "cap", each fragment of a combine that takes it
//! (SplitCombine::Capped) answers at most cap + 1 rows. With "run" (plan E: the manager loads each
//! fragment's rows into a table of kSplitCatalog on the coordinator), each fragment casts its columns to
//! col0, col1, ... of the types fragment 0 binds to at the snapshot (a type whose name does not read back
//! as itself, collation included, is refused under "schema"), and the answer adds, for fragment f and t =
//! __qod_split.main.p_<run>_<f>: "create"[f], the table of those columns; "load"[f], the INSERT that reads
//! them from the manager's SEND_DATA stream p_<run>_<f>; "drop"[f]; with a cap, "over", one BOOLEAN that is
//! true when a table holds more than cap rows; and "combine" reads qod_partials as the union of the run's
//! tables, renamed to fragment 0's column names, and nothing else, calls nothing that reads the session or
//! that the parse screen refuses a user, and answers the planning call's columns over typed empty partials
//! (refused otherwise). Every statement is the writer's: the manager composes none. Throws
//! std::invalid_argument naming the member at fault.
std::string WriteSplit(duckdb::ClientContext &context, const std::string &spec_json);

//! The run combine WriteSplit answers for a run (plan E): `combined`, the combine split_combine.hpp wrote,
//! over qod_partials as the union of the run's `fragments` tables, renamed to `names`, refused (throws
//! std::invalid_argument naming "combine") unless every table it reads is one of them, it reads nothing of
//! the session, the parse screen admits it for a user, and it answers `schema` (`planned`, its types) over
//! typed empty partials (`types`). Declared here for its engine test: the table guard holds against a
//! combine that split_combine.hpp never writes.
std::string RunCombine(duckdb::ClientContext &context, const std::string &combined, const std::string &run,
                       int64_t fragments, const duckdb::vector<duckdb::Identifier> &names,
                       const std::vector<std::string> &types, const std::vector<SplitColumn> &schema,
                       const std::vector<duckdb::LogicalType> &planned);

} // namespace qod
