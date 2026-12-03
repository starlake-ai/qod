#pragma once

// The combine of a distributed query (spec: docs/todo/Spec QoD distributed queries.md, "Partial aggregates
// and the combine"): how the writer (split_write.hpp) rewrites each fragment's top SELECT and writes the
// statement that merges the fragments' rows. The manager unions every fragment's rows into a relation
// named qod_partials and runs the combine over it.
//
// reaggregate: each fragment groups by the statement's group keys, emitted as qod_g0, qod_g1, ..., and
// emits one partial per decomposable aggregate as qod_p0, qod_p1, ... (avg(x) emits sum(x) and count(x)),
// with no HAVING, ORDER BY or LIMIT; the combine groups qod_partials by the qod_g columns, rebuilds every
// select item from them (sum of the sum, count and count(*) partials; min, max, bool_and, bool_or of
// theirs; the sum over the count for avg), then HAVING, ORDER BY and LIMIT, each output cast to its type
// and named as the planning call's schema says.
//
// concatenate: each fragment keeps the statement whole (its ORDER BY only beside a LIMIT, the LIMIT
// widened by the OFFSET); the combine reads qod_partials in order of the statement's output columns and
// applies the LIMIT and OFFSET.
//
// Which mode is right is the manager's choice, read from the planning call: concatenate reproduces one
// node's answer only when no group and no window partition spans two fragments, so the writer refuses
// it unless a group key, and every window's PARTITION BY, holds a cut column the top SELECT reads.

#include "duckdb.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"

#include <memory>
#include <string>
#include <vector>

namespace qod {

//! The relation the combine reads the fragments' rows from.
constexpr const char *kSplitPartials = "qod_partials";

//! One result column of the caller's statement, as the planning call reported it.
struct SplitColumn {
	std::string name;
	std::string type;
};

//! A cut column the top SELECT reads, under the name it reads it by: its reference's alias, else its
//! table name, or the name of the subquery or CTE that passes it through.
struct CutColumn {
	std::string binding;
	std::string column;
	//! The cut reference, in the statement MakeSplitCombine reads, when the column is read from it
	//! directly; null when a subquery or a CTE passes it through.
	const duckdb::BaseTableRef *ref = nullptr;
};

class SplitCombine {
public:
	virtual ~SplitCombine() = default;
	//! Rewrites a fragment's top SELECT: a fresh parse of the statement, its references already cut.
	virtual void Fragment(duckdb::SelectNode &top) const = 0;
	//! The statement that merges the fragments' rows, read from qod_partials.
	virtual std::string Combine() const = 0;

	//! Whether the partial-row cap applies (spec: "Partials stay small"): every re-aggregate, and a
	//! concatenate of rows; not a concatenate grouped on a cut column, whose groups are disjoint, so that its
	//! fragments' rows are the statement's own and no shuffle could make them fewer.
	virtual bool Capped() const = 0;
};

//! The combine of `statement` (a lone SELECT) in `mode`, "concatenate" or "reaggregate", `cuts` the cut
//! columns its top SELECT reads. Throws std::invalid_argument ("combine: ...") naming what the
//! statement holds that the mode cannot reproduce.
std::unique_ptr<SplitCombine> MakeSplitCombine(duckdb::ClientContext &context, const std::string &mode,
                                               duckdb::SelectStatement &statement,
                                               const std::vector<SplitColumn> &schema,
                                               const std::vector<CutColumn> &cuts);

//! Whether `expr` may aggregate: it calls an aggregate function, a system macro over one, or a function
//! the system catalog does not place.
bool MayAggregate(duckdb::ClientContext &context, const duckdb::ParsedExpression &expr);

} // namespace qod
