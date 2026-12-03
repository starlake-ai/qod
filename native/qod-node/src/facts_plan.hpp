#pragma once

// The caller's statement planned again for its plan facts (plan facts v2, the distributed SELECT engine's
// plan 1): parsed and bound with a fresh binder, so none of the node's planner hooks runs and the plan holds
// no policy boundary, decorrelated as DuckDB's planner does, then optimized by an allowlist of DuckDB's own
// optimizers called directly, in RunBuiltInOptimizers' order. Only rewrites that hold for any data and leave a
// plan SQL can express are run: statistics never change an answer here (the two
// optimizers that read estimates only choose an order).

#include "duckdb.hpp"
#include "duckdb/common/enums/optimizer_type.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/transaction/meta_transaction.hpp"

#include <string>
#include <vector>

namespace qod {

//! A CONSISTENT_WITHIN_QUERY call over constants (current_date, now(), ...) as the facts call evaluated it:
//! the value every stage renders, so that each task sees the planning call's.
struct TimeValue {
	std::string function;
	std::vector<std::string> args;
	std::string type;
	std::string value;
};

//! What every clock read of a statement folds from: the transaction's start, which now(), current_date,
//! localtimestamp and their kin read, and the session's TimeZone and Calendar, which ICU's time zone and calendar
//! functions and casts read. The facts carry it as `clock`; plan 3's writer binds the statement again under it
//! (ClockPin), so every clock read, in the caller's text or in a view, macro or default, folds to the constants
//! the facts call folded and the hash holds.
struct FactsClock {
	//! MetaTransaction::start_timestamp, microseconds since the epoch.
	int64_t start = 0;
	//! The session's TimeZone and Calendar, "" when no loaded extension declares the setting (no ICU).
	std::string time_zone;
	std::string calendar;
};

//! The clock of `context`'s current transaction and session. Needs an active transaction.
FactsClock ClockOf(duckdb::ClientContext &context);

//! For as long as it lives, `context`'s current transaction starts at `clock.start` and its session reads
//! `clock.time_zone` and `clock.calendar`: a statement bound under it folds every clock read to what a facts
//! call answering `clock` folded. A zone or a calendar goes through the setting's own check, as SET does (an
//! unknown one throws, and the pin then leaves nothing changed); an empty one, or a setting no loaded extension
//! declares, is left as it is. A setting that carries an ExtensionOptionInfo (an OnSet hook SET would run) is
//! refused with an InvalidInputException naming it, as the pin cannot do what SET does. All three are put back
//! when the pin ends, a throw from the bind included.
//!
//! Precondition: an active transaction when the pin is made, meant to last the pin's whole life. If that
//! transaction ends while the pin lives, the pin does not touch it again: its start is put back only while the
//! context's active transaction is the same MetaTransaction (same address) and still starts at the pinned
//! instant; the settings, which belong to the session, are put back whatever became of it.
class ClockPin {
public:
	ClockPin(duckdb::ClientContext &context, const FactsClock &clock);
	~ClockPin();

	//! From here on the pin puts nothing back, and its end touches neither the session nor the transaction: for an
	//! owner destroyed with its context, whose settings and transaction may already be gone.
	void Release();

	ClockPin(const ClockPin &) = delete;
	ClockPin &operator=(const ClockPin &) = delete;

private:
	struct Saved {
		duckdb::idx_t index;
		bool was_set;
		duckdb::Value value;
	};

	void Set(const char *name, const std::string &text);
	void Restore();

	duckdb::ClientContext &context_;
	//! The transaction the pin was made in, compared by address only: it may have ended.
	duckdb::MetaTransaction *transaction_;
	duckdb::timestamp_t start_;
	duckdb::timestamp_t pinned_;
	std::vector<Saved> saved_;
	bool released_ = false;
};

struct FactsPlan {
	//! Empty, or why the statement has no facts: not_a_lone_select, parameters, statement_text_function,
	//! volatile_function, session_dependent_function.
	std::string refusal;
	//! The clock the statement was bound under, set on every answer.
	FactsClock clock;
	//! The binder that bound `plan`: kept as long as the plan.
	duckdb::shared_ptr<duckdb::Binder> binder;
	//! Non-null exactly when `refusal` is empty; its operator types are resolved.
	duckdb::unique_ptr<duckdb::LogicalOperator> plan;
	duckdb::vector<duckdb::Identifier> names;
	duckdb::vector<duckdb::LogicalType> types;
	std::vector<TimeValue> time_values;
};

enum class FactsOptimizer { INCLUDED, EXCLUDED, UNKNOWN };

//! Whether OptimizeForFacts runs `type`: UNKNOWN for a member this build does not know, so a DuckDB bump that
//! adds an optimizer fails facts_plan_test until it is classified here.
FactsOptimizer FactsOptimizerHandling(duckdb::OptimizerType type);

//! `plan` (bound and decorrelated) through the allowlisted optimizers, in DuckDB 2.0.1's order.
duckdb::unique_ptr<duckdb::LogicalOperator> OptimizeForFacts(duckdb::Binder &binder, duckdb::ClientContext &context,
                                                            duckdb::unique_ptr<duckdb::LogicalOperator> plan);

//! `sql` planned again for its facts on `context`, inside its current transaction. A statement that is not one
//! SELECT, or holds a parameter or a function that keeps it on one node, is answered with a refusal and no plan.
//! Throws what binding throws.
FactsPlan PlanForFacts(duckdb::ClientContext &context, const std::string &sql);

} // namespace qod
