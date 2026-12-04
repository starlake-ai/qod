#pragma once

// The two relations of a distributed run's tasks (the distributed SELECT engine, plan 3):
//   system.main.qod_exchange_send((<stage>), '<run>', [<exchange>, ...]): every row of the stage, whose last
//     columns are one partition number per exchange, appended to that partition of the exchange. Answers one
//     row per exchange and partition: exchange, partition, rows and bytes sent (per thread; the task's SQL
//     sums them).
//   system.main.qod_input('<run>', <exchange>, <partition>, CAST(NULL AS STRUCT(<columns>))): the rows that
//     partition received, with the declared columns.
// Both bind only under a stage task's handle whose directive names the run and the exchange (and, for
// qod_input, the partition), for every principal, superusers and the system's included; caller SQL naming
// either is refused there. qod_input refuses `exchange_incomplete` unless the partition holds, from each node
// that sent to it, exactly the rows the directive counts for that node (a node's own sends count as its own), and
// none from another. The writer (qod_plan_write) binds task statements for its checks under a StageCheck, which
// admits both without a directive; neither runs there.

#include "authz.hpp"
#include "exchange_store.hpp"

#include "duckdb.hpp"
#include "duckdb/main/extension/extension_loader.hpp"

#include <memory>

namespace qod {

constexpr const char *kExchangeSendFunction = "qod_exchange_send";
constexpr const char *kInputFunction = "qod_input";
// qod_input refuses kExchangeIncomplete (exchange_store.hpp) when the rows held from a sender differ from its count.

//! The most partitions one qod_exchange_send call feeds, over all its exchanges: it answers one row per exchange and
//! partition, in one chunk. The stage graph's reader refuses a stage that feeds more.
constexpr int64_t kMaxSendPartitions = STANDARD_VECTOR_SIZE;

//! The refusal of `function` outside its stage task.
std::string StageFunctionRefusal(const std::string &function);

//! For as long as it lives, qod_input and qod_exchange_send bind on `context` without a directive (the
//! writer's checks bind every task statement; they never run).
class StageCheck {
public:
	explicit StageCheck(duckdb::ClientContext &context);
	~StageCheck();
	StageCheck(const StageCheck &) = delete;
	StageCheck &operator=(const StageCheck &) = delete;

private:
	duckdb::ClientContext &context_;
};

//! Registers qod_exchange_send and qod_input over `store`.
void RegisterStageFunctions(duckdb::ExtensionLoader &loader, std::shared_ptr<NodeAuthz> authz,
                            std::shared_ptr<ExchangeStore> store);

} // namespace qod
