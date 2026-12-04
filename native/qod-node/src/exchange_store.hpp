#pragma once

// The rows a node holds for the distributed runs it takes part in (the distributed SELECT engine): one
// ColumnDataCollection per run, exchange and partition, allocated through DuckDB's buffer manager, so a
// partition larger than the memory limit spills to the node's spill folder. Plan 3 fills it in process:
// qod_exchange_send appends what a task sends to its own node's store. Plan 4's Flight receivers append
// what other nodes send to the same store, and qod_exchange_close drops a run. The store counts each partition's
// rows by sender, the node that sent them (this node for its own tasks' sends), so that a reader checks each
// sender's rows against that sender's own count (Complete): one sender's shortfall and another's excess never
// cancel.
//
// Every collection of one partition allocates from that partition's one shared ColumnDataAllocator (Allocator), as
// DuckDB's PartitionedColumnData does: the threads that fill a partition share its blocks, so a partition holds one
// partly filled block, not one per thread that sent to it. A shared allocator locks its own allocations and pins
// (ColumnDataAllocator::AllocateData, Pin), so each thread appends to its own collection built on it, unlocked, and
// Append moves the finished collection's segments into the partition (ColumnDataCollection::Combine, which asks
// nothing of the two collections' allocators).
//
// Memory: a collection allocates a whole vector of 2048 rows on its first row, and a producer keeps one collection
// per thread and partition until it appends them, so a producer task holds up to threads x partitions x 2048 x row
// width before any of its rows reach the store. That allocation goes through the buffer manager too: past
// memory_limit the task fails, the process does not.

#include "handle.hpp"

#include "duckdb.hpp"
#include "duckdb/common/types/column/column_data_allocator.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"

#include <cstdint>
#include <map>
#include <mutex>
#include <string>
#include <tuple>
#include <utility>

namespace qod {

//! The refusal of rows an exchange cannot take or a partition does not hold as directed: a lost or late stream is
//! never a short answer.
constexpr const char *kExchangeIncomplete = "QoD: exchange_incomplete";

class ExchangeStore {
public:
	explicit ExchangeStore(duckdb::DatabaseInstance &db);

	//! The allocator of partition `partition` of `exchange` of `run`: build every collection bound for that partition
	//! on it (ColumnDataCollection(allocator, types)), one per thread. The store holds it only weakly: it lives as long
	//! as some collection built on it does, the partition's own included. The blocks are the allocator's, so what a
	//! producer that fails before its Append allocated is freed when the allocator goes: at once when that producer
	//! alone held it, else with the partition (Close) once the other producers are done. A collection built on it reads
	//! the whole allocator's size in SizeInBytes and AllocationSize (and asserts in a debug build): count its own bytes
	//! by its chunks (ColumnDataChunkCursor).
	duckdb::shared_ptr<duckdb::ColumnDataAllocator> Allocator(const std::string &run, int64_t exchange,
	                                                          int64_t partition);

	//! Moves `rows`, which node `sender` sent, into partition `partition` of `exchange` of `run`
	//! (ColumnDataCollection::Combine; `rows` is left empty), counting them as that sender's. Every partition of one
	//! exchange holds the same column types: a collection of other types throws InvalidInputException
	//! (kExchangeIncomplete) and moves nothing.
	void Append(const std::string &run, int64_t exchange, int64_t partition, const std::string &sender,
	            duckdb::ColumnDataCollection &rows);

	//! The rows partition `partition` of `exchange` of `run` holds: 0 when none arrived.
	int64_t Rows(const std::string &run, int64_t exchange, int64_t partition) const;

	//! The partition's collection, or null when none arrived. Read it only once every producer answered: the
	//! store hands out the collection appends go to.
	duckdb::shared_ptr<duckdb::ColumnDataCollection> Partition(const std::string &run, int64_t exchange,
	                                                          int64_t partition) const;

	//! Whether partition `partition` of `exchange` of `run` holds exactly what `senders` counts: from each sender
	//! listed, as many rows as its count, and none from a sender not listed. A sender that sent nothing counts as
	//! 0 rows, listed or not.
	bool Complete(const std::string &run, int64_t exchange, int64_t partition,
	              const std::vector<StageSender> &senders) const;

	//! Drops every partition of `run`; answers how many it held.
	size_t Close(const std::string &run);

	//! The buffer manager every collection of the store allocates from.
	duckdb::BufferManager &Buffers() const {
		return buffers_;
	}

private:
	using Key = std::tuple<std::string, int64_t, int64_t>;

	//! Allocator, under mutex_.
	duckdb::shared_ptr<duckdb::ColumnDataAllocator> AllocatorLocked(const Key &key);

	duckdb::BufferManager &buffers_;
	mutable std::mutex mutex_;
	std::map<Key, duckdb::shared_ptr<duckdb::ColumnDataCollection>> partitions_;
	std::map<std::pair<std::string, int64_t>, duckdb::vector<duckdb::LogicalType>> types_;
	//! Each partition's allocator while a collection built on it lives: its partition's collection, once an Append
	//! made one, holds it until Close.
	std::map<Key, duckdb::weak_ptr<duckdb::ColumnDataAllocator>> allocators_;
	//! The rows each partition holds from each sender.
	std::map<Key, std::map<std::string, int64_t>> senders_;
};

} // namespace qod
