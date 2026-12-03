#pragma once

// The rows a node holds for the distributed runs it takes part in (the distributed SELECT engine): one
// ColumnDataCollection per run, exchange and partition, allocated through DuckDB's buffer manager, so a
// partition larger than the memory limit spills to the node's spill folder. Plan 3 fills it in process:
// qod_exchange_send appends what a task sends to its own node's store. Plan 4's Flight receivers append
// what other nodes send to the same store, and qod_exchange_close drops a run.

#include "duckdb.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"

#include <cstdint>
#include <map>
#include <mutex>
#include <string>
#include <tuple>
#include <utility>

namespace qod {

class ExchangeStore {
public:
	explicit ExchangeStore(duckdb::DatabaseInstance &db);

	//! Moves `rows` into partition `partition` of `exchange` of `run` (ColumnDataCollection::Combine; `rows` is
	//! left empty). Every partition of one exchange holds the same column types: a collection of other types
	//! throws std::invalid_argument and moves nothing.
	void Append(const std::string &run, int64_t exchange, int64_t partition, duckdb::ColumnDataCollection &rows);

	//! The rows partition `partition` of `exchange` of `run` holds: 0 when none arrived.
	int64_t Rows(const std::string &run, int64_t exchange, int64_t partition) const;

	//! The partition's collection, or null when none arrived. Read it only once every producer answered: the
	//! store hands out the collection appends go to.
	duckdb::shared_ptr<duckdb::ColumnDataCollection> Partition(const std::string &run, int64_t exchange,
	                                                          int64_t partition) const;

	//! Drops every partition of `run`; answers how many it held.
	size_t Close(const std::string &run);

	//! The buffer manager every collection of the store allocates from.
	duckdb::BufferManager &Buffers() const {
		return buffers_;
	}

private:
	using Key = std::tuple<std::string, int64_t, int64_t>;

	duckdb::BufferManager &buffers_;
	mutable std::mutex mutex_;
	std::map<Key, duckdb::shared_ptr<duckdb::ColumnDataCollection>> partitions_;
	std::map<std::pair<std::string, int64_t>, duckdb::vector<duckdb::LogicalType>> types_;
};

} // namespace qod
