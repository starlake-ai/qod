#include "exchange_store.hpp"

#include "duckdb/storage/buffer_manager.hpp"

#include <stdexcept>

namespace qod {

using namespace duckdb;

ExchangeStore::ExchangeStore(DatabaseInstance &db) : buffers_(BufferManager::GetBufferManager(db)) {
}

void ExchangeStore::Append(const std::string &run, int64_t exchange, int64_t partition, ColumnDataCollection &rows) {
	std::lock_guard<std::mutex> lock(mutex_);
	auto types = types_.find({run, exchange});
	if (types == types_.end()) {
		types = types_.emplace(std::make_pair(run, exchange), rows.Types()).first;
	} else if (types->second != rows.Types()) {
		throw std::invalid_argument("the rows sent to an exchange differ in their columns");
	}
	auto &target = partitions_[Key(run, exchange, partition)];
	if (!target) {
		target = make_shared_ptr<ColumnDataCollection>(buffers_, rows.Types());
	}
	target->Combine(rows);
}

int64_t ExchangeStore::Rows(const std::string &run, int64_t exchange, int64_t partition) const {
	std::lock_guard<std::mutex> lock(mutex_);
	auto found = partitions_.find(Key(run, exchange, partition));
	return found == partitions_.end() ? 0 : static_cast<int64_t>(found->second->Count());
}

shared_ptr<ColumnDataCollection> ExchangeStore::Partition(const std::string &run, int64_t exchange,
                                                          int64_t partition) const {
	std::lock_guard<std::mutex> lock(mutex_);
	auto found = partitions_.find(Key(run, exchange, partition));
	return found == partitions_.end() ? nullptr : found->second;
}

size_t ExchangeStore::Close(const std::string &run) {
	std::lock_guard<std::mutex> lock(mutex_);
	size_t dropped = 0;
	for (auto it = partitions_.lower_bound(Key(run, INT64_MIN, INT64_MIN));
	     it != partitions_.end() && std::get<0>(it->first) == run;) {
		it = partitions_.erase(it);
		dropped++;
	}
	for (auto it = types_.lower_bound({run, INT64_MIN}); it != types_.end() && it->first.first == run;) {
		it = types_.erase(it);
	}
	return dropped;
}

} // namespace qod
