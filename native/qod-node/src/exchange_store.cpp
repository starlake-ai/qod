#include "exchange_store.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/storage/buffer_manager.hpp"

namespace qod {

using namespace duckdb;

ExchangeStore::ExchangeStore(DatabaseInstance &db) : buffers_(BufferManager::GetBufferManager(db)) {
}

shared_ptr<ColumnDataAllocator> ExchangeStore::Allocator(const std::string &run, int64_t exchange, int64_t partition) {
	std::lock_guard<std::mutex> lock(mutex_);
	return AllocatorLocked(Key(run, exchange, partition));
}

shared_ptr<ColumnDataAllocator> ExchangeStore::AllocatorLocked(const Key &key) {
	auto found = allocators_.find(key);
	if (found != allocators_.end()) {
		auto live = found->second.lock();
		if (live) {
			return live;
		}
	}
	auto allocator = make_shared_ptr<ColumnDataAllocator>(buffers_);
	// Set before any collection holds it: from here on it takes its lock for every block it adds or pins.
	allocator->MakeShared();
	if (found != allocators_.end()) {
		found->second = allocator;
	} else {
		allocators_.emplace(key, weak_ptr<ColumnDataAllocator>(allocator));
	}
	return allocator;
}

void ExchangeStore::Append(const std::string &run, int64_t exchange, int64_t partition, ColumnDataCollection &rows) {
	std::lock_guard<std::mutex> lock(mutex_);
	auto types = types_.find({run, exchange});
	if (types == types_.end()) {
		types_.emplace(std::make_pair(run, exchange), rows.Types());
	} else if (types->second != rows.Types()) {
		throw InvalidInputException(std::string(kExchangeIncomplete) +
		                            ": the rows sent to an exchange differ in their columns");
	}
	Key key(run, exchange, partition);
	auto target = partitions_.find(key);
	if (target == partitions_.end()) {
		// Made whole before it is stored: a throw leaves no entry behind.
		auto collection = make_shared_ptr<ColumnDataCollection>(AllocatorLocked(key), rows.Types());
		target = partitions_.emplace(key, std::move(collection)).first;
	}
	target->second->Combine(rows);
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
	for (auto it = allocators_.lower_bound(Key(run, INT64_MIN, INT64_MIN));
	     it != allocators_.end() && std::get<0>(it->first) == run;) {
		it = allocators_.erase(it);
	}
	return dropped;
}

} // namespace qod
