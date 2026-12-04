#include "stage_functions.hpp"

#include "node_hooks.hpp"

#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/common/types/column/column_data_scan_states.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"

#include <set>

namespace qod {

using namespace duckdb;

namespace {

constexpr const char *kStageCheckKey = "qod_stage_check";

struct StageCheckState : public ClientContextState {};

struct StageFunctionInfo : public TableFunctionInfo {
	StageFunctionInfo(std::shared_ptr<NodeAuthz> authz_p, std::shared_ptr<ExchangeStore> store_p)
	    : authz(std::move(authz_p)), store(std::move(store_p)) {
	}
	std::shared_ptr<NodeAuthz> authz;
	std::shared_ptr<ExchangeStore> store;
};

bool InCheck(ClientContext &context) {
	return context.registered_state->Get<ClientContextState>(kStageCheckKey) != nullptr;
}

//! The current stage task's directive when it is one for `run`.
bool DirectiveFor(ClientContext &context, NodeAuthz &authz, const std::string &run, StageDirective &out) {
	Installed installed;
	if (!SessionSnapshot(context, authz.Now(), installed) || installed.task != "stage" ||
	    installed.stage.run != run) {
		return false;
	}
	out = installed.stage;
	return true;
}

std::string RunOf(const Value &value, const std::string &function) {
	if (value.IsNull() || value.type().id() != LogicalTypeId::VARCHAR) {
		throw InvalidInputException("QoD: " + function + " needs its run id");
	}
	return StringValue::Get(value);
}

int64_t NumberOf(const Value &value, const std::string &function, const std::string &what) {
	if (value.IsNull() || !value.type().IsIntegral()) {
		throw InvalidInputException("QoD: " + function + " needs its " + what);
	}
	return value.GetValue<int64_t>();
}

// ---- qod_exchange_send --------------------------------------------------------------------------------

struct SendBindData : public TableFunctionData {
	std::string run;
	std::vector<int64_t> exchanges;
	//! Each exchange's partition count, from the directive (0 under a StageCheck, which never runs).
	std::vector<int64_t> partitions;
	vector<LogicalType> row_types;
	//! This node's id: the sender its rows are counted under.
	std::string sender;
	std::shared_ptr<ExchangeStore> store;

	unique_ptr<FunctionData> Copy() const override {
		auto copy = make_uniq<SendBindData>();
		copy->run = run;
		copy->exchanges = exchanges;
		copy->partitions = partitions;
		copy->row_types = row_types;
		copy->sender = sender;
		copy->store = store;
		return std::move(copy);
	}
	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<SendBindData>();
		return run == other.run && exchanges == other.exchanges && partitions == other.partitions &&
		       row_types == other.row_types && sender == other.sender && store == other.store;
	}
};

unique_ptr<FunctionData> SendBind(ClientContext &context, TableFunctionBindInput &input,
                                  vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto &info = input.info->Cast<StageFunctionInfo>();
	// The stage holds the place of its subquery: Value(LogicalType::TABLE), then the run id and the exchanges.
	if (input.inputs.size() != 3) {
		throw InvalidInputException("QoD: qod_exchange_send needs its stage, its run id and its exchanges");
	}
	auto data = make_uniq<SendBindData>();
	data->run = RunOf(input.inputs[1], kExchangeSendFunction);
	if (input.inputs[2].IsNull() || input.inputs[2].type().id() != LogicalTypeId::LIST) {
		throw InvalidInputException("QoD: qod_exchange_send needs the list of its exchanges");
	}
	std::set<int64_t> seen;
	for (auto &exchange : ListValue::GetChildren(input.inputs[2])) {
		auto id = NumberOf(exchange, kExchangeSendFunction, "exchanges");
		if (!seen.insert(id).second) {
			throw InvalidInputException("QoD: qod_exchange_send names an exchange twice");
		}
		data->exchanges.push_back(id);
	}
	auto columns = input.input_table_types.size();
	if (data->exchanges.empty() || columns <= data->exchanges.size()) {
		throw InvalidInputException("QoD: qod_exchange_send needs rows and one partition column per exchange");
	}
	auto row_columns = columns - data->exchanges.size();
	for (idx_t i = 0; i < columns; i++) {
		if (i < row_columns) {
			data->row_types.push_back(input.input_table_types[i]);
		} else if (input.input_table_types[i].id() != LogicalTypeId::BIGINT) {
			throw InvalidInputException("QoD: qod_exchange_send's partition columns are BIGINT");
		}
	}
	if (InCheck(context)) {
		data->partitions.assign(data->exchanges.size(), 0);
	} else {
		StageDirective directive;
		if (!DirectiveFor(context, *info.authz, data->run, directive)) {
			throw PermissionException(StageFunctionRefusal(kExchangeSendFunction));
		}
		for (auto exchange : data->exchanges) {
			int64_t partitions = 0;
			for (auto &send : directive.sends) {
				if (send.exchange == exchange) {
					partitions = send.partitions;
				}
			}
			if (partitions == 0) {
				throw PermissionException(StageFunctionRefusal(kExchangeSendFunction));
			}
			data->partitions.push_back(partitions);
		}
		int64_t answers = 0;
		for (auto partitions : data->partitions) {
			answers += partitions;
		}
		if (answers > kMaxSendPartitions) {
			throw InvalidInputException("QoD: qod_exchange_send feeds too many partitions at once");
		}
	}
	data->sender = info.authz->NodeId();
	data->store = info.store;
	for (auto name : {"exchange", "partition", "rows", "bytes"}) {
		return_types.push_back(LogicalType::BIGINT);
		names.emplace_back(name);
	}
	return std::move(data);
}

//! One thread's rows, per exchange and partition, until the thread ends: then they move to the store at once. Each
//! collection allocates from its partition's shared allocator (ExchangeStore::Allocator), so the threads that send to
//! one partition fill its blocks together.
struct SendLocalState : public LocalTableFunctionState {
	std::vector<std::vector<unique_ptr<ColumnDataCollection>>> rows;
	std::vector<std::vector<unique_ptr<ColumnDataAppendState>>> appends;
	//! The input's row columns (the partition columns left off), referenced per chunk, and one partition's slice.
	vector<column_t> row_columns;
	DataChunk row_chunk;
	DataChunk slice;
	//! The routing of one chunk to one exchange's partitions, kept across chunks and exchanges: each row's partition,
	//! each partition's row count and start, the partitions the chunk reached in the order it reached them, and the
	//! rows ordered by partition (a counting sort, as PartitionedColumnData builds its selection).
	std::vector<idx_t> partition_of;
	std::vector<idx_t> counts;
	std::vector<idx_t> starts;
	std::vector<idx_t> reached;
	SelectionVector order;
	bool finished = false;
};

//! The send runs on as many threads as its input does: an in-out function's pipeline takes the least of its source's
//! and its global state's MaxThreads (Pipeline::TryGetMaxThreads), and a GlobalTableFunctionState answers 1.
struct SendGlobalState : public GlobalTableFunctionState {
	idx_t MaxThreads() const override {
		return GlobalTableFunctionState::MAX_THREADS;
	}
};

unique_ptr<GlobalTableFunctionState> SendInitGlobal(ClientContext &context, TableFunctionInitInput &input) {
	return make_uniq<SendGlobalState>();
}

unique_ptr<LocalTableFunctionState> SendInitLocal(ExecutionContext &context, TableFunctionInitInput &input,
                                                  GlobalTableFunctionState *global) {
	auto &data = input.bind_data->Cast<SendBindData>();
	auto local = make_uniq<SendLocalState>();
	idx_t most = 0;
	for (auto partitions : data.partitions) {
		local->rows.emplace_back(static_cast<size_t>(partitions));
		local->appends.emplace_back(static_cast<size_t>(partitions));
		most = MaxValue<idx_t>(most, static_cast<idx_t>(partitions));
	}
	for (idx_t c = 0; c < data.row_types.size(); c++) {
		local->row_columns.push_back(c);
	}
	local->row_chunk.InitializeEmpty(data.row_types);
	local->slice.InitializeEmpty(data.row_types);
	local->partition_of.resize(STANDARD_VECTOR_SIZE);
	local->counts.assign(most, 0);
	local->starts.assign(most, 0);
	local->reached.reserve(most);
	local->order.Initialize(STANDARD_VECTOR_SIZE);
	return std::move(local);
}

//! Appends `rows` to this thread's collection for partition `partition` of the exchange at `e`.
void SendTo(const SendBindData &data, SendLocalState &local, idx_t e, idx_t partition, DataChunk &rows) {
	auto &target = local.rows[e][partition];
	if (!target) {
		auto allocator = data.store->Allocator(data.run, data.exchanges[e], static_cast<int64_t>(partition));
		target = make_uniq<ColumnDataCollection>(std::move(allocator), data.row_types);
		local.appends[e][partition] = make_uniq<ColumnDataAppendState>();
		target->InitializeAppend(*local.appends[e][partition]);
	}
	target->Append(*local.appends[e][partition], rows);
}

OperatorResultType SendRows(ExecutionContext &context, TableFunctionInput &input_p, DataChunk &input,
                            DataChunk &output) {
	auto &data = input_p.bind_data->Cast<SendBindData>();
	auto &local = input_p.local_state->Cast<SendLocalState>();
	auto count = input.size();
	local.row_chunk.ReferenceColumns(input, local.row_columns);
	for (idx_t e = 0; e < data.exchanges.size(); e++) {
		auto partitions = static_cast<idx_t>(data.partitions[e]);
		auto &column = input.data[data.row_types.size() + e];
		UnifiedVectorFormat format;
		column.ToUnifiedFormat(format);
		auto values = UnifiedVectorFormat::GetData<int64_t>(format);
		// The last chunk's counts, cleared here: a refused chunk leaves its own behind.
		for (auto partition : local.reached) {
			local.counts[partition] = 0;
		}
		local.reached.clear();
		for (idx_t row = 0; row < count; row++) {
			auto index = format.sel->get_index(row);
			if (!format.validity.RowIsValid(index) || values[index] < 0 ||
			    values[index] >= static_cast<int64_t>(partitions)) {
				throw InvalidInputException("QoD: qod_exchange_send got a partition number out of range");
			}
			auto partition = static_cast<idx_t>(values[index]);
			local.partition_of[row] = partition;
			if (local.counts[partition]++ == 0) {
				local.reached.push_back(partition);
			}
		}
		if (local.reached.size() == 1) {
			SendTo(data, local, e, local.reached[0], local.row_chunk);
			continue;
		}
		idx_t start = 0;
		for (auto partition : local.reached) {
			local.starts[partition] = start;
			start += local.counts[partition];
		}
		for (idx_t row = 0; row < count; row++) {
			local.order.set_index(local.starts[local.partition_of[row]]++, row);
		}
		start = 0;
		for (auto partition : local.reached) {
			auto size = local.counts[partition];
			SelectionVector selection(local.order.data() + start, size);
			local.slice.Slice(local.row_chunk, selection, size);
			SendTo(data, local, e, partition, local.slice);
			start += size;
		}
	}
	return OperatorResultType::NEED_MORE_INPUT;
}

OperatorFinalizeResultType SendFinal(ExecutionContext &context, TableFunctionInput &input_p, DataChunk &output) {
	auto &data = input_p.bind_data->Cast<SendBindData>();
	auto &local = input_p.local_state->Cast<SendLocalState>();
	if (local.finished) {
		return OperatorFinalizeResultType::FINISHED;
	}
	local.finished = true;
	idx_t row = 0;
	for (idx_t e = 0; e < data.exchanges.size(); e++) {
		for (idx_t p = 0; p < local.rows[e].size(); p++) {
			auto &collection = local.rows[e][p];
			int64_t sent = 0;
			int64_t bytes = 0;
			if (collection) {
				local.appends[e][p].reset();
				sent = static_cast<int64_t>(collection->Count());
				// The bytes of this thread's own chunks: SizeInBytes would read the shared allocator, which other
				// threads may still fill.
				ColumnDataChunkCursor chunks(*collection);
				while (chunks.Next()) {
					bytes += static_cast<int64_t>(chunks.AllocationSize());
				}
				data.store->Append(data.run, data.exchanges[e], static_cast<int64_t>(p), data.sender, *collection);
				collection.reset();
			}
			output.data[0].Append(Value::BIGINT(data.exchanges[e]));
			output.data[1].Append(Value::BIGINT(static_cast<int64_t>(p)));
			output.data[2].Append(Value::BIGINT(sent));
			output.data[3].Append(Value::BIGINT(bytes));
			row++;
		}
	}
	output.CheckCardinality(row);
	return OperatorFinalizeResultType::FINISHED;
}

// ---- qod_input ----------------------------------------------------------------------------------------

struct InputBindData : public TableFunctionData {
	std::string run;
	int64_t exchange = 0;
	int64_t partition = 0;
	//! Whether a directive named the partition: not under a StageCheck, which never runs.
	bool directed = false;
	//! The rows the directive says each sending node sent.
	std::vector<StageSender> expected;
	vector<LogicalType> types;
	std::shared_ptr<ExchangeStore> store;

	unique_ptr<FunctionData> Copy() const override {
		auto copy = make_uniq<InputBindData>();
		copy->run = run;
		copy->exchange = exchange;
		copy->partition = partition;
		copy->directed = directed;
		copy->expected = expected;
		copy->types = types;
		copy->store = store;
		return std::move(copy);
	}
	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<InputBindData>();
		return run == other.run && exchange == other.exchange && partition == other.partition &&
		       directed == other.directed && expected == other.expected && types == other.types &&
		       store == other.store;
	}
};

unique_ptr<FunctionData> InputBind(ClientContext &context, TableFunctionBindInput &input,
                                   vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto &info = input.info->Cast<StageFunctionInfo>();
	if (input.inputs.size() != 4) {
		throw InvalidInputException("QoD: qod_input needs its run id, exchange, partition and columns");
	}
	auto data = make_uniq<InputBindData>();
	data->run = RunOf(input.inputs[0], kInputFunction);
	data->exchange = NumberOf(input.inputs[1], kInputFunction, "exchange");
	data->partition = NumberOf(input.inputs[2], kInputFunction, "partition");
	auto &schema = input.inputs[3].type();
	if (schema.id() != LogicalTypeId::STRUCT || StructType::GetChildCount(schema) == 0) {
		throw InvalidInputException("QoD: qod_input declares its columns as a STRUCT");
	}
	if (!InCheck(context)) {
		StageDirective directive;
		if (!DirectiveFor(context, *info.authz, data->run, directive)) {
			throw PermissionException(StageFunctionRefusal(kInputFunction));
		}
		for (auto &receive : directive.receives) {
			if (receive.exchange == data->exchange && receive.partition == data->partition) {
				data->directed = true;
				data->expected = receive.senders;
			}
		}
		if (!data->directed) {
			throw PermissionException(StageFunctionRefusal(kInputFunction));
		}
	}
	for (auto &child : StructType::GetChildTypes(schema)) {
		data->types.push_back(child.second);
		return_types.push_back(child.second);
		names.emplace_back(child.first);
	}
	data->store = info.store;
	return std::move(data);
}

struct InputGlobalState : public GlobalTableFunctionState {
	shared_ptr<ColumnDataCollection> rows;
	ColumnDataParallelScanState scan;
	idx_t threads = 1;

	idx_t MaxThreads() const override {
		return threads;
	}
};

struct InputLocalState : public LocalTableFunctionState {
	ColumnDataLocalScanState scan;
};

unique_ptr<GlobalTableFunctionState> InputInitGlobal(ClientContext &context, TableFunctionInitInput &input) {
	auto &data = input.bind_data->Cast<InputBindData>();
	auto state = make_uniq<InputGlobalState>();
	state->rows = data.store->Partition(data.run, data.exchange, data.partition);
	if (!data.directed || !data.store->Complete(data.run, data.exchange, data.partition, data.expected)) {
		throw InvalidInputException(kExchangeIncomplete);
	}
	if (state->rows && state->rows->Types() != data.types) {
		throw InvalidInputException(std::string(kExchangeIncomplete) + ": the rows held differ in their columns");
	}
	if (state->rows) {
		state->rows->InitializeScan(state->scan);
		state->threads = MaxValue<idx_t>(1, state->rows->ChunkCount());
	}
	return std::move(state);
}

unique_ptr<LocalTableFunctionState> InputInitLocal(ExecutionContext &context, TableFunctionInitInput &input,
                                                   GlobalTableFunctionState *global) {
	return make_uniq<InputLocalState>();
}

void InputScan(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &global = input.global_state->Cast<InputGlobalState>();
	if (!global.rows) {
		return;
	}
	global.rows->Scan(global.scan, input.local_state->Cast<InputLocalState>().scan, output);
}

} // namespace

std::string StageFunctionRefusal(const std::string &function) {
	return "QoD: " + function + " runs only in the stage task its run's directive names";
}

StageCheck::StageCheck(ClientContext &context) : context_(context) {
	context_.registered_state->Insert(kStageCheckKey, make_shared_ptr<StageCheckState>());
}

StageCheck::~StageCheck() {
	context_.registered_state->Remove(kStageCheckKey);
}

void RegisterStageFunctions(ExtensionLoader &loader, std::shared_ptr<NodeAuthz> authz,
                            std::shared_ptr<ExchangeStore> store) {
	auto info = make_shared_ptr<StageFunctionInfo>(std::move(authz), std::move(store));

	TableFunction send(kExchangeSendFunction,
	                   {LogicalType::TABLE, LogicalType::VARCHAR, LogicalType::LIST(LogicalType::BIGINT)}, nullptr,
	                   SendBind, SendInitGlobal, SendInitLocal);
	send.in_out_function = SendRows;
	send.in_out_function_final = SendFinal;
	send.function_info = info;
	loader.RegisterFunction(send);

	TableFunction input(kInputFunction, {LogicalType::VARCHAR, LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::ANY},
	                    InputScan, InputBind, InputInitGlobal, InputInitLocal);
	input.function_info = info;
	loader.RegisterFunction(input);
}

} // namespace qod
