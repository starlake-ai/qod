#include "plan_write.hpp"

#include "column_policies.hpp"
#include "facts_plan.hpp"
#include "json.hpp"
#include "node_hooks.hpp"
#include "plan_facts.hpp"
#include "stage_sql.hpp"

#include "duckdb/function/table_function.hpp"

namespace qod {

using namespace duckdb;

namespace {

struct PlanWriteInfo : public TableFunctionInfo {
	explicit PlanWriteInfo(std::shared_ptr<NodeAuthz> authz_p) : authz(std::move(authz_p)) {
	}
	std::shared_ptr<NodeAuthz> authz;
};

struct PlanWriteData : public TableFunctionData {
	std::vector<StageTask> tasks;
};

struct PlanWriteState : public GlobalTableFunctionState {
	size_t next = 0;
};

[[noreturn]] void Refuse(const std::string &code, const std::string &detail = "") {
	throw InvalidInputException("QoD: " + code + (detail.empty() ? "" : ": " + detail));
}

std::vector<StageTask> Write(ClientContext &context, const std::string &text) {
	JsonValue spec;
	try {
		spec = ParseJson(text);
		if (spec.Get("v", JsonValue::Kind::INTEGER).integer != kPlanWriteSpecVersion) {
			Refuse("bad spec", "version");
		}
	} catch (std::invalid_argument &error) {
		Refuse("bad spec", error.what());
	}
	std::string sql;
	std::string hash;
	std::string run;
	std::optional<int64_t> snapshot;
	FactsClock clock;
	std::vector<ColumnPolicy> policies;
	StageGraph graph;
	try {
		sql = spec.Get("sql", JsonValue::Kind::STRING).string;
		hash = spec.Get("hash", JsonValue::Kind::STRING).string;
		run = spec.Get("run", JsonValue::Kind::STRING).string;
		if (auto pin = spec.GetOptional("snapshot", JsonValue::Kind::INTEGER)) {
			snapshot = pin->integer;
		}
		auto &time = spec.Get("clock", JsonValue::Kind::OBJECT);
		clock.start = time.Get("start", JsonValue::Kind::INTEGER).integer;
		clock.time_zone = time.Get("timeZone", JsonValue::Kind::STRING).string;
		clock.calendar = time.Get("calendar", JsonValue::Kind::STRING).string;
		for (auto &policy : spec.Get("columnPolicies", JsonValue::Kind::ARRAY).array) {
			ColumnPolicy out;
			out.catalog = policy.Get("catalog", JsonValue::Kind::STRING).string;
			out.schema = policy.Get("schema", JsonValue::Kind::STRING).string;
			out.table = policy.Get("table", JsonValue::Kind::STRING).string;
			out.column = policy.Get("column", JsonValue::Kind::STRING).string;
			policies.push_back(std::move(out));
		}
	} catch (std::invalid_argument &error) {
		Refuse("bad spec", error.what());
	}
	if (run.size() != 32 || run.find_first_not_of("0123456789abcdef") != std::string::npos) {
		Refuse("bad spec", "run");
	}
	try {
		graph = ReadStageGraph(spec.Get("graph", JsonValue::Kind::OBJECT));
	} catch (std::invalid_argument &error) {
		throw InvalidInputException(std::string("QoD: ") + error.what());
	}
	// The statement planned again as the facts call planned it: under its clock, for the caller's masks.
	ClockPin pin(context, clock);
	auto facts = PlanForFacts(context, sql);
	FactsIds ids;
	auto described = DescribePlanFacts(context, facts, policies, &ids);
	auto refusal = described.Get("refusal", JsonValue::Kind::STRING).string;
	if (!refusal.empty()) {
		Refuse(refusal);
	}
	if (described.Get("hash", JsonValue::Kind::STRING).string != hash) {
		Refuse("plan_drift");
	}
	try {
		return RenderStages(context, facts, ids, graph, run, snapshot);
	} catch (StageRefusal &refusal_error) {
		throw InvalidInputException(refusal_error.what());
	}
}

unique_ptr<FunctionData> PlanWriteBind(ClientContext &context, TableFunctionBindInput &input,
                                       vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto &authz = *input.info->Cast<PlanWriteInfo>().authz;
	Installed installed;
	if (!SessionSnapshot(context, authz.Now(), installed) || !installed.principal.system) {
		throw PermissionException(kPlanWriteRefused);
	}
	if (input.inputs.empty() || input.inputs[0].IsNull()) {
		Refuse("bad spec", "none");
	}
	auto data = make_uniq<PlanWriteData>();
	data->tasks = Write(context, StringValue::Get(input.inputs[0]));
	return_types = {LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::VARCHAR};
	names = {Identifier("stage"), Identifier("task"), Identifier("sql")};
	return std::move(data);
}

unique_ptr<GlobalTableFunctionState> PlanWriteInit(ClientContext &context, TableFunctionInitInput &input) {
	return make_uniq<PlanWriteState>();
}

void PlanWriteScan(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &data = input.bind_data->Cast<PlanWriteData>();
	auto &state = input.global_state->Cast<PlanWriteState>();
	idx_t row = 0;
	while (state.next < data.tasks.size() && row < STANDARD_VECTOR_SIZE) {
		auto &task = data.tasks[state.next++];
		output.data[0].Append(Value::BIGINT(task.stage));
		output.data[1].Append(Value::BIGINT(task.task));
		output.data[2].Append(Value(task.sql));
		row++;
	}
	output.CheckCardinality(row);
}

} // namespace

void RegisterPlanWrite(ExtensionLoader &loader, std::shared_ptr<NodeAuthz> authz) {
	TableFunction write(kPlanWriteFunction, {LogicalType::VARCHAR}, PlanWriteScan, PlanWriteBind, PlanWriteInit);
	write.function_info = make_shared_ptr<PlanWriteInfo>(std::move(authz));
	loader.RegisterFunction(write);
}

} // namespace qod
