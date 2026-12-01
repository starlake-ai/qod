#include "split_plan.hpp"

#include "json_writer.hpp"

#include <map>
#include <vector>

namespace qod {

using namespace duckdb;

std::string AnalyzeSplit(ClientContext &context, LogicalOperator &plan, const vector<LogicalType> &types,
                         const vector<Identifier> &names, const std::string &sql, const Installed &installed) {
	std::vector<JsonValue> schema;
	for (idx_t i = 0; i < types.size(); i++) {
		auto name = i < names.size() ? names[i].GetIdentifierName() : std::string();
		schema.push_back(JsonObject({{"name", JsonString(name)}, {"type", JsonString(types[i].ToString())}}));
	}
	return CanonicalJson(JsonObject({{"v", JsonInt(kSplitPlanVersion)},
	                                 {"refusal", JsonString("")},
	                                 {"schema", JsonArray(std::move(schema))}}));
}

} // namespace qod
