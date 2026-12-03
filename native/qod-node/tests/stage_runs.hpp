// Running a run's stage tasks in one DuckDB (stage_sql_engine_test, plan_write_engine_test, stage_sql_tpch_test):
// every task after the tasks it reads, through the in-process exchange and under its directive, and comparing the
// final stage's rows with the statement's own.
#pragma once

#include "facts_plan.hpp"
#include "stage_harness.hpp"
#include "stage_sql.hpp"

#include <algorithm>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <map>
#include <set>
#include <string>
#include <utility>
#include <vector>

namespace stage_test {

//! Runs `tasks` (RenderStages' answer, stage by stage in graph order) on `con` as the tenant user u-1, each under
//! the directive its stage needs: the facts' `clock`, a producer sends to every exchange its stage feeds, a reader
//! reads its partition of every exchange its stage reads (the task's number for a hash exchange, else 0), counted
//! from what the producers answered. Answers the final stage's rows.
inline Answer RunStages(duckdb::Connection &con, const qod::StageGraph &graph, const std::vector<qod::StageTask> &tasks,
                        const std::string &run, const qod::StageClock &clock, const std::string &what) {
	std::map<std::pair<int64_t, int64_t>, int64_t> sent;
	Answer last;
	for (auto &task : tasks) {
		auto &stage = graph.stages[static_cast<size_t>(task.stage)];
		std::vector<std::pair<int64_t, int64_t>> sends;
		for (auto exchange : stage.outputs) {
			sends.push_back({exchange, graph.exchanges[static_cast<size_t>(exchange)].partitions});
		}
		std::set<std::pair<int64_t, int64_t>> seen;
		std::vector<std::vector<int64_t>> reads;
		for (auto &input : stage.inputs) {
			auto &exchange = graph.exchanges[static_cast<size_t>(input.exchange)];
			auto partition = exchange.kind == qod::ExchangeKind::HASH ? task.task : 0;
			if (seen.insert({input.exchange, partition}).second) {
				reads.push_back({input.exchange, partition, sent[{input.exchange, partition}]});
			}
		}
		auto name = what + ": stage " + std::to_string(task.stage) + " task " + std::to_string(task.task);
		Install(con, HandleFor("u-1", false, false, "stage", qod_test::StageDirectiveJson(run, sends, reads, clock)),
		        name);
		auto answer = ExpectOk(con, task.sql, name);
		if (task.stage == graph.final_stage) {
			last = std::move(answer);
			continue;
		}
		for (auto &row : answer.rows) {
			sent[{std::stoll(row[0]), std::stoll(row[1])}] += std::stoll(row[2]);
		}
	}
	return last;
}

//! A fresh run id per call: 32 lowercase hex digits.
inline std::string NextRun() {
	static int64_t counter = 0;
	char text[33];
	std::snprintf(text, sizeof(text), "%032llx", static_cast<unsigned long long>(++counter));
	return text;
}

//! The stage clock a facts call answered.
inline qod::StageClock ClockOf(const qod::FactsClock &facts) {
	qod::StageClock clock;
	clock.start = facts.start;
	clock.time_zone = facts.time_zone;
	clock.calendar = facts.calendar;
	return clock;
}

//! Two cells alike: equal text, or two numbers within a relative 1e-9 (a DOUBLE summed in another order).
inline bool SameCell(const std::string &a, const std::string &b) {
	if (a == b) {
		return true;
	}
	if (a.empty() || b.empty()) {
		return false;
	}
	char *end_a = nullptr;
	char *end_b = nullptr;
	auto x = std::strtod(a.c_str(), &end_a);
	auto y = std::strtod(b.c_str(), &end_b);
	if (*end_a != '\0' || *end_b != '\0') {
		return false;
	}
	return std::fabs(x - y) <= 1e-9 * std::max(std::fabs(x), std::fabs(y));
}

//! The same rows, in the same order when `ordered`, else as multisets.
inline bool SameRows(std::vector<std::vector<std::string>> a, std::vector<std::vector<std::string>> b, bool ordered) {
	if (!ordered) {
		std::sort(a.begin(), a.end());
		std::sort(b.begin(), b.end());
	}
	if (a.size() != b.size()) {
		return false;
	}
	for (size_t r = 0; r < a.size(); r++) {
		if (a[r].size() != b[r].size()) {
			return false;
		}
		for (size_t c = 0; c < a[r].size(); c++) {
			if (!SameCell(a[r][c], b[r][c])) {
				return false;
			}
		}
	}
	return true;
}

} // namespace stage_test
