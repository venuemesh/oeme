// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "oeme/config/table.hpp"

#include <cstddef>
#include <cstdint>
#include <map>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace oeme::bench {

inline constexpr std::string_view kActions[] = {
    "snapshot",       "halt", "resume", "move_symbol", "cancel_account", "cancel_symbol",
    "set_mark_price", "rate", "burst",  "probe",       "check_balances",
};

struct TimelineStep {
    double at_s = -1.0;
    std::string action;
    /// The workload's symbol and account by their place from 0, not by id.
    std::int64_t symbol = -1;
    std::int64_t user = -1;
    std::int64_t shard = -1;
    std::int64_t price = 0;
    std::int64_t rate = 0;
    std::int64_t count = 0;
};

struct Criterion {
    std::string measure;
    std::optional<double> at_least;
    std::optional<double> at_most;
};

struct Measure {
    std::string_view name;
    std::string_view unit;
    std::string_view what;
};
[[nodiscard]] std::span<const Measure> measures();
[[nodiscard]] bool is_measure(std::string_view name);

[[nodiscard]] std::span<const config::Row<TimelineStep>> timeline_rows();

class ScenarioTables {
public:
    bool take(const config::Entry& entry, config::ErrorList& errors);

    [[nodiscard]] std::vector<TimelineStep> timeline() const;
    [[nodiscard]] std::vector<Criterion> criteria() const;

private:
    std::map<std::size_t, TimelineStep> steps_;
    std::map<std::size_t, Criterion> criteria_;
};

struct RunShape {
    std::int64_t duration_s = 0;
    std::int64_t symbols = 0;
    std::int64_t users = 0;
    std::int64_t matching_shards = 0;
    bool margin = false;
    bool replicating = false;
    bool snapshot_store = false;
};
[[nodiscard]] std::vector<std::string> check_scenario(std::span<const TimelineStep> timeline,
                                                      std::span<const Criterion> criteria,
                                                      const RunShape& run);

/// A measure the run did not take fails its criterion.
struct Verdict {
    Criterion criterion;
    std::optional<double> value;
    bool passed = false;
};
[[nodiscard]] std::vector<Verdict> judge(std::span<const Criterion> criteria,
                                         const std::map<std::string, double>& measured);
[[nodiscard]] std::string describe(const Verdict& verdict);

[[nodiscard]] std::string print_scenario_tables(std::span<const TimelineStep> timeline,
                                                std::span<const Criterion> criteria);

[[nodiscard]] std::string scenario_markdown();

[[nodiscard]] std::string json_row(const config::RowShape& row,
                                   std::string_view table,
                                   std::string_view written_default);

[[nodiscard]] std::string scenario_json();

[[nodiscard]] std::string json_string(std::string_view text);
[[nodiscard]] std::string json_number(double value);

} // namespace oeme::bench
