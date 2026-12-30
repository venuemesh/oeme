// SPDX-License-Identifier: Apache-2.0

#include "scenario.hpp"

#include "oeme/config/row_builders.hpp"

#include <algorithm>
#include <array>
#include <charconv>
#include <cmath>
#include <cstdio>
#include <limits>

namespace oeme::bench {

namespace {

using config::Constraint;
using config::Entry;
using config::Row;
using config::RowShape;
using config::SettingClass;
using config::SettingKind;
using config::SettingValue;
namespace rows = config::rows;

constexpr std::array<Measure, 49> kMeasures{{
    {"throughput_mps", "M/s",
     "Unpaced runs: the median of the measured runs, in millions of commands a second."},
    {"throughput_low_mps", "M/s", "Unpaced runs: the slowest."},
    {"throughput_high_mps", "M/s", "Unpaced runs: the fastest."},
    {"achieved_per_s", "1/s",
     "A paced run: the commands sent over the time the sending took, less the "
     "timeline's pauses; below the rate when the producer cannot keep it."},
    {"latency_p50_us", "us",
     "A paced run: the time from a command's planned send to its answer, the median. "
     "Of the first rate, or of a long run's whole."},
    {"latency_p99_us", "us", "... the 99th percentile."},
    {"latency_p999_us", "us", "... the 99.9th percentile."},
    {"latency_p9999_us", "us", "... the 99.99th percentile."},
    {"latency_worst_us", "us", "... the longest."},
    {"behind_worst_us", "us",
     "A long run: how far the producer fell behind its schedule, at worst."},
    {"resident_growth_mib", "MiB",
     "A long run: the resident set at the end less at the end of the first minute."},
    {"peak_memory_mib", "MiB", "The process's peak resident set."},
    {"pauses", "", "The host's pauses, with a jitter thread (metrics.jitter)."},
    {"longest_gap_us", "us", "The longest of them."},
    {"snapshot_pause_ms", "ms",
     "The timeline's longest snapshot, from asking to done; or run.recovery's snapshot "
     "under load."},
    {"recovery_s", "s",
     "run.recovery: the time to recover from the snapshot and the journal after it."},
    {"recovered_differs", "",
     "run.recovery: 1 if the recovered core's state hash is not the primary's."},
    {"timeline_failed", "",
     "Timeline steps that failed: a snapshot refused, a probe that disagreed or got no "
     "answer, balances changed."},
    {"balances_changed", "", "check_balances steps that found a currency's total changed."},
    {"probes_disagreed", "", "Comparisons with the standby that disagreed or got no answer."},
    {"commands", "", "A long run: the commands sent on the schedule."},
    {"throughput_drift_pct", "%",
     "A run from the tape: how far a minute's throughput strayed from the median of the first "
     "hour's minutes (of every minute, in a run of an hour or less), at most."},
    {"p999_drift_pct", "%", "... a paced run from the tape: the minute's p99.9, likewise."},
    {"resident_growth_pct", "%",
     "A run from the tape: the resident set at the end against the end of the first hour (of the "
     "first minute, in a run of an hour or less)."},
    {"laps", "", "A run from the tape: the laps whose answers were compared."},
    {"laps_differed", "", "... the laps whose answers were not the first lap's."},
    {"first_lap_differed", "", "... the first of them; 0 if none."},
    {"laps_funded", "",
     "A run from the tape: the laps the poorest accounts' funds last, at a lap's drain."},
    {"balance_checks", "", "A run from the tape: the checks of every currency's total made."},
    {"tape_waits", "", "A run from the tape: the times the core waited for a decoded frame."},
    {"tape_broken", "", "1 if a frame of the tape failed to decode or to check."},
    {"snapshots", "", "A run from the tape with run.snapshot_every_s: the snapshots taken."},
    {"snapshot_failed", "", "... the snapshots that failed."},
    {"stage_failed", "", "1 if a stage of the core failed during the run."},
    {"invalid", "", "1 if the core's own check of its state failed after the run."},
    {"lost", "",
     "The failover bed: commands answered that the surviving line's journals do not hold."},
    {"ran_twice", "", "The failover bed: commands the journals hold under two sequences."},
    {"never_answered", "",
     "The failover bed: commands journaled that the gateway got no answer for."},
    {"unanswered", "",
     "The failover bed and oeme-load: commands sent with no answer at the run's end."},
    {"gateway_refused", "", "oeme-load: commands the gateway refused itself (GATEWAY_*)."},
    {"disconnects", "", "oeme-load: sessions the gateway closed during the run."},
    {"reconnects", "", "oeme-load: sessions taken back by a gateway after a drop."},
    {"sent_again", "", "oeme-load: commands sent again after a reconnect."},
    {"answered_twice", "",
     "oeme-load: answers to commands already answered, counted once (sent again)."},
    {"stray_answers", "", "oeme-load: answers to no command the run sent."},
    {"not_serving", "",
     "oeme-load: answers of a gateway that serves no more; the command went elsewhere."},
    {"skipped", "", "oeme-load: commands passed over by a later one's answer, never answered."},
    {"sessions_given_up", "", "oeme-load: sessions no gateway took back within --reconnect-s."},
    {"outage_ms", "ms",
     "The failover bed: the gateway's longest time without an answer, from its link lost to the "
     "first answer after it reconnected: the promotion as a client sees it."},
}};

// An unset bound reads as NaN, which no value is compared against.
template <std::optional<double> Criterion::* Bound>
constexpr Row<Criterion> bound(std::string_view path, std::string_view description) {
    return {RowShape{.path = path,
                     .klass = SettingClass::RESTART,
                     .kind = SettingKind::REAL,
                     .unit = {},
                     .description = description,
                     .real_min = -1e18,
                     .real_max = 1e18},
            [](const Criterion& c) -> SettingValue {
                return (c.*Bound).value_or(std::numeric_limits<double>::quiet_NaN());
            },
            [](Criterion& c, const SettingValue& v) { c.*Bound = std::get<double>(v); }};
}

constexpr auto kTimelineRows = std::to_array<Row<TimelineStep>>({
    rows::real<TimelineStep, &TimelineStep::at_s>(
        "timeline.at_s",
        SettingClass::RESTART,
        "s",
        0.0,
        1e7,
        "When, from the start of the long run's schedule."),
    rows::word<TimelineStep, kActions, &TimelineStep::action>(
        "timeline.action",
        SettingClass::RESTART,
        "What happens then (the actions' table)."),
    rows::integer<TimelineStep, &TimelineStep::symbol>(
        "timeline.symbol",
        SettingClass::RESTART,
        "",
        -1,
        10'000'000,
        Constraint::NONE,
        "The workload's symbol by its place, from 0."),
    rows::integer<TimelineStep, &TimelineStep::user>(
        "timeline.user",
        SettingClass::RESTART,
        "",
        -1,
        1'000'000'000,
        Constraint::NONE,
        "The workload's account by its place, from 0."),
    rows::integer<TimelineStep, &TimelineStep::shard>("timeline.shard",
                                                      SettingClass::RESTART,
                                                      "",
                                                      -1,
                                                      1'023,
                                                      Constraint::NONE,
                                                      "move_symbol: the matching shard."),
    rows::integer<TimelineStep, &TimelineStep::price>("timeline.price",
                                                      SettingClass::RESTART,
                                                      "",
                                                      0,
                                                      std::numeric_limits<std::int64_t>::max(),
                                                      Constraint::NONE,
                                                      "set_mark_price: the price."),
    rows::integer<TimelineStep, &TimelineStep::rate>("timeline.rate",
                                                     SettingClass::RESTART,
                                                     "",
                                                     0,
                                                     1'000'000'000,
                                                     Constraint::NONE,
                                                     "rate: commands a second from here on."),
    rows::integer<TimelineStep, &TimelineStep::count>("timeline.count",
                                                      SettingClass::RESTART,
                                                      "",
                                                      0,
                                                      100'000'000,
                                                      Constraint::NONE,
                                                      "burst: how many commands at once."),
});
constexpr std::array<std::string_view, 1> kTimelineSections{"timeline"};

constexpr auto kCriterionRows = std::to_array<Row<Criterion>>({
    rows::text<Criterion, &Criterion::measure>(
        "criteria.measure",
        SettingClass::RESTART,
        "A measure (the measures' table), or answers.COMMAND.RESULT."),
    bound<&Criterion::at_least>("criteria.at_least", "The least the measure may be."),
    bound<&Criterion::at_most>("criteria.at_most", "The most the measure may be."),
});
constexpr std::array<std::string_view, 1> kCriteriaSections{"criteria"};

bool split(std::string_view path,
           std::string_view section,
           std::size_t& index,
           std::string& row_path) {
    if (!path.starts_with(section) || path.size() <= section.size()
        || path[section.size()] != '.') {
        return false;
    }
    const std::string_view rest = path.substr(section.size() + 1);
    const std::size_t dot = rest.find('.');
    const std::string_view digits = rest.substr(0, dot);
    const auto [end, error] = std::from_chars(digits.data(), digits.data() + digits.size(), index);
    if (error != std::errc{} || end != digits.data() + digits.size() || digits.empty()) {
        // "timeline.at_s": a table where an array of tables is wanted.
        row_path = std::string{path};
        index = std::numeric_limits<std::size_t>::max();
        return true;
    }
    row_path = std::string{section};
    if (dot != std::string_view::npos) {
        row_path += rest.substr(dot);
    }
    return true;
}

std::string number(double value) {
    std::array<char, 32> text{};
    const auto [end, error] = std::to_chars(text.data(), text.data() + text.size(), value);
    return error == std::errc{} ? std::string{text.data(), end} : std::string{"?"};
}

bool is_answer_count(std::string_view name) {
    if (!name.starts_with("answers.")) {
        return false;
    }
    const std::string_view rest = name.substr(8);
    const std::size_t dot = rest.find('.');
    const auto word = [](std::string_view w) {
        return !w.empty() && std::ranges::all_of(w, [](char c) {
            return (c >= 'A' && c <= 'Z') || c == '_' || (c >= '0' && c <= '9');
        });
    };
    return dot != std::string_view::npos && word(rest.substr(0, dot)) && word(rest.substr(dot + 1));
}

} // namespace

std::span<const Measure> measures() {
    return kMeasures;
}

bool is_measure(std::string_view name) {
    return is_answer_count(name)
           || std::ranges::find(kMeasures, name, &Measure::name) != kMeasures.end();
}

std::span<const Row<TimelineStep>> timeline_rows() {
    return kTimelineRows;
}

bool ScenarioTables::take(const Entry& entry, config::ErrorList& errors) {
    std::size_t index = 0;
    std::string row_path;
    const bool timeline = split(entry.path, "timeline", index, row_path);
    if (!timeline && !split(entry.path, "criteria", index, row_path)) {
        return false;
    }
    if (index == std::numeric_limits<std::size_t>::max()) {
        errors.add(entry, entry.path,
                   std::string{"wants an array of tables, [["}
                       + (timeline ? "timeline" : "criteria") + "]]");
        return true;
    }
    if (index >= 10'000) {
        errors.add(entry, entry.path, "is past the 10000th table");
        return true;
    }
    Entry inner = entry;
    inner.path = row_path;
    if (timeline) {
        static_cast<void>(config::apply_entry(std::span<const Row<TimelineStep>>{kTimelineRows},
                                              kTimelineSections, steps_[index], inner, errors));
    } else {
        static_cast<void>(config::apply_entry(std::span<const Row<Criterion>>{kCriterionRows},
                                              kCriteriaSections, criteria_[index], inner, errors));
    }
    return true;
}

std::vector<TimelineStep> ScenarioTables::timeline() const {
    std::vector<TimelineStep> out;
    for (const auto& [index, step] : steps_) {
        out.push_back(step);
    }
    std::ranges::stable_sort(out, {}, &TimelineStep::at_s);
    return out;
}

std::vector<Criterion> ScenarioTables::criteria() const {
    std::vector<Criterion> out;
    for (const auto& [index, criterion] : criteria_) {
        out.push_back(criterion);
    }
    return out;
}

std::vector<std::string> check_scenario(std::span<const TimelineStep> timeline,
                                        std::span<const Criterion> criteria,
                                        const RunShape& run) {
    std::vector<std::string> errors;
    if (!timeline.empty() && run.duration_s <= 0) {
        errors.emplace_back("timeline: is for a long run: give run.duration (--duration)");
    }
    for (std::size_t i = 0; i < timeline.size(); ++i) {
        const TimelineStep& s = timeline[i];
        const std::string at = "timeline step at " + number(s.at_s) + " s (" + s.action + "): ";
        if (s.action.empty()) {
            errors.push_back("timeline step " + std::to_string(i) + ": wants an action");
            continue;
        }
        if (s.at_s < 0.0) {
            errors.push_back(at + "wants at_s");
        } else if (run.duration_s > 0 && s.at_s >= static_cast<double>(run.duration_s)) {
            errors.push_back(at + "at_s is past the run's " + std::to_string(run.duration_s)
                             + " s");
        }
        const bool symbol = s.action == "halt" || s.action == "resume" || s.action == "move_symbol"
                            || s.action == "cancel_symbol" || s.action == "set_mark_price";
        if (symbol && (s.symbol < 0 || s.symbol >= run.symbols)) {
            errors.push_back(at + "wants a symbol from 0 to " + std::to_string(run.symbols - 1));
        }
        if (s.action == "move_symbol" && (s.shard < 0 || s.shard >= run.matching_shards)) {
            errors.push_back(at + "wants a shard from 0 to "
                             + std::to_string(run.matching_shards - 1));
        }
        if (s.action == "cancel_account" && (s.user < 0 || s.user >= run.users)) {
            errors.push_back(at + "wants a user from 0 to " + std::to_string(run.users - 1));
        }
        if (s.action == "set_mark_price") {
            if (!run.margin) {
                errors.push_back(at + "is for futures: give workload.margin (--margin)");
            }
            if (s.price <= 0) {
                errors.push_back(at + "wants a price");
            }
        }
        if (s.action == "rate" && s.rate <= 0) {
            errors.push_back(at + "wants a rate");
        }
        if (s.action == "burst" && s.count <= 0) {
            errors.push_back(at + "wants a count");
        }
        if (s.action == "snapshot" && !run.snapshot_store) {
            errors.push_back(at + "needs a store: give journal.dir (--journal-dir)");
        }
        if (s.action == "probe" && !run.replicating) {
            errors.push_back(at + "needs a standby: give replication.enabled (--replicate)");
        }
    }
    for (const Criterion& c : criteria) {
        if (c.measure.empty()) {
            errors.emplace_back("criteria: a criterion wants a measure");
        } else if (!is_measure(c.measure)) {
            errors.push_back("criteria: " + c.measure + ": no such measure (bench/settings.md)");
        }
        if (!c.at_least.has_value() && !c.at_most.has_value()) {
            errors.push_back("criteria: " + c.measure + ": wants at_least, at_most or both");
        }
    }
    return errors;
}

std::vector<Verdict> judge(std::span<const Criterion> criteria,
                           const std::map<std::string, double>& measured) {
    std::vector<Verdict> out;
    for (const Criterion& c : criteria) {
        Verdict v{.criterion = c, .value = std::nullopt, .passed = false};
        if (const auto found = measured.find(c.measure); found != measured.end()) {
            v.value = found->second;
        } else if (is_answer_count(c.measure)) {
            v.value = 0.0; // an answer that never came is a count of none
        }
        if (v.value.has_value()) {
            v.passed = (!c.at_least.has_value() || *v.value >= *c.at_least)
                       && (!c.at_most.has_value() || *v.value <= *c.at_most);
        }
        out.push_back(std::move(v));
    }
    return out;
}

std::string describe(const Verdict& v) {
    std::string out = v.criterion.measure + " "
                      + (v.value.has_value() ? number(*v.value) : std::string{"not measured"});
    if (v.criterion.at_least.has_value()) {
        out += " at least " + number(*v.criterion.at_least);
    }
    if (v.criterion.at_most.has_value()) {
        out += std::string{v.criterion.at_least.has_value() ? " and" : ""} + " at most "
               + number(*v.criterion.at_most);
    }
    return out + (v.passed ? ": pass" : ": FAIL");
}

std::string print_scenario_tables(std::span<const TimelineStep> timeline,
                                  std::span<const Criterion> criteria) {
    std::string out;
    if (!timeline.empty()) {
        out += "\n# What happens during the long run, and when.\n";
    }
    const TimelineStep none;
    for (const TimelineStep& step : timeline) {
        out += "[[timeline]]\n";
        for (const Row<TimelineStep>& row : kTimelineRows) {
            const SettingValue value = row.get(step);
            if (row.path == "timeline.at_s" || row.path == "timeline.action"
                || value != row.get(none)) {
                out += std::string{row.key()} + " = " + config::written(row, value) + "\n";
            }
        }
    }
    if (!criteria.empty()) {
        out += "\n# What the run must show to pass.\n";
    }
    for (const Criterion& c : criteria) {
        out += "[[criteria]]\nmeasure = " + config::written(kCriterionRows[0], c.measure) + "\n";
        if (c.at_least.has_value()) {
            out += "at_least = " + config::written(kCriterionRows[1], *c.at_least) + "\n";
        }
        if (c.at_most.has_value()) {
            out += "at_most = " + config::written(kCriterionRows[2], *c.at_most) + "\n";
        }
    }
    return out;
}

std::string scenario_markdown() {
    std::string out =
        "\n## The timeline: `[[timeline]]`\n\n"
        "Steps of a long run (`run.duration`), each at its time from the start of the schedule.\n\n"
        "| Key | Takes | Description |\n|---|---|---|\n";
    for (const Row<TimelineStep>& row : kTimelineRows) {
        out += "| `" + std::string{row.key()} + "` | " + config::takes(row) + " | "
               + std::string{row.description} + " |\n";
    }
    out += "\n| Action | Wants |\n|---|---|\n"
           "| `snapshot` | journal.dir, where it is written; its pause is `snapshot_pause_ms` |\n"
           "| `halt`, `resume` | `symbol` |\n"
           "| `move_symbol` | `symbol`, `shard` |\n"
           "| `cancel_account` | `user` |\n"
           "| `cancel_symbol` | `symbol` |\n"
           "| `set_mark_price` | `symbol`, `price`; workload.margin |\n"
           "| `rate` | `rate` |\n"
           "| `burst` | `count` |\n"
           "| `probe` | replication.enabled; the schedule waits for it |\n"
           "| `check_balances` | nothing; the schedule waits for it |\n";
    out += "\n## The criteria: `[[criteria]]`\n\n"
           "| Key | Description |\n|---|---|\n";
    for (const Row<Criterion>& row : kCriterionRows) {
        out += "| `" + std::string{row.key()} + "` | " + std::string{row.description} + " |\n";
    }
    out += "\n## The measures\n\n"
           "A criterion names one of these, or `answers.COMMAND.RESULT`: how many commands of a "
           "type got a result "
           "(`answers.SET_SYMBOL_STATUS.SUCCESS`), from the core's counts.\n\n"
           "| Measure | Unit | What |\n|---|---|---|\n";
    for (const Measure& m : kMeasures) {
        out += "| `" + std::string{m.name} + "` | " + std::string{m.unit} + " | "
               + std::string{m.what} + " |\n";
    }
    return out;
}

namespace {

std::string_view kind_name(SettingKind kind) {
    switch (kind) {
    case SettingKind::BOOL:
        return "bool";
    case SettingKind::INTEGER:
        return "integer";
    case SettingKind::UNSIGNED64:
        return "unsigned64";
    case SettingKind::REAL:
        return "real";
    case SettingKind::CHOICE:
        return "choice";
    case SettingKind::TEXT:
        return "text";
    case SettingKind::CPUS:
        return "cpus";
    }
    return "text";
}

} // namespace

std::string json_row(const RowShape& row,
                     std::string_view table,
                     std::string_view written_default) {
    std::string out = "{\"path\": " + json_string(row.path) + ", \"table\": " + json_string(table)
                      + ", \"class\": " + json_string(config::name_of(row.klass))
                      + ", \"kind\": " + json_string(kind_name(row.kind));
    if (!row.unit.empty()) {
        out += ", \"unit\": " + json_string(row.unit);
    }
    if (row.kind == SettingKind::INTEGER || row.kind == SettingKind::CPUS) {
        out += ", \"min\": " + std::to_string(row.min) + ", \"max\": " + std::to_string(row.max);
    } else if (row.kind == SettingKind::REAL) {
        out +=
            ", \"min\": " + json_number(row.real_min) + ", \"max\": " + json_number(row.real_max);
    }
    if (row.constraint != Constraint::NONE) {
        out += ", \"constraint\": "
               + json_string(row.constraint == Constraint::POWER_OF_TWO ? "power_of_two"
                                                                        : "power_of_two_or_zero");
    }
    if (!row.choices.empty()) {
        out += ", \"choices\": [";
        for (std::size_t i = 0; i < row.choices.size(); ++i) {
            out += (i == 0 ? "" : ", ") + json_string(row.choices[i]);
        }
        out += "]";
    }
    out += ", \"takes\": " + json_string(config::takes(row));
    if (!written_default.empty()) {
        out += ", \"default\": " + json_string(written_default);
    }
    return out + ", \"description\": " + json_string(row.description) + "}";
}

std::string scenario_json() {
    const TimelineStep step;
    std::string out = "\"timeline\": [";
    const char* comma = "\n  ";
    for (const Row<TimelineStep>& row : kTimelineRows) {
        out += comma + json_row(row, "timeline", config::written(row, row.get(step)));
        comma = ",\n  ";
    }
    out += "\n],\n\"criteria\": [";
    comma = "\n  ";
    for (const Row<Criterion>& row : kCriterionRows) {
        out += comma + json_row(row, "criteria", "");
        comma = ",\n  ";
    }
    out += "\n],\n\"measures\": [";
    comma = "\n  ";
    for (const Measure& m : kMeasures) {
        out += comma + std::string{"{\"name\": "} + json_string(m.name)
               + ", \"unit\": " + json_string(m.unit) + ", \"what\": " + json_string(m.what) + "}";
        comma = ",\n  ";
    }
    return out + "\n]\n";
}

std::string json_string(std::string_view text) {
    std::string out = "\"";
    for (const char c : text) {
        switch (c) {
        case '"':
            out += "\\\"";
            break;
        case '\\':
            out += "\\\\";
            break;
        case '\n':
            out += "\\n";
            break;
        case '\t':
            out += "\\t";
            break;
        case '\r':
            out += "\\r";
            break;
        default:
            if (static_cast<unsigned char>(c) < 0x20) {
                std::array<char, 8> hex{};
                std::snprintf(hex.data(), hex.size(), "\\u%04x",
                              static_cast<unsigned>(static_cast<unsigned char>(c)));
                out += hex.data();
            } else {
                out += c;
            }
        }
    }
    return out + "\"";
}

std::string json_number(double value) {
    return std::isfinite(value) ? number(value) : std::string{"null"};
}

} // namespace oeme::bench
