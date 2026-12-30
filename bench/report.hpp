// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "scenario.hpp"

#include "oeme/core/common/build_info.hpp"
#include "oeme/core/common/latency_histogram.hpp"
#include "oeme/core/pipeline/core_counters.hpp"

#include <sys/utsname.h>

#include <cstdint>
#include <fstream>
#include <iostream>
#include <map>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#ifndef OEME_BENCH_REVISION
#define OEME_BENCH_REVISION "unknown"
#endif
#ifndef OEME_BENCH_FLAGS
#define OEME_BENCH_FLAGS "unknown"
#endif

namespace oeme::bench {

namespace detail {

[[nodiscard]] inline std::string first_line(const char* path) {
    std::ifstream file{path};
    std::string line;
    std::getline(file, line);
    return line;
}

[[nodiscard]] inline std::string field(const char* path, const std::string& key) {
    std::ifstream file{path};
    std::string line;
    while (std::getline(file, line)) {
        if (line.rfind(key, 0) == 0) {
            const std::size_t colon = line.find(':');
            if (colon == std::string::npos) {
                return "";
            }
            std::size_t from = colon + 1;
            while (from < line.size() && (line[from] == ' ' || line[from] == '\t')) {
                ++from;
            }
            return line.substr(from);
        }
    }
    return "";
}

} // namespace detail

class Report {
public:
    Report() {
        add("revision", OEME_BENCH_REVISION);
        add("compiler", std::string{oeme::core::build_info().compiler});
        add("build", std::string{oeme::core::build_info().build_type}
                         + (oeme::core::build_info().lto ? ", LTO" : ""));
        add("flags", OEME_BENCH_FLAGS);
        add("cpu", detail::field("/proc/cpuinfo", "model name"));
        add("cpus_online", detail::first_line("/sys/devices/system/cpu/online"));
        const std::string isolated = detail::first_line("/sys/devices/system/cpu/isolated");
        add("cpus_isolated", isolated.empty() ? "none" : isolated);
        const std::string smt = detail::first_line("/sys/devices/system/cpu/smt/active");
        add("smt", smt == "1" ? "on" : smt == "0" ? "off" : "unknown");
        add("l3_shared_by",
            detail::first_line("/sys/devices/system/cpu/cpu0/cache/index3/shared_cpu_list"));
        add("l3_size", detail::first_line("/sys/devices/system/cpu/cpu0/cache/index3/size"));
        add("memory", detail::field("/proc/meminfo", "MemTotal"));
        add("huge_pages", detail::first_line("/sys/kernel/mm/transparent_hugepage/enabled"));
        add("governor",
            detail::first_line("/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor"));
        utsname name{};
        if (::uname(&name) == 0) {
            add("kernel", std::string{name.sysname} + " " + name.release);
            add("host", name.machine);
        }
    }

    void add(const std::string& key, const std::string& value) { lines_.emplace_back(key, value); }

    template <typename Number>
    void add_number(const std::string& key, Number value) {
        std::ostringstream text;
        text << value;
        add(key, text.str());
    }

    void run(const std::string& what, std::size_t index, double value, const std::string& unit) {
        std::ostringstream text;
        text << what << ' ' << index << ' ' << value << ' ' << unit;
        runs_.push_back(text.str());
        json_runs_.push_back("{\"what\": " + json_string(what) + ", \"index\": "
                             + std::to_string(index) + ", \"value\": " + json_number(value)
                             + ", \"unit\": " + json_string(unit) + "}");
    }

    void measure(const std::string& name, double value) { measures_[name] = value; }
    [[nodiscard]] const std::map<std::string, double>& measures() const noexcept {
        return measures_;
    }

    void answers(const oeme::core::AnswerCounts& counts) {
        using oeme::core::AnswerCounts;
        for (std::size_t c = 0; c < AnswerCounts::kCommands; ++c) {
            for (std::size_t r = 0; r < AnswerCounts::kResults; ++r) {
                if (const std::uint64_t n = counts.at(c, r); n != 0) {
                    measure("answers." + std::string{AnswerCounts::command_name(c)} + "."
                                + std::string{AnswerCounts::result_name(r)},
                            static_cast<double>(n));
                }
            }
        }
    }

    /// Flushed at once so that a run that dies still leaves its minutes.
    void minute(const std::string& object) {
        minutes_.push_back(object);
        if (minutes_file_.is_open()) {
            minutes_file_ << object << '\n';
            minutes_file_.flush();
        }
    }
    [[nodiscard]] bool open_minutes(const std::string& path) {
        minutes_file_.open(path, std::ios::trunc);
        return static_cast<bool>(minutes_file_);
    }

    void step(const std::string& object) { steps_.push_back(object); }

    struct Scenario {
        std::string name;
        std::string about;
        std::string file;
        std::string configuration;
        std::string fingerprint;
        std::vector<Verdict> verdicts;
    };

    [[nodiscard]] bool write_json(const std::string& path, const Scenario& scenario) const {
        std::ofstream out{path};
        if (!out) {
            return false;
        }
        out << "{\n  \"format\": \"oeme-bench-report 1\",\n";
        out << "  \"scenario\": {\"name\": " << json_string(scenario.name)
            << ", \"about\": " << json_string(scenario.about)
            << ", \"file\": " << json_string(scenario.file) << "},\n";
        out << "  \"description\": {";
        std::map<std::string, int> seen;
        for (std::size_t i = 0; i < lines_.size(); ++i) {
            const int n = ++seen[lines_[i].first];
            const std::string key =
                n == 1 ? lines_[i].first : lines_[i].first + "#" + std::to_string(n);
            out << (i == 0 ? "\n    " : ",\n    ") << json_string(key) << ": "
                << json_string(lines_[i].second);
        }
        out << "\n  },\n";
        out << "  \"configuration\": {\"fingerprint\": " << json_string(scenario.fingerprint)
            << ", \"text\": " << json_string(scenario.configuration) << "},\n";
        out << "  \"measures\": {";
        bool first = true;
        for (const auto& [name, value] : measures_) {
            out << (first ? "\n    " : ",\n    ") << json_string(name) << ": "
                << json_number(value);
            first = false;
        }
        out << "\n  },\n";
        const auto list = [&out](const char* name, const std::vector<std::string>& objects,
                                 bool last = false) {
            out << "  \"" << name << "\": [";
            for (std::size_t i = 0; i < objects.size(); ++i) {
                out << (i == 0 ? "\n    " : ",\n    ") << objects[i];
            }
            out << (objects.empty() ? "]" : "\n  ]") << (last ? "\n" : ",\n");
        };
        list("runs", json_runs_);
        list("minutes", minutes_);
        list("timeline", steps_);
        std::vector<std::string> criteria;
        bool passed = true;
        for (const Verdict& v : scenario.verdicts) {
            std::string object = "{\"measure\": " + json_string(v.criterion.measure);
            if (v.criterion.at_least.has_value()) {
                object += ", \"at_least\": " + json_number(*v.criterion.at_least);
            }
            if (v.criterion.at_most.has_value()) {
                object += ", \"at_most\": " + json_number(*v.criterion.at_most);
            }
            object += ", \"value\": "
                      + (v.value.has_value() ? json_number(*v.value) : std::string{"null"})
                      + ", \"passed\": " + (v.passed ? "true" : "false") + "}";
            criteria.push_back(std::move(object));
            passed = passed && v.passed;
        }
        list("criteria", criteria);
        out << "  \"verdict\": \""
            << (scenario.verdicts.empty() ? "none"
                : passed                  ? "pass"
                                          : "fail")
            << "\"\n}\n";
        return static_cast<bool>(out);
    }

    void histogram(const std::string& name, const oeme::core::LatencyHistogram& histogram) {
        histogram.for_each_bucket([&](std::int64_t floor, std::uint64_t count) {
            std::ostringstream text;
            text << name << ' ' << floor << ' ' << count;
            buckets_.push_back(text.str());
        });
    }

    void print(std::ostream& out) const {
        out << "  result description\n";
        for (const auto& [key, value] : lines_) {
            out << "    " << key << ": " << value << "\n";
        }
        out << "\n";
    }

    [[nodiscard]] bool write(const std::string& path) const {
        std::ofstream out{path};
        if (!out) {
            return false;
        }
        out << "# oeme_bench result: key value lines, then 'run <what> <index> <value> "
               "<unit>',\n"
            << "# then 'histogram <name> <bucket floor ns> <count>' for every non-empty bucket\n";
        for (const auto& [key, value] : lines_) {
            out << key << ' ' << value << '\n';
        }
        for (const std::string& line : runs_) {
            out << "run " << line << '\n';
        }
        for (const std::string& line : buckets_) {
            out << "histogram " << line << '\n';
        }
        return static_cast<bool>(out);
    }

private:
    std::vector<std::pair<std::string, std::string>> lines_;
    std::vector<std::string> runs_;
    std::vector<std::string> buckets_;
    std::vector<std::string> json_runs_;
    std::map<std::string, double> measures_;
    std::vector<std::string> minutes_;
    std::vector<std::string> steps_;
    std::ofstream minutes_file_;
};

} // namespace oeme::bench
