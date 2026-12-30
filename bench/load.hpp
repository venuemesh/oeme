// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "options.hpp"

#include <cstdint>
#include <map>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace oeme::bench::load {

inline constexpr std::string_view kRunner = "oeme_load";

struct LoadArgs {
    std::string mode;
    std::string folder;
    std::string node_dir;
    std::uint16_t gateway_port = 9'500;
    std::string host;
    std::uint16_t port = 0;
    std::vector<std::pair<std::string, std::uint16_t>> more;
    std::int64_t reconnect_s = 120;
    std::string sessions;
    std::int64_t warmup_s = 10;
    std::string json;
    std::vector<std::string> bench;
};

[[nodiscard]] bool read_args(int argc, char** argv, LoadArgs& args);
int usage();

[[nodiscard]] std::string reference_of(const Options& options, const WorkloadConfig& workload);

int prepare(Options options, const LoadArgs& args);

struct LoadReport {
    std::map<std::string, double> values;
    bool passed = false;
};

int run(const Options& options, const LoadArgs& args, LoadReport* report = nullptr);

} // namespace oeme::bench::load
