// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "oeme/config/node_config.hpp"

#include <cstdint>
#include <functional>
#include <optional>
#include <set>
#include <string>
#include <vector>

namespace oeme::app {

struct BoundPort {
    std::string setting;
    std::string address;
    std::int64_t port = 0;
};

/// Includes the ports a standby binds only once promoted.
[[nodiscard]] std::vector<BoundPort> bound_ports(const config::NodeConfig& config);

struct HostFacts {
    std::set<std::int64_t> online;
    std::set<std::int64_t> allowed;
    std::set<std::int64_t> isolated;
    struct Clock {
        bool synchronised = false;
        std::int64_t max_error_us = 0;
    };
    std::optional<Clock> clock;
    /// The statfs magic of the journal folder's file system.
    std::optional<std::int64_t> journal_fs;
    std::uint64_t journal_free_bytes = 0;
    std::uint64_t open_files = 0;
    std::uint64_t core_bytes = 0; ///< ~0 for unlimited
    struct Port {
        BoundPort port;
        std::string error;
    };
    std::vector<Port> ports;
};

[[nodiscard]] HostFacts read_host(const config::NodeConfig& config);

struct HostLine {
    enum class Level : std::uint8_t { PASS, WARN, FAIL };
    Level level = Level::PASS;
    std::string text;
};

[[nodiscard]] std::vector<HostLine> host_check(const config::NodeConfig& config,
                                               const HostFacts& facts);

[[nodiscard]] std::string host_report(const std::vector<HostLine>& lines);

} // namespace oeme::app
