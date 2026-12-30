// SPDX-License-Identifier: Apache-2.0

#pragma once

// No DPDK in this header: code that opens a port needs neither its headers nor its flags.

#include "oeme/core/replication/frame_link.hpp"

#include <array>
#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace oeme::dpdk {

using Mac = std::array<std::uint8_t, 6>;

[[nodiscard]] std::optional<Mac> parse_mac(std::string_view text);

struct DpdkPortConfig {
    /// Without the program name; only the first port opened in a process starts the EAL.
    std::vector<std::string> eal;
    std::uint16_t port = 0;
    Mac peer{};
    std::uint16_t ether_type = 0x88b5;
    std::uint16_t descriptors = 512;
    /// Some NICs lose the first frames after reporting the link up, hence `settle`.
    std::chrono::milliseconds link_wait{30'000};
    std::chrono::milliseconds settle{1'000};
};

[[nodiscard]] std::unique_ptr<core::FramePort> open_dpdk_port(const DpdkPortConfig& config);

bool start_eal(const std::vector<std::string>& eal);

[[nodiscard]] std::optional<Mac> port_mac(std::uint16_t port);

} // namespace oeme::dpdk
