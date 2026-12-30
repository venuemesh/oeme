// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "oeme/core/common/failpoint.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>

namespace oeme::core {

namespace detail {
/// One per process: a process runs one node.
extern std::atomic<std::int64_t> wall_clock_floor_ns;
} // namespace detail

/// Unfloored, for comparing hosts' clocks; anything that stamps uses `wall_clock_ns`.
[[nodiscard]] inline std::int64_t wall_clock_reading_ns() noexcept {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::system_clock::now().time_since_epoch())
               .count()
           + failpoint::wall_clock_offset_ns();
}

/// Floored, so a node serving after a promotion or recovery never stamps behind its last stamp.
[[nodiscard]] inline std::int64_t wall_clock_ns() noexcept {
    const std::int64_t reading = wall_clock_reading_ns();
    const std::int64_t floor = detail::wall_clock_floor_ns.load(std::memory_order_relaxed);
    return reading > floor ? reading : floor;
}

void hold_wall_clock_from(std::int64_t ns) noexcept;

[[nodiscard]] inline std::int64_t wall_clock_floor() noexcept {
    return detail::wall_clock_floor_ns.load(std::memory_order_relaxed);
}

void clear_wall_clock_floor() noexcept;

} // namespace oeme::core
