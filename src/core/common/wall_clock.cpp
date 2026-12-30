// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/common/wall_clock.hpp"

namespace oeme::core {

namespace detail {
std::atomic<std::int64_t> wall_clock_floor_ns{0};
} // namespace detail

void hold_wall_clock_from(std::int64_t ns) noexcept {
    std::int64_t was = detail::wall_clock_floor_ns.load(std::memory_order_relaxed);
    while (
        was < ns
        && !detail::wall_clock_floor_ns.compare_exchange_weak(was, ns, std::memory_order_relaxed)) {
    }
}

void clear_wall_clock_floor() noexcept {
    detail::wall_clock_floor_ns.store(0, std::memory_order_relaxed);
}

} // namespace oeme::core
