// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/common/platform.hpp"

#include <chrono>
#include <cstdint>

namespace oeme::core {

/// Assumes an invariant TSC.
class TickRate {
public:
    TickRate() noexcept : ticks0_{platform::ticks()}, nanos0_{steady_nanos()} {}

    [[nodiscard]] double ticks_per_second() const noexcept {
        const std::uint64_t ticks = platform::ticks() - ticks0_;
        const std::int64_t nanos = steady_nanos() - nanos0_;
        if (nanos < kLeast) {
            return 1e9;
        }
        return static_cast<double>(ticks) * 1e9 / static_cast<double>(nanos);
    }

private:
    static constexpr std::int64_t kLeast = 1'000'000;

    [[nodiscard]] static std::int64_t steady_nanos() noexcept {
        return std::chrono::duration_cast<std::chrono::nanoseconds>(
                   std::chrono::steady_clock::now().time_since_epoch())
            .count();
    }

    std::uint64_t ticks0_;
    std::int64_t nanos0_;
};

} // namespace oeme::core
