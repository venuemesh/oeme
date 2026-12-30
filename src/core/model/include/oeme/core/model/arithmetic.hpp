// SPDX-License-Identifier: Apache-2.0

#pragma once

// These wrap on overflow on purpose, through unsigned, so UBSan stays quiet without -fwrapv.

#include "oeme/core/model/symbol_specification.hpp"

#include <cstdint>

namespace oeme::core {

[[nodiscard]] constexpr std::uint64_t wrap(std::int64_t value) noexcept {
    return static_cast<std::uint64_t>(value);
}

[[nodiscard]] constexpr std::int64_t unwrap(std::uint64_t value) noexcept {
    return static_cast<std::int64_t>(value);
}

[[nodiscard]] constexpr std::int64_t amount_ask(std::int64_t size,
                                                const CoreSymbolSpecification& spec) noexcept {
    return unwrap(wrap(size) * wrap(spec.base_scale_k));
}

[[nodiscard]] constexpr std::int64_t amount_bid(std::int64_t size,
                                                std::int64_t price,
                                                const CoreSymbolSpecification& spec) noexcept {
    return unwrap(wrap(size) * (wrap(price) * wrap(spec.quote_scale_k)));
}

/// The fee is per lot at `price`, so a hold and its release agree lot for lot in either fee mode.
[[nodiscard]] constexpr std::int64_t amount_bid_taker_fee(
    std::int64_t size,
    std::int64_t price,
    const CoreSymbolSpecification& spec) noexcept {
    return unwrap(wrap(size)
                  * (wrap(price) * wrap(spec.quote_scale_k) + wrap(spec.taker_fee_at(price))));
}

/// The budget is already a total, so only the fee scales with size.
[[nodiscard]] constexpr std::int64_t amount_bid_taker_fee_for_budget(
    std::int64_t size,
    std::int64_t budget_in_steps,
    const CoreSymbolSpecification& spec) noexcept {
    return unwrap(wrap(budget_in_steps) * wrap(spec.quote_scale_k)
                  + wrap(spec.budget_fee_hold(size, budget_in_steps)));
}

} // namespace oeme::core
