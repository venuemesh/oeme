// SPDX-License-Identifier: Apache-2.0

#pragma once

// Each book finds its clearing price on its own, so the naive book stays an oracle for the lean.

#include "oeme/core/model/order_validation.hpp"
#include "oeme/core/model/state_hash.hpp"

#include <cstdint>

namespace oeme::core {

struct AuctionState {
    std::int32_t halt_bps = 0; ///< of the reference price; 0 for no halt
    std::int64_t halt_auction_ns = 0; ///< book time
    /// 0: the reference moves only at an uncross.
    std::int64_t reference_every_ns = 0;
    /// 0 for none yet, which leaves the band off.
    std::int64_t reference_price = 0;
    std::int64_t reference_time = 0;
    /// 0 for an auction an operator ends.
    std::int64_t auction_end = 0;

    [[nodiscard]] constexpr bool any() const noexcept {
        return halt_bps != 0 || halt_auction_ns != 0 || reference_every_ns != 0
               || reference_price != 0 || reference_time != 0 || auction_end != 0;
    }

    [[nodiscard]] constexpr StateHash state_hash() const noexcept {
        return hash_fields(halt_bps, halt_auction_ns, reference_every_ns, reference_price,
                           reference_time, auction_end);
    }

    [[nodiscard]] friend constexpr bool operator==(const AuctionState&,
                                                   const AuctionState&) noexcept = default;
};

[[nodiscard]] constexpr PriceBand halt_band(const AuctionState& state, std::int64_t tick) noexcept {
    return dynamic_band(state.halt_bps, state.reference_price, tick);
}

struct ClearingPoint {
    std::int64_t price = 0;
    std::int64_t volume = 0; ///< hidden lots included
    std::int64_t imbalance = 0;
};

[[nodiscard]] constexpr bool clears_better(const ClearingPoint& a,
                                           const ClearingPoint& b,
                                           std::int64_t reference) noexcept {
    if (a.volume != b.volume) {
        return a.volume > b.volume;
    }
    if (a.imbalance != b.imbalance) {
        return a.imbalance < b.imbalance;
    }
    if (reference > 0) {
        const std::int64_t da = a.price > reference ? a.price - reference : reference - a.price;
        const std::int64_t db = b.price > reference ? b.price - reference : reference - b.price;
        if (da != db) {
            return da < db;
        }
    }
    return a.price < b.price;
}

[[nodiscard]] constexpr std::int64_t price_step(std::int64_t price_tick) noexcept {
    return price_tick > 1 ? price_tick : 1;
}

/// A non-post-only order takes from a post-only one; else the later order takes, the ask on a tie.
[[nodiscard]] constexpr bool bid_takes(bool bid_post_only,
                                       std::int64_t bid_time,
                                       bool ask_post_only,
                                       std::int64_t ask_time) noexcept {
    if (bid_post_only != ask_post_only) {
        return ask_post_only;
    }
    return bid_time > ask_time;
}

} // namespace oeme::core
