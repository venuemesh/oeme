// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/model/state_hash.hpp"

#include <algorithm>
#include <cstdint>
#include <optional>
#include <span>
#include <vector>

namespace oeme::core {

struct L2Level {
    std::int64_t price = 0;
    std::int64_t volume = 0;
    std::int64_t orders = 0;

    [[nodiscard]] friend constexpr bool operator==(const L2Level&, const L2Level&) = default;

    [[nodiscard]] constexpr StateHash state_hash() const noexcept {
        return hash_fields(price, volume, orders);
    }
};

/// Asks ascending, bids descending.
class L2MarketData {
public:
    static constexpr std::int32_t kDefaultDepth = 32;

    explicit L2MarketData(std::int32_t depth = kDefaultDepth);

    /// Keeps the storage, `timestamp` and `reference_seq`.
    void clear() noexcept;

    void add_ask(L2Level level) { asks_.push_back(level); }
    void add_bid(L2Level level) { bids_.push_back(level); }

    [[nodiscard]] std::span<const L2Level> asks() const noexcept { return asks_; }
    [[nodiscard]] std::span<const L2Level> bids() const noexcept { return bids_; }

    [[nodiscard]] std::int32_t ask_count() const noexcept {
        return static_cast<std::int32_t>(asks_.size());
    }
    [[nodiscard]] std::int32_t bid_count() const noexcept {
        return static_cast<std::int32_t>(bids_.size());
    }

    [[nodiscard]] std::optional<std::int64_t> best_ask_price() const noexcept;
    [[nodiscard]] std::optional<std::int64_t> best_bid_price() const noexcept;

    [[nodiscard]] std::int64_t total_volume_ask() const noexcept;
    [[nodiscard]] std::int64_t total_volume_bid() const noexcept;

    // Set by the publisher; excluded from equality and the state hash.
    std::int64_t timestamp = 0;
    std::int64_t reference_seq = 0;

    [[nodiscard]] StateHash state_hash() const noexcept;

    [[nodiscard]] bool validate_internal_state(bool may_cross = false) const noexcept;

    [[nodiscard]] friend bool operator==(const L2MarketData& a, const L2MarketData& b) noexcept {
        return std::ranges::equal(a.asks_, b.asks_) && std::ranges::equal(a.bids_, b.bids_);
    }

    [[nodiscard]] std::size_t reserved_depth() const noexcept { return asks_.capacity(); }

private:
    std::vector<L2Level> asks_;
    std::vector<L2Level> bids_;
};

} // namespace oeme::core
