// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/model/l2_market_data.hpp"

#include <numeric>

namespace oeme::core {
namespace {

std::int64_t total_volume(std::span<const L2Level> levels) noexcept {
    return std::accumulate(
        levels.begin(), levels.end(), std::int64_t{0},
        [](std::int64_t sum, const L2Level& level) noexcept { return sum + level.volume; });
}

} // namespace

L2MarketData::L2MarketData(std::int32_t depth) {
    const auto reserve = depth > 0 ? static_cast<std::size_t>(depth) : std::size_t{0};
    asks_.reserve(reserve);
    bids_.reserve(reserve);
}

void L2MarketData::clear() noexcept {
    asks_.clear();
    bids_.clear();
}

std::optional<std::int64_t> L2MarketData::best_ask_price() const noexcept {
    if (asks_.empty()) {
        return std::nullopt;
    }
    return asks_.front().price;
}

std::optional<std::int64_t> L2MarketData::best_bid_price() const noexcept {
    if (bids_.empty()) {
        return std::nullopt;
    }
    return bids_.front().price;
}

std::int64_t L2MarketData::total_volume_ask() const noexcept {
    return total_volume(asks_);
}

std::int64_t L2MarketData::total_volume_bid() const noexcept {
    return total_volume(bids_);
}

StateHash L2MarketData::state_hash() const noexcept {
    return OrderedHash{}.add(hash_stream(asks_)).add(hash_stream(bids_)).finish();
}

bool L2MarketData::validate_internal_state(bool may_cross) const noexcept {
    const auto level_is_sane = [](const L2Level& level) noexcept {
        return level.volume > 0 && level.orders > 0;
    };

    for (std::size_t i = 0; i < asks_.size(); ++i) {
        if (!level_is_sane(asks_[i])) {
            return false;
        }
        if (i > 0 && asks_[i].price <= asks_[i - 1].price) {
            return false;
        }
    }

    for (std::size_t i = 0; i < bids_.size(); ++i) {
        if (!level_is_sane(bids_[i])) {
            return false;
        }
        if (i > 0 && bids_[i].price >= bids_[i - 1].price) {
            return false;
        }
    }

    if (!may_cross && !asks_.empty() && !bids_.empty()
        && bids_.front().price >= asks_.front().price) {
        return false;
    }

    return true;
}

} // namespace oeme::core
