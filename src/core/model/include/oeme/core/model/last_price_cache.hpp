// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/common/bytes.hpp"
#include "oeme/core/model/state_hash.hpp"

#include <cstdint>
#include <limits>
#include <unordered_map>

namespace oeme::core {

/// The defaults mean "no market".
struct LastPrice {
    std::int64_t ask_price = std::numeric_limits<std::int64_t>::max();
    std::int64_t bid_price = 0;

    [[nodiscard]] constexpr bool has_bid() const noexcept { return bid_price != 0; }

    [[nodiscard]] constexpr bool has_ask() const noexcept {
        return ask_price != std::numeric_limits<std::int64_t>::max();
    }

    [[nodiscard]] friend constexpr bool operator==(const LastPrice&, const LastPrice&) = default;

    [[nodiscard]] constexpr StateHash state_hash() const noexcept {
        return hash_fields(ask_price, bid_price);
    }
};

class LastPriceCache {
public:
    [[nodiscard]] LastPrice get(std::int32_t symbol_id) const noexcept {
        const auto it = prices_.find(symbol_id);
        return it == prices_.end() ? LastPrice{} : it->second;
    }

    void update(std::int32_t symbol_id, const LastPrice& price) { prices_[symbol_id] = price; }

    [[nodiscard]] std::size_t size() const noexcept { return prices_.size(); }

    void reset() { prices_.clear(); }

    [[nodiscard]] StateHash state_hash() const {
        UnorderedHash hasher;
        for (const auto& [symbol_id, price] : prices_) {
            hasher.entry(symbol_id, price.state_hash());
        }
        return hasher.finish();
    }

    /// A count, then (symbol i32, ask i64, bid i64) per entry in key order.
    void write_snapshot(BytesWriter& out) const {
        out.write_i32(static_cast<std::int32_t>(prices_.size()));
        for (const auto* entry : in_key_order(prices_)) {
            out.write_i32(entry->first);
            out.write_i64(entry->second.ask_price);
            out.write_i64(entry->second.bid_price);
        }
    }

    [[nodiscard]] bool read_snapshot(BytesReader& in) {
        prices_.clear();
        const std::optional<std::int32_t> count = in.read_i32();
        if (!count.has_value() || *count < 0
            || static_cast<std::size_t>(*count) * 20U > in.remaining()) {
            return false;
        }
        for (std::int32_t i = 0; i < *count; ++i) {
            const auto symbol = in.read_i32();
            const auto ask = in.read_i64();
            const auto bid = in.read_i64();
            if (!symbol.has_value() || !ask.has_value() || !bid.has_value()) {
                return false;
            }
            prices_[*symbol] = LastPrice{.ask_price = *ask, .bid_price = *bid};
        }
        return true;
    }

private:
    std::unordered_map<std::int32_t, LastPrice> prices_;
};

} // namespace oeme::core
