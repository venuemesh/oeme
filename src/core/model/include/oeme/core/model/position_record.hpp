// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/model/enums.hpp"
#include "oeme/core/model/last_price_cache.hpp"
#include "oeme/core/model/symbol_specification.hpp"
#include "oeme/core/model/state_hash.hpp"

#include <algorithm>
#include <cstdint>
#include <limits>
#include <optional>
#include <type_traits>

namespace oeme::core {

/// A summed size times an operator's price may pass 64 bits: compute wide, saturate into 64.
namespace wide {

__extension__ typedef __int128 Int;

/// Short of INT64_MIN, so a negation or difference of saturated values still fits in 128.
[[nodiscard]] constexpr std::int64_t saturate(Int value) noexcept {
    constexpr Int kMost = std::numeric_limits<std::int64_t>::max();
    return static_cast<std::int64_t>(std::clamp(value, -kMost, kMost));
}

} // namespace wide

struct SymbolPositionRecord {
    std::int64_t open_volume = 0;
    std::int64_t open_price_sum = 0; ///< sum over fills of price * size
    std::int64_t profit = 0; ///< realised, not yet moved to the balance
    std::int64_t pending_sell_size = 0;
    std::int64_t pending_buy_size = 0;

    /// Not serialised and not hashed: the owning profile implies it.
    std::int64_t uid = 0;

    std::int32_t symbol = 0;
    std::int32_t currency = 0;

    PositionDirection direction = PositionDirection::EMPTY;

    [[nodiscard]] constexpr bool is_empty() const noexcept {
        return direction == PositionDirection::EMPTY && pending_sell_size == 0
               && pending_buy_size == 0;
    }

    [[nodiscard]] constexpr std::int64_t average_open_price() const noexcept {
        return open_volume == 0 ? 0 : open_price_sum / open_volume;
    }

    [[nodiscard]] constexpr bool validate_internal_state() const noexcept {
        if (direction == PositionDirection::EMPTY) {
            if (open_volume != 0 || open_price_sum != 0) {
                return false;
            }
        } else if (open_volume <= 0) {
            // The price sum may be <= 0: a partial close takes off the trade price, not the entry.
            return false;
        }
        return pending_sell_size >= 0 && pending_buy_size >= 0;
    }

    [[nodiscard]] constexpr StateHash state_hash() const noexcept {
        return hash_fields(symbol, currency, direction, open_volume, open_price_sum, profit,
                           pending_sell_size, pending_buy_size);
    }

    [[nodiscard]] constexpr std::int64_t signed_open_volume() const noexcept {
        return open_volume * multiplier(direction);
    }

    [[nodiscard]] constexpr std::int64_t required_margin(
        const MarginPerLot& per_lot) const noexcept {
        __extension__ typedef __int128 Wide;
        const Wide signed_volume = signed_open_volume();
        const Wide risk_buy = Wide{per_lot.buy} * (Wide{pending_buy_size} + signed_volume);
        const Wide risk_sell = Wide{per_lot.sell} * (Wide{pending_sell_size} - signed_volume);
        constexpr Wide kMost = std::numeric_limits<std::int64_t>::max();
        return static_cast<std::int64_t>(std::min(std::max(risk_buy, risk_sell), kMost));
    }

    [[nodiscard]] constexpr std::int64_t required_margin(
        const CoreSymbolSpecification& spec) const noexcept {
        return required_margin(spec.margin_per_lot(0));
    }

    // 128 bits: a wrapped margin could read as "no increase"; past 64 it saturates to INT64_MAX.
    [[nodiscard]] constexpr std::optional<std::int64_t> required_margin_for_order(
        const MarginPerLot& per_lot,
        OrderAction action,
        std::int64_t size) const noexcept {
        __extension__ typedef __int128 Wide;
        const Wide signed_volume = signed_open_volume();
        Wide margin_buy = Wide{per_lot.buy} * (Wide{pending_buy_size} + signed_volume);
        Wide margin_sell = Wide{per_lot.sell} * (Wide{pending_sell_size} - signed_volume);
        const Wide current = std::max(margin_buy, margin_sell);

        if (action == OrderAction::BID) {
            margin_buy += Wide{per_lot.buy} * size;
        } else {
            margin_sell += Wide{per_lot.sell} * size;
        }

        const Wide updated = std::max(margin_buy, margin_sell);
        if (updated <= current) {
            return std::nullopt;
        }
        constexpr Wide kMost = std::numeric_limits<std::int64_t>::max();
        return static_cast<std::int64_t>(std::min(updated, kMost));
    }

    [[nodiscard]] constexpr std::optional<std::int64_t> required_margin_for_order(
        const CoreSymbolSpecification& spec,
        OrderAction action,
        std::int64_t size) const noexcept {
        return required_margin_for_order(spec.margin_per_lot(0), action, size);
    }

    // No market on that side: valued at its own margin, so profit minus margin nets to zero.
    [[nodiscard]] constexpr std::int64_t estimate_profit(const MarginPerLot& per_lot,
                                                         const LastPrice& last) const noexcept {
        const wide::Int volume = open_volume;
        switch (direction) {
        case PositionDirection::EMPTY:
            return profit;
        case PositionDirection::LONG:
            return wide::saturate(profit
                                  + (last.has_bid() ? volume * last.bid_price - open_price_sum
                                                    : volume * per_lot.buy));
        case PositionDirection::SHORT:
            return wide::saturate(profit
                                  + (last.has_ask() ? open_price_sum - volume * last.ask_price
                                                    : volume * per_lot.sell));
        }
        return profit;
    }

    [[nodiscard]] constexpr std::int64_t estimate_profit(const CoreSymbolSpecification& spec,
                                                         const LastPrice& last) const noexcept {
        return estimate_profit(spec.margin_per_lot(0), last);
    }

    /// Against an account, not an order, so nothing pending is released.
    constexpr std::int64_t close_at(OrderAction action,
                                    std::int64_t size,
                                    std::int64_t price) noexcept {
        return close_against(action, size, price);
    }

    /// A symbol without margin bounds nothing else.
    [[nodiscard]] constexpr bool can_hold(OrderAction action, std::int64_t size) const noexcept {
        std::int64_t out = 0;
        return !__builtin_add_overflow(
            action == OrderAction::ASK ? pending_sell_size : pending_buy_size, size, &out);
    }

    constexpr void pending_hold(OrderAction action, std::int64_t size) noexcept {
        if (action == OrderAction::ASK) {
            pending_sell_size += size;
        } else {
            pending_buy_size += size;
        }
    }

    constexpr void pending_release(OrderAction action, std::int64_t size) noexcept {
        if (action == OrderAction::ASK) {
            pending_sell_size -= size;
        } else {
            pending_buy_size -= size;
        }
    }

    /// The fee is charged on the returned, newly opened size.
    constexpr std::int64_t update_for_margin_trade(OrderAction action,
                                                   std::int64_t size,
                                                   std::int64_t price) noexcept {
        pending_release(action, size);
        const std::int64_t to_open = close_against(action, size, price);
        if (to_open > 0) {
            open_more(action, to_open, price);
        }
        return to_open;
    }

    [[nodiscard]] friend constexpr bool operator==(const SymbolPositionRecord& a,
                                                   const SymbolPositionRecord& b) noexcept {
        return a.symbol == b.symbol && a.currency == b.currency && a.direction == b.direction
               && a.open_volume == b.open_volume && a.open_price_sum == b.open_price_sum
               && a.profit == b.profit && a.pending_sell_size == b.pending_sell_size
               && a.pending_buy_size == b.pending_buy_size;
    }

private:
    // Profit is realised only when flattened, not on a partial close.
    constexpr std::int64_t close_against(OrderAction action,
                                         std::int64_t trade_size,
                                         std::int64_t trade_price) noexcept {
        if (direction == PositionDirection::EMPTY || direction == direction_of(action)) {
            return trade_size;
        }

        if (open_volume > trade_size) {
            open_volume -= trade_size;
            open_price_sum = wide::saturate(open_price_sum - wide::Int{trade_size} * trade_price);
            return 0;
        }

        profit = wide::saturate(profit
                                + (wide::Int{open_volume} * trade_price - open_price_sum)
                                      * multiplier(direction));
        open_price_sum = 0;
        direction = PositionDirection::EMPTY;
        const std::int64_t opened = trade_size - open_volume;
        open_volume = 0;
        return opened;
    }

    constexpr void open_more(OrderAction action,
                             std::int64_t size_to_open,
                             std::int64_t trade_price) noexcept {
        open_volume += size_to_open;
        open_price_sum = wide::saturate(open_price_sum + wide::Int{trade_price} * size_to_open);
        direction = direction_of(action);
    }
};

static_assert(sizeof(SymbolPositionRecord) == 64);
static_assert(alignof(SymbolPositionRecord) == 8);
static_assert(std::is_trivially_copyable_v<SymbolPositionRecord>);

} // namespace oeme::core
