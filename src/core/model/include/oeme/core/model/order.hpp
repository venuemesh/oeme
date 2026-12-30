// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/model/enums.hpp"
#include "oeme/core/model/state_hash.hpp"

#include <compare>
#include <climits>
#include <cstdint>
#include <type_traits>

namespace oeme::core {

/// `timestamp` is excluded from the hash and equality, so runs compare equal.
struct Order {
    std::int64_t price = 0; ///< price steps
    std::int64_t size = 0; ///< lots, total
    std::int64_t filled = 0;
    std::int64_t reserve_bid_price = 0;
    std::int64_t order_id = 0;
    std::int64_t uid = 0;
    std::int64_t timestamp = 0;

    OrderAction action = OrderAction::ASK;
    bool post_only = false;
    SelfTradePrevention stp = SelfTradePrevention::VENUE;
    /// `order_flags::kResting` bits only.
    std::uint8_t flags = 0;

    [[nodiscard]] constexpr bool reduce_only() const noexcept {
        return (flags & order_flags::kReduceOnly) != 0;
    }
    [[nodiscard]] constexpr bool day() const noexcept { return (flags & order_flags::kDay) != 0; }

    [[nodiscard]] constexpr std::int64_t remaining() const noexcept { return size - filled; }

    [[nodiscard]] constexpr bool is_complete() const noexcept { return filled >= size; }

    [[nodiscard]] constexpr StateHash state_hash() const noexcept {
        const StateHash plain =
            hash_fields(order_id, action, price, size, reserve_bid_price, filled, uid);
        // Only when set, so a plain order keeps the plain hash.
        if (!post_only && stp == SelfTradePrevention::VENUE && flags == 0) {
            return plain;
        }
        const StateHash instructed = OrderedHash{}.add(plain).field(post_only).field(stp).finish();
        return flags == 0 ? instructed : OrderedHash{}.add(instructed).field(flags).finish();
    }

    [[nodiscard]] friend constexpr bool operator==(const Order& a, const Order& b) noexcept {
        return a.order_id == b.order_id && a.action == b.action && a.price == b.price
               && a.size == b.size && a.reserve_bid_price == b.reserve_bid_price
               && a.filled == b.filled && a.uid == b.uid && a.post_only == b.post_only
               && a.stp == b.stp && a.flags == b.flags;
    }
};

static_assert(sizeof(Order) == 64);
static_assert(alignof(Order) == 8);
static_assert(std::is_trivially_copyable_v<Order>);

/// Holds funds like a resting order.
struct StopOrder {
    std::int64_t order_id = 0;
    std::int64_t uid = 0;
    std::int64_t stop_price = 0;
    std::int64_t price = 0; ///< the limit, or a stop-market's worst price
    std::int64_t size = 0;
    std::int64_t reserve_bid_price = 0;
    std::int64_t timestamp = 0;
    std::int64_t trail = 0;
    OrderAction action = OrderAction::ASK;
    OrderType type = OrderType::STOP_LIMIT;
    SelfTradePrevention stp = SelfTradePrevention::VENUE;
    /// Every `order_flags` bit, unlike `Order::flags`.
    std::uint8_t flags = 0;

    [[nodiscard]] constexpr bool trailing() const noexcept {
        return (flags & order_flags::kTrailing) != 0;
    }
    [[nodiscard]] constexpr bool on_mark() const noexcept {
        return (flags & order_flags::kMarkTrigger) != 0;
    }

    [[nodiscard]] constexpr bool triggered_by(std::int64_t last_trade_price) const noexcept {
        return reached_by(last_trade_price, last_trade_price);
    }

    [[nodiscard]] constexpr bool reached_by(std::int64_t low, std::int64_t high) const noexcept {
        if (low <= 0) {
            return false;
        }
        return action == OrderAction::BID ? high >= stop_price : low <= stop_price;
    }

    [[nodiscard]] constexpr StateHash state_hash() const noexcept {
        const StateHash plain =
            hash_fields(order_id, uid, action, type, stop_price, price, size, reserve_bid_price);
        const StateHash instructed = stp == SelfTradePrevention::VENUE
                                         ? plain
                                         : OrderedHash{}.add(plain).field(stp).finish();
        return flags == 0 ? instructed
                          : OrderedHash{}.add(instructed).field(flags).field(trail).finish();
    }

    [[nodiscard]] friend constexpr bool operator==(const StopOrder& a,
                                                   const StopOrder& b) noexcept {
        return a.order_id == b.order_id && a.uid == b.uid && a.stop_price == b.stop_price
               && a.price == b.price && a.size == b.size
               && a.reserve_bid_price == b.reserve_bid_price && a.action == b.action
               && a.type == b.type && a.stp == b.stp && a.flags == b.flags && a.trail == b.trail;
    }

    [[nodiscard]] constexpr Order as_order() const noexcept {
        Order out{};
        out.order_id = order_id;
        out.uid = uid;
        out.action = action;
        out.price = price;
        out.size = size;
        out.reserve_bid_price = reserve_bid_price;
        out.timestamp = timestamp;
        out.stp = stp;
        out.flags = static_cast<std::uint8_t>(flags & order_flags::kResting);
        return out;
    }
};

[[nodiscard]] constexpr std::int64_t trailing_trigger(OrderAction action,
                                                      std::int64_t reference,
                                                      std::int64_t trail) noexcept {
    if (action == OrderAction::BID) {
        std::int64_t out = 0;
        return __builtin_add_overflow(reference, trail, &out) ? INT64_MAX : out;
    }
    const std::int64_t out = reference - trail;
    return out < 1 ? 1 : out;
}

struct IcebergSlice {
    std::int64_t display_size = 0;
    std::int64_t visible = 0;

    friend constexpr bool operator==(const IcebergSlice&, const IcebergSlice&) noexcept = default;

    [[nodiscard]] constexpr bool fits(std::int64_t remaining) const noexcept {
        return display_size > 0 && visible > 0 && visible <= display_size && visible <= remaining;
    }
};

/// Ordered by time, then order id, as books sweep them.
struct OrderExpiry {
    std::int64_t expire_time = 0;
    std::int64_t order_id = 0;

    friend constexpr auto operator<=>(const OrderExpiry&, const OrderExpiry&) noexcept = default;

    [[nodiscard]] constexpr StateHash state_hash() const noexcept {
        return hash_fields(expire_time, order_id);
    }
};

} // namespace oeme::core
