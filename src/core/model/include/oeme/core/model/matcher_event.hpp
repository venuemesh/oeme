// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/model/enums.hpp"
#include "oeme/core/model/state_hash.hpp"

#include <cstdint>
#include <type_traits>

namespace oeme::core {

/// An index, not a pointer, so it survives the pool growing.
using EventRef = std::uint32_t;

inline constexpr EventRef kNoEvent = 0xFFFF'FFFFU;

struct MatcherTradeEvent {
    /// TRADE: the maker's price. REDUCE: the reduced order's price. REJECT: the taker's price.
    std::int64_t price = 0;

    /// TRADE: lots traded. REDUCE: lots released. REJECT: lots left unmatched.
    std::int64_t size = 0;

    /// The price the buyer reserved funds at, whichever side is the taker.
    std::int64_t bidder_hold_price = 0;

    std::int64_t matched_order_id = 0;
    std::int64_t matched_order_uid = 0;

    /// TRADE only: gapless per symbol from 1.
    std::int64_t trade_id = 0;

    std::int32_t section = 0;

    EventRef next = kNoEvent;

    MatcherEventType event_type = MatcherEventType::TRADE;

    bool active_order_completed = false;

    bool matched_order_completed = false;

    RejectReason reason = RejectReason::NONE;

    [[nodiscard]] constexpr StateHash state_hash() const noexcept {
        return hash_fields(event_type, section, active_order_completed, matched_order_id,
                           matched_order_uid, matched_order_completed, price, size,
                           bidder_hold_price, reason, trade_id);
    }

    [[nodiscard]] friend constexpr bool operator==(const MatcherTradeEvent& a,
                                                   const MatcherTradeEvent& b) noexcept {
        return a.event_type == b.event_type && a.section == b.section
               && a.active_order_completed == b.active_order_completed
               && a.matched_order_id == b.matched_order_id
               && a.matched_order_uid == b.matched_order_uid
               && a.matched_order_completed == b.matched_order_completed && a.price == b.price
               && a.size == b.size && a.bidder_hold_price == b.bidder_hold_price
               && a.reason == b.reason && a.trade_id == b.trade_id;
    }

    [[nodiscard]] constexpr bool validate_internal_state() const noexcept {
        if (size < 0) {
            return false;
        }
        if ((event_type == MatcherEventType::REJECT) != (reason != RejectReason::NONE)) {
            return false;
        }
        if ((event_type == MatcherEventType::TRADE) != (trade_id > 0)) {
            return false;
        }

        switch (event_type) {
        case MatcherEventType::REJECT:
            return active_order_completed && matched_order_id == 0 && !matched_order_completed;
        case MatcherEventType::REDUCE:
            return matched_order_id == 0 && !matched_order_completed;
        case MatcherEventType::MASS_CANCEL_ASK:
        case MatcherEventType::MASS_CANCEL_BID:
        case MatcherEventType::EXPIRED_ASK:
        case MatcherEventType::EXPIRED_BID:
        case MatcherEventType::SELF_TRADE_CANCEL:
            // Not the id: zero is a valid id.
            return matched_order_completed && !active_order_completed;
        case MatcherEventType::STOP_ACTIVATED_ASK:
        case MatcherEventType::STOP_ACTIVATED_BID:
        case MatcherEventType::UNCROSS_ASK:
        case MatcherEventType::UNCROSS_BID:
            return !active_order_completed && !matched_order_completed && size > 0;
        case MatcherEventType::STATUS_CHANGED:
            return !active_order_completed && !matched_order_completed && matched_order_id == 0;
        case MatcherEventType::TRADE:
        case MatcherEventType::BINARY_EVENT:
            return true;
        }
        return false;
    }
};

static_assert(sizeof(MatcherTradeEvent) == 64);
static_assert(alignof(MatcherTradeEvent) == 8);
static_assert(std::is_trivially_copyable_v<MatcherTradeEvent>);

} // namespace oeme::core
