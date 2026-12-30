// SPDX-License-Identifier: Apache-2.0
#include "oeme/gateway/trade_history.hpp"

#include <algorithm>

namespace oeme::gateway {

TradeHistory::TradeHistory(std::size_t per_symbol)
    : per_symbol_{std::max<std::size_t>(per_symbol, 1)} {}

void TradeHistory::record(std::int32_t symbol, const wire::TradeRecord& trade) {
    const std::lock_guard lock{mutex_};
    Ring& ring = rings_[symbol];
    if (ring.slots.size() < per_symbol_) {
        ring.slots.push_back(trade);
    } else {
        ring.slots[ring.written % per_symbol_] = trade;
    }
    ++ring.written;
}

void TradeHistory::record(const core::OrderCommand& cmd, const core::EventPoolView& events) {
    core::OrderAction taker = cmd.action;
    for (core::EventRef ref = cmd.matcher_event; ref != core::kNoEvent; ref = events[ref].next) {
        const core::MatcherTradeEvent& event = events[ref];
        if (core::is_taker_marker(event.event_type)) {
            taker = core::marker_side(event.event_type);
        } else if (event.event_type == core::MatcherEventType::TRADE) {
            record(cmd.symbol,
                   wire::TradeRecord{.trade_id = event.trade_id,
                                     .price = event.price,
                                     .size = event.size,
                                     .time = cmd.timestamp,
                                     .side = taker == core::OrderAction::BID ? wire::kBid
                                                                             : wire::kAsk});
        }
    }
}

TradeHistory::Replay TradeHistory::from(std::int32_t symbol,
                                        std::int64_t from,
                                        std::size_t most) const {
    Replay out;
    const std::lock_guard lock{mutex_};
    const auto found = rings_.find(symbol);
    if (found == rings_.end() || found->second.slots.empty()) {
        out.first = from;
        out.next = from;
        return out;
    }
    const Ring& ring = found->second;
    const std::size_t held = ring.slots.size();
    const std::size_t oldest = ring.written > held ? ring.written % held : 0;
    const auto at = [&](std::size_t i) -> const wire::TradeRecord& {
        return ring.slots[(oldest + i) % held];
    };
    // Trade ids rise, so the ring is sorted.
    std::size_t lo = 0;
    std::size_t hi = held;
    while (lo < hi) {
        const std::size_t mid = lo + (hi - lo) / 2;
        if (at(mid).trade_id < from) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    const std::size_t end = held - lo > most ? lo + most : held;
    out.trades.reserve(end - lo);
    for (std::size_t i = lo; i < end; ++i) {
        out.trades.push_back(at(i));
    }
    if (end < held) {
        out.next = at(end).trade_id;
    } else {
        const std::int64_t newest = at(held - 1).trade_id;
        out.next = std::max(newest + 1, from);
    }
    out.first = out.trades.empty() ? out.next : out.trades.front().trade_id;
    return out;
}

} // namespace oeme::gateway
