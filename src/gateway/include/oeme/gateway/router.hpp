// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "oeme/core/model/event_pool_view.hpp"
#include "oeme/core/model/order_command.hpp"
#include "oeme/core/model/symbol_specification.hpp"

#include "oeme/wire/order_entry.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <unordered_map>
#include <vector>

namespace oeme::gateway {

struct Answer {
    std::uint32_t session = 0;
    std::uint32_t length = 0;
    alignas(8) std::array<std::byte, wire::kMaxOrderEntryFrame> frame{};
};
static_assert(sizeof(Answer) == 112);

class SessionSet {
public:
    SessionSet() = default;
    explicit SessionSet(const std::vector<std::uint32_t>& ids);
    [[nodiscard]] bool contains(std::uint32_t session) const noexcept {
        return session < known_.size() && known_[session] != 0;
    }
    void add(std::uint32_t session);

private:
    std::vector<std::uint8_t> known_;
};

struct SymbolFees {
    std::int32_t currency = 0;
    std::int64_t taker = 0; ///< per lot, or basis points of its value when `bps`
    std::int64_t maker = 0; ///< as `taker`; negative: a rebate
    bool spot = false; ///< a futures fill's fee depends on its position, so it is not given
    bool bps = false;
    std::int64_t quote_scale_k = 0;
};

class FeeTable {
public:
    void set(const core::CoreSymbolSpecification& spec);
    [[nodiscard]] const SymbolFees* find(std::int32_t symbol) const noexcept {
        const auto found = fees_.find(symbol);
        return found != fees_.end() ? &found->second : nullptr;
    }
    [[nodiscard]] std::size_t size() const noexcept { return fees_.size(); }

private:
    std::unordered_map<std::int32_t, SymbolFees> fees_;
};

/// Stateless: each order's session is the one encoded in its order id.
template <class Sink>
void route(const core::OrderCommand& cmd,
           const core::EventPoolView& events,
           const FeeTable& fees,
           Sink&& sink);

namespace detail {

template <class M, class Sink>
void emit(std::uint32_t session, const M& message, Sink& sink) {
    Answer answer;
    answer.session = session;
    answer.length = static_cast<std::uint32_t>(wire::put(answer.frame.data(), message));
    sink(static_cast<const Answer&>(answer));
}

[[nodiscard]] constexpr std::uint8_t side_code(core::OrderAction side) noexcept {
    return side == core::OrderAction::BID ? wire::kBid : wire::kAsk;
}

[[nodiscard]] constexpr core::OrderAction opposite(core::OrderAction side) noexcept {
    return side == core::OrderAction::BID ? core::OrderAction::ASK : core::OrderAction::BID;
}

inline void put_fee(wire::Fill& fill, const SymbolFees* fees, bool taker) noexcept {
    if (fees == nullptr || !fees->spot) {
        return;
    }
    fill.flags |= wire::kFeeKnown;
    fill.fee_currency = fees->currency;
    const std::int64_t rate = taker ? fees->taker : fees->maker;
    if (!fees->bps) {
        fill.fee = rate * fill.size;
        return;
    }
    // As the risk engine charges it, rounded up; the list fee, as class discounts are unknown here.
    core::CoreSymbolSpecification spec{};
    spec.quote_scale_k = fees->quote_scale_k;
    spec.fee_mode = core::FeeMode::BPS;
    fill.fee = spec.bps_of_lot(fill.price, rate) * fill.size;
}

} // namespace detail

template <class Sink>
void route(const core::OrderCommand& cmd,
           const core::EventPoolView& events,
           const FeeTable& fees,
           Sink&& sink) {
    using core::MatcherEventType;
    const std::int8_t shard = cmd.matching_shard;
    const std::int64_t shard_seq = cmd.shard_sequence();
    const std::int64_t time = cmd.timestamp;
    if (cmd.session_id > 0) {
        detail::emit(static_cast<std::uint32_t>(cmd.session_id),
                     wire::Ack{.client_seq = static_cast<std::uint64_t>(cmd.client_seq),
                               .order_id = cmd.order_id,
                               .result = static_cast<std::int32_t>(cmd.result_code),
                               .shard = shard,
                               .shard_seq = shard_seq,
                               .time = time,
                               .account = cmd.uid},
                     sink);
    }
    // A deleveraging's trade is between two accounts, not orders: no session has an order in it.
    if (cmd.command == core::OrderCommandType::DELEVERAGE) {
        return;
    }
    // The taker: the command's order, until a released stop takes over.
    std::int64_t taker = cmd.order_id;
    std::int64_t taker_account = cmd.uid;
    core::OrderAction taker_side = cmd.action;
    const bool every_symbol = cmd.command == core::OrderCommandType::CANCEL_ACCOUNT_ORDERS
                              || cmd.command == core::OrderCommandType::END_OF_DAY;
    // Only a command over every book has events of more than one symbol, and it trades nothing.
    const SymbolFees* symbol_fees = nullptr;
    for (core::EventRef ref = cmd.matcher_event; ref != core::kNoEvent; ref = events[ref].next) {
        const core::MatcherTradeEvent& event = events[ref];
        const std::int32_t symbol = every_symbol ? event.section : cmd.symbol;
        const auto done_of = [&](std::int64_t order, std::int64_t account, wire::Why why,
                                 std::uint8_t side, bool done, core::RejectReason reason) {
            detail::emit(wire::session_of(order),
                         wire::OrderDone{.order_id = order,
                                         .size = event.size,
                                         .symbol = symbol,
                                         .side = side,
                                         .why = why,
                                         .done = done ? std::uint8_t{1} : std::uint8_t{0},
                                         .reason = static_cast<std::uint8_t>(reason),
                                         .shard = shard,
                                         .shard_seq = shard_seq,
                                         .time = time,
                                         .account = account},
                         sink);
        };
        switch (event.event_type) {
        case MatcherEventType::TRADE: {
            if (symbol_fees == nullptr) {
                symbol_fees = fees.find(symbol);
            }
            wire::Fill taker_fill{.order_id = taker,
                                  .trade_id = event.trade_id,
                                  .price = event.price,
                                  .size = event.size,
                                  .symbol = symbol,
                                  .side = detail::side_code(taker_side),
                                  .role = wire::kTaker,
                                  .done = event.active_order_completed ? std::uint8_t{1}
                                                                       : std::uint8_t{0},
                                  .counter_order_id = event.matched_order_id,
                                  .shard = shard,
                                  .shard_seq = shard_seq,
                                  .time = time,
                                  .account = taker_account};
            detail::put_fee(taker_fill, symbol_fees, true);
            detail::emit(wire::session_of(taker), taker_fill, sink);
            wire::Fill maker_fill{.order_id = event.matched_order_id,
                                  .trade_id = event.trade_id,
                                  .price = event.price,
                                  .size = event.size,
                                  .symbol = symbol,
                                  .side = detail::side_code(detail::opposite(taker_side)),
                                  .role = wire::kMaker,
                                  .done = event.matched_order_completed ? std::uint8_t{1}
                                                                        : std::uint8_t{0},
                                  .counter_order_id = taker,
                                  .shard = shard,
                                  .shard_seq = shard_seq,
                                  .time = time,
                                  .account = event.matched_order_uid};
            detail::put_fee(maker_fill, symbol_fees, false);
            detail::emit(wire::session_of(event.matched_order_id), maker_fill, sink);
            break;
        }
        case MatcherEventType::REJECT:
            // Not applied: the id is the sender's word and may name another session's order.
            if (event.reason == core::RejectReason::NOT_APPLIED) {
                break;
            }
            // REPLACED: the lots taken off; the order itself may rest on.
            done_of(taker, taker_account, wire::Why::NOT_PUT_IN, detail::side_code(taker_side),
                    event.reason != core::RejectReason::REPLACED, event.reason);
            break;
        case MatcherEventType::REDUCE:
            done_of(taker, taker_account, wire::Why::CANCELLED, detail::side_code(taker_side),
                    event.active_order_completed, core::RejectReason::NONE);
            break;
        case MatcherEventType::SELF_TRADE_CANCEL:
            done_of(event.matched_order_id, event.matched_order_uid, wire::Why::SELF_TRADE,
                    detail::side_code(detail::opposite(taker_side)), true,
                    core::RejectReason::NONE);
            break;
        case MatcherEventType::MASS_CANCEL_ASK:
        case MatcherEventType::MASS_CANCEL_BID:
            done_of(event.matched_order_id, event.matched_order_uid, wire::Why::MASS_CANCEL,
                    event.event_type == MatcherEventType::MASS_CANCEL_BID ? wire::kBid : wire::kAsk,
                    true, core::RejectReason::NONE);
            break;
        case MatcherEventType::EXPIRED_ASK:
        case MatcherEventType::EXPIRED_BID:
            done_of(event.matched_order_id, event.matched_order_uid, wire::Why::EXPIRED,
                    event.event_type == MatcherEventType::EXPIRED_BID ? wire::kBid : wire::kAsk,
                    true, core::RejectReason::NONE);
            break;
        case MatcherEventType::STOP_ACTIVATED_ASK:
        case MatcherEventType::STOP_ACTIVATED_BID: {
            taker = event.matched_order_id;
            taker_account = event.matched_order_uid;
            taker_side = event.event_type == MatcherEventType::STOP_ACTIVATED_BID
                             ? core::OrderAction::BID
                             : core::OrderAction::ASK;
            detail::emit(wire::session_of(taker),
                         wire::Triggered{.order_id = taker,
                                         .symbol = symbol,
                                         .side = detail::side_code(taker_side),
                                         .shard = shard,
                                         .shard_seq = shard_seq,
                                         .time = time,
                                         .account = taker_account},
                         sink);
            break;
        }
        case MatcherEventType::UNCROSS_ASK:
        case MatcherEventType::UNCROSS_BID:
            // A resting order takes the trade that follows; its owner hears of it as a fill.
            taker = event.matched_order_id;
            taker_account = event.matched_order_uid;
            taker_side = core::marker_side(event.event_type);
            break;
        case MatcherEventType::STATUS_CHANGED: // the feed's to tell
        case MatcherEventType::BINARY_EVENT:
            break;
        }
    }
}

} // namespace oeme::gateway
