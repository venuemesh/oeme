// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/book/order_book_naive.hpp"

#include "oeme/core/model/order_validation.hpp"

#include <algorithm>
#include <limits>
#include <optional>
#include <set>
#include <tuple>
#include <utility>
#include <vector>

namespace oeme::core {
namespace {

template <typename Buckets>
std::optional<std::int64_t> check_budget_to_fill(std::int64_t size,
                                                 const Buckets& buckets,
                                                 PriceBand halt) {
    std::int64_t budget = 0;
    for (const auto& [price, bucket] : buckets) {
        if (!halt.admits(price)) {
            return std::nullopt; // only what lies inside the halt band can fill it
        }
        const std::int64_t available = bucket.executable_volume();
        if (size > available) {
            size -= available;
            budget = saturating_add_lots(budget, available, price);
        } else {
            return saturating_add_lots(budget, size, price);
        }
    }
    return std::nullopt;
}

/// A buyer must not spend more than the budget; a seller must receive at least it.
bool is_budget_limit_satisfied(OrderAction action, std::int64_t calculated, std::int64_t limit) {
    return calculated == limit || ((action == OrderAction::BID) != (calculated > limit));
}

} // namespace

OrderBookNaive::OrderBookNaive(const CoreSymbolSpecification& spec, MatcherEventPool& pool)
    : spec_{spec.registered()}, pool_{&pool} {
    removed_ids_.reserve(64);
}

CommandResultCode OrderBookNaive::process(OrderCommand& cmd) {
    switch (cmd.command) {
    case OrderCommandType::MOVE_ORDER:
        cmd.result_code = move_order(cmd);
        if (cmd.result_code == CommandResultCode::SUCCESS) {
            activate_stops(cmd);
        }
        break;

    case OrderCommandType::CANCEL_ORDER:
        cmd.result_code = cancel_order(cmd);
        break;

    case OrderCommandType::REDUCE_ORDER:
        cmd.result_code = reduce_order(cmd);
        break;

    case OrderCommandType::CANCEL_ALL_ORDERS:
        cmd.result_code = cancel_all_orders(cmd);
        break;

    case OrderCommandType::LIQUIDATE:
        if (cmd.result_code == CommandResultCode::VALID_FOR_MATCHING_ENGINE) {
            liquidate(cmd);
            cmd.result_code = CommandResultCode::SUCCESS;
            activate_stops(cmd);
        }
        break;

    case OrderCommandType::PLACE_ORDER:
        // Overwriting anything but risk's go-ahead would turn a rejection into success.
        if (cmd.result_code == CommandResultCode::VALID_FOR_MATCHING_ENGINE) {
            new_order(cmd);
            cmd.result_code = CommandResultCode::SUCCESS;
            activate_stops(cmd);
        }
        break;

    case OrderCommandType::TIME_TICK:
        cmd.result_code = expire_orders(cmd);
        break;

    case OrderCommandType::SET_SYMBOL_STATUS:
        cmd.result_code = set_status(cmd);
        if (cmd.result_code == CommandResultCode::SUCCESS && status_ == SymbolStatus::TRADING) {
            activate_stops(cmd);
        }
        break;

    case OrderCommandType::UNCROSS:
        cmd.result_code = uncross(cmd);
        break;

    case OrderCommandType::SET_VOLATILITY_HALT:
        cmd.result_code = set_volatility_halt(cmd);
        break;

    case OrderCommandType::CANCEL_SYMBOL_ORDERS:
        cmd.result_code = cancel_symbol_orders(cmd);
        break;

    case OrderCommandType::INCREASE_ORDER:
        if (cmd.result_code == CommandResultCode::VALID_FOR_MATCHING_ENGINE) {
            cmd.result_code = increase_order(cmd);
        }
        break;

    case OrderCommandType::REPLACE_ORDER:
        if (cmd.result_code == CommandResultCode::VALID_FOR_MATCHING_ENGINE
            || replaces_in_place_only(cmd)) {
            cmd.result_code = replace_order(cmd);
            if (cmd.result_code == CommandResultCode::SUCCESS) {
                activate_stops(cmd);
            }
        }
        break;

    case OrderCommandType::ORDER_BOOK_REQUEST:
        cmd.market_data = &refresh_l2_snapshot(static_cast<std::int32_t>(cmd.size), cmd.l2_buffer);
        cmd.result_code = CommandResultCode::SUCCESS;
        break;

    case OrderCommandType::SET_MARK_PRICE:
        if (cmd.result_code == CommandResultCode::SUCCESS) {
            set_mark_price(cmd);
        }
        break;

    default:
        cmd.result_code = CommandResultCode::MATCHING_UNSUPPORTED_COMMAND;
        break;
    }
    return cmd.result_code;
}

void OrderBookNaive::new_order(OrderCommand& cmd) {
    EventChain chain;

    if (status_ != SymbolStatus::TRADING) {
        new_order_off_market(cmd);
        return;
    }

    if (cmd.expire_time != 0 && cmd.expire_time <= now_) {
        attach_reject_event(cmd, cmd.size, RejectReason::EXPIRED, chain);
        cmd.matcher_event = chain.head();
        return;
    }

    if ((cmd.order_type == OrderType::GTC || cmd.order_type == OrderType::IOC
         || cmd.order_type == OrderType::FOK)
        && !band().admits(cmd.price)) {
        attach_reject_event(cmd, cmd.size, RejectReason::PRICE_OUTSIDE_BAND, chain);
        cmd.matcher_event = chain.head();
        return;
    }

    switch (cmd.order_type) {
    case OrderType::GTC:
        place_gtc(cmd, chain);
        break;
    case OrderType::IOC:
        match_ioc(cmd, chain);
        break;
    case OrderType::FOK_BUDGET:
        match_fok_budget(cmd, chain);
        break;
    case OrderType::STOP_LIMIT:
    case OrderType::STOP_MARKET:
        place_stop(cmd, chain);
        break;
    case OrderType::FOK:
        match_fok(cmd, chain);
        break;
    case OrderType::MARKET:
        match_market(cmd, chain);
        break;
    case OrderType::IOC_BUDGET:
        match_ioc_budget(cmd, chain);
        break;
    }

    cmd.matcher_event = chain.head();
}

std::int64_t OrderBookNaive::try_match_instantly(const Order& taker,
                                                 std::int64_t filled,
                                                 bool price_capped,
                                                 EventChain& chain) {
    const PriceBand halt = halt_band(auction_, spec_.price_tick);
    if (!halt.on) {
        return match_plain(taker, filled, price_capped, chain);
    }
    const bool is_bid = taker.action == OrderAction::BID;
    const std::int64_t own_limit =
        price_capped ? taker.price : (is_bid ? std::numeric_limits<std::int64_t>::max() : 0);
    const auto best_maker = [&]() -> std::optional<std::int64_t> {
        if (is_bid) {
            return asks_.empty() ? std::nullopt : std::optional{asks_.begin()->first};
        }
        return bids_.empty() ? std::nullopt : std::optional{bids_.begin()->first};
    };
    const auto reachable = [&](std::int64_t price) {
        return is_bid ? price <= own_limit : price >= own_limit;
    };
    const auto begin_halt = [&] {
        status_ = SymbolStatus::AUCTION;
        // Saturated: past the end of book time, only an UNCROSS ends it.
        auction_.auction_end = checked_add(now_, auction_.halt_auction_ns)
                                   .value_or(std::numeric_limits<std::int64_t>::max());
        emit_status(SymbolStatus::AUCTION, chain);
    };

    if (const std::optional<std::int64_t> first = best_maker();
        first.has_value() && (is_bid ? *first < halt.low : *first > halt.high)
        && reachable(*first)) {
        stp_cancelled_incoming_ = false;
        begin_halt();
        return filled;
    }

    Order inside = taker;
    inside.price = halt.clamp(taker.action, own_limit);
    const std::int64_t done = match_plain(inside, filled, true, chain);
    if (done == taker.size || stp_cancelled_incoming_ || inside.price == own_limit) {
        return done;
    }
    if (const std::optional<std::int64_t> next = best_maker();
        next.has_value() && (is_bid ? *next > halt.high : *next < halt.low) && reachable(*next)) {
        begin_halt();
    }
    return done;
}

std::int64_t OrderBookNaive::match_plain(const Order& taker,
                                         std::int64_t filled,
                                         bool price_capped,
                                         EventChain& chain) {
    const std::int64_t order_size = taker.size;
    stp_cancelled_incoming_ = false;
    const SelfTradePrevention stp = stp_mode(taker.stp, stp_);

    const auto match_side = [&](auto& buckets) {
        auto last = buckets.end();
        if (price_capped) {
            last = buckets.upper_bound(taker.price);
        }

        std::vector<std::int64_t> emptied;
        for (auto it = buckets.begin(); it != last; ++it) {
            const std::int64_t size_left = order_size - filled;
            if (size_left <= 0) {
                break;
            }

            removed_ids_.clear();
            const std::int64_t filled_before = filled;
            const EventRef before_tail = chain.tail();
            filled += it->second.match(size_left, taker, *pool_, chain, removed_ids_, stp,
                                       stp_cancelled_incoming_);
            for (const std::int64_t id : removed_ids_) {
                id_index_.erase(id);
                expiries_.erase(id);
            }
            for (EventRef ref = before_tail == kNoEvent ? chain.head() : (*pool_)[before_tail].next;
                 ref != kNoEvent; ref = (*pool_)[ref].next) {
                if ((*pool_)[ref].event_type == MatcherEventType::TRADE) {
                    (*pool_)[ref].trade_id = ++trade_seq_;
                }
            }
            if (filled != filled_before) {
                last_trade_price_ = it->first;
                traded_low_ = traded_low_ == 0 ? it->first : std::min(traded_low_, it->first);
                traded_high_ = std::max(traded_high_, it->first);
            }

            if (it->second.total_volume() == 0) {
                emptied.push_back(it->first);
            }
            if (stp_cancelled_incoming_) {
                break;
            }
        }

        for (const std::int64_t price : emptied) {
            buckets.erase(price);
        }
    };

    if (taker.action == OrderAction::ASK) {
        match_side(bids_);
    } else {
        match_side(asks_);
    }

    return filled;
}

void OrderBookNaive::place_gtc(OrderCommand& cmd, EventChain& chain) {
    if (cmd.post_only && would_trade(cmd.action, cmd.price)) {
        attach_reject_event(cmd, cmd.size, RejectReason::POST_ONLY_WOULD_TRADE, chain);
        return;
    }
    Order taker{};
    taker.post_only = cmd.post_only;
    taker.flags = static_cast<std::uint8_t>(cmd.order_flags & order_flags::kResting);
    taker.order_id = cmd.order_id;
    taker.price = cmd.price;
    taker.size = cmd.size;
    taker.reserve_bid_price = cmd.reserve_bid_price;
    taker.uid = cmd.uid;
    taker.timestamp = cmd.timestamp;
    taker.action = cmd.action;
    taker.stp = cmd.stp;

    const std::int64_t filled = try_match_instantly(taker, 0, /*price_capped=*/true, chain);
    if (filled == cmd.size) {
        return;
    }

    if (stp_cancelled_incoming_) {
        attach_reject_event(cmd, cmd.size - filled, RejectReason::SELF_TRADE, chain);
        return;
    }

    if (id_in_use(cmd.order_id)) {
        // The trades stand; only the remainder is refused.
        attach_reject_event(cmd, cmd.size - filled, RejectReason::DUPLICATE_ORDER_ID, chain);
        return;
    }

    if (full()) {
        attach_reject_event(cmd, cmd.size - filled, RejectReason::BOOK_FULL, chain);
        return;
    }

    taker.filled = filled;
    IcebergSlice slice{};
    if (cmd.display_size > 0 && cmd.display_size < cmd.size) {
        slice = IcebergSlice{.display_size = cmd.display_size,
                             .visible = std::min(cmd.display_size, cmd.size - filled)};
    }
    insert_order(taker, slice);
    if (cmd.expire_time > 0) {
        expiries_[cmd.order_id] = cmd.expire_time;
    }
}

bool OrderBookNaive::id_in_use(std::int64_t order_id) const noexcept {
    return id_index_.contains(order_id)
           || std::ranges::any_of(
               stops_, [order_id](const StopOrder& stop) { return stop.order_id == order_id; });
}

std::vector<StopOrder>::iterator OrderBookNaive::find_stop(std::int64_t order_id) {
    return std::ranges::find_if(
        stops_, [order_id](const StopOrder& stop) { return stop.order_id == order_id; });
}

void OrderBookNaive::place_stop(OrderCommand& cmd, EventChain& chain) {
    if (id_in_use(cmd.order_id)) {
        attach_reject_event(cmd, cmd.size, RejectReason::DUPLICATE_ORDER_ID, chain);
        return;
    }
    if (full()) {
        attach_reject_event(cmd, cmd.size, RejectReason::BOOK_FULL, chain);
        return;
    }
    std::int64_t trigger = cmd.stop_price;
    std::int64_t trail = 0;
    if ((cmd.order_flags & order_flags::kTrailing) != 0) {
        const std::int64_t reference =
            (cmd.order_flags & order_flags::kMarkTrigger) != 0 ? mark_price_ : last_trade_price_;
        if (reference <= 0) {
            attach_reject_event(cmd, cmd.size, RejectReason::NO_REFERENCE_PRICE, chain);
            return;
        }
        trail = cmd.stop_price;
        trigger = trailing_trigger(cmd.action, reference, trail);
    }
    stops_.push_back(StopOrder{.order_id = cmd.order_id,
                               .uid = cmd.uid,
                               .stop_price = trigger,
                               .price = cmd.price,
                               .size = cmd.size,
                               .reserve_bid_price = cmd.reserve_bid_price,
                               .timestamp = cmd.timestamp,
                               .trail = trail,
                               .action = cmd.action,
                               .type = cmd.order_type,
                               .stp = cmd.stp,
                               .flags = cmd.order_flags});
    if (cmd.expire_time > 0) {
        expiries_[cmd.order_id] = cmd.expire_time;
    }
}

bool OrderBookNaive::restore_stop(const StopOrder& stop) {
    if (id_in_use(stop.order_id) || stop.size <= 0 || stop.stop_price <= 0 || !is_stop(stop.type)
        || (stop.flags & ~order_flags::kKnown) != 0 || (stop.trailing() != (stop.trail > 0))) {
        return false;
    }
    stops_.push_back(stop);
    return true;
}

void OrderBookNaive::activate_stops(OrderCommand& cmd) {
    std::int64_t low = traded_low_;
    std::int64_t high = traded_high_;
    traded_low_ = 0;
    traded_high_ = 0;
    if (stops_.empty() || status_ != SymbolStatus::TRADING) {
        return;
    }
    if (low == 0) {
        low = last_trade_price_;
        high = last_trade_price_;
    } else {
        // Trailing triggers move first, by the best price; then the worst is checked.
        follow_price(low, high, false);
    }

    std::vector<StopOrder> queue;
    collect_reached(low, high, queue);
    release_stops(cmd, queue);
}

void OrderBookNaive::collect_reached(std::int64_t low,
                                     std::int64_t high,
                                     std::vector<StopOrder>& queue) {
    // Placement order is age.
    for (auto it = stops_.begin(); it != stops_.end();) {
        if (!it->on_mark() && it->reached_by(low, high)) {
            queue.push_back(*it);
            it = stops_.erase(it);
        } else {
            ++it;
        }
    }
}

void OrderBookNaive::collect_marked(std::int64_t mark, std::vector<StopOrder>& queue) {
    for (auto it = stops_.begin(); it != stops_.end();) {
        if (it->on_mark() && it->reached_by(mark, mark)) {
            queue.push_back(*it);
            it = stops_.erase(it);
        } else {
            ++it;
        }
    }
}

void OrderBookNaive::follow_price(std::int64_t low, std::int64_t high, bool mark) {
    if (low <= 0) {
        return;
    }
    for (StopOrder& stop : stops_) {
        if (!stop.trailing() || stop.on_mark() != mark) {
            continue;
        }
        if (stop.action == OrderAction::BID) {
            stop.stop_price =
                std::min(stop.stop_price, trailing_trigger(OrderAction::BID, low, stop.trail));
        } else {
            stop.stop_price =
                std::max(stop.stop_price, trailing_trigger(OrderAction::ASK, high, stop.trail));
        }
    }
}

void OrderBookNaive::set_mark_price(OrderCommand& cmd) {
    mark_price_ = cmd.price;
    if (status_ != SymbolStatus::TRADING
        || std::ranges::none_of(stops_, [](const StopOrder& stop) { return stop.on_mark(); })) {
        return;
    }
    follow_price(mark_price_, mark_price_, true);
    std::vector<StopOrder> queue;
    collect_marked(mark_price_, queue);
    traded_low_ = 0;
    traded_high_ = 0;
    if (!queue.empty()) {
        release_stops(cmd, queue);
    }
}

void OrderBookNaive::end_of_day(EventChain& chain) {
    const auto sweep = [&](auto& buckets, OrderAction action) {
        std::vector<std::tuple<std::int64_t, std::int64_t, std::int64_t>> found; // price, id, owner
        for (const auto& [price, bucket] : buckets) {
            for (const Order& order : bucket.orders()) {
                if (order.day()) {
                    found.emplace_back(price, order.order_id, order.uid);
                }
            }
        }
        for (const auto& [price, order_id, owner] : found) {
            const auto level = buckets.find(price);
            const std::optional<Order> removed = level->second.remove(order_id, owner);
            if (level->second.empty()) {
                buckets.erase(level);
            }
            id_index_.erase(order_id);
            expiries_.erase(order_id);
            emit_removal(action, removed->order_id, removed->uid, removed->price,
                         removed->remaining(), removed->reserve_bid_price, chain, true);
        }
    };
    sweep(asks_, OrderAction::ASK);
    sweep(bids_, OrderAction::BID);

    for (auto it = stops_.begin(); it != stops_.end();) {
        if ((it->flags & order_flags::kDay) == 0) {
            ++it;
            continue;
        }
        emit_removal(it->action, it->order_id, it->uid, it->price, it->size, it->reserve_bid_price,
                     chain, true);
        expiries_.erase(it->order_id);
        it = stops_.erase(it);
    }
}

void OrderBookNaive::release_stops(OrderCommand& cmd, std::vector<StopOrder>& queue) {
    EventChain chain = EventChain::adopt(*pool_, cmd.matcher_event);
    for (std::size_t next = 0; next < queue.size(); ++next) {
        if (status_ != SymbolStatus::TRADING) {
            // A halt began an auction: the rest wait again, in order, behind the others.
            stops_.insert(stops_.end(), queue.begin() + static_cast<std::ptrdiff_t>(next),
                          queue.end());
            break;
        }
        const StopOrder stop = queue[next];

        Order taker{};
        taker.order_id = stop.order_id;
        taker.price = band().clamp(stop.action, stop.price);
        taker.size = stop.size;
        taker.reserve_bid_price = stop.reserve_bid_price;
        taker.uid = stop.uid;
        taker.timestamp = stop.timestamp;
        taker.action = stop.action;
        taker.stp = stop.stp;

        EventChain segment;
        const std::int64_t filled = try_match_instantly(taker, 0, /*price_capped=*/true, segment);
        if (filled < stop.size) {
            if (stop.type == OrderType::STOP_LIMIT && !stp_cancelled_incoming_) {
                taker.filled = filled;
                taker.flags = static_cast<std::uint8_t>(stop.flags & order_flags::kResting);
                insert_order(taker);
            } else {
                expiries_.erase(stop.order_id);
                const EventRef reject = pool_->acquire();
                MatcherTradeEvent& event = (*pool_)[reject];
                event.event_type = MatcherEventType::REJECT;
                event.reason = unfilled_reason();
                event.active_order_completed = true;
                event.price = taker.price;
                event.size = stop.size - filled;
                event.bidder_hold_price = stop.reserve_bid_price;
                segment.prepend(*pool_, reject);
            }
        }

        if (filled == stop.size) {
            expiries_.erase(stop.order_id);
        }

        const EventRef marker = pool_->acquire();
        MatcherTradeEvent& opened = (*pool_)[marker];
        opened.event_type = stop.action == OrderAction::ASK ? MatcherEventType::STOP_ACTIVATED_ASK
                                                            : MatcherEventType::STOP_ACTIVATED_BID;
        opened.matched_order_id = stop.order_id;
        opened.matched_order_uid = stop.uid;
        opened.price = stop.price;
        opened.size = stop.size;
        opened.bidder_hold_price = stop.reserve_bid_price;
        segment.prepend(*pool_, marker);
        chain.splice(*pool_, segment);

        follow_price(traded_low_, traded_high_, false);
        collect_reached(traded_low_, traded_high_, queue);
        traded_low_ = 0;
        traded_high_ = 0;
    }
    cmd.matcher_event = chain.head();
}

void OrderBookNaive::match_ioc(OrderCommand& cmd, EventChain& chain) {
    Order taker{};
    taker.order_id = cmd.order_id;
    taker.price = cmd.price;
    taker.size = cmd.size;
    taker.reserve_bid_price = cmd.reserve_bid_price;
    taker.uid = cmd.uid;
    taker.timestamp = cmd.timestamp;
    taker.action = cmd.action;
    taker.stp = cmd.stp;

    const std::int64_t filled = try_match_instantly(taker, 0, /*price_capped=*/true, chain);
    if (filled != cmd.size) {
        attach_reject_event(cmd, cmd.size - filled, unfilled_reason(), chain);
    }
}

bool OrderBookNaive::own_order_in_reach(std::int64_t uid,
                                        OrderAction action,
                                        std::int64_t size,
                                        std::int64_t limit) const noexcept {
    const auto walk = [uid, action, limit, &size](const auto& buckets) {
        for (const auto& [price, bucket] : buckets) {
            if (action == OrderAction::BID ? price > limit : price < limit) {
                return false;
            }
            if (size > 0 && bucket.executable_volume() != bucket.total_volume()) {
                // An iceberg refills behind the others, so any own order at this level is in reach.
                for (const Order& order : bucket.orders()) {
                    if (order.uid == uid) {
                        return true;
                    }
                }
                size -= bucket.executable_volume();
                continue;
            }
            for (const Order& order : bucket.orders()) {
                if (size <= 0) {
                    return false;
                }
                if (order.uid == uid) {
                    return true;
                }
                size -= order.remaining();
            }
        }
        return false;
    };
    return action == OrderAction::BID ? walk(asks_) : walk(bids_);
}

void OrderBookNaive::match_fok_budget(OrderCommand& cmd, EventChain& chain) {
    // Fill-or-kill cannot be filled around the user's own order.
    if (prevents(stp_mode(cmd.stp, stp_))
        && own_order_in_reach(cmd.uid, cmd.action, cmd.size,
                              reach_limit(cmd.action, cmd.order_type, cmd.price))) {
        attach_reject_event(cmd, cmd.size, RejectReason::SELF_TRADE, chain);
        return;
    }

    // The budget alone decides whether the order trades.
    const PriceBand halt = halt_band(auction_, spec_.price_tick);
    const std::optional<std::int64_t> budget = cmd.action == OrderAction::ASK
                                                   ? check_budget_to_fill(cmd.size, bids_, halt)
                                                   : check_budget_to_fill(cmd.size, asks_, halt);

    if (!budget.has_value() || !is_budget_limit_satisfied(cmd.action, *budget, cmd.price)) {
        attach_reject_event(cmd, cmd.size, RejectReason::FILL_CONDITION, chain);
        return;
    }

    Order taker{};
    taker.order_id = cmd.order_id;
    taker.price = cmd.price;
    taker.size = cmd.size;
    taker.reserve_bid_price = cmd.reserve_bid_price;
    taker.uid = cmd.uid;
    taker.timestamp = cmd.timestamp;
    taker.action = cmd.action;
    taker.stp = cmd.stp;

    try_match_instantly(taker, 0, /*price_capped=*/false, chain);
}

void OrderBookNaive::match_ioc_budget(OrderCommand& cmd, EventChain& chain) {
    if (prevents(stp_mode(cmd.stp, stp_))
        && own_order_in_reach(cmd.uid, cmd.action, cmd.size,
                              reach_limit(cmd.action, cmd.order_type, cmd.price))) {
        attach_reject_event(cmd, cmd.size, RejectReason::SELF_TRADE, chain);
        return;
    }

    // A seller also stops at the first price that no longer covers a lot's fee.
    const bool buys = cmd.action == OrderAction::BID;
    const std::int64_t floor = buys ? 0 : spec_.fee_floor();
    std::int64_t remaining = cmd.size;
    std::int64_t spent = 0;
    std::int64_t lots = 0;
    std::int64_t limit = 0;
    const auto walk = [&](const auto& buckets) {
        for (const auto& [price, bucket] : buckets) {
            if (remaining == 0 || price < floor) {
                return;
            }
            const std::int64_t wanted = std::min(remaining, bucket.executable_volume());
            const std::int64_t take = std::min(wanted, (cmd.price - spent) / price);
            if (take > 0) {
                lots += take;
                spent += take * price;
                limit = price;
                remaining -= take;
            }
            if (take < wanted) {
                return;
            }
        }
    };
    if (buys) {
        walk(asks_);
    } else {
        walk(bids_);
    }
    if (lots == 0) {
        attach_reject_event(cmd, cmd.size, RejectReason::UNFILLED, chain);
        return;
    }

    Order taker{};
    taker.order_id = cmd.order_id;
    taker.price = limit;
    taker.size = lots;
    taker.reserve_bid_price = cmd.reserve_bid_price;
    taker.uid = cmd.uid;
    taker.timestamp = cmd.timestamp;
    taker.action = cmd.action;
    taker.stp = cmd.stp;
    const std::int64_t filled = try_match_instantly(taker, 0, /*price_capped=*/true, chain);
    if (filled != cmd.size) {
        attach_reject_event(cmd, cmd.size - filled, unfilled_reason(), chain);
    }
}

void OrderBookNaive::insert_order(const Order& order, IcebergSlice slice) {
    if (order.action == OrderAction::ASK) {
        asks_.try_emplace(order.price, order.price).first->second.put(order, slice);
    } else {
        bids_.try_emplace(order.price, order.price).first->second.put(order, slice);
    }
    id_index_.insert_or_assign(order.order_id, OrderLocation{order.price, order.action});
}

CommandResultCode OrderBookNaive::cancel_all_orders(OrderCommand& cmd) {
    EventChain chain;
    if (cmd.result_code != kNothingOpen) {
        remove_orders_of(cmd.uid, false, chain);
    }
    cmd.matcher_event = chain.head();
    return CommandResultCode::SUCCESS;
}

void OrderBookNaive::cancel_user_orders(std::int64_t uid, EventChain& chain) {
    remove_orders_of(uid, false, chain);
}

CommandResultCode OrderBookNaive::cancel_symbol_orders(OrderCommand& cmd) {
    EventChain chain;
    remove_orders_of(0, true, chain);
    cmd.matcher_event = chain.head();
    return CommandResultCode::SUCCESS;
}

void OrderBookNaive::remove_orders_of(std::int64_t uid, bool everyone, EventChain& chain) {
    const auto sweep = [&](auto& buckets, OrderAction action) {
        std::vector<std::tuple<std::int64_t, std::int64_t, std::int64_t>> found; // price, id, owner
        for (const auto& [price, bucket] : buckets) {
            for (const Order& order : bucket.orders()) {
                if (everyone || order.uid == uid) {
                    found.emplace_back(price, order.order_id, order.uid);
                }
            }
        }

        for (const auto& [price, order_id, owner] : found) {
            const auto level = buckets.find(price);
            const std::optional<Order> removed = level->second.remove(order_id, owner);
            if (level->second.empty()) {
                buckets.erase(level);
            }
            id_index_.erase(order_id);
            expiries_.erase(order_id);
            emit_removal(action, removed->order_id, removed->uid, removed->price,
                         removed->remaining(), removed->reserve_bid_price, chain);
        }
    };

    sweep(asks_, OrderAction::ASK);
    sweep(bids_, OrderAction::BID);

    for (auto it = stops_.begin(); it != stops_.end();) {
        if (!everyone && it->uid != uid) {
            ++it;
            continue;
        }
        emit_removal(it->action, it->order_id, it->uid, it->price, it->size, it->reserve_bid_price,
                     chain);
        expiries_.erase(it->order_id);
        it = stops_.erase(it);
    }
}

CommandResultCode OrderBookNaive::expire_orders(OrderCommand& cmd) {
    now_ = std::max(now_, cmd.timestamp);

    std::vector<OrderExpiry> due;
    for (const auto& [order_id, expire_time] : expiries_) {
        if (expire_time <= now_) {
            due.push_back(OrderExpiry{.expire_time = expire_time, .order_id = order_id});
        }
    }
    std::ranges::sort(due);

    EventChain chain;
    for (const OrderExpiry& expiry : due) {
        expiries_.erase(expiry.order_id);
        if (const std::optional<Order> removed = take_resting(expiry.order_id)) {
            emit_removal(removed->action, removed->order_id, removed->uid, removed->price,
                         removed->remaining(), removed->reserve_bid_price, chain, true);
            continue;
        }
        const auto stop = find_stop(expiry.order_id);
        emit_removal(stop->action, stop->order_id, stop->uid, stop->price, stop->size,
                     stop->reserve_bid_price, chain, true);
        stops_.erase(stop);
    }

    // An expired contract halts before this tick could end an auction.
    if (spec_.expired_at(now_) && status_ != SymbolStatus::HALTED && status_ != SymbolStatus::CLOSED
        && status_ != SymbolStatus::DELISTED) {
        status_ = SymbolStatus::HALTED;
        auction_.auction_end = 0;
        emit_status(SymbolStatus::HALTED, chain);
    }

    const bool ends_auction = status_ == SymbolStatus::AUCTION && auction_.auction_end != 0
                              && now_ >= auction_.auction_end;
    if (ends_auction) {
        run_uncross(SymbolStatus::TRADING, chain);
    }
    if (auction_.halt_bps != 0) {
        refresh_reference();
    }

    cmd.matcher_event = chain.head();
    if (ends_auction) {
        activate_stops(cmd);
    }
    return CommandResultCode::SUCCESS;
}

std::optional<Order> OrderBookNaive::take_resting(std::int64_t order_id) {
    const auto located = id_index_.find(order_id);
    if (located == id_index_.end()) {
        return std::nullopt;
    }
    OrdersBucketNaive* bucket = find_bucket(located->second.price, located->second.action);
    const Order* order = bucket == nullptr ? nullptr : bucket->find(order_id);
    if (order == nullptr) {
        return std::nullopt;
    }
    std::optional<Order> removed = bucket->remove(order_id, order->uid);
    if (bucket->empty()) {
        if (located->second.action == OrderAction::ASK) {
            asks_.erase(located->second.price);
        } else {
            bids_.erase(located->second.price);
        }
    }
    id_index_.erase(located);
    return removed;
}

void OrderBookNaive::emit_removal(OrderAction action,
                                  std::int64_t order_id,
                                  std::int64_t uid,
                                  std::int64_t price,
                                  std::int64_t size,
                                  std::int64_t reserve_bid_price,
                                  EventChain& chain,
                                  bool expired) {
    const EventRef event_ref = pool_->acquire();
    MatcherTradeEvent& event = (*pool_)[event_ref];
    event.event_type = expired ? (action == OrderAction::ASK ? MatcherEventType::EXPIRED_ASK
                                                             : MatcherEventType::EXPIRED_BID)
                               : (action == OrderAction::ASK ? MatcherEventType::MASS_CANCEL_ASK
                                                             : MatcherEventType::MASS_CANCEL_BID);
    event.matched_order_id = order_id;
    event.matched_order_uid = uid;
    event.matched_order_completed = true;
    event.price = price;
    event.size = size;
    event.bidder_hold_price = reserve_bid_price;
    chain.append(*pool_, event_ref);
}

void OrderBookNaive::liquidate(OrderCommand& cmd) {
    if (status_ != SymbolStatus::TRADING) {
        EventChain refused;
        const EventRef ref = pool_->acquire();
        MatcherTradeEvent& event = (*pool_)[ref];
        event.event_type = MatcherEventType::REJECT;
        event.reason = RejectReason::SYMBOL_HALTED;
        event.active_order_completed = true;
        event.price = cmd.price != 0                   ? cmd.price
                      : cmd.action == OrderAction::BID ? std::numeric_limits<std::int64_t>::max()
                                                       : 0;
        event.size = cmd.size;
        refused.prepend(*pool_, ref);
        cmd.matcher_event = refused.head();
        return;
    }
    static_cast<void>(cancel_all_orders(cmd));
    EventChain chain = EventChain::adopt(*pool_, cmd.matcher_event);

    Order taker{};
    taker.order_id = cmd.order_id;
    taker.size = cmd.size;
    taker.uid = cmd.uid;
    taker.action = cmd.action;
    taker.stp = cmd.stp;
    taker.price = cmd.price;

    const bool capped = cmd.price != 0;
    const std::int64_t filled = try_match_instantly(taker, 0, capped, chain);
    if (filled < cmd.size) {
        const EventRef ref = pool_->acquire();
        MatcherTradeEvent& event = (*pool_)[ref];
        event.event_type = MatcherEventType::REJECT;
        event.reason = unfilled_reason();
        event.active_order_completed = true;
        event.price = capped                           ? cmd.price
                      : cmd.action == OrderAction::BID ? std::numeric_limits<std::int64_t>::max()
                                                       : 0;
        event.size = cmd.size - filled;
        chain.prepend(*pool_, ref);
    }
    cmd.matcher_event = chain.head();
}

CommandResultCode OrderBookNaive::cancel_order(OrderCommand& cmd) {
    const auto located = id_index_.find(cmd.order_id);
    if (located == id_index_.end()) {
        const auto stop = find_stop(cmd.order_id);
        if (stop == stops_.end() || stop->uid != cmd.uid) {
            return CommandResultCode::MATCHING_UNKNOWN_ORDER_ID;
        }
        Order as_order = stop->as_order();
        write_side(cmd, stop->action);
        expiries_.erase(stop->order_id);
        stops_.erase(stop);
        EventChain chain;
        emit_reduce_event(as_order, as_order.size, /*completed=*/true, chain);
        cmd.matcher_event = chain.head();
        return CommandResultCode::SUCCESS;
    }

    OrdersBucketNaive* bucket = find_bucket(located->second.price, located->second.action);
    if (bucket == nullptr) {
        return CommandResultCode::MATCHING_UNKNOWN_ORDER_ID;
    }

    const std::optional<Order> removed = bucket->remove(cmd.order_id, cmd.uid);
    if (!removed.has_value()) {
        // Reported as unknown so probing cannot reveal the order.
        return CommandResultCode::MATCHING_UNKNOWN_ORDER_ID;
    }

    if (bucket->empty()) {
        if (located->second.action == OrderAction::ASK) {
            asks_.erase(located->second.price);
        } else {
            bids_.erase(located->second.price);
        }
    }
    id_index_.erase(located);
    expiries_.erase(cmd.order_id);

    // Risk needs the side to know which hold to release.
    cmd.action = removed->action;

    EventChain chain;
    emit_reduce_event(*removed, removed->remaining(), /*completed=*/true, chain);
    cmd.matcher_event = chain.head();

    return CommandResultCode::SUCCESS;
}

CommandResultCode OrderBookNaive::reduce_order(OrderCommand& cmd) {
    return reduce_by(cmd, cmd.size);
}

CommandResultCode OrderBookNaive::reduce_by(OrderCommand& cmd, std::int64_t size) {
    // Not the command's own size, which a replace's journal record holds.
    if (size <= 0) {
        return CommandResultCode::MATCHING_REDUCE_FAILED_WRONG_SIZE;
    }

    const auto located = id_index_.find(cmd.order_id);
    if (located == id_index_.end()) {
        const auto stop = find_stop(cmd.order_id);
        if (stop == stops_.end() || stop->uid != cmd.uid) {
            return CommandResultCode::MATCHING_UNKNOWN_ORDER_ID;
        }
        const Order before = stop->as_order();
        const std::int64_t reduce_by = std::min(before.size, size);
        const bool completed = reduce_by == before.size;
        write_side(cmd, before.action);
        if (completed) {
            expiries_.erase(stop->order_id);
            stops_.erase(stop);
        } else {
            stop->size -= reduce_by;
        }
        EventChain chain;
        emit_reduce_event(before, reduce_by, completed, chain);
        cmd.matcher_event = chain.head();
        return CommandResultCode::SUCCESS;
    }

    OrdersBucketNaive* bucket = find_bucket(located->second.price, located->second.action);
    if (bucket == nullptr) {
        return CommandResultCode::MATCHING_UNKNOWN_ORDER_ID;
    }

    Order* order = bucket->find(cmd.order_id);
    if (order == nullptr || order->uid != cmd.uid) {
        return CommandResultCode::MATCHING_UNKNOWN_ORDER_ID;
    }

    const std::int64_t remaining = order->remaining();
    const std::int64_t reduce_by = std::min(remaining, size);
    const bool completed = reduce_by == remaining;

    write_side(cmd, order->action);

    // Removing the order below invalidates the pointer.
    const Order snapshot = *order;

    if (completed) {
        // Checked so an index/level divergence becomes an error code.
        if (!bucket->remove(cmd.order_id, cmd.uid).has_value()) {
            return CommandResultCode::MATCHING_UNKNOWN_ORDER_ID;
        }
        if (bucket->empty()) {
            if (located->second.action == OrderAction::ASK) {
                asks_.erase(located->second.price);
            } else {
                bids_.erase(located->second.price);
            }
        }
        id_index_.erase(located);
        expiries_.erase(cmd.order_id);
    } else {
        // Not `filled`, which would claim the order traded.
        order->size -= reduce_by;
        if (IcebergSlice* slice = bucket->find_slice(cmd.order_id)) {
            const std::int64_t shown_before = slice->visible;
            slice->visible = std::min(slice->visible, order->remaining());
            bucket->reduce_volume(shown_before - slice->visible);
        } else {
            bucket->reduce_volume(reduce_by);
        }
    }

    EventChain chain;
    emit_reduce_event(snapshot, reduce_by, completed, chain);
    cmd.matcher_event = chain.head();

    return CommandResultCode::SUCCESS;
}

CommandResultCode OrderBookNaive::move_order(OrderCommand& cmd) {
    if (status_ != SymbolStatus::TRADING && status_ != SymbolStatus::AUCTION) {
        return CommandResultCode::MATCHING_SYMBOL_HALTED;
    }
    const auto located = id_index_.find(cmd.order_id);
    if (located == id_index_.end()) {
        const auto stop = find_stop(cmd.order_id);
        if (stop == stops_.end() || stop->uid != cmd.uid) {
            return CommandResultCode::MATCHING_UNKNOWN_ORDER_ID;
        }
        write_side(cmd, stop->action);
        if (const CommandResultCode bounds =
                validate_move(spec_, stop->action, stop->size, cmd.price);
            bounds != CommandResultCode::SUCCESS) {
            return bounds;
        }
        if (spec_.is_spot() && stop->action == OrderAction::BID
            && cmd.price > stop->reserve_bid_price) {
            return CommandResultCode::MATCHING_MOVE_FAILED_PRICE_OVER_RISK_LIMIT;
        }
        stop->price = cmd.price;
        return CommandResultCode::SUCCESS;
    }

    OrdersBucketNaive* bucket = find_bucket(located->second.price, located->second.action);
    if (bucket == nullptr) {
        return CommandResultCode::MATCHING_UNKNOWN_ORDER_ID;
    }

    const Order* existing = bucket->find(cmd.order_id);
    if (existing == nullptr || existing->uid != cmd.uid) {
        return CommandResultCode::MATCHING_UNKNOWN_ORDER_ID;
    }

    // The side is reported even when the move is refused.
    write_side(cmd, existing->action);

    // Risk checks only whether the user may move.
    if (const CommandResultCode bounds =
            validate_move(spec_, existing->action, existing->size, cmd.price);
        bounds != CommandResultCode::SUCCESS) {
        return bounds;
    }

    if (spec_.is_spot() && existing->action == OrderAction::BID
        && cmd.price > existing->reserve_bid_price) {
        // Would need funds risk never held.
        return CommandResultCode::MATCHING_MOVE_FAILED_PRICE_OVER_RISK_LIMIT;
    }

    if (!band().admits(cmd.price)) {
        return CommandResultCode::PRICE_OUTSIDE_BAND;
    }
    const bool in_auction = status_ == SymbolStatus::AUCTION;
    if (!in_auction && existing->post_only && would_trade(existing->action, cmd.price)) {
        return CommandResultCode::MATCHING_POST_ONLY_WOULD_TRADE;
    }

    Order moved = *existing;
    const IcebergSlice* existing_slice = bucket->find_slice(cmd.order_id);
    const std::int64_t display_size = existing_slice == nullptr ? 0 : existing_slice->display_size;
    if (!bucket->remove(cmd.order_id, cmd.uid).has_value()) {
        return CommandResultCode::MATCHING_UNKNOWN_ORDER_ID;
    }
    if (bucket->empty()) {
        if (located->second.action == OrderAction::ASK) {
            asks_.erase(located->second.price);
        } else {
            bids_.erase(located->second.price);
        }
    }
    id_index_.erase(located);

    moved.price = cmd.price;

    EventChain chain;
    // A fresh taker carrying the fill it already has.
    std::int64_t filled = moved.filled;
    if (in_auction) {
        stp_cancelled_incoming_ = false;
    } else {
        filled = try_match_instantly(moved, moved.filled, true, chain);
    }

    if (filled != moved.size && stp_cancelled_incoming_) {
        // The command lacks the order's reserve price.
        const EventRef ref = pool_->acquire();
        MatcherTradeEvent& event = (*pool_)[ref];
        event.event_type = MatcherEventType::REJECT;
        event.reason = RejectReason::SELF_TRADE;
        event.active_order_completed = true;
        event.price = cmd.price;
        event.size = moved.size - filled;
        event.bidder_hold_price = moved.reserve_bid_price;
        chain.prepend(*pool_, ref);
    }
    cmd.matcher_event = chain.head();

    if (filled == moved.size || stp_cancelled_incoming_) {
        expiries_.erase(moved.order_id);
        return CommandResultCode::SUCCESS;
    }

    moved.filled = filled;
    IcebergSlice slice{};
    if (display_size > 0) {
        slice = IcebergSlice{.display_size = display_size,
                             .visible = std::min(display_size, moved.remaining())};
    }
    insert_order(moved, slice);

    return CommandResultCode::SUCCESS;
}

CommandResultCode OrderBookNaive::refuse_change(OrderCommand& cmd, CommandResultCode code) {
    // The hold was taken on the command's side, so `cmd.action` is not overwritten.
    const std::int64_t held = cmd.size > 0 ? cmd.size : 0;
    if (held > 0) {
        EventChain chain;
        attach_reject_at(cmd.price, cmd.reserve_bid_price, held, RejectReason::NOT_APPLIED, chain);
        cmd.matcher_event = chain.head();
    }
    return code;
}

CommandResultCode OrderBookNaive::check_change(const OrderCommand& cmd,
                                               const Order& order,
                                               std::int64_t new_size,
                                               std::int64_t new_price) const {
    return oeme::core::check_change(
        spec_, size_increase_, cmd, order, new_size, new_price,
        [this](std::int64_t price) { return band().admits(price); },
        [this](OrderAction action, std::int64_t price) {
            return status_ != SymbolStatus::AUCTION && would_trade(action, price);
        });
}

CommandResultCode OrderBookNaive::increase_order(OrderCommand& cmd) {
    if (status_ != SymbolStatus::TRADING && status_ != SymbolStatus::AUCTION) {
        return refuse_change(cmd, CommandResultCode::MATCHING_SYMBOL_HALTED);
    }
    const auto located = id_index_.find(cmd.order_id);
    if (located == id_index_.end()) {
        const auto stop = find_stop(cmd.order_id);
        if (stop == stops_.end() || stop->uid != cmd.uid) {
            return refuse_change(cmd, CommandResultCode::MATCHING_UNKNOWN_ORDER_ID);
        }
        const Order as_order = stop->as_order();
        if (const CommandResultCode code =
                check_change(cmd, as_order, changed_size(as_order.size, cmd.size), as_order.price);
            code != CommandResultCode::SUCCESS) {
            return refuse_change(cmd, code);
        }
        stop->size += cmd.size;
        return CommandResultCode::SUCCESS;
    }
    const std::optional<Order> found = find_order(cmd.order_id);
    if (!found.has_value() || found->uid != cmd.uid) {
        return refuse_change(cmd, CommandResultCode::MATCHING_UNKNOWN_ORDER_ID);
    }
    if (const CommandResultCode code =
            check_change(cmd, *found, changed_size(found->size, cmd.size), found->price);
        code != CommandResultCode::SUCCESS) {
        return refuse_change(cmd, code);
    }

    const std::optional<IcebergSlice> slice = iceberg(cmd.order_id);
    Order order = *take_resting(cmd.order_id);
    order.size += cmd.size;
    IcebergSlice fresh{};
    if (slice.has_value()) {
        fresh = IcebergSlice{.display_size = slice->display_size,
                             .visible = std::min(slice->display_size, order.remaining())};
    }
    insert_order(order, fresh);
    return CommandResultCode::SUCCESS;
}

CommandResultCode OrderBookNaive::replace_order(OrderCommand& cmd) {
    if (status_ != SymbolStatus::TRADING && status_ != SymbolStatus::AUCTION) {
        return refuse_change(cmd, CommandResultCode::MATCHING_SYMBOL_HALTED);
    }
    const std::int64_t change = cmd.size;
    const std::int64_t new_price = cmd.price;
    // Risk's refusal applies unless the replace stays in place.
    const CommandResultCode in_place_only =
        cmd.result_code == CommandResultCode::VALID_FOR_MATCHING_ENGINE ? CommandResultCode::SUCCESS
                                                                        : cmd.result_code;

    const auto located = id_index_.find(cmd.order_id);
    if (located == id_index_.end()) {
        const auto stop = find_stop(cmd.order_id);
        if (stop == stops_.end() || stop->uid != cmd.uid) {
            return refuse_change(cmd, CommandResultCode::MATCHING_UNKNOWN_ORDER_ID);
        }
        const Order before = stop->as_order();
        if (const CommandResultCode code =
                check_change(cmd, before, changed_size(before.size, change), new_price);
            code != CommandResultCode::SUCCESS) {
            return refuse_change(cmd, code);
        }
        if (in_place_only != CommandResultCode::SUCCESS && new_price != before.price) {
            return refuse_change(cmd, in_place_only);
        }
        stop->size += change;
        stop->price = new_price;
        if (change < 0) {
            EventChain chain;
            emit_reduce_event(before, -change, false, chain);
            cmd.matcher_event = chain.head();
        }
        return CommandResultCode::SUCCESS;
    }

    const std::optional<Order> found = find_order(cmd.order_id);
    if (!found.has_value() || found->uid != cmd.uid) {
        return refuse_change(cmd, CommandResultCode::MATCHING_UNKNOWN_ORDER_ID);
    }
    if (const CommandResultCode code =
            check_change(cmd, *found, changed_size(found->size, change), new_price);
        code != CommandResultCode::SUCCESS) {
        return refuse_change(cmd, code);
    }
    if (in_place_only != CommandResultCode::SUCCESS && new_price != found->price) {
        return refuse_change(cmd, in_place_only);
    }

    if (new_price == found->price && change <= 0) {
        if (change == 0) {
            return CommandResultCode::SUCCESS;
        }
        return reduce_by(cmd, -change);
    }
    if (new_price == found->price) {
        const CommandResultCode code = increase_order(cmd);
        return code;
    }

    // `move_order` must not refuse what `check_change` passed.
    {
        OrdersBucketNaive* bucket = find_bucket(found->price, found->action);
        Order* order = bucket->find(cmd.order_id);
        const IcebergSlice* slice = bucket->find_slice(cmd.order_id);
        const std::int64_t shown_before = slice == nullptr ? order->remaining() : slice->visible;
        order->size += change;
        std::int64_t shown_after = order->remaining();
        if (IcebergSlice* mutable_slice = bucket->find_slice(cmd.order_id)) {
            mutable_slice->visible = std::min(mutable_slice->display_size, order->remaining());
            shown_after = mutable_slice->visible;
        }
        bucket->reduce_volume(shown_before - shown_after);
    }
    const CommandResultCode code = move_order(cmd);
    if (code != CommandResultCode::SUCCESS || change >= 0) {
        return code;
    }
    // Lots taken off are released once, at the head of the chain: in the move's rejection, as a
    // reduce when nothing else happened, or as their own rejection.
    EventChain chain = EventChain::adopt(*pool_, cmd.matcher_event);
    if (chain.head() != kNoEvent && (*pool_)[chain.head()].event_type == MatcherEventType::REJECT) {
        (*pool_)[chain.head()].size += -change;
    } else if (chain.head() == kNoEvent) {
        emit_reduce_event(*found, -change, false, chain);
    } else {
        attach_reject_at(cmd.price, found->reserve_bid_price, -change, RejectReason::REPLACED,
                         chain);
    }
    cmd.matcher_event = chain.head();
    return code;
}

bool OrderBookNaive::would_trade(OrderAction action, std::int64_t price) const noexcept {
    if (action == OrderAction::BID) {
        return !asks_.empty() && asks_.begin()->first <= price;
    }
    return !bids_.empty() && bids_.begin()->first >= price;
}

void OrderBookNaive::match_fok(OrderCommand& cmd, EventChain& chain) {
    if (prevents(stp_mode(cmd.stp, stp_))
        && own_order_in_reach(cmd.uid, cmd.action, cmd.size,
                              reach_limit(cmd.action, cmd.order_type, cmd.price))) {
        attach_reject_event(cmd, cmd.size, RejectReason::SELF_TRADE, chain);
        return;
    }
    // Only what lies inside the halt band can fill it.
    const PriceBand halt = halt_band(auction_, spec_.price_tick);
    const auto enough = [&cmd, halt](const auto& buckets) {
        std::int64_t available = 0;
        for (const auto& [price, bucket] : buckets) {
            if ((cmd.action == OrderAction::BID ? price > cmd.price : price < cmd.price)
                || !halt.admits(price)) {
                break;
            }
            available += bucket.executable_volume();
            if (available >= cmd.size) {
                return true;
            }
        }
        return false;
    };
    if (!(cmd.action == OrderAction::BID ? enough(asks_) : enough(bids_))) {
        attach_reject_event(cmd, cmd.size, RejectReason::FILL_CONDITION, chain);
        return;
    }
    Order taker{};
    taker.order_id = cmd.order_id;
    taker.price = cmd.price;
    taker.size = cmd.size;
    taker.reserve_bid_price = cmd.reserve_bid_price;
    taker.uid = cmd.uid;
    taker.timestamp = cmd.timestamp;
    taker.action = cmd.action;
    taker.stp = cmd.stp;
    static_cast<void>(try_match_instantly(taker, 0, /*price_capped=*/true, chain));
}

void OrderBookNaive::match_market(OrderCommand& cmd, EventChain& chain) {
    const PriceBand b = band();
    if (!b.on) {
        attach_reject_at(cmd.price, cmd.reserve_bid_price, cmd.size,
                         RejectReason::NO_REFERENCE_PRICE, chain);
        return;
    }
    Order taker{};
    taker.order_id = cmd.order_id;
    taker.price = market_cap(spec_, b, cmd.action, cmd.reserve_bid_price);
    taker.size = cmd.size;
    taker.reserve_bid_price = cmd.reserve_bid_price;
    taker.uid = cmd.uid;
    taker.timestamp = cmd.timestamp;
    taker.action = cmd.action;
    taker.stp = cmd.stp;
    const std::int64_t filled = try_match_instantly(taker, 0, /*price_capped=*/true, chain);
    if (filled != cmd.size) {
        attach_reject_at(taker.price, cmd.reserve_bid_price, cmd.size - filled, unfilled_reason(),
                         chain);
    }
}

void OrderBookNaive::attach_reject_at(std::int64_t price,
                                      std::int64_t reserve_bid_price,
                                      std::int64_t rejected_size,
                                      RejectReason reason,
                                      EventChain& chain) {
    const EventRef ref = pool_->acquire();
    MatcherTradeEvent& event = (*pool_)[ref];
    event.event_type = MatcherEventType::REJECT;
    event.reason = reason;
    event.active_order_completed = true;
    event.price = price;
    event.size = rejected_size;
    event.bidder_hold_price = reserve_bid_price;
    chain.prepend(*pool_, ref);
}

void OrderBookNaive::new_order_off_market(OrderCommand& cmd) {
    EventChain chain;
    if (status_ != SymbolStatus::AUCTION) {
        attach_reject_event(cmd, cmd.size, RejectReason::SYMBOL_HALTED, chain);
    } else if (cmd.expire_time != 0 && cmd.expire_time <= now_) {
        attach_reject_event(cmd, cmd.size, RejectReason::EXPIRED, chain);
    } else if ((cmd.order_type == OrderType::GTC || cmd.order_type == OrderType::IOC
                || cmd.order_type == OrderType::FOK)
               && !band().admits(cmd.price)) {
        attach_reject_event(cmd, cmd.size, RejectReason::PRICE_OUTSIDE_BAND, chain);
    } else if (cmd.order_type == OrderType::GTC) {
        rest_in_auction(cmd, chain);
    } else if (is_stop(cmd.order_type)) {
        place_stop(cmd, chain);
    } else {
        attach_reject_event(cmd, cmd.size, RejectReason::AUCTION, chain);
    }
    cmd.matcher_event = chain.head();
}

void OrderBookNaive::rest_in_auction(OrderCommand& cmd, EventChain& chain) {
    // A post-only order may cross here; the uncross makes it the maker.
    if (id_in_use(cmd.order_id)) {
        attach_reject_event(cmd, cmd.size, RejectReason::DUPLICATE_ORDER_ID, chain);
        return;
    }
    if (full()) {
        attach_reject_event(cmd, cmd.size, RejectReason::BOOK_FULL, chain);
        return;
    }
    Order order{};
    order.post_only = cmd.post_only;
    // As in place_gtc, so DAY and reduce-only survive.
    order.flags = static_cast<std::uint8_t>(cmd.order_flags & order_flags::kResting);
    order.order_id = cmd.order_id;
    order.price = cmd.price;
    order.size = cmd.size;
    order.reserve_bid_price = cmd.reserve_bid_price;
    order.uid = cmd.uid;
    order.timestamp = cmd.timestamp;
    order.action = cmd.action;
    order.stp = cmd.stp;
    IcebergSlice slice{};
    if (cmd.display_size > 0 && cmd.display_size < cmd.size) {
        slice = IcebergSlice{.display_size = cmd.display_size,
                             .visible = std::min(cmd.display_size, cmd.size)};
    }
    insert_order(order, slice);
    if (cmd.expire_time > 0) {
        expiries_[cmd.order_id] = cmd.expire_time;
    }
}

void OrderBookNaive::emit_status(SymbolStatus status, EventChain& chain) {
    const EventRef ref = pool_->acquire();
    MatcherTradeEvent& event = (*pool_)[ref];
    event = MatcherTradeEvent{};
    event.event_type = MatcherEventType::STATUS_CHANGED;
    event.size = to_code(status);
    chain.append(*pool_, ref);
}

void OrderBookNaive::refresh_reference() noexcept {
    if (status_ != SymbolStatus::TRADING || last_trade_price_ == 0) {
        return;
    }
    if (auction_.reference_price == 0
        || (auction_.reference_every_ns != 0
            && now_ - auction_.reference_time >= auction_.reference_every_ns)) {
        auction_.reference_price = last_trade_price_;
        auction_.reference_time = now_;
    }
}

ClearingPoint OrderBookNaive::clearing_point() const {
    if (!crossed()) {
        return ClearingPoint{};
    }
    const std::int64_t low = asks_.begin()->first;
    const std::int64_t high = bids_.begin()->first;
    const std::int64_t step = price_step(spec_.price_tick);
    const std::int64_t reference =
        auction_.reference_price != 0 ? auction_.reference_price : last_trade_price_;

    std::set<std::int64_t> candidates;
    for (const auto& [price, bucket] : asks_) {
        candidates.insert({price - step, price, price + step});
    }
    for (const auto& [price, bucket] : bids_) {
        candidates.insert({price - step, price, price + step});
    }
    if (reference > 0) {
        candidates.insert({reference / step * step, reference / step * step + step});
    }

    ClearingPoint best{};
    for (const std::int64_t price : candidates) {
        if (price < low || price > high) {
            continue;
        }
        std::int64_t demand = 0;
        for (const auto& [at, bucket] : bids_) {
            if (at >= price) {
                demand += bucket.executable_volume();
            }
        }
        std::int64_t supply = 0;
        for (const auto& [at, bucket] : asks_) {
            if (at <= price) {
                supply += bucket.executable_volume();
            }
        }
        const ClearingPoint point{.price = price,
                                  .volume = std::min(demand, supply),
                                  .imbalance = std::max(demand, supply) - std::min(demand, supply)};
        if (best.volume == 0 || clears_better(point, best, reference)) {
            best = point;
        }
    }
    return best;
}

void OrderBookNaive::run_uncross(SymbolStatus after, EventChain& chain) {
    const ClearingPoint point = clearing_point();
    for (std::int64_t left = point.volume; left > 0;) {
        const Order b = bids_.begin()->second.orders().front();
        const Order a = asks_.begin()->second.orders().front();
        const std::int64_t size = std::min({b.remaining(), a.remaining(), left});
        const bool bid_taker = bid_takes(b.post_only, b.timestamp, a.post_only, a.timestamp);
        const Order& taker = bid_taker ? b : a;
        const Order& maker = bid_taker ? a : b;

        const EventRef marker_ref = pool_->acquire();
        MatcherTradeEvent& marker = (*pool_)[marker_ref];
        marker = MatcherTradeEvent{};
        marker.event_type =
            bid_taker ? MatcherEventType::UNCROSS_BID : MatcherEventType::UNCROSS_ASK;
        marker.matched_order_id = taker.order_id;
        marker.matched_order_uid = taker.uid;
        marker.price = taker.price;
        marker.size = size;
        marker.bidder_hold_price = b.reserve_bid_price;
        chain.append(*pool_, marker_ref);

        const EventRef trade_ref = pool_->acquire();
        MatcherTradeEvent& trade = (*pool_)[trade_ref];
        trade = MatcherTradeEvent{};
        trade.event_type = MatcherEventType::TRADE;
        trade.trade_id = ++trade_seq_;
        trade.matched_order_id = maker.order_id;
        trade.matched_order_uid = maker.uid;
        trade.matched_order_completed = size == maker.remaining();
        trade.active_order_completed = size == taker.remaining();
        trade.price = point.price;
        trade.size = size;
        trade.bidder_hold_price = b.reserve_bid_price;
        chain.append(*pool_, trade_ref);

        last_trade_price_ = point.price;
        traded_low_ = traded_low_ == 0 ? point.price : std::min(traded_low_, point.price);
        traded_high_ = std::max(traded_high_, point.price);

        if (bids_.begin()->second.fill_front(size)) {
            id_index_.erase(b.order_id);
            expiries_.erase(b.order_id);
            if (bids_.begin()->second.empty()) {
                bids_.erase(bids_.begin());
            }
        }
        if (asks_.begin()->second.fill_front(size)) {
            id_index_.erase(a.order_id);
            expiries_.erase(a.order_id);
            if (asks_.begin()->second.empty()) {
                asks_.erase(asks_.begin());
            }
        }
        left -= size;
    }
    if (point.volume > 0) {
        auction_.reference_price = point.price;
        auction_.reference_time = now_;
    }
    auction_.auction_end = 0;
    if (after != status_) {
        status_ = after;
        emit_status(after, chain);
    }
}

CommandResultCode OrderBookNaive::uncross(OrderCommand& cmd) {
    const std::optional<SymbolStatus> after =
        cmd.size >= INT8_MIN && cmd.size <= INT8_MAX
            ? from_code<SymbolStatus>(static_cast<std::int8_t>(cmd.size))
            : std::nullopt;
    // An expired contract's auction does not uncross; it halts on its next tick.
    if (status_ != SymbolStatus::AUCTION || !after.has_value()
        || (*after != SymbolStatus::TRADING && *after != SymbolStatus::AUCTION)
        || spec_.expired_at(now_)) {
        return CommandResultCode::SYMBOL_MGMT_INVALID_STATUS;
    }
    EventChain chain;
    run_uncross(*after, chain);
    cmd.matcher_event = chain.head();
    activate_stops(cmd);
    return CommandResultCode::SUCCESS;
}

CommandResultCode OrderBookNaive::set_volatility_halt(OrderCommand& cmd) {
    if (cmd.price < 0 || cmd.price > 10'000 || cmd.size < 0 || cmd.order_id < 0) {
        return CommandResultCode::SYMBOL_MGMT_INVALID_RULE;
    }
    auction_.halt_bps = static_cast<std::int32_t>(cmd.price);
    auction_.halt_auction_ns = cmd.size;
    auction_.reference_every_ns = cmd.order_id;
    if (auction_.halt_bps != 0 && auction_.reference_price == 0 && last_trade_price_ != 0) {
        auction_.reference_price = last_trade_price_;
        auction_.reference_time = now_;
    }
    return CommandResultCode::SUCCESS;
}

CommandResultCode OrderBookNaive::set_status(OrderCommand& cmd) {
    const std::optional<SymbolStatus> status =
        cmd.size >= INT8_MIN && cmd.size <= INT8_MAX
            ? from_code<SymbolStatus>(static_cast<std::int8_t>(cmd.size))
            : std::nullopt;
    if (!status.has_value()) {
        return CommandResultCode::SYMBOL_MGMT_INVALID_STATUS;
    }
    if ((status_ == SymbolStatus::DELISTED && *status != SymbolStatus::DELISTED)
        || (*status == SymbolStatus::TRADING && crossed())
        || ((*status == SymbolStatus::TRADING || *status == SymbolStatus::AUCTION)
            && spec_.expired_at(now_))) {
        return CommandResultCode::SYMBOL_MGMT_INVALID_STATUS;
    }
    if (*status != status_) {
        auction_.auction_end = 0;
    }
    status_ = *status;
    return CommandResultCode::SUCCESS;
}

void OrderBookNaive::attach_reject_event(const OrderCommand& cmd,
                                         std::int64_t rejected_size,
                                         RejectReason reason,
                                         EventChain& chain) {
    const EventRef ref = pool_->acquire();
    MatcherTradeEvent& event = (*pool_)[ref];
    event.event_type = MatcherEventType::REJECT;
    event.reason = reason;
    event.active_order_completed = true;
    event.price = cmd.price;
    event.size = rejected_size;
    event.bidder_hold_price = cmd.reserve_bid_price;

    // A rejection is always first in the chain.
    chain.prepend(*pool_, ref);
}

void OrderBookNaive::emit_reduce_event(const Order& order,
                                       std::int64_t reduce_size,
                                       bool completed,
                                       EventChain& chain) {
    const EventRef ref = pool_->acquire();
    MatcherTradeEvent& event = (*pool_)[ref];
    event.event_type = MatcherEventType::REDUCE;
    event.active_order_completed = completed;
    event.price = order.price;
    event.size = reduce_size;
    event.bidder_hold_price = order.reserve_bid_price;

    chain.append(*pool_, ref);
}

OrdersBucketNaive* OrderBookNaive::find_bucket(std::int64_t price, OrderAction action) {
    if (action == OrderAction::ASK) {
        const auto it = asks_.find(price);
        return it == asks_.end() ? nullptr : &it->second;
    }
    const auto it = bids_.find(price);
    return it == bids_.end() ? nullptr : &it->second;
}

const OrdersBucketNaive* OrderBookNaive::find_bucket(std::int64_t price, OrderAction action) const {
    if (action == OrderAction::ASK) {
        const auto it = asks_.find(price);
        return it == asks_.end() ? nullptr : &it->second;
    }
    const auto it = bids_.find(price);
    return it == bids_.end() ? nullptr : &it->second;
}

const Order* OrderBookNaive::get_order_by_id(std::int64_t order_id) const {
    const auto located = id_index_.find(order_id);
    if (located == id_index_.end()) {
        return nullptr;
    }
    const OrdersBucketNaive* bucket = find_bucket(located->second.price, located->second.action);
    return bucket == nullptr ? nullptr : bucket->find(order_id);
}

bool OrderBookNaive::restore_partial_fill(std::int64_t order_id,
                                          std::int64_t size,
                                          std::int64_t filled) {
    const auto located = id_index_.find(order_id);
    if (located == id_index_.end()) {
        return false;
    }
    OrdersBucketNaive* bucket = find_bucket(located->second.price, located->second.action);
    if (bucket == nullptr) {
        return false;
    }
    Order* order = bucket->find(order_id);
    if (order == nullptr || order->remaining() != size - filled || filled < 0 || size <= filled) {
        return false;
    }
    order->size = size;
    order->filled = filled;
    return true;
}

std::vector<OrderExpiry> OrderBookNaive::expiries() const {
    std::vector<OrderExpiry> out;
    for (const auto& [order_id, expire_time] : expiries_) {
        out.push_back(OrderExpiry{.expire_time = expire_time, .order_id = order_id});
    }
    std::ranges::sort(out);
    return out;
}

std::optional<std::int64_t> OrderBookNaive::expire_time(std::int64_t order_id) const {
    const auto it = expiries_.find(order_id);
    if (it == expiries_.end()) {
        return std::nullopt;
    }
    return it->second;
}

bool OrderBookNaive::restore_expiry(const OrderExpiry& expiry) {
    if (expiry.expire_time <= now_ || expiries_.contains(expiry.order_id)
        || !id_in_use(expiry.order_id)) {
        return false;
    }
    expiries_[expiry.order_id] = expiry.expire_time;
    return true;
}

std::optional<IcebergSlice> OrderBookNaive::iceberg(std::int64_t order_id) const {
    const auto located = id_index_.find(order_id);
    if (located == id_index_.end()) {
        return std::nullopt;
    }
    const OrdersBucketNaive* bucket = find_bucket(located->second.price, located->second.action);
    const IcebergSlice* slice = bucket == nullptr ? nullptr : bucket->find_slice(order_id);
    if (slice == nullptr) {
        return std::nullopt;
    }
    return *slice;
}

bool OrderBookNaive::restore_iceberg(std::int64_t order_id, IcebergSlice slice) {
    const auto located = id_index_.find(order_id);
    if (located == id_index_.end()) {
        return false;
    }
    OrdersBucketNaive* bucket = find_bucket(located->second.price, located->second.action);
    if (bucket == nullptr || bucket->find_slice(order_id) != nullptr) {
        return false;
    }
    const Order* order = bucket->find(order_id);
    if (order == nullptr || !slice.fits(order->remaining())) {
        return false;
    }
    // Keeps its place because orders are restored in matching order.
    const Order copy = *order;
    if (!bucket->remove(order_id, copy.uid).has_value()) {
        return false;
    }
    bucket->put(copy, slice);
    return true;
}

std::optional<Order> OrderBookNaive::find_order(std::int64_t order_id) const {
    const Order* order = get_order_by_id(order_id);
    if (order == nullptr) {
        return std::nullopt;
    }
    return *order;
}

std::vector<Order> OrderBookNaive::ask_orders() const {
    std::vector<Order> out;
    for (const auto& [price, bucket] : asks_) {
        for (const Order& order : bucket.orders()) {
            out.push_back(order);
        }
    }
    return out;
}

std::vector<Order> OrderBookNaive::bid_orders() const {
    std::vector<Order> out;
    for (const auto& [price, bucket] : bids_) {
        for (const Order& order : bucket.orders()) {
            out.push_back(order);
        }
    }
    return out;
}

std::vector<Order> OrderBookNaive::find_user_orders(std::int64_t uid) const {
    std::vector<Order> out;
    for (const auto& side : {ask_orders(), bid_orders()}) {
        for (const Order& order : side) {
            if (order.uid == uid) {
                out.push_back(order);
            }
        }
    }
    return out;
}

L2MarketData& OrderBookNaive::refresh_l2_snapshot(std::int32_t depth, L2MarketData* into) const {
    L2MarketData& out = into != nullptr ? *into : l2_snapshot_;
    fill_l2(depth, out);
    return out;
}

void OrderBookNaive::fill_l2(std::int32_t depth, L2MarketData& out) const {
    out.clear();

    const auto unlimited = depth < 0;
    const auto limit = unlimited ? std::size_t{0} : static_cast<std::size_t>(depth);

    std::size_t count = 0;
    for (const auto& [price, bucket] : asks_) {
        if (!unlimited && count >= limit) {
            break;
        }
        out.add_ask({.price = price,
                     .volume = bucket.total_volume(),
                     .orders = static_cast<std::int64_t>(bucket.num_orders())});
        ++count;
    }

    count = 0;
    for (const auto& [price, bucket] : bids_) {
        if (!unlimited && count >= limit) {
            break;
        }
        out.add_bid({.price = price,
                     .volume = bucket.total_volume(),
                     .orders = static_cast<std::int64_t>(bucket.num_orders())});
        ++count;
    }
}

StateHash OrderBookNaive::state_hash() const {
    const std::vector<Order> asks = ask_orders();
    const std::vector<Order> bids = bid_orders();

    OrderedHash hash{};
    hash.add(hash_stream(asks)).add(hash_stream(bids)).add(spec_.state_hash());

    OrderedHash slices{};
    bool any = false;
    for (const auto* side : {&asks, &bids}) {
        for (const Order& order : *side) {
            if (const std::optional<IcebergSlice> slice = iceberg(order.order_id)) {
                slices.add(hash_fields(order.order_id, slice->display_size, slice->visible));
                any = true;
            }
        }
    }
    if (any) {
        hash.add(slices.finish());
    }

    if (last_trade_price_ != 0 || !stops_.empty()) {
        hash.add(hash_word(last_trade_price_)).add(hash_stream(stops_));
    }

    // Optional parts only when set, so a plain book keeps the plain hash.
    if (now_ != 0 || !expiries_.empty()) {
        hash.add(hash_word(now_)).add(hash_stream(expiries()));
    }

    if (status_ != SymbolStatus::TRADING) {
        hash.add(OrderedHash{}.field(status_).finish());
    }
    if (trade_seq_ != 0) {
        hash.add(hash_word(trade_seq_));
    }
    // As the lean book: the mark counts only while a stop follows it.
    if (mark_price_ != 0
        && std::ranges::any_of(stops_, [](const StopOrder& stop) { return stop.on_mark(); })) {
        hash.add(OrderedHash{}.field(mark_price_).finish());
    }
    if (auction_.any()) {
        hash.add(auction_.state_hash());
    }
    return hash.finish();
}

bool OrderBookNaive::validate_internal_state() const {
    std::size_t counted = 0;

    const auto check_side = [&](const auto& buckets, OrderAction expected_action) {
        for (const auto& [price, bucket] : buckets) {
            if (bucket.price() != price) {
                return false;
            }
            if (bucket.empty()) {
                return false;
            }
            if (!bucket.validate_internal_state()) {
                return false;
            }
            for (const Order& order : bucket.orders()) {
                if (order.action != expected_action) {
                    return false;
                }
                const auto located = id_index_.find(order.order_id);
                if (located == id_index_.end()) {
                    return false;
                }
                if (located->second.price != price || located->second.action != expected_action) {
                    return false;
                }
                ++counted;
            }
        }
        return true;
    };

    if (!check_side(asks_, OrderAction::ASK)) {
        return false;
    }
    if (!check_side(bids_, OrderAction::BID)) {
        return false;
    }

    if (counted != id_index_.size()) {
        return false;
    }

    const bool continuous = status_ == SymbolStatus::TRADING;
    if (continuous && crossed()) {
        return false;
    }

    for (const StopOrder& stop : stops_) {
        if ((continuous && !stop.on_mark() && stop.triggered_by(last_trade_price_))
            || id_index_.contains(stop.order_id)
            || std::ranges::count_if(stops_, [&stop](const StopOrder& other) {
                   return other.order_id == stop.order_id;
               }) != 1) {
            return false;
        }
    }

    for (const auto& [order_id, expire_time] : expiries_) {
        if (expire_time <= now_ || !id_in_use(order_id)) {
            return false;
        }
    }

    return true;
}

} // namespace oeme::core
