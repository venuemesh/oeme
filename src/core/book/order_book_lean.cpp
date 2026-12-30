// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/book/order_book_lean.hpp"

#include "oeme/core/model/order_validation.hpp"
#include "oeme/core/common/platform.hpp"

#include <algorithm>
#include <limits>
#include <optional>
#include <utility>
#include <vector>

namespace oeme::core {

static_assert(PriceLadder::kNoValue == 0xFFFF'FFFFU, "a ladder's empty value is the book's kNone");

OrderBookLean::OrderBookLean(const CoreSymbolSpecification& spec,
                             MatcherEventPool& pool,
                             std::size_t expected_orders,
                             std::uint64_t id_hash_key)
    : index_{expected_orders, id_hash_key},
      pool_{&pool},
      max_orders_{spec.max_orders},
      band_bps_{spec.band_bps},
      spec_{spec.registered()},
      stop_index_{0, KeyedIdHash{index_.multiplier()}},
      expiry_of_{0, KeyedIdHash{index_.multiplier()}} {
    const std::size_t room = std::max(expected_orders, kExpectedRestingOrders);
    orders_.reserve(room);
    levels_.reserve(room);
    hidden_.reserve(room);
    counts_.reserve(room);
}

inline OrderBookLean::Ref OrderBookLean::alloc_order(const TakerView& taker,
                                                     std::int64_t timestamp) {
    Ref ref = kNone;
    if (free_order_ != kNone) {
        ref = free_order_;
        free_order_ = orders_[ref].next;
    } else {
        orders_.emplace_back();
        icebergs_.emplace_back();
        ref = static_cast<Ref>(orders_.size() - 1);
    }
    LeanOrder& order = orders_[ref];
    order = LeanOrder{};
    order.order_id = taker.order_id;
    order.uid = taker.uid;
    order.reserve_bid_price = taker.reserve_bid_price;
    order.size = taker.size;
    order.filled = taker.filled;
    order.timestamp = timestamp;
    order.action = taker.action;
    order.instructions = LeanOrder::pack(false, taker.stp);
    return ref;
}

OrderBookLean::Ref OrderBookLean::alloc_level() {
    Ref level = free_level_;
    if (level != kNone) {
        free_level_ = levels_[level].head;
        hidden_[level] = 0;
        counts_[level] = 0;
    } else {
        levels_.emplace_back();
        hidden_.push_back(0);
        counts_.push_back(0);
        level = static_cast<Ref>(levels_.size() - 1);
    }
    levels_[level].head = kNone;
    levels_[level].tail = kNone;
    levels_[level].volume = 0;
    return level;
}

void OrderBookLean::prefetch_header() const noexcept {
    const auto* base = reinterpret_cast<const char*>(this);
    platform::prefetch_read(base);
    platform::prefetch_read(base + 64);
    platform::prefetch_write(base + 128);
}

int OrderBookLean::prefetch_for(const CoreCommand& cmd) const noexcept {
    // For every command type alike: branching on the type mispredicts, so a price outside the
    // window reads an empty slot instead.
    platform::prefetch_read(index_.home_line(cmd.order_id));
    const std::uint32_t* slot = ladders_[side_of(cmd.action) & 1U].slot_or_empty(cmd.price);
    platform::prefetch_read(slot);
    return PriceLadder::in_window_slot(slot) ? 2 : 1;
}

int OrderBookLean::prefetch_order(const CoreCommand& cmd) const noexcept {
    switch (cmd.command) {
    case OrderCommandType::PLACE_ORDER: {
        // Runs before risk's answer, so an invalid action can reach it.
        int lines = 0;
        if (free_order_ != kNone) {
            platform::prefetch_write(&orders_[free_order_]);
            ++lines;
        }
        if (const std::uint32_t* slot = ladders_[side_of(cmd.action) & 1U].window_slot(cmd.price);
            slot != nullptr && PriceLadder::value_of(slot) != PriceLadder::kNoValue) {
            platform::prefetch_write(&levels_[PriceLadder::value_of(slot)]);
            ++lines;
        }
        return lines;
    }
    case OrderCommandType::CANCEL_ORDER:
    case OrderCommandType::MOVE_ORDER:
    case OrderCommandType::REDUCE_ORDER:
        // Unchecked: checking would read it.
        if (const Ref ref = index_.guess(cmd.order_id); ref != BucketIdIndex::kAbsent) {
            platform::prefetch_write(&orders_[ref]);
            return 1;
        }
        return 0;
    default:
        return 0;
    }
}

int OrderBookLean::prefetch_links(const CoreCommand& cmd) const noexcept {
    switch (cmd.command) {
    case OrderCommandType::PLACE_ORDER:
        if (const std::uint32_t* slot = ladders_[side_of(cmd.action) & 1U].window_slot(cmd.price);
            slot != nullptr && PriceLadder::value_of(slot) != PriceLadder::kNoValue) {
            const Ref tail = levels_[PriceLadder::value_of(slot)].tail;
            if (tail != kNone) {
                platform::prefetch_write(&orders_[tail]);
                return 1;
            }
        }
        return 0;
    case OrderCommandType::CANCEL_ORDER:
    case OrderCommandType::MOVE_ORDER:
    case OrderCommandType::REDUCE_ORDER: {
        const Ref ref = locate(cmd.order_id).ref;
        if (ref == BucketIdIndex::kAbsent) {
            return 0;
        }
        const LeanOrder& order = orders_[ref];
        int lines = 1;
        platform::prefetch_write(&levels_[order.level]);
        if (order.prev != kNone) {
            platform::prefetch_write(&orders_[order.prev]);
            ++lines;
        }
        if (order.next != kNone) {
            platform::prefetch_write(&orders_[order.next]);
            ++lines;
        }
        return lines;
    }
    default:
        return 0;
    }
}

void OrderBookLean::process_rare(CoreCommand& cmd) {
    switch (cmd.command) {
    case OrderCommandType::CANCEL_ALL_ORDERS:
        cmd.result_code = cancel_all_orders(cmd);
        break;

    case OrderCommandType::CANCEL_SYMBOL_ORDERS:
        cmd.result_code = cancel_symbol_orders(cmd);
        break;

    case OrderCommandType::LIQUIDATE:
        if (cmd.result_code == CommandResultCode::VALID_FOR_MATCHING_ENGINE) {
            liquidate(cmd);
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
            // A stop the auction's last price reached goes now.
            activate_stops(cmd);
        }
        break;

    case OrderCommandType::UNCROSS:
        cmd.result_code = uncross(cmd);
        break;

    case OrderCommandType::SET_VOLATILITY_HALT:
        cmd.result_code = set_volatility_halt(cmd);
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
        cmd.set_market_data(
            &refresh_l2_snapshot(static_cast<std::int32_t>(cmd.size), cmd.l2_buffer()));
        cmd.result_code = CommandResultCode::SUCCESS;
        break;

    case OrderCommandType::SET_MARK_PRICE:
        // The book only follows a mark R1 accepted.
        if (cmd.result_code == CommandResultCode::SUCCESS) {
            set_mark_price(cmd);
        }
        break;

    default:
        cmd.result_code = CommandResultCode::MATCHING_UNSUPPORTED_COMMAND;
        break;
    }
}

std::int64_t OrderBookLean::try_match_instantly(const TakerView& taker,
                                                bool ignore_price_cap,
                                                EventChain& chain) {
    return match_taker(taker, ignore_price_cap, chain);
}

inline std::int64_t OrderBookLean::match_core(const TakerView& taker,
                                              bool ignore_price_cap,
                                              EventChain& chain) {
    const bool is_bid = taker.action == OrderAction::BID;
    const std::size_t maker_side = is_bid ? kAsk : kBid;
    // An ASK budget order walks the whole side: no maker price is below zero.
    const std::int64_t limit_price = ignore_price_cap ? 0 : taker.price;

    stp_cancelled_incoming_ = false;
    const SelfTradePrevention stp = stp_mode(taker.stp, stp_);

    Ref level = best_level_[maker_side];
    if (level == kNone) {
        return taker.filled;
    }
    if (is_bid ? best_price_[maker_side] > limit_price : best_price_[maker_side] < limit_price) {
        return taker.filled;
    }

    std::int64_t remaining = taker.size - taker.filled;
    if (remaining == 0) {
        return taker.filled;
    }

    for (;;) {
        LeanLevel& l = levels_[level];
        const std::int64_t price = l.price;
        Ref at = l.head;
        while (at != kNone) {
            LeanOrder& maker = orders_[at];

            if (prevents(stp) && maker.uid == taker.uid) {
                if (cancels_incoming(stp)) {
                    stp_cancelled_incoming_ = true;
                }
                if (!cancels_resting(stp)) {
                    break;
                }

                const EventRef event = pool_->acquire();
                MatcherTradeEvent& cancelled = (*pool_)[event];
                cancelled.event_type = MatcherEventType::SELF_TRADE_CANCEL;
                cancelled.matched_order_id = maker.order_id;
                cancelled.matched_order_uid = maker.uid;
                cancelled.matched_order_completed = true;
                cancelled.price = price;
                cancelled.size = maker.remaining();
                cancelled.bidder_hold_price = maker.reserve_bid_price;
                chain.append(*pool_, event);

                const std::int64_t shows = visible(at);
                l.volume -= shows;
                if (maker.iceberg) {
                    hidden_[level] -= maker.remaining() - shows;
                }
            } else {
                const std::int64_t trade_size = std::min(remaining, visible(at));
                maker.filled += trade_size;
                l.volume -= trade_size;
                remaining -= trade_size;
                if (maker.iceberg) {
                    icebergs_[at].visible -= trade_size;
                }
                const bool maker_completed = maker.is_complete();

                const EventRef event = pool_->acquire();
                MatcherTradeEvent& trade = (*pool_)[event];
                note_trade(price);
                trade.event_type = MatcherEventType::TRADE;
                trade.trade_id = ++trade_seq_;
                trade.matched_order_id = maker.order_id;
                trade.matched_order_uid = maker.uid;
                trade.matched_order_completed = maker_completed;
                trade.active_order_completed = remaining == 0;
                trade.price = price;
                trade.size = trade_size;
                trade.bidder_hold_price =
                    is_bid ? taker.reserve_bid_price : maker.reserve_bid_price;
                chain.append(*pool_, event);

                if (!maker_completed) {
                    if (!maker.iceberg || icebergs_[at].visible > 0) {
                        break; // the maker still shows something, so the taker is used up
                    }
                    // The next slice shows from the back of its level.
                    IcebergSlice& slice = icebergs_[at];
                    slice.visible = std::min(slice.display_size, maker.remaining());
                    l.volume += slice.visible;
                    hidden_[level] -= slice.visible;
                    if (const Ref after = maker.next; after != kNone) {
                        orders_[after].prev = kNone;
                        l.head = after;
                        maker.prev = l.tail;
                        maker.next = kNone;
                        orders_[l.tail].next = at;
                        l.tail = at;
                        at = after;
                    }
                    if (remaining == 0) {
                        break;
                    }
                    continue;
                }
            }

            --counts_[level];
            index_.erase(locate(maker.order_id));
            if (maker.expires) {
                forget_expiry(maker.order_id);
            }
            const Ref after = maker.next;
            free_order(at);
            at = after;
            if (remaining == 0 || stp_cancelled_incoming_) {
                break;
            }
        }

        if (at != kNone) {
            orders_[at].prev = kNone;
            l.head = at;
            break;
        }

        const Ref worse = l.worse;
        drop_level(maker_side, level);
        if (worse == kNone || remaining == 0 || stp_cancelled_incoming_) {
            break;
        }
        const std::int64_t next_price = levels_[worse].price;
        if (is_bid ? next_price > limit_price : next_price < limit_price) {
            break;
        }
        level = worse;
    }

    return taker.size - remaining;
}

inline std::int64_t OrderBookLean::match_taker(const TakerView& taker,
                                               bool ignore_price_cap,
                                               EventChain& chain) {
    if (auction_.halt_bps != 0) [[unlikely]] {
        return match_in_halt_band(taker, ignore_price_cap, chain);
    }
    return match_core(taker, ignore_price_cap, chain);
}

inline void OrderBookLean::insert_order(Ref ref, std::int64_t price) {
    const std::size_t side = side_of(orders_[ref].action);
    Ref level = best_level_[side];
    if (level == kNone || better(side, price, best_price_[side])) {
        // A new best: the ladder need not be asked.
        const Ref fresh = alloc_level();
        LeanLevel& l = levels_[fresh];
        l.price = price;
        l.worse = level;
        l.better = kNone;
        if (level != kNone) {
            levels_[level].better = fresh;
        }
        best_level_[side] = fresh;
        best_price_[side] = price;
        ladders_[side].put(price, fresh);
        level = fresh;
    } else if (price != best_price_[side]) {
        // The level, or the one a new level goes behind; one exists, since the best is better.
        const PriceLadder::Probe probe = ladders_[side].probe(price, side == kAsk);
        if (probe.value != PriceLadder::kNoValue) {
            level = probe.value;
        } else {
            const Ref above = probe.neighbour;
            const Ref fresh = alloc_level();
            LeanLevel& l = levels_[fresh];
            const Ref below = levels_[above].worse;
            l.price = price;
            l.better = above;
            l.worse = below;
            levels_[above].worse = fresh;
            if (below != kNone) {
                levels_[below].better = fresh;
            }
            ladders_[side].put(price, fresh);
            level = fresh;
        }
    }

    LeanOrder& order = orders_[ref];
    LeanLevel& l = levels_[level];
    order.level = level;
    order.next = kNone;
    order.prev = l.tail;
    if (l.tail == kNone) {
        l.head = ref;
    } else {
        orders_[l.tail].next = ref;
    }
    l.tail = ref;
    ++counts_[level];
    const std::int64_t shows = visible(ref);
    l.volume += shows;
    if (order.iceberg) {
        hidden_[level] += order.remaining() - shows;
    }
}

inline void OrderBookLean::remove_order(Ref ref) {
    const LeanOrder& order = orders_[ref];
    const Ref level = order.level;
    LeanLevel& l = levels_[level];
    const std::int64_t shows = visible(ref);
    l.volume -= shows;
    --counts_[level];
    if (order.iceberg) {
        hidden_[level] -= order.remaining() - shows;
    }
    if (order.prev == kNone) {
        l.head = order.next;
    } else {
        orders_[order.prev].next = order.next;
    }
    if (order.next == kNone) {
        l.tail = order.prev;
    } else {
        orders_[order.next].prev = order.prev;
    }
    if (l.head == kNone) {
        drop_level(side_of(order.action), level);
    }
}

void OrderBookLean::drop_level(std::size_t side, Ref level) {
    const LeanLevel& l = levels_[level];
    ladders_[side].remove(l.price);
    const Ref worse = l.worse;
    const Ref above = l.better;
    if (worse != kNone) {
        levels_[worse].better = above;
    }
    if (above != kNone) {
        levels_[above].worse = worse;
    } else {
        best_level_[side] = worse;
        best_price_[side] = worse == kNone ? 0 : levels_[worse].price;
    }
    free_level(level);
}

void OrderBookLean::new_order(CoreCommand& cmd) {
    EventChain chain;

    // Refusals and auctions are out of line so `process` stays small enough to inline.
    if (status_ != SymbolStatus::TRADING) [[unlikely]] {
        new_order_off_market(cmd);
        return;
    }

    if (cmd.expire_time() != 0 && cmd.expire_time() <= now_) {
        attach_reject_event(cmd, cmd.size, RejectReason::EXPIRED, chain);
        cmd.matcher_event = chain.head();
        return;
    }

    if (band_bps_ != 0
        && (cmd.order_type == OrderType::GTC || cmd.order_type == OrderType::IOC
            || cmd.order_type == OrderType::FOK)
        && outside_band(cmd.price)) [[unlikely]] {
        refuse_whole(cmd, RejectReason::PRICE_OUTSIDE_BAND);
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

void OrderBookLean::place_gtc(CoreCommand& cmd, EventChain& chain) {
    const bool post_only = cmd.post_only();
    if (post_only && would_trade(cmd.action, cmd.price)) {
        attach_reject_event(cmd, cmd.size, RejectReason::POST_ONLY_WOULD_TRADE, chain);
        return;
    }
    TakerView taker{.order_id = cmd.order_id,
                    .price = cmd.price,
                    .size = cmd.size,
                    .filled = 0,
                    .reserve_bid_price = cmd.reserve_bid_price,
                    .uid = cmd.uid,
                    .action = cmd.action,
                    .stp = cmd.stp()};

    const std::int64_t filled = match_taker(taker, false, chain);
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

    if (full()) [[unlikely]] {
        attach_reject_event(cmd, cmd.size - filled, RejectReason::BOOK_FULL, chain);
        return;
    }

    taker.filled = filled;
    const Ref ref = alloc_order(taker, cmd.timestamp);
    orders_[ref].instructions = LeanOrder::pack(post_only, taker.stp, cmd.order_flags());
    if (cmd.display_size() > 0 && cmd.display_size() < cmd.size) {
        // Decided by the order as placed, not by what is left of it.
        orders_[ref].iceberg = true;
        icebergs_[ref] = IcebergSlice{.display_size = cmd.display_size(),
                                      .visible = std::min(cmd.display_size(), cmd.size - filled)};
    }
    if (cmd.expire_time() > 0) {
        orders_[ref].expires = true;
        set_expiry(cmd.order_id, cmd.expire_time());
    }
    index_.insert(cmd.order_id, ref);
    insert_order(ref, cmd.price);
}

void OrderBookLean::match_ioc(CoreCommand& cmd, EventChain& chain) {
    const TakerView taker{.order_id = cmd.order_id,
                          .price = cmd.price,
                          .size = cmd.size,
                          .filled = 0,
                          .reserve_bid_price = cmd.reserve_bid_price,
                          .uid = cmd.uid,
                          .action = cmd.action,
                          .stp = cmd.stp()};

    const std::int64_t filled = try_match_instantly(taker, false, chain);
    if (filled != cmd.size) {
        attach_reject_event(cmd, cmd.size - filled, unfilled_reason(), chain);
    }
}

bool OrderBookLean::own_order_in_reach(std::int64_t uid,
                                       OrderAction action,
                                       std::int64_t size,
                                       std::int64_t limit) const noexcept {
    const std::size_t side = action == OrderAction::BID ? kAsk : kBid;
    for (Ref level = best_level_[side]; level != kNone && size > 0; level = levels_[level].worse) {
        const LeanLevel& l = levels_[level];
        if (action == OrderAction::BID ? l.price > limit : l.price < limit) {
            return false;
        }
        if (hidden_[level] > 0) {
            // An iceberg refills behind the others, so any own order at this level is in reach.
            for (Ref at = l.head; at != kNone; at = orders_[at].next) {
                if (orders_[at].uid == uid) {
                    return true;
                }
            }
            size -= l.volume + hidden_[level];
            continue;
        }
        for (Ref at = l.head; at != kNone && size > 0; at = orders_[at].next) {
            if (orders_[at].uid == uid) {
                return true;
            }
            size -= orders_[at].remaining();
        }
    }
    return false;
}

void OrderBookLean::match_fok_budget(CoreCommand& cmd, EventChain& chain) {
    if (kills_own_reach(cmd)) {
        attach_reject_event(cmd, cmd.size, RejectReason::SELF_TRADE, chain);
        return;
    }

    std::int64_t remaining = cmd.size;
    std::int64_t budget = 0;
    bool coverable = false;
    const std::size_t side = cmd.action == OrderAction::BID ? kAsk : kBid;
    // Only what lies inside the halt band can fill it.
    const PriceBand halt = halt_band(auction_, spec_.price_tick);
    for (Ref level = best_level_[side]; level != kNone && !coverable;
         level = levels_[level].worse) {
        const LeanLevel& l = levels_[level];
        if (!halt.admits(l.price)) {
            break;
        }
        const std::int64_t available = l.volume + hidden_[level];
        if (remaining > available) {
            remaining -= available;
            budget = saturating_add_lots(budget, available, l.price);
        } else {
            budget = saturating_add_lots(budget, remaining, l.price);
            remaining = 0;
            coverable = true;
        }
    }

    const bool satisfied =
        coverable
        && (budget == cmd.price || ((cmd.action == OrderAction::BID) != (budget > cmd.price)));
    if (!satisfied) {
        attach_reject_event(cmd, cmd.size, RejectReason::FILL_CONDITION, chain);
        return;
    }

    const TakerView taker{.order_id = cmd.order_id,
                          .price = cmd.price,
                          .size = cmd.size,
                          .filled = 0,
                          .reserve_bid_price = cmd.reserve_bid_price,
                          .uid = cmd.uid,
                          .action = cmd.action,
                          .stp = cmd.stp()};
    static_cast<void>(try_match_instantly(taker, cmd.action == OrderAction::ASK, chain));
}

void OrderBookLean::match_ioc_budget(CoreCommand& cmd, EventChain& chain) {
    // Filling around the user's own order would change what the budget buys.
    if (kills_own_reach(cmd)) {
        attach_reject_event(cmd, cmd.size, RejectReason::SELF_TRADE, chain);
        return;
    }

    // A seller also stops where a lot no longer covers its fee.
    const bool buys = cmd.action == OrderAction::BID;
    const std::int64_t floor = buys ? 0 : spec_.fee_floor();
    std::int64_t remaining = cmd.size;
    std::int64_t spent = 0;
    std::int64_t lots = 0;
    std::int64_t limit = 0;
    for (Ref level = best_level_[buys ? kAsk : kBid]; level != kNone && remaining > 0;
         level = levels_[level].worse) {
        const LeanLevel& l = levels_[level];
        if (l.price < floor) {
            break;
        }
        const std::int64_t wanted = std::min(remaining, l.volume + hidden_[level]);
        const std::int64_t take = std::min(wanted, (cmd.price - spent) / l.price);
        if (take > 0) {
            lots += take;
            spent += take * l.price;
            limit = l.price;
            remaining -= take;
        }
        if (take < wanted) {
            break;
        }
    }
    if (lots == 0) {
        attach_reject_event(cmd, cmd.size, RejectReason::UNFILLED, chain);
        return;
    }

    const TakerView taker{.order_id = cmd.order_id,
                          .price = limit,
                          .size = lots,
                          .filled = 0,
                          .reserve_bid_price = cmd.reserve_bid_price,
                          .uid = cmd.uid,
                          .action = cmd.action,
                          .stp = cmd.stp()};
    const std::int64_t filled = try_match_instantly(taker, false, chain);
    if (filled != cmd.size) {
        attach_reject_event(cmd, cmd.size - filled, unfilled_reason(), chain);
    }
}

void OrderBookLean::place_stop(CoreCommand& cmd, EventChain& chain) {
    if (id_in_use(cmd.order_id)) {
        attach_reject_event(cmd, cmd.size, RejectReason::DUPLICATE_ORDER_ID, chain);
        return;
    }
    if (full()) {
        attach_reject_event(cmd, cmd.size, RejectReason::BOOK_FULL, chain);
        return;
    }
    const std::uint8_t flags = cmd.order_flags();
    std::int64_t trigger = cmd.stop_price();
    std::int64_t trail = 0;
    if ((flags & order_flags::kTrailing) != 0) [[unlikely]] {
        const std::int64_t reference =
            (flags & order_flags::kMarkTrigger) != 0 ? mark_price_ : last_trade_price_;
        if (reference <= 0) {
            attach_reject_event(cmd, cmd.size, RejectReason::NO_REFERENCE_PRICE, chain);
            return;
        }
        trail = cmd.stop_price();
        trigger = trailing_trigger(cmd.action, reference, trail);
    }
    insert_stop(StopOrder{.order_id = cmd.order_id,
                          .uid = cmd.uid,
                          .stop_price = trigger,
                          .price = cmd.price,
                          .size = cmd.size,
                          .reserve_bid_price = cmd.reserve_bid_price,
                          .timestamp = cmd.timestamp,
                          .trail = trail,
                          .action = cmd.action,
                          .type = cmd.order_type,
                          .stp = cmd.stp(),
                          .flags = flags});
    if (cmd.expire_time() > 0) {
        set_expiry(cmd.order_id, cmd.expire_time());
    }
}

void OrderBookLean::insert_stop(const StopOrder& stop) {
    const StopKey key{stop.stop_price, ++stop_seq_};
    if (stop.action == OrderAction::BID) {
        buy_stops_.emplace(key, stop);
    } else {
        sell_stops_.emplace(key, stop);
    }
    stop_index_.emplace(stop.order_id, StopLocation{.key = key, .action = stop.action});
    stops_ = static_cast<std::uint32_t>(stop_index_.size());
    count_stop(stop, 1);
}

StopOrder OrderBookLean::take_stop(const StopLocation& location) {
    StopOrder stop{};
    if (location.action == OrderAction::BID) {
        const auto it = buy_stops_.find(location.key);
        stop = it->second;
        buy_stops_.erase(it);
    } else {
        const auto it = sell_stops_.find(location.key);
        stop = it->second;
        sell_stops_.erase(it);
    }
    stop_index_.erase(stop.order_id);
    stops_ = static_cast<std::uint32_t>(stop_index_.size());
    count_stop(stop, -1);
    forget_expiry(stop.order_id);
    return stop;
}

StopOrder* OrderBookLean::find_stop(std::int64_t order_id) noexcept {
    const auto located = stop_index_.find(order_id);
    if (located == stop_index_.end()) {
        return nullptr;
    }
    const StopLocation& at = located->second;
    return at.action == OrderAction::BID ? &buy_stops_.find(at.key)->second
                                         : &sell_stops_.find(at.key)->second;
}

void OrderBookLean::collect_reached(std::int64_t low,
                                    std::int64_t high,
                                    std::vector<StopOrder>& queue) {
    if (low <= 0) {
        return;
    }
    std::vector<std::pair<std::uint64_t, StopOrder>> reached;
    // Only `SET_MARK_PRICE` releases a mark stop.
    for (auto it = buy_stops_.begin(); it != buy_stops_.end() && it->first.first <= high;) {
        if (it->second.on_mark()) {
            ++it;
            continue;
        }
        reached.emplace_back(it->first.second, it->second);
        stop_index_.erase(it->second.order_id);
        count_stop(it->second, -1);
        it = buy_stops_.erase(it);
    }
    for (auto it = sell_stops_.begin(); it != sell_stops_.end() && it->first.first >= low;) {
        if (it->second.on_mark()) {
            ++it;
            continue;
        }
        reached.emplace_back(it->first.second, it->second);
        stop_index_.erase(it->second.order_id);
        count_stop(it->second, -1);
        it = sell_stops_.erase(it);
    }
    stops_ = static_cast<std::uint32_t>(stop_index_.size());
    std::ranges::sort(reached, {}, &std::pair<std::uint64_t, StopOrder>::first);
    for (const auto& [age, stop] : reached) {
        queue.push_back(stop);
    }
}

void OrderBookLean::run_stops(CoreCommand& cmd) {
    const std::int64_t low = traded_low_;
    const std::int64_t high = traded_high_;
    traded_low_ = 0;
    traded_high_ = 0;
    if (status_ != SymbolStatus::TRADING) {
        return;
    }

    std::vector<StopOrder> queue;
    if (low != 0) {
        // Trailing triggers move first, by the best price; then the worst is checked.
        if (trailing_ != 0) [[unlikely]] {
            follow_price(low, high, false);
        }
        collect_reached(low, high, queue);
    } else {
        collect_reached(last_trade_price_, last_trade_price_, queue);
    }
    release_stops(cmd, queue);
}

void OrderBookLean::release_stops(CoreCommand& cmd, std::vector<StopOrder>& queue) {
    EventChain chain = EventChain::adopt(*pool_, cmd.matcher_event);
    for (std::size_t next = 0; next < queue.size(); ++next) {
        if (status_ != SymbolStatus::TRADING) [[unlikely]] {
            // A halt began an auction: the rest wait again, in order, behind the others.
            for (std::size_t back = next; back < queue.size(); ++back) {
                insert_stop(queue[back]);
            }
            break;
        }
        const StopOrder stop = queue[next];
        EventChain segment;
        const TakerView taker{.order_id = stop.order_id,
                              .price = band_bps_ == 0 ? stop.price
                                                      : clamp_to_band(stop.action, stop.price),
                              .size = stop.size,
                              .filled = 0,
                              .reserve_bid_price = stop.reserve_bid_price,
                              .uid = stop.uid,
                              .action = stop.action,
                              .stp = stop.stp};
        const std::int64_t filled = try_match_instantly(taker, false, segment);

        bool rested = false;
        if (filled < stop.size) {
            if (stop.type == OrderType::STOP_LIMIT && !stp_cancelled_incoming_) {
                TakerView rest = taker;
                rest.filled = filled;
                const Ref ref = alloc_order(rest, stop.timestamp);
                orders_[ref].instructions = LeanOrder::pack(false, stop.stp, stop.flags);
                orders_[ref].expires = expiry_of_.contains(stop.order_id);
                index_.insert(stop.order_id, ref);
                insert_order(ref, taker.price);
                rested = true;
            } else {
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
        if (!rested) {
            forget_expiry(stop.order_id);
        }

        if (trailing_ != 0 && traded_low_ != 0) [[unlikely]] {
            follow_price(traded_low_, traded_high_, false);
        }
        collect_reached(traded_low_, traded_high_, queue);
        traded_low_ = 0;
        traded_high_ = 0;
    }
    cmd.matcher_event = chain.head();
}

void OrderBookLean::follow_price(std::int64_t low, std::int64_t high, bool mark) {
    if (low <= 0) {
        return;
    }
    // Found first, moved after: a moved stop takes a new key in the map being walked.
    trail_moves_.clear();
    for (const auto& [key, stop] : buy_stops_) {
        if (stop.trailing() && stop.on_mark() == mark) {
            const std::int64_t trigger = trailing_trigger(OrderAction::BID, low, stop.trail);
            if (trigger < key.first) {
                trail_moves_.emplace_back(StopLocation{.key = key, .action = OrderAction::BID},
                                          trigger);
            }
        }
    }
    for (const auto& [key, stop] : sell_stops_) {
        if (stop.trailing() && stop.on_mark() == mark) {
            const std::int64_t trigger = trailing_trigger(OrderAction::ASK, high, stop.trail);
            if (trigger > key.first) {
                trail_moves_.emplace_back(StopLocation{.key = key, .action = OrderAction::ASK},
                                          trigger);
            }
        }
    }
    // Same age under the new trigger, so release order stays placement order.
    for (const auto& [at, trigger] : trail_moves_) {
        const StopKey moved{trigger, at.key.second};
        std::int64_t order_id = 0;
        if (at.action == OrderAction::BID) {
            auto node = buy_stops_.extract(at.key);
            node.key() = moved;
            node.mapped().stop_price = trigger;
            order_id = node.mapped().order_id;
            buy_stops_.insert(std::move(node));
        } else {
            auto node = sell_stops_.extract(at.key);
            node.key() = moved;
            node.mapped().stop_price = trigger;
            order_id = node.mapped().order_id;
            sell_stops_.insert(std::move(node));
        }
        stop_index_.find(order_id)->second.key = moved;
    }
}

void OrderBookLean::collect_marked(std::int64_t mark, std::vector<StopOrder>& queue) {
    std::vector<std::pair<std::uint64_t, StopOrder>> reached;
    for (auto it = buy_stops_.begin(); it != buy_stops_.end() && it->first.first <= mark;) {
        if (!it->second.on_mark()) {
            ++it;
            continue;
        }
        reached.emplace_back(it->first.second, it->second);
        stop_index_.erase(it->second.order_id);
        count_stop(it->second, -1);
        it = buy_stops_.erase(it);
    }
    for (auto it = sell_stops_.begin(); it != sell_stops_.end() && it->first.first >= mark;) {
        if (!it->second.on_mark()) {
            ++it;
            continue;
        }
        reached.emplace_back(it->first.second, it->second);
        stop_index_.erase(it->second.order_id);
        count_stop(it->second, -1);
        it = sell_stops_.erase(it);
    }
    stops_ = static_cast<std::uint32_t>(stop_index_.size());
    std::ranges::sort(reached, {}, &std::pair<std::uint64_t, StopOrder>::first);
    for (const auto& [age, stop] : reached) {
        queue.push_back(stop);
    }
}

void OrderBookLean::set_mark_price(CoreCommand& cmd) {
    mark_price_ = cmd.price;
    if (marked_ == 0) [[likely]] {
        return;
    }
    if (status_ != SymbolStatus::TRADING) {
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

void OrderBookLean::end_of_day(EventChain& chain) {
    // Each goes as an expiry, which gives back its hold.
    for (const OrderAction action : {OrderAction::ASK, OrderAction::BID}) {
        mass_cancel_refs_.clear();
        for (Ref level = best_level_[side_of(action)]; level != kNone;
             level = levels_[level].worse) {
            for (Ref at = levels_[level].head; at != kNone; at = orders_[at].next) {
                if (orders_[at].day()) {
                    mass_cancel_refs_.push_back(at);
                }
            }
        }
        for (const Ref ref : mass_cancel_refs_) {
            const LeanOrder removed = orders_[ref];
            const std::int64_t price = price_of(ref);
            remove_order(ref);
            index_.erase(locate(removed.order_id));
            if (removed.expires) {
                forget_expiry(removed.order_id);
            }
            free_order(ref);
            emit_removal(action, removed.order_id, removed.uid, price, removed.remaining(),
                         removed.reserve_bid_price, chain, true);
        }
    }
    if (stops_ == 0) {
        return;
    }
    for (const StopOrder& stop : stop_orders_of(0, true)) {
        if ((stop.flags & order_flags::kDay) == 0) {
            continue;
        }
        static_cast<void>(take_stop(stop_index_.find(stop.order_id)->second));
        emit_removal(stop.action, stop.order_id, stop.uid, stop.price, stop.size,
                     stop.reserve_bid_price, chain, true);
    }
}

CommandResultCode OrderBookLean::cancel_order(CoreCommand& cmd) {
    const BucketIdIndex::Where located = locate(cmd.order_id);
    if (located.ref == BucketIdIndex::kAbsent) {
        const auto stop_at = stop_index_.find(cmd.order_id);
        if (stop_at == stop_index_.end() || find_stop(cmd.order_id)->uid != cmd.uid) {
            return CommandResultCode::MATCHING_UNKNOWN_ORDER_ID;
        }
        const StopOrder stop = take_stop(stop_at->second);
        cmd.action = stop.action;
        EventChain chain;
        emit_reduce_event(stop.price, stop.reserve_bid_price, stop.size, true, chain);
        cmd.matcher_event = chain.head();
        return CommandResultCode::SUCCESS;
    }
    const Ref ref = located.ref;
    const LeanOrder& order = orders_[ref];
    if (order.uid != cmd.uid) {
        return CommandResultCode::MATCHING_UNKNOWN_ORDER_ID;
    }

    cmd.action = order.action;
    const std::int64_t price = price_of(ref);
    const std::int64_t reserve = order.reserve_bid_price;
    const std::int64_t remaining = order.remaining();
    const bool expires = order.expires;

    remove_order(ref);
    index_.erase(located);
    if (expires) {
        forget_expiry(cmd.order_id);
    }
    free_order(ref);

    EventChain chain;
    emit_reduce_event(price, reserve, remaining, true, chain);
    cmd.matcher_event = chain.head();
    return CommandResultCode::SUCCESS;
}

CommandResultCode OrderBookLean::cancel_all_orders(CoreCommand& cmd) {
    EventChain chain;
    if (cmd.result_code != kNothingOpen) {
        remove_orders_of(cmd.uid, false, chain);
    }
    cmd.matcher_event = chain.head();
    return CommandResultCode::SUCCESS;
}

void OrderBookLean::cancel_user_orders(std::int64_t uid, EventChain& chain) {
    remove_orders_of(uid, false, chain);
}

CommandResultCode OrderBookLean::cancel_symbol_orders(CoreCommand& cmd) {
    EventChain chain;
    remove_orders_of(0, true, chain);
    cmd.matcher_event = chain.head();
    return CommandResultCode::SUCCESS;
}

void OrderBookLean::remove_orders_of(std::int64_t uid, bool everyone, EventChain& chain) {
    for (const OrderAction action : {OrderAction::ASK, OrderAction::BID}) {
        // Found first, removed after: removing relinks what is being walked.
        mass_cancel_refs_.clear();
        for (Ref level = best_level_[side_of(action)]; level != kNone;
             level = levels_[level].worse) {
            for (Ref at = levels_[level].head; at != kNone; at = orders_[at].next) {
                if (everyone || orders_[at].uid == uid) {
                    mass_cancel_refs_.push_back(at);
                }
            }
        }

        for (const Ref ref : mass_cancel_refs_) {
            const LeanOrder removed = orders_[ref];
            const std::int64_t price = price_of(ref);
            remove_order(ref);
            index_.erase(locate(removed.order_id));
            if (removed.expires) {
                forget_expiry(removed.order_id);
            }
            free_order(ref);
            emit_removal(action, removed.order_id, removed.uid, price, removed.remaining(),
                         removed.reserve_bid_price, chain);
        }
    }

    for (const StopOrder& stop : stop_orders_of(uid, everyone)) {
        static_cast<void>(take_stop(stop_index_.find(stop.order_id)->second));
        emit_removal(stop.action, stop.order_id, stop.uid, stop.price, stop.size,
                     stop.reserve_bid_price, chain);
    }
}

CommandResultCode OrderBookLean::expire_orders(CoreCommand& cmd) {
    now_ = std::max(now_, cmd.timestamp);

    EventChain chain;
    while (!expiry_queue_.empty() && expiry_queue_.begin()->expire_time <= now_) {
        const std::int64_t order_id = expiry_queue_.begin()->order_id;
        if (const BucketIdIndex::Where located = locate(order_id);
            located.ref != BucketIdIndex::kAbsent) {
            const Ref ref = located.ref;
            const LeanOrder removed = orders_[ref];
            const std::int64_t price = price_of(ref);
            remove_order(ref);
            index_.erase(located);
            forget_expiry(order_id);
            free_order(ref);
            emit_removal(removed.action, removed.order_id, removed.uid, price, removed.remaining(),
                         removed.reserve_bid_price, chain, true);
        } else {
            // `take_stop` removes its expiry entry.
            const StopOrder stop = take_stop(stop_index_.find(order_id)->second);
            emit_removal(stop.action, stop.order_id, stop.uid, stop.price, stop.size,
                         stop.reserve_bid_price, chain, true);
        }
    }

    // By book time, so a replay halts at the same tick; before this tick could end an auction. The
    // change is an event, since the feed and the node follow statuses from events.
    if (spec_.expired_at(now_) && status_ != SymbolStatus::HALTED && status_ != SymbolStatus::CLOSED
        && status_ != SymbolStatus::DELISTED) [[unlikely]] {
        status_ = SymbolStatus::HALTED;
        auction_.auction_end = 0;
        emit_status(SymbolStatus::HALTED, chain);
    }

    const bool ends_auction = status_ == SymbolStatus::AUCTION && auction_.auction_end != 0
                              && now_ >= auction_.auction_end;
    if (ends_auction) [[unlikely]] {
        run_uncross(SymbolStatus::TRADING, chain);
    }
    if (auction_.halt_bps != 0) [[unlikely]] {
        refresh_reference();
    }

    cmd.matcher_event = chain.head();
    if (ends_auction) [[unlikely]] {
        activate_stops(cmd);
    }
    return CommandResultCode::SUCCESS;
}

void OrderBookLean::set_expiry(std::int64_t order_id, std::int64_t expire_time) {
    expiry_queue_.insert(OrderExpiry{.expire_time = expire_time, .order_id = order_id});
    expiry_of_.insert_or_assign(order_id, expire_time);
}

void OrderBookLean::forget_expiry(std::int64_t order_id) {
    if (expiry_of_.empty()) {
        return;
    }
    const auto it = expiry_of_.find(order_id);
    if (it == expiry_of_.end()) {
        return;
    }
    expiry_queue_.erase(OrderExpiry{.expire_time = it->second, .order_id = order_id});
    expiry_of_.erase(it);
}

void OrderBookLean::emit_removal(OrderAction action,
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

void OrderBookLean::liquidate(CoreCommand& cmd) {
    std::int64_t cap = cmd.price;
    if (cap == 0) {
        cap = cmd.action == OrderAction::BID ? std::numeric_limits<std::int64_t>::max() : 0;
    }
    if (status_ != SymbolStatus::TRADING) {
        EventChain refused;
        const EventRef ref = pool_->acquire();
        MatcherTradeEvent& event = (*pool_)[ref];
        event.event_type = MatcherEventType::REJECT;
        event.reason = RejectReason::SYMBOL_HALTED;
        event.active_order_completed = true;
        event.price = cap;
        event.size = cmd.size;
        refused.prepend(*pool_, ref);
        cmd.matcher_event = refused.head();
        return;
    }
    static_cast<void>(cancel_all_orders(cmd));
    EventChain chain = EventChain::adopt(*pool_, cmd.matcher_event);

    const TakerView taker{.order_id = cmd.order_id,
                          .price = cap,
                          .size = cmd.size,
                          .filled = 0,
                          .reserve_bid_price = 0,
                          .uid = cmd.uid,
                          .action = cmd.action,
                          .stp = cmd.stp()};
    const std::int64_t filled = try_match_instantly(taker, false, chain);
    if (filled < cmd.size) {
        const EventRef ref = pool_->acquire();
        MatcherTradeEvent& event = (*pool_)[ref];
        event.event_type = MatcherEventType::REJECT;
        event.reason = unfilled_reason();
        event.active_order_completed = true;
        event.price = cap;
        event.size = cmd.size - filled;
        chain.prepend(*pool_, ref);
    }
    cmd.matcher_event = chain.head();
}

CommandResultCode OrderBookLean::reduce_order(CoreCommand& cmd) {
    return reduce_by(cmd, cmd.size);
}

CommandResultCode OrderBookLean::reduce_by(CoreCommand& cmd, std::int64_t size) {
    // Not the command's own size, which a replace's journal record holds.
    if (size <= 0) {
        return CommandResultCode::MATCHING_REDUCE_FAILED_WRONG_SIZE;
    }

    const BucketIdIndex::Where located = locate(cmd.order_id);
    if (located.ref == BucketIdIndex::kAbsent) {
        StopOrder* stop = find_stop(cmd.order_id);
        if (stop == nullptr || stop->uid != cmd.uid) {
            return CommandResultCode::MATCHING_UNKNOWN_ORDER_ID;
        }
        const std::int64_t reduce_by = std::min(stop->size, size);
        const bool completed = reduce_by == stop->size;
        write_side(cmd, stop->action);
        const StopOrder before = *stop;
        if (completed) {
            static_cast<void>(take_stop(stop_index_.find(cmd.order_id)->second));
        } else {
            stop->size -= reduce_by;
        }
        EventChain chain;
        emit_reduce_event(before.price, before.reserve_bid_price, reduce_by, completed, chain);
        cmd.matcher_event = chain.head();
        return CommandResultCode::SUCCESS;
    }
    const Ref ref = located.ref;
    LeanOrder& order = orders_[ref];
    if (order.uid != cmd.uid) {
        return CommandResultCode::MATCHING_UNKNOWN_ORDER_ID;
    }

    const std::int64_t remaining = order.remaining();
    const std::int64_t reduce_by = std::min(remaining, size);
    const bool completed = reduce_by == remaining;
    write_side(cmd, order.action);
    const std::int64_t price = price_of(ref);
    const std::int64_t reserve = order.reserve_bid_price;

    if (completed) {
        const bool expires = order.expires;
        remove_order(ref);
        index_.erase(located);
        if (expires) {
            forget_expiry(cmd.order_id);
        }
        free_order(ref);
    } else {
        // Not `filled`, which would claim the order traded.
        const std::int64_t shown_before = visible(ref);
        order.size -= reduce_by;
        if (order.iceberg) {
            icebergs_[ref].visible = std::min(icebergs_[ref].visible, order.remaining());
        }
        const std::int64_t shown_less = shown_before - visible(ref);
        levels_[order.level].volume -= shown_less;
        if (order.iceberg) {
            hidden_[order.level] -= reduce_by - shown_less;
        }
    }

    EventChain chain;
    emit_reduce_event(price, reserve, reduce_by, completed, chain);
    cmd.matcher_event = chain.head();
    return CommandResultCode::SUCCESS;
}

CommandResultCode OrderBookLean::move_order(CoreCommand& cmd) {
    if (status_ != SymbolStatus::TRADING && status_ != SymbolStatus::AUCTION) {
        return CommandResultCode::MATCHING_SYMBOL_HALTED;
    }
    const BucketIdIndex::Where located = locate(cmd.order_id);
    if (located.ref == BucketIdIndex::kAbsent) {
        // A pending stop moves its limit, not its trigger.
        StopOrder* stop = find_stop(cmd.order_id);
        if (stop == nullptr || stop->uid != cmd.uid) {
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
    const Ref ref = located.ref;
    if (orders_[ref].uid != cmd.uid) {
        return CommandResultCode::MATCHING_UNKNOWN_ORDER_ID;
    }

    write_side(cmd, orders_[ref].action);

    // Risk checks only whether the user may move.
    if (const CommandResultCode bounds =
            validate_move(spec_, orders_[ref].action, orders_[ref].size, cmd.price);
        bounds != CommandResultCode::SUCCESS) {
        return bounds;
    }
    if (spec_.is_spot() && orders_[ref].action == OrderAction::BID
        && cmd.price > orders_[ref].reserve_bid_price) {
        return CommandResultCode::MATCHING_MOVE_FAILED_PRICE_OVER_RISK_LIMIT;
    }
    if (band_bps_ != 0 && outside_band(cmd.price)) [[unlikely]] {
        return CommandResultCode::PRICE_OUTSIDE_BAND;
    }
    const bool in_auction = status_ == SymbolStatus::AUCTION;
    if (!in_auction && orders_[ref].post_only() && would_trade(orders_[ref].action, cmd.price)) {
        return CommandResultCode::MATCHING_POST_ONLY_WOULD_TRADE;
    }

    remove_order(ref);

    const LeanOrder& order = orders_[ref];
    const TakerView taker{.order_id = order.order_id,
                          .price = cmd.price,
                          .size = order.size,
                          .filled = order.filled,
                          .reserve_bid_price = order.reserve_bid_price,
                          .uid = order.uid,
                          .action = order.action,
                          .stp = order.stp()};

    EventChain chain;
    std::int64_t filled = taker.filled;
    if (in_auction) [[unlikely]] {
        stp_cancelled_incoming_ = false;
    } else {
        filled = match_taker(taker, false, chain);
    }

    if (filled != taker.size && stp_cancelled_incoming_) {
        attach_move_reject_event(cmd, taker.size - filled, taker.reserve_bid_price, chain);
    }
    cmd.matcher_event = chain.head();

    if (filled == taker.size || stp_cancelled_incoming_) {
        // Looked up again: matching has erased makers from the index since.
        index_.erase(locate(taker.order_id));
        if (orders_[ref].expires) {
            forget_expiry(taker.order_id);
        }
        free_order(ref);
        return CommandResultCode::SUCCESS;
    }

    orders_[ref].filled = filled;
    if (orders_[ref].iceberg) {
        icebergs_[ref].visible = std::min(icebergs_[ref].display_size, orders_[ref].remaining());
    }
    insert_order(ref, cmd.price);
    return CommandResultCode::SUCCESS;
}

CommandResultCode OrderBookLean::refuse_change(CoreCommand& cmd, CommandResultCode code) {
    // The hold was taken on the command's side, so `cmd.action` is not overwritten.
    const std::int64_t held = cmd.size > 0 ? cmd.size : 0;
    if (held > 0) {
        EventChain chain;
        attach_reject_at(cmd.price, cmd.reserve_bid_price, held, RejectReason::NOT_APPLIED, chain);
        cmd.matcher_event = chain.head();
    }
    return code;
}

CommandResultCode OrderBookLean::check_change(const CoreCommand& cmd,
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

CommandResultCode OrderBookLean::increase_order(CoreCommand& cmd) {
    if (status_ != SymbolStatus::TRADING && status_ != SymbolStatus::AUCTION) {
        return refuse_change(cmd, CommandResultCode::MATCHING_SYMBOL_HALTED);
    }
    const BucketIdIndex::Where located = locate(cmd.order_id);
    if (located.ref == BucketIdIndex::kAbsent) {
        StopOrder* stop = find_stop(cmd.order_id);
        if (stop == nullptr || stop->uid != cmd.uid) {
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
    const Ref ref = located.ref;
    if (orders_[ref].uid != cmd.uid) {
        return refuse_change(cmd, CommandResultCode::MATCHING_UNKNOWN_ORDER_ID);
    }
    const Order plain = to_plain(ref);
    if (const CommandResultCode code =
            check_change(cmd, plain, changed_size(plain.size, cmd.size), plain.price);
        code != CommandResultCode::SUCCESS) {
        return refuse_change(cmd, code);
    }

    remove_order(ref);
    orders_[ref].size += cmd.size;
    if (orders_[ref].iceberg) {
        icebergs_[ref].visible = std::min(icebergs_[ref].display_size, orders_[ref].remaining());
    }
    insert_order(ref, plain.price);
    return CommandResultCode::SUCCESS;
}

CommandResultCode OrderBookLean::replace_order(CoreCommand& cmd) {
    if (status_ != SymbolStatus::TRADING && status_ != SymbolStatus::AUCTION) {
        return refuse_change(cmd, CommandResultCode::MATCHING_SYMBOL_HALTED);
    }
    const std::int64_t change = cmd.size;
    const std::int64_t new_price = cmd.price;
    // Risk's refusal applies unless the replace stays in place.
    const CommandResultCode in_place_only =
        cmd.result_code == CommandResultCode::VALID_FOR_MATCHING_ENGINE ? CommandResultCode::SUCCESS
                                                                        : cmd.result_code;

    const BucketIdIndex::Where located = locate(cmd.order_id);
    if (located.ref == BucketIdIndex::kAbsent) {
        StopOrder* stop = find_stop(cmd.order_id);
        if (stop == nullptr || stop->uid != cmd.uid) {
            return refuse_change(cmd, CommandResultCode::MATCHING_UNKNOWN_ORDER_ID);
        }
        const StopOrder before = *stop;
        const Order as_order = before.as_order();
        if (const CommandResultCode code =
                check_change(cmd, as_order, changed_size(as_order.size, change), new_price);
            code != CommandResultCode::SUCCESS) {
            return refuse_change(cmd, code);
        }
        if (in_place_only != CommandResultCode::SUCCESS && new_price != as_order.price) {
            return refuse_change(cmd, in_place_only);
        }
        stop->size += change;
        stop->price = new_price;
        if (change < 0) {
            EventChain chain;
            emit_reduce_event(before.price, before.reserve_bid_price, -change, false, chain);
            cmd.matcher_event = chain.head();
        }
        return CommandResultCode::SUCCESS;
    }

    const Ref ref = located.ref;
    if (orders_[ref].uid != cmd.uid) {
        return refuse_change(cmd, CommandResultCode::MATCHING_UNKNOWN_ORDER_ID);
    }
    const Order plain = to_plain(ref);
    if (const CommandResultCode code =
            check_change(cmd, plain, changed_size(plain.size, change), new_price);
        code != CommandResultCode::SUCCESS) {
        return refuse_change(cmd, code);
    }
    if (in_place_only != CommandResultCode::SUCCESS && new_price != plain.price) {
        return refuse_change(cmd, in_place_only);
    }

    if (new_price == plain.price && change <= 0) {
        if (change == 0) {
            return CommandResultCode::SUCCESS;
        }
        return reduce_by(cmd, -change);
    }
    if (new_price == plain.price) {
        return increase_order(cmd);
    }

    // `move_order` must not refuse what `check_change` passed, or the new size would stand with an
    // error and no event.
    {
        LeanOrder& order = orders_[ref];
        const std::int64_t shown_before = visible(ref);
        order.size += change;
        if (order.iceberg) {
            icebergs_[ref].visible = std::min(icebergs_[ref].display_size, order.remaining());
        }
        const std::int64_t shown_after = visible(ref);
        levels_[order.level].volume += shown_after - shown_before;
        if (order.iceberg) {
            hidden_[order.level] += change - (shown_after - shown_before);
        }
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
        emit_reduce_event(plain.price, plain.reserve_bid_price, -change, false, chain);
    } else {
        attach_reject_at(cmd.price, plain.reserve_bid_price, -change, RejectReason::REPLACED,
                         chain);
    }
    cmd.matcher_event = chain.head();
    return code;
}

void OrderBookLean::match_fok(CoreCommand& cmd, EventChain& chain) {
    if (kills_own_reach(cmd)) {
        attach_reject_event(cmd, cmd.size, RejectReason::SELF_TRADE, chain);
        return;
    }
    std::int64_t available = 0;
    const std::size_t side = cmd.action == OrderAction::BID ? kAsk : kBid;
    // Only what lies inside the halt band can fill it.
    const PriceBand halt = halt_band(auction_, spec_.price_tick);
    for (Ref level = best_level_[side]; level != kNone && available < cmd.size;
         level = levels_[level].worse) {
        const LeanLevel& l = levels_[level];
        if ((cmd.action == OrderAction::BID ? l.price > cmd.price : l.price < cmd.price)
            || !halt.admits(l.price)) {
            break;
        }
        available += l.volume + hidden_[level];
    }
    if (available < cmd.size) {
        attach_reject_event(cmd, cmd.size, RejectReason::FILL_CONDITION, chain);
        return;
    }
    const TakerView taker{.order_id = cmd.order_id,
                          .price = cmd.price,
                          .size = cmd.size,
                          .filled = 0,
                          .reserve_bid_price = cmd.reserve_bid_price,
                          .uid = cmd.uid,
                          .action = cmd.action,
                          .stp = cmd.stp()};
    static_cast<void>(try_match_instantly(taker, false, chain));
}

void OrderBookLean::match_market(CoreCommand& cmd, EventChain& chain) {
    const PriceBand b = band();
    if (!b.on) {
        attach_reject_at(cmd.price, cmd.reserve_bid_price, cmd.size,
                         RejectReason::NO_REFERENCE_PRICE, chain);
        return;
    }
    const TakerView taker{.order_id = cmd.order_id,
                          .price = market_cap(spec_, b, cmd.action, cmd.reserve_bid_price),
                          .size = cmd.size,
                          .filled = 0,
                          .reserve_bid_price = cmd.reserve_bid_price,
                          .uid = cmd.uid,
                          .action = cmd.action,
                          .stp = cmd.stp()};
    const std::int64_t filled = try_match_instantly(taker, false, chain);
    if (filled != cmd.size) {
        attach_reject_at(taker.price, cmd.reserve_bid_price, cmd.size - filled, unfilled_reason(),
                         chain);
    }
}

void OrderBookLean::attach_reject_at(std::int64_t price,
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

bool OrderBookLean::outside_band(std::int64_t price) const noexcept {
    return !band().admits(price);
}

std::int64_t OrderBookLean::clamp_to_band(OrderAction action, std::int64_t price) const noexcept {
    return band().clamp(action, price);
}

void OrderBookLean::refuse_whole(CoreCommand& cmd, RejectReason reason) {
    EventChain chain;
    attach_reject_event(cmd, cmd.size, reason, chain);
    cmd.matcher_event = chain.head();
}

CommandResultCode OrderBookLean::set_status(CoreCommand& cmd) {
    const std::optional<SymbolStatus> status =
        cmd.size >= INT8_MIN && cmd.size <= INT8_MAX
            ? from_code<SymbolStatus>(static_cast<std::int8_t>(cmd.size))
            : std::nullopt;
    if (!status.has_value()) {
        return CommandResultCode::SYMBOL_MGMT_INVALID_STATUS;
    }
    // A crossed book leaves its auction only by an uncross.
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

void OrderBookLean::new_order_off_market(CoreCommand& cmd) {
    EventChain chain;
    if (status_ != SymbolStatus::AUCTION) {
        refuse_whole(cmd, RejectReason::SYMBOL_HALTED);
        return;
    }
    if (cmd.expire_time() != 0 && cmd.expire_time() <= now_) {
        refuse_whole(cmd, RejectReason::EXPIRED);
        return;
    }
    if (band_bps_ != 0
        && (cmd.order_type == OrderType::GTC || cmd.order_type == OrderType::IOC
            || cmd.order_type == OrderType::FOK)
        && outside_band(cmd.price)) {
        refuse_whole(cmd, RejectReason::PRICE_OUTSIDE_BAND);
        return;
    }
    switch (cmd.order_type) {
    case OrderType::GTC:
        rest_in_auction(cmd, chain);
        break;
    case OrderType::STOP_LIMIT:
    case OrderType::STOP_MARKET:
        place_stop(cmd, chain);
        break;
    case OrderType::IOC:
    case OrderType::IOC_BUDGET:
    case OrderType::FOK:
    case OrderType::FOK_BUDGET:
    case OrderType::MARKET:
        attach_reject_event(cmd, cmd.size, RejectReason::AUCTION, chain);
        break;
    }
    cmd.matcher_event = chain.head();
}

void OrderBookLean::rest_in_auction(CoreCommand& cmd, EventChain& chain) {
    // A post-only order may cross here; the uncross makes it the maker.
    if (id_in_use(cmd.order_id)) {
        attach_reject_event(cmd, cmd.size, RejectReason::DUPLICATE_ORDER_ID, chain);
        return;
    }
    if (full()) {
        attach_reject_event(cmd, cmd.size, RejectReason::BOOK_FULL, chain);
        return;
    }
    const TakerView order{.order_id = cmd.order_id,
                          .price = cmd.price,
                          .size = cmd.size,
                          .filled = 0,
                          .reserve_bid_price = cmd.reserve_bid_price,
                          .uid = cmd.uid,
                          .action = cmd.action,
                          .stp = cmd.stp()};
    const Ref ref = alloc_order(order, cmd.timestamp);
    // As in continuous trading, so DAY and reduce-only survive.
    orders_[ref].instructions = LeanOrder::pack(cmd.post_only(), order.stp, cmd.order_flags());
    if (cmd.display_size() > 0 && cmd.display_size() < cmd.size) {
        orders_[ref].iceberg = true;
        icebergs_[ref] = IcebergSlice{.display_size = cmd.display_size(),
                                      .visible = std::min(cmd.display_size(), cmd.size)};
    }
    if (cmd.expire_time() > 0) {
        orders_[ref].expires = true;
        set_expiry(cmd.order_id, cmd.expire_time());
    }
    index_.insert(cmd.order_id, ref);
    insert_order(ref, cmd.price);
}

std::int64_t OrderBookLean::match_in_halt_band(const TakerView& taker,
                                               bool ignore_price_cap,
                                               EventChain& chain) {
    const PriceBand halt = halt_band(auction_, spec_.price_tick);
    if (!halt.on) {
        return match_core(taker, ignore_price_cap, chain);
    }
    const bool is_bid = taker.action == OrderAction::BID;
    const std::int64_t own_limit = ignore_price_cap ? 0 : taker.price;
    const std::size_t maker_side = is_bid ? kAsk : kBid;
    const auto reachable = [&](std::int64_t price) {
        return is_bid ? price <= own_limit : price >= own_limit;
    };

    if (best_level_[maker_side] != kNone) {
        const std::int64_t first = best_price_[maker_side];
        if ((is_bid ? first < halt.low : first > halt.high) && reachable(first)) {
            stp_cancelled_incoming_ = false;
            begin_halt(chain);
            return taker.filled;
        }
    }

    TakerView inside = taker;
    inside.price = halt.clamp(taker.action, own_limit);
    const std::int64_t filled = match_core(inside, false, chain);
    if (filled == taker.size || stp_cancelled_incoming_ || inside.price == own_limit
        || best_level_[maker_side] == kNone) {
        return filled;
    }
    const std::int64_t next = best_price_[maker_side];
    if ((is_bid ? next > halt.high : next < halt.low) && reachable(next)) {
        begin_halt(chain);
    }
    return filled;
}

void OrderBookLean::begin_halt(EventChain& chain) {
    status_ = SymbolStatus::AUCTION;
    // Saturated: past the end of book time, only an UNCROSS ends it.
    auction_.auction_end = checked_add(now_, auction_.halt_auction_ns)
                               .value_or(std::numeric_limits<std::int64_t>::max());
    emit_status(SymbolStatus::AUCTION, chain);
}

void OrderBookLean::emit_status(SymbolStatus status, EventChain& chain) {
    const EventRef ref = pool_->acquire();
    MatcherTradeEvent& event = (*pool_)[ref];
    event = MatcherTradeEvent{};
    event.event_type = MatcherEventType::STATUS_CHANGED;
    event.size = to_code(status);
    chain.append(*pool_, ref);
}

void OrderBookLean::refresh_reference() noexcept {
    if (status_ != SymbolStatus::TRADING || last_trade_price_ == 0) {
        return;
    }
    const bool due = auction_.reference_price == 0
                     || (auction_.reference_every_ns != 0
                         && now_ - auction_.reference_time >= auction_.reference_every_ns);
    if (due) {
        auction_.reference_price = last_trade_price_;
        auction_.reference_time = now_;
    }
}

ClearingPoint OrderBookLean::clearing_point() const {
    if (!crossed()) {
        return ClearingPoint{};
    }
    const std::int64_t low = best_price_[kAsk];
    const std::int64_t high = best_price_[kBid];
    const std::int64_t step = price_step(spec_.price_tick);

    // Hidden lots included.
    std::vector<std::pair<std::int64_t, std::int64_t>> bids;
    std::vector<std::pair<std::int64_t, std::int64_t>> asks;
    for (Ref level = best_level_[kBid]; level != kNone && levels_[level].price >= low;
         level = levels_[level].worse) {
        bids.emplace_back(levels_[level].price, levels_[level].volume + hidden_[level]);
    }
    for (Ref level = best_level_[kAsk]; level != kNone && levels_[level].price <= high;
         level = levels_[level].worse) {
        asks.emplace_back(levels_[level].price, levels_[level].volume + hidden_[level]);
    }

    // Between neighbouring level prices every price clears alike, so the levels, a step either
    // side, and the reference cover every outcome the rules can tell apart.
    const std::int64_t reference =
        auction_.reference_price != 0 ? auction_.reference_price : last_trade_price_;
    std::vector<std::int64_t> candidates;
    candidates.reserve(3 * (bids.size() + asks.size()) + 2);
    for (const auto* side : {&bids, &asks}) {
        for (const auto& level : *side) {
            candidates.push_back(level.first);
            candidates.push_back(level.first - step);
            candidates.push_back(level.first + step);
        }
    }
    if (reference > 0) {
        const std::int64_t floor = reference / step * step;
        candidates.push_back(floor);
        candidates.push_back(floor + step);
    }
    std::ranges::sort(candidates);
    const auto [first, last] = std::ranges::unique(candidates);
    candidates.erase(first, last);

    // Ascending prices: asks at or below only grow, bids at or above only shrink.
    std::int64_t demand = 0;
    for (const auto& level : bids) {
        demand += level.second;
    }
    std::int64_t supply = 0;
    std::size_t next_ask = 0;
    std::size_t next_bid = bids.size(); // bids[next_bid - 1] is the lowest still counted
    ClearingPoint best{};
    for (const std::int64_t price : candidates) {
        if (price < low || price > high) {
            continue;
        }
        while (next_ask < asks.size() && asks[next_ask].first <= price) {
            supply += asks[next_ask++].second;
        }
        while (next_bid > 0 && bids[next_bid - 1].first < price) {
            demand -= bids[--next_bid].second;
        }
        const ClearingPoint point{.price = price,
                                  .volume = std::min(demand, supply),
                                  .imbalance = demand > supply ? demand - supply : supply - demand};
        if (best.volume == 0 || clears_better(point, best, reference)) {
            best = point;
        }
    }
    return best;
}

void OrderBookLean::fill_in_place(Ref ref, std::int64_t size) {
    LeanOrder& order = orders_[ref];
    if (size == order.remaining()) {
        const std::int64_t order_id = order.order_id;
        const bool expires = order.expires;
        remove_order(ref);
        index_.erase(locate(order_id));
        if (expires) {
            forget_expiry(order_id);
        }
        free_order(ref);
        return;
    }
    // Keeps its place; hidden lots trade too, and a used-up slice refills where it stands.
    LeanLevel& l = levels_[order.level];
    if (order.iceberg) {
        IcebergSlice& slice = icebergs_[ref];
        const std::int64_t shown_before = slice.visible;
        const std::int64_t hidden_before = order.remaining() - shown_before;
        order.filled += size;
        slice.visible = slice.visible > size ? slice.visible - size
                                             : std::min(slice.display_size, order.remaining());
        l.volume += slice.visible - shown_before;
        hidden_[order.level] += (order.remaining() - slice.visible) - hidden_before;
    } else {
        order.filled += size;
        l.volume -= size;
    }
}

void OrderBookLean::run_uncross(SymbolStatus after, EventChain& chain) {
    const ClearingPoint point = clearing_point();
    std::int64_t left = point.volume;
    while (left > 0) {
        const Ref bid = levels_[best_level_[kBid]].head;
        const Ref ask = levels_[best_level_[kAsk]].head;
        const LeanOrder b = orders_[bid];
        const LeanOrder a = orders_[ask];
        const std::int64_t size = std::min({b.remaining(), a.remaining(), left});
        const bool bid_taker = bid_takes(b.post_only(), b.timestamp, a.post_only(), a.timestamp);
        const LeanOrder& taker = bid_taker ? b : a;
        const LeanOrder& maker = bid_taker ? a : b;

        const EventRef marker_ref = pool_->acquire();
        MatcherTradeEvent& marker = (*pool_)[marker_ref];
        marker = MatcherTradeEvent{};
        marker.event_type =
            bid_taker ? MatcherEventType::UNCROSS_BID : MatcherEventType::UNCROSS_ASK;
        marker.matched_order_id = taker.order_id;
        marker.matched_order_uid = taker.uid;
        marker.price = levels_[taker.level].price;
        marker.size = size;
        marker.bidder_hold_price = b.reserve_bid_price;
        chain.append(*pool_, marker_ref);

        const EventRef trade_ref = pool_->acquire();
        MatcherTradeEvent& trade = (*pool_)[trade_ref];
        trade = MatcherTradeEvent{};
        note_trade(point.price);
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

        fill_in_place(bid, size);
        fill_in_place(ask, size);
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

CommandResultCode OrderBookLean::uncross(CoreCommand& cmd) {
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

CommandResultCode OrderBookLean::set_volatility_halt(CoreCommand& cmd) {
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

void OrderBookLean::attach_reject_event(const CoreCommand& cmd,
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
    chain.prepend(*pool_, ref); // a rejection is always first
}

void OrderBookLean::attach_move_reject_event(const CoreCommand& cmd,
                                             std::int64_t rejected_size,
                                             std::int64_t reserve_bid_price,
                                             EventChain& chain) {
    const EventRef ref = pool_->acquire();
    MatcherTradeEvent& event = (*pool_)[ref];
    event.event_type = MatcherEventType::REJECT;
    event.reason = RejectReason::SELF_TRADE; // a move is refused only by its own order
    event.active_order_completed = true;
    event.price = cmd.price;
    event.size = rejected_size;
    event.bidder_hold_price = reserve_bid_price;
    chain.prepend(*pool_, ref);
}

void OrderBookLean::emit_reduce_event(std::int64_t price,
                                      std::int64_t reserve_bid_price,
                                      std::int64_t reduce_size,
                                      bool completed,
                                      EventChain& chain) {
    const EventRef ref = pool_->acquire();
    MatcherTradeEvent& event = (*pool_)[ref];
    event.event_type = MatcherEventType::REDUCE;
    event.active_order_completed = completed;
    event.price = price;
    event.size = reduce_size;
    event.bidder_hold_price = reserve_bid_price;
    chain.append(*pool_, ref);
}

Order OrderBookLean::to_plain(Ref ref) const {
    const LeanOrder& source = orders_[ref];
    Order out{};
    out.price = price_of(ref);
    out.size = source.size;
    out.filled = source.filled;
    out.reserve_bid_price = source.reserve_bid_price;
    out.order_id = source.order_id;
    out.uid = source.uid;
    out.timestamp = source.timestamp;
    out.action = source.action;
    out.post_only = source.post_only();
    out.stp = source.stp();
    out.flags = source.flags();
    return out;
}

bool OrderBookLean::restore_partial_fill(std::int64_t order_id,
                                         std::int64_t size,
                                         std::int64_t filled) {
    const Ref ref = locate(order_id).ref;
    if (ref == BucketIdIndex::kAbsent) {
        return false;
    }
    LeanOrder& order = orders_[ref];
    if (order.remaining() != size - filled || filled < 0 || size <= filled) {
        return false;
    }
    order.size = size;
    order.filled = filled;
    return true;
}

std::vector<StopOrder> OrderBookLean::stop_orders() const {
    return stop_orders_of(0, true);
}

std::vector<StopOrder> OrderBookLean::stop_orders_of(std::int64_t uid, bool everyone) const {
    std::vector<std::pair<std::uint64_t, StopOrder>> aged;
    if (everyone) {
        aged.reserve(stop_index_.size());
    }
    for (const auto& [key, stop] : buy_stops_) {
        if (everyone || stop.uid == uid) {
            aged.emplace_back(key.second, stop);
        }
    }
    for (const auto& [key, stop] : sell_stops_) {
        if (everyone || stop.uid == uid) {
            aged.emplace_back(key.second, stop);
        }
    }
    std::ranges::sort(aged, {}, &std::pair<std::uint64_t, StopOrder>::first);
    std::vector<StopOrder> out;
    out.reserve(aged.size());
    for (const auto& [age, stop] : aged) {
        out.push_back(stop);
    }
    return out;
}

bool OrderBookLean::restore_stop(const StopOrder& stop) {
    if (id_in_use(stop.order_id) || stop.size <= 0 || stop.stop_price <= 0 || !is_stop(stop.type)
        || (stop.flags & ~order_flags::kKnown) != 0 || (stop.trailing() != (stop.trail > 0))) {
        return false;
    }
    insert_stop(stop);
    return true;
}

std::vector<OrderExpiry> OrderBookLean::expiries() const {
    return {expiry_queue_.begin(), expiry_queue_.end()};
}

std::optional<std::int64_t> OrderBookLean::expire_time(std::int64_t order_id) const {
    const auto it = expiry_of_.find(order_id);
    if (it == expiry_of_.end()) {
        return std::nullopt;
    }
    return it->second;
}

bool OrderBookLean::restore_expiry(const OrderExpiry& expiry) {
    if (expiry.expire_time <= now_ || expiry_of_.contains(expiry.order_id)) {
        return false;
    }
    if (const Ref ref = locate(expiry.order_id).ref; ref != BucketIdIndex::kAbsent) {
        orders_[ref].expires = true;
    } else if (!stop_index_.contains(expiry.order_id)) {
        return false;
    }
    set_expiry(expiry.order_id, expiry.expire_time);
    return true;
}

std::optional<IcebergSlice> OrderBookLean::iceberg(std::int64_t order_id) const {
    const Ref ref = locate(order_id).ref;
    if (ref == BucketIdIndex::kAbsent || !orders_[ref].iceberg) {
        return std::nullopt;
    }
    return icebergs_[ref];
}

bool OrderBookLean::restore_iceberg(std::int64_t order_id, IcebergSlice slice) {
    const Ref ref = locate(order_id).ref;
    if (ref == BucketIdIndex::kAbsent) {
        return false;
    }
    LeanOrder& order = orders_[ref];
    if (order.iceberg || !slice.fits(order.remaining())) {
        return false;
    }
    levels_[order.level].volume -= order.remaining() - slice.visible;
    hidden_[order.level] += order.remaining() - slice.visible;
    order.iceberg = true;
    icebergs_[ref] = slice;
    return true;
}

std::optional<Order> OrderBookLean::find_order(std::int64_t order_id) const {
    const Ref ref = locate(order_id).ref;
    if (ref == BucketIdIndex::kAbsent) {
        return std::nullopt;
    }
    return to_plain(ref);
}

std::vector<Order> OrderBookLean::side_orders(std::size_t side) const {
    std::vector<Order> out;
    for (Ref level = best_level_[side]; level != kNone; level = levels_[level].worse) {
        for (Ref at = levels_[level].head; at != kNone; at = orders_[at].next) {
            out.push_back(to_plain(at));
        }
    }
    return out;
}

std::vector<Order> OrderBookLean::ask_orders() const {
    return side_orders(kAsk);
}

std::vector<Order> OrderBookLean::bid_orders() const {
    return side_orders(kBid);
}

std::vector<Order> OrderBookLean::find_user_orders(std::int64_t uid) const {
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

void OrderBookLean::fill_l2(std::int32_t depth, L2MarketData& out) const {
    out.clear();
    const auto limit =
        depth < 0 ? std::numeric_limits<std::size_t>::max() : static_cast<std::size_t>(depth);
    for (const std::size_t side : {kAsk, kBid}) {
        std::size_t taken = 0;
        for (Ref level = best_level_[side]; level != kNone && taken < limit;
             level = levels_[level].worse, ++taken) {
            const LeanLevel& l = levels_[level];
            const L2Level entry{.price = l.price, .volume = l.volume, .orders = counts_[level]};
            if (side == kAsk) {
                out.add_ask(entry);
            } else {
                out.add_bid(entry);
            }
        }
    }
}

L2MarketData& OrderBookLean::refresh_l2_snapshot(std::int32_t depth, L2MarketData* into) const {
    L2MarketData& out = into != nullptr ? *into : l2_snapshot_;
    fill_l2(depth, out);
    return out;
}

StateHash OrderBookLean::state_hash() const {
    const std::vector<Order> asks = ask_orders();
    const std::vector<Order> bids = bid_orders();

    OrderedHash hash{};
    hash.add(hash_stream(asks)).add(hash_stream(bids)).add(spec_.state_hash());

    // Optional parts only when set, so a plain book keeps the plain hash.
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

    if (last_trade_price_ != 0 || !stop_index_.empty()) {
        hash.add(hash_word(last_trade_price_)).add(hash_stream(stop_orders()));
    }

    if (now_ != 0 || !expiry_queue_.empty()) {
        hash.add(hash_word(now_)).add(hash_stream(expiries()));
    }

    if (status_ != SymbolStatus::TRADING) {
        hash.add(OrderedHash{}.field(status_).finish());
    }
    if (trade_seq_ != 0) {
        hash.add(hash_word(trade_seq_));
    }
    // Only while a stop follows the mark, so a book without mark stops keeps the plain hash.
    if (mark_price_ != 0 && marked_ != 0) {
        hash.add(OrderedHash{}.field(mark_price_).finish());
    }
    if (auction_.any()) {
        hash.add(auction_.state_hash());
    }
    return hash.finish();
}

bool OrderBookLean::validate_internal_state() const {
    std::size_t counted = 0;

    for (const std::size_t side : {kAsk, kBid}) {
        std::size_t levels = 0;
        Ref above = kNone;
        for (Ref level = best_level_[side]; level != kNone; level = levels_[level].worse) {
            const LeanLevel& l = levels_[level];
            if (l.better != above || ++levels > levels_.size()) {
                return false;
            }
            if (above == kNone ? (l.price != best_price_[side])
                               : !better(side, levels_[above].price, l.price)) {
                return false;
            }
            if (ladders_[side].get(l.price) != level || l.head == kNone) {
                return false;
            }
            std::int64_t volume = 0;
            std::int64_t hidden = 0;
            std::uint32_t in_level = 0;
            Ref previous = kNone;
            for (Ref at = l.head; at != kNone; at = orders_[at].next) {
                ++in_level;
                const LeanOrder& order = orders_[at];
                if (order.prev != previous || order.level != level || side_of(order.action) != side
                    || order.remaining() <= 0 || locate(order.order_id).ref != at) {
                    return false;
                }
                if (order.iceberg && !icebergs_[at].fits(order.remaining())) {
                    return false;
                }
                volume += visible(at);
                hidden += order.remaining() - visible(at);
                if (++counted > orders_.size()) {
                    return false;
                }
                previous = at;
            }
            if (l.tail != previous || l.volume != volume || hidden_[level] != hidden
                || counts_[level] != in_level) {
                return false;
            }
            above = level;
        }
        if (levels != ladders_[side].size() || !ladders_[side].validate_internal_state()) {
            return false;
        }
    }

    if (counted != index_.size() || !index_.validate_internal_state()) {
        return false;
    }

    // An auction may leave a cross and reached stops to its uncross; a later halt may keep them.
    const bool continuous = status_ == SymbolStatus::TRADING;
    if (continuous && crossed()) {
        return false;
    }

    if (stop_index_.hash_function().multiplier != index_.multiplier()
        || expiry_of_.hash_function().multiplier != index_.multiplier()) {
        return false;
    }

    if (stop_index_.size() != buy_stops_.size() + sell_stops_.size()) {
        return false;
    }
    for (const auto& [id, at] : stop_index_) {
        const StopOrder* stop = nullptr;
        if (at.action == OrderAction::BID) {
            const auto it = buy_stops_.find(at.key);
            stop = it == buy_stops_.end() ? nullptr : &it->second;
        } else {
            const auto it = sell_stops_.find(at.key);
            stop = it == sell_stops_.end() ? nullptr : &it->second;
        }
        // A mark stop placed past the mark waits for the next one, so only trade stops are checked.
        if (stop == nullptr || stop->order_id != id || stop->action != at.action
            || stop->stop_price != at.key.first || locate(id).ref != BucketIdIndex::kAbsent
            || (continuous && !stop->on_mark() && stop->triggered_by(last_trade_price_))) {
            return false;
        }
    }
    std::uint32_t trailing = 0;
    std::uint32_t marked = 0;
    for (const StopOrder& stop : stop_orders()) {
        trailing += stop.trailing() && !stop.on_mark() ? 1U : 0U;
        marked += stop.on_mark() ? 1U : 0U;
    }
    if (trailing != trailing_ || marked != marked_) {
        return false;
    }

    if (expiry_queue_.size() != expiry_of_.size()) {
        return false;
    }
    std::size_t flagged = 0;
    for (const std::size_t side : {kAsk, kBid}) {
        for (Ref level = best_level_[side]; level != kNone; level = levels_[level].worse) {
            for (Ref at = levels_[level].head; at != kNone; at = orders_[at].next) {
                flagged += orders_[at].expires ? 1U : 0U;
            }
        }
    }
    std::size_t resting_with_entry = 0;
    for (const OrderExpiry& expiry : expiry_queue_) {
        const auto it = expiry_of_.find(expiry.order_id);
        if (it == expiry_of_.end() || it->second != expiry.expire_time
            || expiry.expire_time <= now_) {
            return false;
        }
        if (const Ref ref = locate(expiry.order_id).ref; ref != BucketIdIndex::kAbsent) {
            if (!orders_[ref].expires) {
                return false;
            }
            ++resting_with_entry;
        } else if (!stop_index_.contains(expiry.order_id)) {
            return false;
        }
    }
    return flagged == resting_with_entry;
}

} // namespace oeme::core
