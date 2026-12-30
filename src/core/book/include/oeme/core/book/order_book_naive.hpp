// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/model/auction.hpp"
#include "oeme/core/model/l2_market_data.hpp"
#include "oeme/core/model/matcher_event_pool.hpp"
#include "oeme/core/model/order_command.hpp"
#include "oeme/core/model/order_validation.hpp"
#include "oeme/core/book/orders_bucket_naive.hpp"
#include "oeme/core/model/symbol_specification.hpp"

#include <cstdint>
#include <map>
#include <optional>
#include <unordered_map>
#include <vector>

namespace oeme::core {

/// Built to be obviously correct: the test oracle for the lean book.
class OrderBookNaive {
public:
    using AskBuckets = std::map<std::int64_t, OrdersBucketNaive, std::less<>>;
    using BidBuckets = std::map<std::int64_t, OrdersBucketNaive, std::greater<>>;

    OrderBookNaive(const CoreSymbolSpecification& spec, MatcherEventPool& pool);

    CommandResultCode process(OrderCommand& cmd);

    /// A rejection is an event, not an error code.
    void new_order(OrderCommand& cmd);

    CommandResultCode cancel_order(OrderCommand& cmd);
    CommandResultCode reduce_order(OrderCommand& cmd);
    /// Leaves the command's own size as it came.
    CommandResultCode reduce_by(OrderCommand& cmd, std::int64_t size);
    static void write_side(OrderCommand& cmd, OrderAction side) noexcept {
        if (cmd.action != side) {
            cmd.action = side;
        }
    }
    CommandResultCode move_order(OrderCommand& cmd);

    void fill_l2(std::int32_t depth, L2MarketData& out) const;

    /// With `into` null, the book's own snapshot, valid until the next refresh.
    [[nodiscard]] L2MarketData& refresh_l2_snapshot(std::int32_t depth,
                                                    L2MarketData* into = nullptr) const;

    [[nodiscard]] const Order* get_order_by_id(std::int64_t order_id) const;

    [[nodiscard]] std::optional<Order> find_order(std::int64_t order_id) const;

    [[nodiscard]] bool restore_partial_fill(std::int64_t order_id,
                                            std::int64_t size,
                                            std::int64_t filled);

    [[nodiscard]] std::vector<StopOrder> stop_orders() const { return stops_; }
    [[nodiscard]] std::int64_t last_trade_price() const noexcept { return last_trade_price_; }
    [[nodiscard]] bool restore_stop(const StopOrder& stop);
    void restore_last_trade_price(std::int64_t price) noexcept { last_trade_price_ = price; }
    [[nodiscard]] std::int64_t trade_seq() const noexcept { return trade_seq_; }
    void restore_trade_seq(std::int64_t seq) noexcept { trade_seq_ = seq; }

    [[nodiscard]] std::optional<IcebergSlice> iceberg(std::int64_t order_id) const;
    [[nodiscard]] bool restore_iceberg(std::int64_t order_id, IcebergSlice slice);

    [[nodiscard]] std::vector<Order> ask_orders() const;
    [[nodiscard]] std::vector<Order> bid_orders() const;

    [[nodiscard]] std::vector<Order> find_user_orders(std::int64_t uid) const;

    [[nodiscard]] std::size_t ask_level_count() const noexcept { return asks_.size(); }
    [[nodiscard]] std::size_t bid_level_count() const noexcept { return bids_.size(); }
    [[nodiscard]] std::size_t order_count() const noexcept { return id_index_.size(); }

    [[nodiscard]] const CoreSymbolSpecification& symbol_spec() const noexcept { return spec_; }

    /// Configuration: not snapshotted or hashed.
    void set_self_trade_prevention(SelfTradePrevention mode) noexcept {
        stp_ = stp_mode(SelfTradePrevention::VENUE, mode);
    }
    void set_size_increase(SizeIncreasePolicy policy) noexcept { size_increase_ = policy; }

    CommandResultCode increase_order(OrderCommand& cmd);
    CommandResultCode replace_order(OrderCommand& cmd);

    CommandResultCode cancel_all_orders(OrderCommand& cmd);
    CommandResultCode cancel_symbol_orders(OrderCommand& cmd);
    void cancel_user_orders(std::int64_t uid, EventChain& chain);

    void liquidate(OrderCommand& cmd);

    [[nodiscard]] SymbolStatus status() const noexcept { return status_; }
    CommandResultCode set_status(OrderCommand& cmd);
    void restore_status(SymbolStatus status) noexcept { status_ = status; }

    CommandResultCode uncross(OrderCommand& cmd);
    CommandResultCode set_volatility_halt(OrderCommand& cmd);
    [[nodiscard]] const AuctionState& auction() const noexcept { return auction_; }
    void restore_auction(const AuctionState& state) noexcept { auction_ = state; }
    [[nodiscard]] ClearingPoint clearing_point() const;

    CommandResultCode expire_orders(OrderCommand& cmd);
    void end_of_day(EventChain& chain);
    void set_mark_price(OrderCommand& cmd);
    [[nodiscard]] std::int64_t mark_price() const noexcept { return mark_price_; }
    void restore_mark_price(std::int64_t price) noexcept { mark_price_ = price; }
    [[nodiscard]] std::int64_t now() const noexcept { return now_; }
    [[nodiscard]] std::vector<OrderExpiry> expiries() const;
    [[nodiscard]] std::optional<std::int64_t> expire_time(std::int64_t order_id) const;
    void restore_now(std::int64_t now) noexcept { now_ = now; }
    [[nodiscard]] bool restore_expiry(const OrderExpiry& expiry);

    /// Must agree with the lean book holding the same logical book.
    [[nodiscard]] StateHash state_hash() const;

    [[nodiscard]] bool validate_internal_state() const;

private:
    /// Not a pointer: orders sit in vectors that move.
    struct OrderLocation {
        std::int64_t price;
        OrderAction action;
    };

    [[nodiscard]] OrdersBucketNaive* find_bucket(std::int64_t price, OrderAction action);
    [[nodiscard]] const OrdersBucketNaive* find_bucket(std::int64_t price,
                                                       OrderAction action) const;

    std::int64_t try_match_instantly(const Order& taker,
                                     std::int64_t filled,
                                     bool price_capped,
                                     EventChain& chain);
    std::int64_t match_plain(const Order& taker,
                             std::int64_t filled,
                             bool price_capped,
                             EventChain& chain);

    void new_order_off_market(OrderCommand& cmd);
    void rest_in_auction(OrderCommand& cmd, EventChain& chain);
    void run_uncross(SymbolStatus after, EventChain& chain);
    void emit_status(SymbolStatus status, EventChain& chain);
    void refresh_reference() noexcept;
    [[nodiscard]] bool crossed() const noexcept {
        return !asks_.empty() && !bids_.empty() && bids_.begin()->first >= asks_.begin()->first;
    }

    void place_gtc(OrderCommand& cmd, EventChain& chain);
    void place_stop(OrderCommand& cmd, EventChain& chain);
    void activate_stops(OrderCommand& cmd);
    void release_stops(OrderCommand& cmd, std::vector<StopOrder>& queue);
    void collect_reached(std::int64_t low, std::int64_t high, std::vector<StopOrder>& queue);
    void collect_marked(std::int64_t mark, std::vector<StopOrder>& queue);
    void follow_price(std::int64_t low, std::int64_t high, bool mark);
    void match_ioc_budget(OrderCommand& cmd, EventChain& chain);
    [[nodiscard]] bool id_in_use(std::int64_t order_id) const noexcept;
    [[nodiscard]] std::vector<StopOrder>::iterator find_stop(std::int64_t order_id);
    void match_ioc(OrderCommand& cmd, EventChain& chain);
    void match_fok_budget(OrderCommand& cmd, EventChain& chain);

    void insert_order(const Order& order, IcebergSlice slice = {});

    [[nodiscard]] std::optional<Order> take_resting(std::int64_t order_id);
    void emit_removal(OrderAction action,
                      std::int64_t order_id,
                      std::int64_t uid,
                      std::int64_t price,
                      std::int64_t size,
                      std::int64_t reserve_bid_price,
                      EventChain& chain,
                      bool expired = false);
    void attach_reject_event(const OrderCommand& cmd,
                             std::int64_t rejected_size,
                             RejectReason reason,
                             EventChain& chain);
    void attach_reject_at(std::int64_t price,
                          std::int64_t reserve_bid_price,
                          std::int64_t rejected_size,
                          RejectReason reason,
                          EventChain& chain);
    [[nodiscard]] bool would_trade(OrderAction action, std::int64_t price) const noexcept;
    void match_fok(OrderCommand& cmd, EventChain& chain);
    void match_market(OrderCommand& cmd, EventChain& chain);
    [[nodiscard]] RejectReason unfilled_reason() const noexcept {
        return stp_cancelled_incoming_ ? RejectReason::SELF_TRADE : RejectReason::UNFILLED;
    }
    void emit_reduce_event(const Order& order,
                           std::int64_t reduce_size,
                           bool completed,
                           EventChain& chain);

    CoreSymbolSpecification spec_;
    MatcherEventPool* pool_;

    AskBuckets asks_;
    BidBuckets bids_;
    std::unordered_map<std::int64_t, OrderLocation> id_index_;

    mutable L2MarketData l2_snapshot_;

    std::vector<std::int64_t> removed_ids_;

    SelfTradePrevention stp_ = SelfTradePrevention::OFF;
    SizeIncreasePolicy size_increase_ = SizeIncreasePolicy::LOSE_PRIORITY;
    void remove_orders_of(std::int64_t uid, bool everyone, EventChain& chain);
    CommandResultCode refuse_change(OrderCommand& cmd, CommandResultCode code);
    CommandResultCode check_change(const OrderCommand& cmd,
                                   const Order& order,
                                   std::int64_t new_size,
                                   std::int64_t new_price) const;
    bool stp_cancelled_incoming_ = false;

    std::vector<StopOrder> stops_;
    std::int64_t last_trade_price_ = 0;
    std::int64_t mark_price_ = 0;
    std::int64_t trade_seq_ = 0;
    [[nodiscard]] bool full() const noexcept {
        return spec_.max_orders != 0
               && id_index_.size() + stops_.size() >= static_cast<std::size_t>(spec_.max_orders);
    }

    std::map<std::int64_t, std::int64_t> expiries_;
    std::int64_t now_ = 0;

    SymbolStatus status_ = SymbolStatus::TRADING;
    AuctionState auction_;
    [[nodiscard]] PriceBand band() const noexcept {
        return dynamic_band(spec_.band_bps, last_trade_price_, spec_.price_tick);
    }

    std::int64_t traded_low_ = 0;
    std::int64_t traded_high_ = 0;
    [[nodiscard]] bool own_order_in_reach(std::int64_t uid,
                                          OrderAction action,
                                          std::int64_t size,
                                          std::int64_t limit) const noexcept;
};

} // namespace oeme::core
