// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/book/bucket_id_index.hpp"
#include "oeme/core/model/auction.hpp"
#include "oeme/core/model/core_command.hpp"
#include "oeme/core/model/l2_market_data.hpp"
#include "oeme/core/model/matcher_event_pool.hpp"
#include "oeme/core/model/order.hpp"
#include "oeme/core/model/order_validation.hpp"
#include "oeme/core/book/price_ladder.hpp"
#include "oeme/core/model/symbol_specification.hpp"

#include <array>
#include <cstdint>
#include <map>
#include <optional>
#include <set>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

namespace oeme::core {

/// Its price is its level's.
struct alignas(64) LeanOrder {
    std::int64_t order_id = 0;
    std::int64_t uid = 0;
    std::int64_t reserve_bid_price = 0;
    std::int64_t size = 0;
    std::int64_t filled = 0;
    std::int64_t timestamp = 0;

    /// A free record's `next` links the free list.
    std::uint32_t prev = 0xFFFF'FFFFU;
    std::uint32_t next = 0xFFFF'FFFFU;
    std::uint32_t level = 0xFFFF'FFFFU;

    OrderAction action = OrderAction::ASK;
    bool iceberg = false;
    bool expires = false;
    /// Bit 0 post-only, bits 1-3 self-trade prevention, from bit 4 `order_flags::kResting`.
    std::uint8_t instructions = 0;

    [[nodiscard]] static constexpr std::uint8_t pack(bool post_only,
                                                     SelfTradePrevention stp,
                                                     std::uint8_t flags = 0) noexcept {
        return static_cast<std::uint8_t>(
            (static_cast<unsigned>(to_code(stp)) << 1U) | (post_only ? 1U : 0U)
            | (static_cast<unsigned>(flags & order_flags::kResting) << 4U));
    }
    [[nodiscard]] constexpr bool post_only() const noexcept { return (instructions & 1U) != 0; }
    [[nodiscard]] constexpr SelfTradePrevention stp() const noexcept {
        return static_cast<SelfTradePrevention>((instructions >> 1U) & 7U);
    }
    [[nodiscard]] constexpr std::uint8_t flags() const noexcept {
        return static_cast<std::uint8_t>((instructions >> 4U) & order_flags::kResting);
    }
    [[nodiscard]] constexpr bool day() const noexcept { return (flags() & order_flags::kDay) != 0; }

    [[nodiscard]] constexpr std::int64_t remaining() const noexcept { return size - filled; }
    [[nodiscard]] constexpr bool is_complete() const noexcept { return filled >= size; }
};

static_assert(sizeof(LeanOrder) == 64);
static_assert(std::is_trivially_copyable_v<LeanOrder>);

/// `worse` points away from the spread.
struct alignas(32) LeanLevel {
    std::int64_t price = 0;
    std::int64_t volume = 0;
    std::uint32_t head = 0xFFFF'FFFFU; ///< the oldest order; a free level's next free
    std::uint32_t tail = 0xFFFF'FFFFU;
    std::uint32_t worse = 0xFFFF'FFFFU;
    std::uint32_t better = 0xFFFF'FFFFU;
};

static_assert(sizeof(LeanLevel) == 32);

class alignas(64) OrderBookLean {
public:
    /// `id_hash_key` must be the same for every book of a core and of its standby.
    OrderBookLean(const CoreSymbolSpecification& spec,
                  MatcherEventPool& pool,
                  std::size_t expected_orders = kExpectedRestingOrders,
                  std::uint64_t id_hash_key = 0);

    /// A starting size, not a limit.
    static constexpr std::size_t kExpectedRestingOrders = 4'096;

    [[gnu::always_inline]] CommandResultCode process(CoreCommand& cmd) {
        ++commands_;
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

        case OrderCommandType::PLACE_ORDER:
            if (cmd.result_code == CommandResultCode::VALID_FOR_MATCHING_ENGINE) {
                new_order(cmd);
                cmd.result_code = CommandResultCode::SUCCESS;
                activate_stops(cmd);
            }
            break;

        default:
            process_rare(cmd);
            break;
        }
        return cmd.result_code;
    }
    CommandResultCode process(OrderCommand& cmd) {
        return with_core_command(cmd, [this](CoreCommand& core) { return process(core); });
    }

    void new_order(CoreCommand& cmd);
    CommandResultCode cancel_order(CoreCommand& cmd);
    CommandResultCode reduce_order(CoreCommand& cmd);
    /// Leaves the command's own size as it came.
    CommandResultCode reduce_by(CoreCommand& cmd, std::int64_t size);
    /// Written only when it differs: a replace already carries the side, and the journal stage
    /// may be reading that record concurrently.
    static void write_side(CoreCommand& cmd, OrderAction side) noexcept {
        if (cmd.action != side) {
            cmd.action = side;
        }
    }
    CommandResultCode move_order(CoreCommand& cmd);
    CommandResultCode cancel_all_orders(CoreCommand& cmd);
    void cancel_user_orders(std::int64_t uid, EventChain& chain);
    CommandResultCode cancel_symbol_orders(CoreCommand& cmd);
    void liquidate(CoreCommand& cmd);
    CommandResultCode expire_orders(CoreCommand& cmd);
    void end_of_day(EventChain& chain);
    void set_mark_price(CoreCommand& cmd);
    [[nodiscard]] std::int64_t mark_price() const noexcept { return mark_price_; }
    void restore_mark_price(std::int64_t price) noexcept { mark_price_ = price; }
    [[nodiscard]] SymbolStatus status() const noexcept { return status_; }
    CommandResultCode set_status(CoreCommand& cmd);
    void restore_status(SymbolStatus status) noexcept { status_ = status; }

    CommandResultCode uncross(CoreCommand& cmd);
    CommandResultCode set_volatility_halt(CoreCommand& cmd);
    [[nodiscard]] const AuctionState& auction() const noexcept { return auction_; }
    void restore_auction(const AuctionState& state) noexcept { auction_ = state; }
    [[nodiscard]] ClearingPoint clearing_point() const;

    /// Wraps; not snapshotted or hashed.
    [[nodiscard]] std::uint32_t commands() const noexcept { return commands_; }
    void restart_commands() noexcept { commands_ = 0; }

    [[nodiscard]] std::int64_t now() const noexcept { return now_; }
    [[nodiscard]] std::vector<OrderExpiry> expiries() const;
    [[nodiscard]] std::optional<std::int64_t> expire_time(std::int64_t order_id) const;
    void restore_now(std::int64_t now) noexcept { now_ = now; }
    [[nodiscard]] bool restore_expiry(const OrderExpiry& expiry);

    void fill_l2(std::int32_t depth, L2MarketData& out) const;
    [[nodiscard]] L2MarketData& refresh_l2_snapshot(std::int32_t depth,
                                                    L2MarketData* into = nullptr) const;

    [[nodiscard]] std::optional<Order> find_order(std::int64_t order_id) const;
    [[nodiscard]] bool restore_partial_fill(std::int64_t order_id,
                                            std::int64_t size,
                                            std::int64_t filled);

    [[nodiscard]] std::vector<StopOrder> stop_orders() const;
    [[nodiscard]] std::int64_t last_trade_price() const noexcept { return last_trade_price_; }
    [[nodiscard]] std::int64_t trade_seq() const noexcept { return trade_seq_; }
    void restore_trade_seq(std::int64_t seq) noexcept { trade_seq_ = seq; }
    [[nodiscard]] bool restore_stop(const StopOrder& stop);
    void restore_last_trade_price(std::int64_t price) noexcept { last_trade_price_ = price; }

    [[nodiscard]] std::optional<IcebergSlice> iceberg(std::int64_t order_id) const;
    [[nodiscard]] bool restore_iceberg(std::int64_t order_id, IcebergSlice slice);

    [[nodiscard]] std::vector<Order> ask_orders() const;
    [[nodiscard]] std::vector<Order> bid_orders() const;

    template <typename Fn>
    void for_each_resting(Fn&& fn) const {
        for (const std::size_t side : {kAsk, kBid}) {
            for (Ref level = best_level_[side]; level != kNone; level = levels_[level].worse) {
                for (Ref at = levels_[level].head; at != kNone; at = orders_[at].next) {
                    fn(to_plain(at), orders_[at].iceberg ? icebergs_[at] : IcebergSlice{});
                }
            }
        }
    }
    [[nodiscard]] std::vector<Order> find_user_orders(std::int64_t uid) const;

    void rebind_pool(MatcherEventPool& pool) noexcept { pool_ = &pool; }

    [[nodiscard]] std::size_t index_capacity() const noexcept { return index_.capacity(); }
    [[nodiscard]] std::size_t ask_level_count() const noexcept { return ladders_[kAsk].size(); }
    [[nodiscard]] std::size_t bid_level_count() const noexcept { return ladders_[kBid].size(); }
    [[nodiscard]] std::size_t order_count() const noexcept { return index_.size(); }

    [[nodiscard]] const CoreSymbolSpecification& symbol_spec() const noexcept { return spec_; }

    void set_self_trade_prevention(SelfTradePrevention mode) noexcept {
        stp_ = stp_mode(SelfTradePrevention::VENUE, mode);
    }
    void set_size_increase(SizeIncreasePolicy policy) noexcept { size_increase_ = policy; }

    CommandResultCode increase_order(CoreCommand& cmd);
    CommandResultCode replace_order(CoreCommand& cmd);

    /// A stale guess wastes a line, never gives a wrong answer; the `int` ones return lines asked.
    void prefetch_header() const noexcept;
    int prefetch_for(const CoreCommand& cmd) const noexcept;
    int prefetch_order(const CoreCommand& cmd) const noexcept;
    int prefetch_links(const CoreCommand& cmd) const noexcept;
    int prefetch_for(const OrderCommand& cmd) const {
        return with_core_command(cmd,
                                 [this](const CoreCommand& core) { return prefetch_for(core); });
    }
    int prefetch_order(const OrderCommand& cmd) const {
        return with_core_command(cmd,
                                 [this](const CoreCommand& core) { return prefetch_order(core); });
    }
    int prefetch_links(const OrderCommand& cmd) const {
        return with_core_command(cmd,
                                 [this](const CoreCommand& core) { return prefetch_links(core); });
    }

    [[nodiscard]] StateHash state_hash() const;

    [[nodiscard]] std::uint64_t id_hash_multiplier() const noexcept { return index_.multiplier(); }

    [[nodiscard]] bool validate_internal_state() const;

private:
    using Ref = std::uint32_t;
    static constexpr Ref kNone = 0xFFFF'FFFFU;
    static constexpr std::size_t kAsk = 0;
    static constexpr std::size_t kBid = 1;

    static std::size_t side_of(OrderAction action) noexcept {
        return static_cast<std::size_t>(action);
    }

    static bool better(std::size_t side, std::int64_t price, std::int64_t than) noexcept {
        return side == kBid ? price > than : price < than;
    }

    struct TakerView {
        std::int64_t order_id = 0;
        std::int64_t price = 0;
        std::int64_t size = 0;
        std::int64_t filled = 0;
        std::int64_t reserve_bid_price = 0;
        std::int64_t uid = 0;
        OrderAction action = OrderAction::ASK;
        /// As placed; `match_taker` resolves it against the venue's.
        SelfTradePrevention stp = SelfTradePrevention::VENUE;
    };

    [[nodiscard]] auto ids() const noexcept {
        return [this](Ref ref) { return orders_[ref].order_id; };
    }
    [[nodiscard]] BucketIdIndex::Where locate(std::int64_t order_id) const noexcept {
        return index_.find(order_id, ids());
    }

    [[nodiscard]] std::int64_t visible(Ref ref) const noexcept {
        return orders_[ref].iceberg ? icebergs_[ref].visible : orders_[ref].remaining();
    }
    [[nodiscard]] std::int64_t price_of(Ref ref) const noexcept {
        return levels_[orders_[ref].level].price;
    }

    [[gnu::always_inline]] inline Ref alloc_order(const TakerView& taker, std::int64_t timestamp);
    void free_order(Ref ref) noexcept {
        orders_[ref].next = free_order_;
        free_order_ = ref;
    }
    [[nodiscard]] Ref alloc_level();
    void free_level(Ref level) noexcept {
        levels_[level].head = free_level_;
        free_level_ = level;
    }

    std::int64_t try_match_instantly(const TakerView& taker,
                                     bool ignore_price_cap,
                                     EventChain& chain);
    [[gnu::always_inline]] inline std::int64_t match_taker(const TakerView& taker,
                                                           bool ignore_price_cap,
                                                           EventChain& chain);
    [[gnu::always_inline]] inline std::int64_t match_core(const TakerView& taker,
                                                          bool ignore_price_cap,
                                                          EventChain& chain);
    [[gnu::noinline, gnu::cold]] std::int64_t match_in_halt_band(const TakerView& taker,
                                                                 bool ignore_price_cap,
                                                                 EventChain& chain);
    void begin_halt(EventChain& chain);

    [[gnu::noinline, gnu::cold]] void new_order_off_market(CoreCommand& cmd);
    void rest_in_auction(CoreCommand& cmd, EventChain& chain);
    void run_uncross(SymbolStatus after, EventChain& chain);
    void fill_in_place(Ref ref, std::int64_t size);
    void emit_status(SymbolStatus status, EventChain& chain);
    void refresh_reference() noexcept;
    [[nodiscard]] bool crossed() const noexcept {
        return best_level_[kAsk] != kNone && best_level_[kBid] != kNone
               && best_price_[kBid] >= best_price_[kAsk];
    }

    [[gnu::always_inline]] inline void insert_order(Ref ref, std::int64_t price);
    /// The record is not freed.
    [[gnu::always_inline]] inline void remove_order(Ref ref);
    void drop_level(std::size_t side, Ref level);

    void place_gtc(CoreCommand& cmd, EventChain& chain);
    void match_ioc(CoreCommand& cmd, EventChain& chain);
    void match_fok_budget(CoreCommand& cmd, EventChain& chain);
    void match_ioc_budget(CoreCommand& cmd, EventChain& chain);
    [[nodiscard]] bool own_order_in_reach(std::int64_t uid,
                                          OrderAction action,
                                          std::int64_t size,
                                          std::int64_t limit) const noexcept;
    [[nodiscard]] bool kills_own_reach(const CoreCommand& cmd) const noexcept {
        return prevents(stp_mode(cmd.stp(), stp_))
               && own_order_in_reach(cmd.uid, cmd.action, cmd.size,
                                     reach_limit(cmd.action, cmd.order_type, cmd.price));
    }

    void set_expiry(std::int64_t order_id, std::int64_t expire_time);
    void forget_expiry(std::int64_t order_id);

    void emit_removal(OrderAction action,
                      std::int64_t order_id,
                      std::int64_t uid,
                      std::int64_t price,
                      std::int64_t size,
                      std::int64_t reserve_bid_price,
                      EventChain& chain,
                      bool expired = false);
    void attach_reject_event(const CoreCommand& cmd,
                             std::int64_t rejected_size,
                             RejectReason reason,
                             EventChain& chain);
    CommandResultCode refuse_change(CoreCommand& cmd, CommandResultCode code);
    [[gnu::noinline]] void process_rare(CoreCommand& cmd);
    CommandResultCode check_change(const CoreCommand& cmd,
                                   const Order& order,
                                   std::int64_t new_size,
                                   std::int64_t new_price) const;
    SizeIncreasePolicy size_increase_ = SizeIncreasePolicy::LOSE_PRIORITY;
    void attach_move_reject_event(const CoreCommand& cmd,
                                  std::int64_t rejected_size,
                                  std::int64_t reserve_bid_price,
                                  EventChain& chain);
    void attach_reject_at(std::int64_t price,
                          std::int64_t reserve_bid_price,
                          std::int64_t rejected_size,
                          RejectReason reason,
                          EventChain& chain);
    [[nodiscard]] bool would_trade(OrderAction action, std::int64_t price) const noexcept {
        if (action == OrderAction::BID) {
            return best_level_[kAsk] != kNone && best_price_[kAsk] <= price;
        }
        return best_level_[kBid] != kNone && best_price_[kBid] >= price;
    }
    void match_fok(CoreCommand& cmd, EventChain& chain);
    void match_market(CoreCommand& cmd, EventChain& chain);
    [[nodiscard]] RejectReason unfilled_reason() const noexcept {
        return stp_cancelled_incoming_ ? RejectReason::SELF_TRADE : RejectReason::UNFILLED;
    }
    void emit_reduce_event(std::int64_t price,
                           std::int64_t reserve_bid_price,
                           std::int64_t reduce_size,
                           bool completed,
                           EventChain& chain);

    void place_stop(CoreCommand& cmd, EventChain& chain);
    void activate_stops(CoreCommand& cmd) {
        if (stops_ == 0) {
            traded_low_ = 0;
            traded_high_ = 0;
            return;
        }
        run_stops(cmd);
    }
    void run_stops(CoreCommand& cmd);
    void release_stops(CoreCommand& cmd, std::vector<StopOrder>& queue);
    /// Keeps each stop's age.
    void follow_price(std::int64_t low, std::int64_t high, bool mark);
    void collect_marked(std::int64_t mark, std::vector<StopOrder>& queue);
    [[nodiscard]] bool id_in_use(std::int64_t order_id) const noexcept {
        return locate(order_id).ref != BucketIdIndex::kAbsent
               || (stops_ != 0 && stop_index_.contains(order_id));
    }
    using StopKey = std::pair<std::int64_t, std::uint64_t>;
    struct SellStopOrder {
        bool operator()(const StopKey& a, const StopKey& b) const noexcept {
            return a.first != b.first ? a.first > b.first : a.second < b.second;
        }
    };
    struct StopLocation {
        StopKey key;
        OrderAction action;
    };
    void insert_stop(const StopOrder& stop);
    StopOrder take_stop(const StopLocation& location);
    [[nodiscard]] StopOrder* find_stop(std::int64_t order_id) noexcept;
    void collect_reached(std::int64_t low, std::int64_t high, std::vector<StopOrder>& queue);
    void note_trade(std::int64_t price) noexcept {
        last_trade_price_ = price;
        traded_low_ = traded_low_ == 0 ? price : std::min(traded_low_, price);
        traded_high_ = std::max(traded_high_, price);
    }

    [[nodiscard]] std::vector<Order> side_orders(std::size_t side) const;
    [[nodiscard]] Order to_plain(Ref ref) const;

    // What nearly every command reads sits in the first three cache lines, for `prefetch_header`.

    // Line 0: the arrays, and each side's best level.
    std::vector<LeanOrder> orders_;
    std::vector<LeanLevel> levels_;
    Ref free_order_ = kNone;
    Ref free_level_ = kNone;
    std::array<Ref, 2> best_level_{kNone, kNone};

    // Line 1: the id index, and each side's best price.
    BucketIdIndex index_;
    std::array<std::int64_t, 2> best_price_{0, 0};

    // Line 2: what a trade and a placement write besides.
    MatcherEventPool* pool_;
    std::int64_t traded_low_ = 0;
    std::int64_t traded_high_ = 0;
    std::int64_t last_trade_price_ = 0;
    std::int64_t now_ = 0;
    std::int64_t trade_seq_ = 0;
    std::uint32_t stops_ = 0;
    /// Wraps; readers take differences.
    std::uint32_t commands_ = 0;
    /// Copied from the spec so a placement does not read its second line.
    std::int32_t max_orders_ = 0;
    std::int32_t band_bps_ = 0;
    SelfTradePrevention stp_ = SelfTradePrevention::OFF;
    bool stp_cancelled_incoming_ = false;
    SymbolStatus status_ = SymbolStatus::TRADING;
    /// Beside the self-trade mode, which a match reads anyway: the halt check costs no line.
    AuctionState auction_;
    [[nodiscard]] bool full() const noexcept {
        return max_orders_ != 0 && index_.size() + stops_ >= static_cast<std::size_t>(max_orders_);
    }
    [[nodiscard]] PriceBand band() const noexcept {
        return dynamic_band(band_bps_, last_trade_price_, spec_.price_tick);
    }
    [[gnu::noinline, gnu::cold]] bool outside_band(std::int64_t price) const noexcept;
    [[gnu::noinline, gnu::cold]] std::int64_t clamp_to_band(OrderAction action,
                                                            std::int64_t price) const noexcept;
    [[gnu::noinline, gnu::cold]] void refuse_whole(CoreCommand& cmd, RejectReason reason);

    alignas(64) CoreSymbolSpecification spec_;
    std::array<PriceLadder, 2> ladders_;

    /// Parallel to `orders_` and `levels_`; read only where an iceberg is.
    std::vector<IcebergSlice> icebergs_;
    std::vector<std::int64_t> hidden_;
    /// So an L2 snapshot need not walk the queues.
    std::vector<std::uint32_t> counts_;

    mutable L2MarketData l2_snapshot_;

    std::map<StopKey, StopOrder> buy_stops_;
    std::map<StopKey, StopOrder, SellStopOrder> sell_stops_;
    std::unordered_map<std::int64_t, StopLocation, KeyedIdHash> stop_index_;
    std::uint64_t stop_seq_ = 0;
    std::uint32_t trailing_ = 0;
    std::uint32_t marked_ = 0;
    std::int64_t mark_price_ = 0;
    std::vector<std::pair<StopLocation, std::int64_t>> trail_moves_;
    void count_stop(const StopOrder& stop, int delta) noexcept {
        trailing_ += stop.trailing() && !stop.on_mark() ? static_cast<std::uint32_t>(delta) : 0U;
        marked_ += stop.on_mark() ? static_cast<std::uint32_t>(delta) : 0U;
    }

    std::set<OrderExpiry> expiry_queue_;
    std::unordered_map<std::int64_t, std::int64_t, KeyedIdHash> expiry_of_;

    std::vector<Ref> mass_cancel_refs_;
    void remove_orders_of(std::int64_t uid, bool everyone, EventChain& chain);
    [[nodiscard]] std::vector<StopOrder> stop_orders_of(std::int64_t uid, bool everyone) const;
};

static_assert(alignof(OrderBookLean) == 64);
static_assert(sizeof(BucketIdIndex) == 48, "the index and the best prices share a line");

} // namespace oeme::core
