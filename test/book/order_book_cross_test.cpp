// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/marketdata/market_data_engine.hpp"
#include "oeme/core/book/order_book_lean.hpp"
#include "oeme/core/book/order_book_naive.hpp"
#include "support/book_fixture.hpp"
#include "support/book_property.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <functional>
#include <map>
#include <random>
#include <set>
#include <span>
#include <string>
#include <vector>

namespace oeme::core {
namespace {

#ifndef OEME_CROSS_ID_HASH_KEY
#define OEME_CROSS_ID_HASH_KEY 0
#endif
constexpr std::uint64_t kIdHashKey = OEME_CROSS_ID_HASH_KEY;

using testing::kSymbolId;
using testing::spot_symbol;

struct Step {
    OrderCommand cmd{};
    std::string label;
};

std::vector<MatcherTradeEvent> flatten(const MatcherEventPool& pool, EventRef head) {
    std::vector<MatcherTradeEvent> out;
    for (EventRef ref = head; ref != kNoEvent; ref = pool[ref].next) {
        MatcherTradeEvent node = pool[ref];
        node.next = kNoEvent;
        out.push_back(node);
    }
    return out;
}

bool same_event(const MatcherTradeEvent& a, const MatcherTradeEvent& b) noexcept {
    return a.state_hash() == b.state_hash();
}

std::string describe(const MatcherTradeEvent& e) {
    return std::string{name(e.event_type)} + "{price=" + std::to_string(e.price) + " size="
           + std::to_string(e.size) + " hold=" + std::to_string(e.bidder_hold_price) + " maker="
           + std::to_string(e.matched_order_id) + " makerUid=" + std::to_string(e.matched_order_uid)
           + " makerDone=" + (e.matched_order_completed ? "1" : "0")
           + " takerDone=" + (e.active_order_completed ? "1" : "0") + "}";
}

std::string describe(std::span<const L2Level> levels) {
    std::string out;
    for (const L2Level& level : levels) {
        out += "[" + std::to_string(level.price) + " v" + std::to_string(level.volume) + " n"
               + std::to_string(level.orders) + "]";
    }
    return out;
}

struct StreamProfile {
    std::uint64_t place_percent = 55;
    std::uint64_t band_width = 80;

    bool separate_sides = false;

    std::uint64_t cross_percent = 15;

    std::uint64_t mass_cancel_one_in = 150;
    std::uint64_t iceberg_percent = 15;
    std::uint64_t stop_percent = 12;
    std::uint64_t tick_one_in = 40;
    std::uint64_t expiry_percent = 30;

    std::uint64_t status_one_in = 0;

    std::uint64_t post_only_percent = 10;
    std::uint64_t market_percent = 0;
    std::uint64_t own_stp_percent = 0;
    std::uint64_t change_one_in = 12;

    std::uint64_t flags_percent = 0;
    std::uint64_t end_of_day_one_in = 0;
    std::uint64_t mark_one_in = 0;
    std::uint64_t auction_percent = 0;
    std::uint64_t uncross_one_in = 0;
    std::int64_t halt_bps = 0;
    std::int64_t halt_auction = 30;
    std::int64_t halt_every = 100;
};

class StreamGenerator {
public:
    StreamGenerator(std::uint64_t seed, StreamProfile profile) : rng_{seed}, profile_{profile} {}

    [[nodiscard]] Step next() {
        if (profile_.halt_bps != 0 && !halt_set_) {
            halt_set_ = true;
            return halt();
        }
        if (profile_.uncross_one_in != 0 && pick(profile_.uncross_one_in) == 0) {
            return uncross();
        }
        const std::uint64_t roll = pick(100);
        if (profile_.tick_one_in != 0 && pick(profile_.tick_one_in) == 0) {
            return tick();
        }
        if (profile_.status_one_in != 0 && pick(profile_.status_one_in) == 0) {
            return status();
        }
        if (profile_.end_of_day_one_in != 0 && pick(profile_.end_of_day_one_in) == 0) {
            Step step{};
            step.cmd.command = OrderCommandType::END_OF_DAY;
            step.cmd.symbol = kSymbolId;
            step.label = "end-of-day";
            return step;
        }
        if (profile_.mark_one_in != 0 && pick(profile_.mark_one_in) == 0) {
            Step step{};
            step.cmd.command = OrderCommandType::SET_MARK_PRICE;
            step.cmd.result_code = CommandResultCode::SUCCESS;
            step.cmd.symbol = kSymbolId;
            step.cmd.price = price();
            step.label = "mark";
            return step;
        }
        if (profile_.change_one_in != 0 && !live_.empty() && pick(profile_.change_one_in) == 0) {
            return change();
        }
        if (profile_.mass_cancel_one_in != 0 && live_.size() >= 8
            && pick(profile_.mass_cancel_one_in) == 0) {
            return cancel_all();
        }
        if (live_.size() < 8 || roll < profile_.place_percent) {
            return place();
        }
        const std::uint64_t rest = 100 - profile_.place_percent;
        if (roll < profile_.place_percent + rest / 3) {
            return cancel();
        }
        if (roll < profile_.place_percent + 2 * rest / 3) {
            return reduce();
        }
        return move();
    }

    void observe(const OrderBookNaive& book) {
        live_.clear();
        for (const auto& side : {book.ask_orders(), book.bid_orders()}) {
            for (const Order& order : side) {
                live_.push_back({order.order_id, order.uid, order.action, order.reserve_bid_price});
            }
        }
        for (const StopOrder& stop : book.stop_orders()) {
            live_.push_back({stop.order_id, stop.uid, stop.action, stop.reserve_bid_price});
        }
    }

private:
    struct Live {
        std::int64_t id;
        std::int64_t uid;
        OrderAction action = OrderAction::ASK;
        std::int64_t reserve = 0;
    };

    /// Near-uniform on [0, n); unlike the standard distributions, portable across libraries.
    [[nodiscard]] std::uint64_t pick(std::uint64_t n) { return rng_() % n; }

    [[nodiscard]] std::int64_t price(OrderAction action) {
        if (profile_.separate_sides && pick(100) >= profile_.cross_percent) {
            const auto offset = static_cast<std::int64_t>(pick(profile_.band_width));
            return action == OrderAction::ASK ? kMid + offset : kMid - 1 - offset;
        }
        return price();
    }

    [[nodiscard]] std::int64_t price() {
        switch (pick(10)) {
        case 0:
            return 1'000 + static_cast<std::int64_t>(pick(40));
        case 1:
            return 900'000 + static_cast<std::int64_t>(pick(60));
        default:
            return 81'560 + static_cast<std::int64_t>(pick(profile_.band_width));
        }
    }

    [[nodiscard]] Live sample_live() { return live_[pick(live_.size())]; }

    [[nodiscard]] Step place() {
        const auto action = pick(2) == 0 ? OrderAction::ASK : OrderAction::BID;
        const std::int64_t p = price(action);

        OrderType type = OrderType::GTC;
        switch (pick(20)) {
        case 0:
        case 1:
            type = OrderType::IOC;
            break;
        case 2:
            type = OrderType::FOK_BUDGET;
            break;
        case 3:
            type = pick(3) == 0 ? OrderType::IOC_BUDGET : OrderType::FOK;
            break;
        default:
            break;
        }
        if (profile_.market_percent != 0 && pick(100) < profile_.market_percent) {
            type = OrderType::MARKET;
        }

        Step step{};
        step.cmd.command = OrderCommandType::PLACE_ORDER;
        step.cmd.result_code = CommandResultCode::VALID_FOR_MATCHING_ENGINE;
        step.cmd.order_id = pick(50) == 0 && !live_.empty() ? sample_live().id
                                                            : static_cast<std::int64_t>(++next_id_);
        step.cmd.uid = 400 + static_cast<std::int64_t>(pick(6));
        step.cmd.symbol = kSymbolId;
        step.cmd.action = action;
        step.cmd.order_type = type;
        step.cmd.size = 1 + static_cast<std::int64_t>(pick(60));
        step.cmd.timestamp = static_cast<std::int64_t>(++clock_);

        if (type == OrderType::FOK_BUDGET || type == OrderType::IOC_BUDGET) {
            step.cmd.price = step.cmd.size * p + static_cast<std::int64_t>(pick(2'000)) - 1'000;
        } else if (type == OrderType::MARKET) {
            step.cmd.price = 0;
        } else {
            step.cmd.price = p;
        }

        step.cmd.reserve_bid_price =
            action == OrderAction::BID ? p + static_cast<std::int64_t>(pick(120)) : 0;

        if (type == OrderType::GTC && profile_.expiry_percent != 0
            && pick(100) < profile_.expiry_percent) {
            step.cmd.expire_time =
                std::max<std::int64_t>(1, book_time_ + static_cast<std::int64_t>(pick(100)) - 10);
        }

        if (profile_.own_stp_percent != 0 && pick(100) < profile_.own_stp_percent) {
            step.cmd.stp = static_cast<SelfTradePrevention>(pick(5));
        }

        if (type == OrderType::GTC && profile_.stop_percent != 0
            && pick(100) < profile_.stop_percent) {
            step.cmd.order_type = pick(2) == 0 ? OrderType::STOP_LIMIT : OrderType::STOP_MARKET;
            step.cmd.stop_price =
                std::max<std::int64_t>(1, p + static_cast<std::int64_t>(pick(41)) - 20);
            if (profile_.flags_percent != 0 && pick(100) < profile_.flags_percent) {
                step.cmd.order_flags = static_cast<std::uint8_t>(pick(16));
                if ((step.cmd.order_flags & order_flags::kTrailing) != 0) {
                    step.cmd.stop_price = 1 + static_cast<std::int64_t>(pick(30));
                }
            }
            step.label = "place-stop";
            return step;
        }

        if (type == OrderType::GTC && profile_.flags_percent != 0
            && pick(100) < profile_.flags_percent) {
            step.cmd.order_flags = static_cast<std::uint8_t>(pick(4));
        }

        if (type == OrderType::GTC && profile_.post_only_percent != 0
            && pick(100) < profile_.post_only_percent) {
            step.cmd.post_only = true;
        }

        if (type == OrderType::GTC && profile_.iceberg_percent != 0
            && pick(100) < profile_.iceberg_percent) {
            step.cmd.display_size =
                1 + static_cast<std::int64_t>(pick(static_cast<std::uint64_t>(step.cmd.size) + 4));
        }

        step.label = "place";
        return step;
    }

    [[nodiscard]] Step cancel() {
        const Live target = sample_live();
        Step step{};
        step.cmd.command = OrderCommandType::CANCEL_ORDER;
        step.cmd.order_id = target.id;
        step.cmd.uid = pick(10) == 0 ? target.uid + 1 : target.uid;
        step.cmd.symbol = kSymbolId;
        step.label = "cancel";
        return step;
    }

    [[nodiscard]] Step tick() {
        Step step{};
        step.cmd.command = OrderCommandType::TIME_TICK;
        step.cmd.symbol = kSymbolId;
        if (pick(10) == 0) {
            step.cmd.timestamp =
                std::max<std::int64_t>(0, book_time_ - static_cast<std::int64_t>(pick(50)));
        } else {
            book_time_ += 1 + static_cast<std::int64_t>(pick(40));
            step.cmd.timestamp = book_time_;
        }
        step.label = "tick";
        return step;
    }

    [[nodiscard]] Step status() {
        Step step{};
        step.cmd.command = OrderCommandType::SET_SYMBOL_STATUS;
        step.cmd.symbol = kSymbolId;
        const std::uint64_t roll = pick(30);
        step.cmd.size = roll == 0 ? 9 : roll < 20 ? 0 : 1 + static_cast<std::int64_t>(roll % 2);
        if (profile_.auction_percent != 0 && pick(100) < profile_.auction_percent) {
            step.cmd.size = to_code(SymbolStatus::AUCTION);
        }
        step.label = "status";
        return step;
    }

    [[nodiscard]] Step uncross() {
        Step step{};
        step.cmd.command = OrderCommandType::UNCROSS;
        step.cmd.symbol = kSymbolId;
        const std::uint64_t roll = pick(20);
        step.cmd.size = roll == 0  ? to_code(SymbolStatus::HALTED)
                        : roll < 4 ? to_code(SymbolStatus::AUCTION)
                                   : to_code(SymbolStatus::TRADING);
        step.label = "uncross";
        return step;
    }

    [[nodiscard]] Step halt() const {
        Step step{};
        step.cmd.command = OrderCommandType::SET_VOLATILITY_HALT;
        step.cmd.symbol = kSymbolId;
        step.cmd.price = profile_.halt_bps;
        step.cmd.size = profile_.halt_auction;
        step.cmd.order_id = profile_.halt_every;
        step.label = "halt";
        return step;
    }

    [[nodiscard]] Step change() {
        const Live target = sample_live();
        Step step{};
        const bool increase = pick(2) == 0;
        step.cmd.command =
            increase ? OrderCommandType::INCREASE_ORDER : OrderCommandType::REPLACE_ORDER;
        step.cmd.result_code = CommandResultCode::VALID_FOR_MATCHING_ENGINE;
        step.cmd.order_id = target.id;
        step.cmd.uid = pick(15) == 0 ? target.uid + 1 : target.uid;
        step.cmd.symbol = kSymbolId;
        step.cmd.action = pick(15) == 0 ? opposite(target.action) : target.action;
        step.cmd.reserve_bid_price = pick(15) == 0 ? target.reserve + 1 : target.reserve;
        if (increase) {
            step.cmd.size = 1 + static_cast<std::int64_t>(pick(20));
            step.label = "increase";
        } else {
            step.cmd.price = pick(3) == 0 ? 0 : price();
            step.cmd.size = static_cast<std::int64_t>(pick(51)) - 30;
            step.label = "replace";
        }
        return step;
    }

    [[nodiscard]] Step cancel_all() {
        Step step{};
        step.cmd.command = OrderCommandType::CANCEL_ALL_ORDERS;
        step.cmd.uid = sample_live().uid;
        step.cmd.symbol = kSymbolId;
        step.label = "cancel-all";
        return step;
    }

    [[nodiscard]] Step reduce() {
        const Live target = sample_live();
        Step step{};
        step.cmd.command = OrderCommandType::REDUCE_ORDER;
        step.cmd.order_id = target.id;
        step.cmd.uid = pick(10) == 0 ? target.uid + 1 : target.uid;
        step.cmd.symbol = kSymbolId;
        step.cmd.size = static_cast<std::int64_t>(pick(70)) - 2;
        step.label = "reduce";
        return step;
    }

    [[nodiscard]] Step move() {
        const Live target = sample_live();
        Step step{};
        step.cmd.command = OrderCommandType::MOVE_ORDER;
        step.cmd.order_id = target.id;
        step.cmd.uid = pick(10) == 0 ? target.uid + 1 : target.uid;
        step.cmd.symbol = kSymbolId;
        step.cmd.price = price();
        step.label = "move";
        return step;
    }

    static constexpr std::int64_t kMid = 81'600;

    std::mt19937_64 rng_;
    StreamProfile profile_;
    std::vector<Live> live_;
    std::uint64_t next_id_ = 0;
    std::uint64_t clock_ = 0;
    std::int64_t book_time_ = 0;
    bool halt_set_ = false;
};

struct Coverage {
    std::size_t trades = 0;
    std::size_t rejects = 0;
    std::size_t reduces = 0;
    std::size_t refused = 0;
    std::size_t over_reserve = 0;
    std::size_t max_ask_levels = 0;
    std::size_t max_bid_levels = 0;
    std::size_t emptied_book = 0;
    std::size_t self_cancels = 0;
    std::size_t mass_cancels = 0;
    std::size_t expired = 0;
    std::size_t refills = 0;
    std::size_t activations = 0;
    std::size_t cascades = 0;
    std::size_t halted = 0;
    std::size_t outside_band = 0;
    std::size_t post_only_refused = 0;
    std::size_t fill_or_kill_refused = 0;
    std::size_t market_capped = 0;
    std::size_t changes = 0;
    std::size_t changes_refused = 0;
    std::size_t book_full = 0;
    std::size_t day_expired = 0;
    std::size_t mark_activations = 0;
    std::size_t uncross_fills = 0;
    std::size_t auction_rejects = 0;
    std::size_t halts_tripped = 0;
    std::size_t auctions_ended = 0;
    std::size_t ended_by_tick = 0;
    std::size_t flagged_in_auction = 0;
    std::size_t auction_day_expired = 0;
};

class FeedReplica {
public:
    using Queue = std::vector<std::pair<std::int64_t, std::int64_t>>;

    void apply(const MarketDataMessage& m) {
        ASSERT_EQ(m.seq, last_seq_ + 1) << "a gap in the feed";
        last_seq_ = m.seq;
        switch (m.type) {
        case MarketDataType::ORDER_ADDED:
            ASSERT_FALSE(where_.contains(m.order_id)) << "added twice: " << m.order_id;
            side(m.side)[m.price].emplace_back(m.order_id, m.size);
            where_[m.order_id] = m.price;
            break;
        case MarketDataType::ORDER_CHANGED:
            ASSERT_TRUE(where_.contains(m.order_id)) << "changed unknown: " << m.order_id;
            for (auto& entry : side(m.side)[m.price]) {
                if (entry.first == m.order_id) {
                    entry.second = m.size;
                }
            }
            break;
        case MarketDataType::ORDER_DELETED: {
            ASSERT_TRUE(where_.contains(m.order_id)) << "deleted unknown: " << m.order_id;
            auto& levels = side(m.side);
            Queue& queue = levels[m.price];
            std::erase_if(queue, [&m](const auto& entry) { return entry.first == m.order_id; });
            if (queue.empty()) {
                levels.erase(m.price);
            }
            where_.erase(m.order_id);
            break;
        }
        case MarketDataType::LEVEL: {
            const auto& levels = side(m.side);
            const auto it = levels.find(m.price);
            std::int64_t volume = 0;
            std::int64_t orders = 0;
            if (it != levels.end()) {
                for (const auto& entry : it->second) {
                    volume += entry.second;
                }
                orders = static_cast<std::int64_t>(it->second.size());
            }
            ASSERT_EQ(volume, m.size) << "level " << m.price;
            ASSERT_EQ(orders, m.orders) << "level " << m.price;
            break;
        }
        default:
            break;
        }
    }

    [[nodiscard]] std::string describe_side(OrderAction action) const {
        std::string out;
        const auto one = [&out](std::int64_t price, const Queue& queue) {
            std::int64_t volume = 0;
            for (const auto& entry : queue) {
                volume += entry.second;
            }
            out += "[" + std::to_string(price) + " v" + std::to_string(volume) + " n"
                   + std::to_string(queue.size()) + "]";
        };
        if (action == OrderAction::ASK) {
            for (const auto& [price, queue] : asks_) {
                one(price, queue);
            }
        } else {
            for (auto it = bids_.rbegin(); it != bids_.rend(); ++it) {
                one(it->first, it->second);
            }
        }
        return out;
    }

private:
    std::map<std::int64_t, Queue>& side(OrderAction action) {
        return action == OrderAction::ASK ? asks_ : bids_;
    }
    [[nodiscard]] const std::map<std::int64_t, Queue>& side(OrderAction action) const {
        return action == OrderAction::ASK ? asks_ : bids_;
    }

    std::map<std::int64_t, Queue> asks_;
    std::map<std::int64_t, Queue> bids_;
    std::map<std::int64_t, std::int64_t> where_;
    std::int64_t last_seq_ = 0;
};

class CrossRunner {
public:
    explicit CrossRunner(std::uint64_t seed,
                         StreamProfile profile = {},
                         SelfTradePrevention stp = SelfTradePrevention::OFF,
                         CoreSymbolSpecification spec = spot_symbol())
        : spec_{spec}, stp_{stp}, generator_{seed, profile} {
        naive_.set_self_trade_prevention(stp);
        book_.set_self_trade_prevention(stp);
        market_data_.add_symbol(spec_);
    }

    void run(std::size_t commands, std::size_t deep_every) {
        const int parts_before = failures();
        run_steps(commands, deep_every);
        if (failures() > parts_before) {
            report_shrunk();
        }
    }

    [[nodiscard]] const OrderBookNaive& oracle() const noexcept { return naive_; }
    [[nodiscard]] const Coverage& coverage() const noexcept { return coverage_; }
    [[nodiscard]] const std::vector<OrderCommand>& issued() const noexcept { return issued_; }

private:
    static constexpr std::size_t kRefreshEvery = 32;

    [[nodiscard]] static int failures() {
        return ::testing::UnitTest::GetInstance()
            ->current_test_info()
            ->result()
            ->total_part_count();
    }

    void report_shrunk() const {
        const auto diverge = [this](const std::vector<OrderCommand>& stream) {
            return testing::books_diverge(spec_, stp_, stream);
        };
        const std::optional<testing::Divergence> found = diverge(issued_);
        if (!found) {
            return;
        }
        const std::vector<OrderCommand> shrunk = testing::shrink(
            issued_,
            [&](const std::vector<OrderCommand>& stream) { return diverge(stream).has_value(); },
            found->step + 1);
        const std::optional<testing::Divergence> still = diverge(shrunk);
        ADD_FAILURE() << "shrunk from " << issued_.size() << " commands to " << shrunk.size()
                      << " that still make the books differ, at command "
                      << (still ? still->step : 0) << " ("
                      << (still ? still->what : std::string{"?"}) << "):\n"
                      << testing::describe_stream(shrunk);
    }

    void run_steps(std::size_t commands, std::size_t deep_every) {
        for (std::size_t i = 0; i < commands; ++i) {
            Step step = generator_.next();
            if (step.cmd.command == OrderCommandType::REPLACE_ORDER && step.cmd.price == 0) {
                if (const std::optional<Order> order = naive_.find_order(step.cmd.order_id)) {
                    step.cmd.price = order->price;
                } else {
                    step.cmd.price = 81'600;
                }
            }

            issued_.push_back(step.cmd);
            OrderCommand naive_cmd = step.cmd;
            OrderCommand book_cmd = step.cmd;

            const bool flagged_placement = step.cmd.command == OrderCommandType::PLACE_ORDER
                                           && step.cmd.order_type == OrderType::GTC
                                           && (step.cmd.order_flags & order_flags::kResting) != 0
                                           && !naive_.find_order(step.cmd.order_id).has_value();
            const bool in_auction = naive_.status() == SymbolStatus::AUCTION;

            CommandResultCode naive_code = CommandResultCode::SUCCESS;
            CommandResultCode book_code = CommandResultCode::SUCCESS;
            if (step.cmd.command == OrderCommandType::END_OF_DAY) {
                EventChain naive_chain;
                EventChain book_chain;
                naive_.end_of_day(naive_chain);
                book_.end_of_day(book_chain);
                for (EventRef ref = naive_chain.head(); ref != kNoEvent;
                     ref = naive_pool_[ref].next) {
                    naive_pool_[ref].section = kSymbolId;
                }
                for (EventRef ref = book_chain.head(); ref != kNoEvent;
                     ref = book_pool_[ref].next) {
                    book_pool_[ref].section = kSymbolId;
                }
                naive_cmd.matcher_event = naive_chain.head();
                book_cmd.matcher_event = book_chain.head();
                naive_cmd.result_code = CommandResultCode::SUCCESS;
                book_cmd.result_code = CommandResultCode::SUCCESS;
            } else {
                naive_code = naive_.process(naive_cmd);
                book_code = book_.process(book_cmd);
            }

            const std::string where = "step " + std::to_string(i) + " (" + step.label
                                      + " id=" + std::to_string(step.cmd.order_id)
                                      + " uid=" + std::to_string(step.cmd.uid)
                                      + " price=" + std::to_string(step.cmd.price)
                                      + " size=" + std::to_string(step.cmd.size) + ")";

            ASSERT_EQ(naive_code, book_code) << where;

            if (naive_code != CommandResultCode::SUCCESS) {
                ++coverage_.refused;
            }
            if (naive_code == CommandResultCode::MATCHING_MOVE_FAILED_PRICE_OVER_RISK_LIMIT) {
                ++coverage_.over_reserve;
            }
            if (naive_code == CommandResultCode::MATCHING_SYMBOL_HALTED) {
                ++coverage_.halted;
            }
            if (naive_code == CommandResultCode::PRICE_OUTSIDE_BAND) {
                ++coverage_.outside_band;
            }
            if (naive_code == CommandResultCode::MATCHING_POST_ONLY_WOULD_TRADE) {
                ++coverage_.post_only_refused;
            }
            if (step.cmd.command == OrderCommandType::INCREASE_ORDER
                || step.cmd.command == OrderCommandType::REPLACE_ORDER) {
                ++(naive_code == CommandResultCode::SUCCESS ? coverage_.changes
                                                            : coverage_.changes_refused);
            }
            ASSERT_EQ(naive_cmd.action, book_cmd.action) << where;

            if (flagged_placement) {
                const std::optional<Order> rested = naive_.find_order(step.cmd.order_id);
                if (in_auction && rested.has_value()) {
                    const auto expected =
                        static_cast<std::uint8_t>(step.cmd.order_flags & order_flags::kResting);
                    ASSERT_EQ(rested->flags, expected) << where << " (the oracle)";
                    const std::optional<Order> lean = book_.find_order(step.cmd.order_id);
                    ASSERT_TRUE(lean.has_value()) << where;
                    ASSERT_EQ(lean->flags, expected) << where << " (the book)";
                    ++coverage_.flagged_in_auction;
                    if ((expected & order_flags::kDay) != 0) {
                        placed_in_auction_day_.insert(step.cmd.order_id);
                    }
                } else {
                    placed_in_auction_day_.erase(step.cmd.order_id);
                }
            }

            const std::vector<MatcherTradeEvent> naive_events =
                flatten(naive_pool_, naive_cmd.matcher_event);
            const std::vector<MatcherTradeEvent> book_events =
                flatten(book_pool_, book_cmd.matcher_event);

            ASSERT_EQ(naive_events.size(), book_events.size()) << where;
            for (std::size_t e = 0; e < naive_events.size(); ++e) {
                ASSERT_TRUE(same_event(naive_events[e], book_events[e]))
                    << where << ", event " << e << "\n  naive:  " << describe(naive_events[e])
                    << "\n  book:   " << describe(book_events[e]);
            }

            std::size_t released_here = 0;
            for (const MatcherTradeEvent& event : naive_events) {
                if (is_stop_activation(event.event_type)) {
                    ++coverage_.activations;
                    ++released_here;
                }
                switch (event.event_type) {
                case MatcherEventType::TRADE:
                    ++coverage_.trades;
                    if (!event.matched_order_completed && !event.active_order_completed) {
                        ++coverage_.refills;
                    }
                    break;
                case MatcherEventType::REJECT:
                    ++coverage_.rejects;
                    coverage_.halted += event.reason == RejectReason::SYMBOL_HALTED ? 1U : 0U;
                    coverage_.outside_band +=
                        event.reason == RejectReason::PRICE_OUTSIDE_BAND ? 1U : 0U;
                    coverage_.post_only_refused +=
                        event.reason == RejectReason::POST_ONLY_WOULD_TRADE ? 1U : 0U;
                    coverage_.book_full += event.reason == RejectReason::BOOK_FULL ? 1U : 0U;
                    coverage_.auction_rejects += event.reason == RejectReason::AUCTION ? 1U : 0U;
                    coverage_.fill_or_kill_refused +=
                        event.reason == RejectReason::FILL_CONDITION ? 1U : 0U;
                    coverage_.market_capped += step.cmd.order_type == OrderType::MARKET
                                                       && event.reason == RejectReason::UNFILLED
                                                   ? 1U
                                                   : 0U;
                    break;
                case MatcherEventType::REDUCE:
                    ++coverage_.reduces;
                    break;
                case MatcherEventType::SELF_TRADE_CANCEL:
                    ++coverage_.self_cancels;
                    break;
                case MatcherEventType::MASS_CANCEL_ASK:
                case MatcherEventType::MASS_CANCEL_BID:
                    ++coverage_.mass_cancels;
                    break;
                case MatcherEventType::EXPIRED_ASK:
                case MatcherEventType::EXPIRED_BID:
                    ++(step.cmd.command == OrderCommandType::END_OF_DAY ? coverage_.day_expired
                                                                        : coverage_.expired);
                    if (step.cmd.command == OrderCommandType::END_OF_DAY
                        && placed_in_auction_day_.erase(event.matched_order_id) != 0) {
                        ++coverage_.auction_day_expired;
                    }
                    break;
                case MatcherEventType::UNCROSS_ASK:
                case MatcherEventType::UNCROSS_BID:
                    ++coverage_.uncross_fills;
                    break;
                case MatcherEventType::STATUS_CHANGED:
                    if (event.size == to_code(SymbolStatus::AUCTION)) {
                        ++coverage_.halts_tripped;
                    } else {
                        ++coverage_.auctions_ended;
                        coverage_.ended_by_tick +=
                            step.cmd.command == OrderCommandType::TIME_TICK ? 1U : 0U;
                    }
                    break;
                default:
                    break;
                }
            }
            if (released_here > 1) {
                ++coverage_.cascades;
            }
            if (step.cmd.command == OrderCommandType::SET_MARK_PRICE) {
                coverage_.mark_activations += released_here;
            }

            const std::size_t asks = naive_.ask_level_count();
            const std::size_t bids = naive_.bid_level_count();
            coverage_.max_ask_levels = std::max(coverage_.max_ask_levels, asks);
            coverage_.max_bid_levels = std::max(coverage_.max_bid_levels, bids);
            if (asks == 0 || bids == 0) {
                ++coverage_.emptied_book;
            }

            market_data_.on_result(naive_cmd, EventPoolView{naive_pool_});
            ASSERT_FALSE(::testing::Test::HasFatalFailure()) << where << " (the feed)";

            naive_pool_.release_chain(naive_cmd.matcher_event);
            book_pool_.release_chain(book_cmd.matcher_event);

            if (i % deep_every == 0 || i + 1 == commands) {
                ASSERT_NO_FATAL_FAILURE(compare_books(where));
            }

            if (i % kRefreshEvery == 0) {
                generator_.observe(naive_);
            }
        }
    }

    void compare_books(const std::string& where) {
        ASSERT_TRUE(naive_.validate_internal_state()) << where;
        ASSERT_TRUE(book_.validate_internal_state()) << where;

        L2MarketData naive_l2;
        L2MarketData book_l2;
        naive_.fill_l2(-1, naive_l2);
        book_.fill_l2(-1, book_l2);

        ASSERT_EQ(describe(naive_l2.asks()), describe(book_l2.asks())) << where << " asks";
        ASSERT_EQ(describe(naive_l2.bids()), describe(book_l2.bids())) << where << " bids";

        ASSERT_EQ(naive_.order_count(), book_.order_count()) << where;
        ASSERT_EQ(naive_.ask_level_count(), book_.ask_level_count()) << where;
        ASSERT_EQ(naive_.bid_level_count(), book_.bid_level_count()) << where;

        ASSERT_EQ(naive_.state_hash(), book_.state_hash()) << where << " state hash";

        L2MarketData engine_l2;
        market_data_.fill_l2(spec_.symbol_id, -1, engine_l2);
        ASSERT_EQ(describe(naive_l2.asks()), describe(engine_l2.asks()))
            << where << " market data asks";
        ASSERT_EQ(describe(naive_l2.bids()), describe(engine_l2.bids()))
            << where << " market data bids";
        ASSERT_EQ(describe(naive_l2.asks()), replica_.describe_side(OrderAction::ASK))
            << where << " feed asks";
        ASSERT_EQ(describe(naive_l2.bids()), replica_.describe_side(OrderAction::BID))
            << where << " feed bids";
        for (const OrderAction side : {OrderAction::ASK, OrderAction::BID}) {
            const std::vector<Order> book_orders =
                side == OrderAction::ASK ? naive_.ask_orders() : naive_.bid_orders();
            const std::vector<ShownOrder> shown = market_data_.orders(spec_.symbol_id, side);
            ASSERT_EQ(book_orders.size(), shown.size()) << where << " market data orders";
            for (std::size_t i = 0; i < shown.size(); ++i) {
                const std::optional<IcebergSlice> slice = naive_.iceberg(book_orders[i].order_id);
                ASSERT_EQ(book_orders[i].order_id, shown[i].order_id)
                    << where << " market data order " << i;
                ASSERT_EQ(book_orders[i].price, shown[i].price)
                    << where << " market data order " << i;
                ASSERT_EQ(book_orders[i].remaining(), shown[i].remaining)
                    << where << " market data order " << i;
                ASSERT_EQ(slice.has_value() ? slice->visible : book_orders[i].remaining(),
                          shown[i].shown)
                    << where << " market data order " << i;
            }
        }
        ASSERT_EQ(naive_.stop_orders().size(), market_data_.pending_stops(spec_.symbol_id))
            << where << " stops";
        ASSERT_EQ(naive_.status(), market_data_.status(spec_.symbol_id)) << where << " status";
    }

    CoreSymbolSpecification spec_ = spot_symbol();
    SelfTradePrevention stp_ = SelfTradePrevention::OFF;
    std::vector<OrderCommand> issued_;
    MatcherEventPool naive_pool_{4096};
    MatcherEventPool book_pool_{4096};
    OrderBookNaive naive_{spec_, naive_pool_};
    OrderBookLean book_{spec_, book_pool_, OrderBookLean::kExpectedRestingOrders, kIdHashKey};
    StreamGenerator generator_;
    Coverage coverage_;
    std::set<std::int64_t> placed_in_auction_day_;
    FeedReplica replica_;
    MarketDataEngine market_data_{
        [this](const MarketDataMessage& message) { replica_.apply(message); }};
};

void require_meaningful_coverage(const Coverage& c, std::size_t scale) {
    EXPECT_GT(c.trades, 200U * scale) << "no matching happened";
    EXPECT_GT(c.rejects, 20U * scale) << "nothing was rejected";
    EXPECT_GT(c.reduces, 20U * scale) << "nothing was cancelled or reduced";
    EXPECT_GT(c.refused, 20U * scale) << "every command succeeded, so no error path ran";
    EXPECT_GT(c.over_reserve, 0U) << "no move was refused over its reserve price";
    EXPECT_GT(c.max_ask_levels, 8U) << "the ask side never held enough levels to matter";
    EXPECT_GT(c.max_bid_levels, 8U) << "the bid side never held enough levels to matter";
    EXPECT_GT(c.emptied_book, 0U) << "one side was never emptied, so the empty case is untested";
    EXPECT_GT(c.mass_cancels, 20U * scale) << "no mass cancel ever removed anything";
    EXPECT_GT(c.refills, 20U * scale) << "no iceberg was ever refilled under a taker";
    EXPECT_GT(c.activations, 50U * scale) << "no stop was ever released";
    EXPECT_GE(c.cascades, scale) << "no command ever released more than one stop";
    EXPECT_GT(c.expired, 20U * scale) << "no tick ever removed anything";
    EXPECT_GT(c.post_only_refused, 5U * scale) << "no post-only order was ever refused";
    EXPECT_GT(c.fill_or_kill_refused, 5U * scale) << "no fill-or-kill was ever refused";
    EXPECT_GT(c.changes, 50U * scale) << "no increase or replace was ever made";
    EXPECT_GT(c.changes_refused, 10U * scale) << "no increase or replace was ever refused";
}

class CrossImplementation : public ::testing::TestWithParam<std::uint64_t> {};

TEST_P(CrossImplementation, MatchesTheOracleAfterEveryCommand) {
    CrossRunner runner{GetParam()};
    runner.run(/*commands=*/6'000, /*deep_every=*/1);

    require_meaningful_coverage(runner.coverage(), /*scale=*/1);
    EXPECT_GT(runner.oracle().order_count(), 0U);
}

TEST_P(CrossImplementation, MatchesTheOracleWithADeepBook) {
    CrossRunner runner{GetParam(), StreamProfile{.place_percent = 82,
                                                 .band_width = 900,
                                                 .separate_sides = true,
                                                 .cross_percent = 15,
                                                 .mass_cancel_one_in = 0,
                                                 .tick_one_in = 0}};
    runner.run(/*commands=*/3'000, /*deep_every=*/25);

    const Coverage& c = runner.coverage();
    EXPECT_GT(c.refills, 0U);
    EXPECT_GT(c.max_ask_levels, 300U) << "the point of this profile is a deep book";
    EXPECT_GT(c.max_bid_levels, 300U) << "the point of this profile is a deep book";
    EXPECT_GT(c.trades, 200U) << "a deep book must still trade";
}

TEST_P(CrossImplementation, MatchesTheOracleWithHundredsOfOrdersAtAPrice) {
    CrossRunner runner{GetParam(), StreamProfile{.place_percent = 75,
                                                 .band_width = 2,
                                                 .separate_sides = true,
                                                 .cross_percent = 8,
                                                 .mass_cancel_one_in = 0,
                                                 .tick_one_in = 0}};
    runner.run(/*commands=*/3'000, /*deep_every=*/25);

    L2MarketData l2;
    runner.oracle().fill_l2(-1, l2);
    std::int64_t deepest = 0;
    for (const auto side : {l2.asks(), l2.bids()}) {
        for (const L2Level& level : side) {
            deepest = std::max(deepest, level.orders);
        }
    }
    EXPECT_GT(deepest, 200) << "the point of this profile is a crowded level";
    EXPECT_GT(runner.coverage().trades, 200U);
}

TEST_P(CrossImplementation, MatchesTheOracleUnderEverySelfTradeMode) {
    for (const SelfTradePrevention mode :
         {SelfTradePrevention::CANCEL_RESTING, SelfTradePrevention::CANCEL_INCOMING,
          SelfTradePrevention::CANCEL_BOTH}) {
        CrossRunner runner{GetParam(), StreamProfile{}, mode};
        runner.run(/*commands=*/4'000, /*deep_every=*/1);

        const Coverage& c = runner.coverage();
        EXPECT_GT(c.trades, 100U) << "mode " << static_cast<int>(mode);
        EXPECT_GT(c.refills, 5U) << "icebergs under self-trade prevention";
        EXPECT_GT(c.activations, 20U) << "stops under self-trade prevention";
        EXPECT_GT(c.expired, 20U) << "expiry under self-trade prevention";
        if (cancels_resting(mode)) {
            EXPECT_GT(c.self_cancels, 20U) << "no order ever met its own owner";
        } else {
            EXPECT_EQ(c.self_cancels, 0U);
            EXPECT_GT(c.rejects, 40U);
        }
    }
}

TEST_P(CrossImplementation, MatchesTheOracleWithEachOrdersOwnSelfTradeMode) {
    for (const SelfTradePrevention venue :
         {SelfTradePrevention::OFF, SelfTradePrevention::CANCEL_RESTING,
          SelfTradePrevention::CANCEL_INCOMING, SelfTradePrevention::CANCEL_BOTH}) {
        CrossRunner runner{GetParam(), StreamProfile{.own_stp_percent = 50}, venue};
        runner.run(/*commands=*/4'000, /*deep_every=*/1);

        const Coverage& c = runner.coverage();
        EXPECT_GT(c.trades, 100U) << "venue " << to_code(venue);
        EXPECT_GT(c.self_cancels, 10U)
            << "no order of its own cancelled a resting one, venue " << to_code(venue);
        EXPECT_GT(c.activations, 20U) << "venue " << to_code(venue);
    }
}

TEST_P(CrossImplementation, MatchesTheOracleWithABandAndHalts) {
    CoreSymbolSpecification spec = spot_symbol();
    spec.band_bps = 50;
    spec.max_orders = 12;
    CrossRunner runner{GetParam(), StreamProfile{.status_one_in = 60, .market_percent = 6},
                       SelfTradePrevention::OFF, spec};
    runner.run(/*commands=*/6'000, /*deep_every=*/1);

    const Coverage& c = runner.coverage();
    EXPECT_GT(c.trades, 200U);
    EXPECT_GT(c.activations, 20U) << "stops under a band";
    EXPECT_GT(c.halted, 20U) << "no halt ever refused anything";
    EXPECT_GT(c.outside_band, 20U) << "the band never refused anything";
    EXPECT_GT(c.market_capped, 10U) << "no market order was ever capped by the band";
    EXPECT_GT(c.book_full, 10U) << "the book was never full";
}

TEST_P(CrossImplementation, MatchesTheOracleWithOrderFlagsMarksAndEndsOfDay) {
    CrossRunner runner{GetParam(), StreamProfile{.stop_percent = 25,
                                                 .flags_percent = 60,
                                                 .end_of_day_one_in = 150,
                                                 .mark_one_in = 25}};
    runner.run(/*commands=*/8'000, /*deep_every=*/1);

    const Coverage& c = runner.coverage();
    EXPECT_GT(c.trades, 200U);
    EXPECT_GT(c.activations, 50U) << "stops, trailing ones among them";
    EXPECT_GT(c.day_expired, 10U) << "END_OF_DAY never removed anything";
    EXPECT_GT(c.mark_activations, 5U) << "no mark ever released a stop";
    EXPECT_GT(c.changes_refused, 10U) << "reduce-only orders refuse increases too";
}

TEST_P(CrossImplementation, MatchesTheOracleThroughAuctionsAndUncrosses) {
    CrossRunner runner{GetParam(), StreamProfile{.status_one_in = 40,
                                                 .post_only_percent = 25,
                                                 .market_percent = 5,
                                                 .auction_percent = 50,
                                                 .uncross_one_in = 30}};
    runner.run(/*commands=*/6'000, /*deep_every=*/1);

    const Coverage& c = runner.coverage();
    EXPECT_GT(c.uncross_fills, 50U) << "no uncross ever traded";
    EXPECT_GT(c.auctions_ended, 10U) << "no uncross ever ended an auction";
    EXPECT_GT(c.auction_rejects, 10U) << "no order was ever refused in an auction";
    EXPECT_GT(c.refills, 5U) << "icebergs";
    EXPECT_GT(c.activations, 20U) << "stops around auctions";
}

TEST_P(CrossImplementation, MatchesTheOracleWithOrderFlagsPlacedInAuctionsAndUncrosses) {
    CrossRunner runner{GetParam(), StreamProfile{.stop_percent = 15,
                                                 .status_one_in = 40,
                                                 .flags_percent = 60,
                                                 .end_of_day_one_in = 120,
                                                 .auction_percent = 50,
                                                 .uncross_one_in = 30}};
    runner.run(/*commands=*/6'000, /*deep_every=*/1);

    const Coverage& c = runner.coverage();
    EXPECT_GT(c.flagged_in_auction, 20U) << "no flagged order ever came to rest in an auction";
    EXPECT_GT(c.auction_day_expired, 2U)
        << "END_OF_DAY never removed a DAY order placed in an auction";
    EXPECT_GT(c.uncross_fills, 50U) << "no uncross ever traded";
    EXPECT_GT(c.auctions_ended, 10U) << "no uncross ever ended an auction";
    EXPECT_GT(c.day_expired, 10U) << "END_OF_DAY never removed anything";
    EXPECT_GT(c.changes_refused, 10U) << "reduce-only orders refuse increases";
}

TEST_P(CrossImplementation, MatchesTheOracleWithAVolatilityHalt) {
    CrossRunner runner{GetParam(), StreamProfile{.tick_one_in = 15,
                                                 .market_percent = 5,
                                                 .uncross_one_in = 400,
                                                 .halt_bps = 30}};
    runner.run(/*commands=*/6'000, /*deep_every=*/1);

    const Coverage& c = runner.coverage();
    EXPECT_GT(c.halts_tripped, 10U) << "the halt never tripped";
    EXPECT_GT(c.ended_by_tick, 5U) << "no tick ever ended a halt's auction";
    EXPECT_GT(c.uncross_fills, 20U);
    EXPECT_GT(c.trades, 200U);
    EXPECT_GT(c.activations, 20U) << "stops under a halt";
}

TEST_P(CrossImplementation, MatchesTheOracleThroughAContractsExpiry) {
    CoreSymbolSpecification spec = spot_symbol();
    spec.expiry_time = 2'000;
    CrossRunner runner{GetParam(),
                       StreamProfile{.tick_one_in = 15,
                                     .status_one_in = 40,
                                     .auction_percent = 50,
                                     .uncross_one_in = 30,
                                     .halt_bps = 30},
                       SelfTradePrevention::OFF, spec};
    runner.run(/*commands=*/6'000, /*deep_every=*/1);

    EXPECT_GE(runner.oracle().now(), spec.expiry_time) << "the stream never reached the expiry";
    const SymbolStatus last = runner.oracle().status();
    EXPECT_NE(last, SymbolStatus::TRADING) << "an expired contract trades again";
    EXPECT_NE(last, SymbolStatus::AUCTION) << "an expired contract collects orders again";
}

INSTANTIATE_TEST_SUITE_P(Seeds,
                         CrossImplementation,
                         ::testing::Values(1U, 2U, 3U, 5U, 8U, 13U, 21U, 34U));

TEST(CrossImplementationLong, MatchesTheOracleOverAMillionCommands) {
    CrossRunner runner{0xC0FFEEU};
    runner.run(/*commands=*/1'000'000, /*deep_every=*/500);

    require_meaningful_coverage(runner.coverage(), /*scale=*/100);
}

TEST(BookProperty, TheBooksAgreeOnARecordedStreamReplayedAlone) {
    CrossRunner runner{7U, StreamProfile{.own_stp_percent = 30},
                       SelfTradePrevention::CANCEL_RESTING};
    runner.run(/*commands=*/2'000, /*deep_every=*/50);
    ASSERT_EQ(runner.issued().size(), 2'000U);
    EXPECT_FALSE(
        testing::books_diverge(spot_symbol(), SelfTradePrevention::CANCEL_RESTING, runner.issued()))
        << "the property and the runner disagree";
}

TEST(BookProperty, ShrinkingKeepsOnlyWhatTheFailureNeeds) {
    std::vector<OrderCommand> stream;
    for (std::int64_t i = 0; i < 400; ++i) {
        OrderCommand cmd{};
        cmd.command = i % 3 == 0 ? OrderCommandType::CANCEL_ORDER : OrderCommandType::PLACE_ORDER;
        cmd.order_id = 100 + i;
        if (i == 57) {
            cmd.command = OrderCommandType::PLACE_ORDER;
            cmd.order_id = 7;
        }
        if (i == 301) {
            cmd.command = OrderCommandType::CANCEL_ORDER;
            cmd.order_id = 7;
        }
        stream.push_back(cmd);
    }
    int runs = 0;
    const auto fails = [&runs](const std::vector<OrderCommand>& s) {
        ++runs;
        bool placed = false;
        for (const OrderCommand& cmd : s) {
            placed = placed || (cmd.command == OrderCommandType::PLACE_ORDER && cmd.order_id == 7);
            if (placed && cmd.command == OrderCommandType::CANCEL_ORDER && cmd.order_id == 7) {
                return true;
            }
        }
        return false;
    };
    const std::vector<OrderCommand> shrunk = testing::shrink(stream, fails, /*prefix_end=*/302);
    ASSERT_EQ(shrunk.size(), 2U);
    EXPECT_EQ(shrunk[0].command, OrderCommandType::PLACE_ORDER);
    EXPECT_EQ(shrunk[1].command, OrderCommandType::CANCEL_ORDER);
    EXPECT_LT(runs, 200) << "ddmin is about n log n tries, not n squared";
    EXPECT_NE(testing::describe_stream(shrunk).find("PLACE_ORDER"), std::string::npos);
}

} // namespace
} // namespace oeme::core
