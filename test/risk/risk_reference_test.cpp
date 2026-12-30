// SPDX-License-Identifier: Apache-2.0

#include "support/spot_core_fixture.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <map>
#include <optional>
#include <random>
#include <string>
#include <utility>
#include <vector>

namespace oeme::core::testing {
namespace {

constexpr std::int64_t kFirstUser = 500;
constexpr int kUsers = 6;

class RiskReference : public SpotCoreFixture, public ::testing::WithParamInterface<std::uint64_t> {
protected:
    std::map<std::pair<std::int64_t, std::int32_t>, std::int64_t> ledger;
    std::mt19937_64 rng{GetParam()};
    std::int64_t next_id = 1;
    std::int64_t transaction = 1;
    std::int64_t now = 0;
    std::vector<std::pair<std::int64_t, std::int64_t>> placed;
    std::size_t trades = 0;
    std::size_t refused = 0;
    std::size_t short_of_funds = 0;
    std::size_t released_trades = 0;
    std::size_t own_removed = 0;

    std::uint64_t pick(std::uint64_t n) { return rng() % n; }

    CommandResultCode run(OrderCommand& cmd) {
        risk.pre_process(cmd);
        switch (cmd.command) {
        case OrderCommandType::PLACE_ORDER:
        case OrderCommandType::CANCEL_ORDER:
        case OrderCommandType::MOVE_ORDER:
        case OrderCommandType::REDUCE_ORDER:
        case OrderCommandType::CANCEL_ALL_ORDERS:
        case OrderCommandType::TIME_TICK:
        case OrderCommandType::INCREASE_ORDER:
        case OrderCommandType::REPLACE_ORDER:
            book.process(cmd);
            break;
        default:
            break;
        }
        risk.post_process(cmd, pool);
        return cmd.result_code;
    }

    void book_trade(std::int64_t buyer,
                    std::int64_t seller,
                    bool buyer_took,
                    std::int64_t price,
                    std::int64_t size) {
        const std::int64_t value = size * price * spec.quote_scale_k;
        ledger[{buyer, spec.quote_currency}] -=
            value + size * (buyer_took ? spec.taker_fee : spec.maker_fee);
        ledger[{buyer, spec.base_currency}] += size * spec.base_scale_k;
        ledger[{seller, spec.base_currency}] -= size * spec.base_scale_k;
        ledger[{seller, spec.quote_currency}] +=
            value - size * (buyer_took ? spec.maker_fee : spec.taker_fee);
        ++trades;
    }

    void post_trades(const OrderCommand& cmd) {
        std::int64_t taker = cmd.uid;
        OrderAction side = cmd.action;
        for (EventRef ref = cmd.matcher_event; ref != kNoEvent; ref = pool[ref].next) {
            const MatcherTradeEvent& ev = pool[ref];
            if (ev.event_type == MatcherEventType::SELF_TRADE_CANCEL) {
                ++own_removed;
            }
            if (is_stop_activation(ev.event_type)) {
                ++released_trades;
                taker = ev.matched_order_uid;
                side = ev.event_type == MatcherEventType::STOP_ACTIVATED_ASK ? OrderAction::ASK
                                                                             : OrderAction::BID;
            } else if (ev.event_type == MatcherEventType::TRADE) {
                if (side == OrderAction::BID) {
                    book_trade(taker, ev.matched_order_uid, true, ev.price, ev.size);
                } else {
                    book_trade(ev.matched_order_uid, taker, false, ev.price, ev.size);
                }
            }
        }
    }

    std::map<std::pair<std::int64_t, std::int32_t>, std::int64_t> held() const {
        std::map<std::pair<std::int64_t, std::int32_t>, std::int64_t> out;
        for (const Order& order : book.ask_orders()) {
            out[{order.uid, spec.base_currency}] += order.remaining() * spec.base_scale_k;
        }
        for (const Order& order : book.bid_orders()) {
            out[{order.uid, spec.quote_currency}] +=
                order.remaining() * (order.reserve_bid_price * spec.quote_scale_k + spec.taker_fee);
        }
        for (const StopOrder& stop : book.stop_orders()) {
            if (stop.action == OrderAction::ASK) {
                out[{stop.uid, spec.base_currency}] += stop.size * spec.base_scale_k;
            } else {
                out[{stop.uid, spec.quote_currency}] +=
                    stop.size * (stop.reserve_bid_price * spec.quote_scale_k + spec.taker_fee);
            }
        }
        return out;
    }

    void expect_ledger(const std::string& where) {
        const auto holds = held();
        for (std::int64_t uid = kFirstUser; uid < kFirstUser + kUsers; ++uid) {
            for (const std::int32_t currency : {spec.base_currency, spec.quote_currency}) {
                const auto at = holds.find({uid, currency});
                const std::int64_t locked = at == holds.end() ? 0 : at->second;
                const std::int64_t expected = ledger[{uid, currency}];
                ASSERT_EQ(balance(uid, currency) + locked, expected)
                    << where << ": uid " << uid << " currency " << currency << " (balance "
                    << balance(uid, currency) << ", held " << locked << ")";
            }
        }
    }

    void expect_open_orders(const std::string& where) {
        std::map<std::int64_t, std::int64_t> open;
        for (const Order& order : book.ask_orders()) {
            ++open[order.uid];
        }
        for (const Order& order : book.bid_orders()) {
            ++open[order.uid];
        }
        for (const StopOrder& stop : book.stop_orders()) {
            ++open[stop.uid];
        }
        for (std::int64_t uid = kFirstUser; uid < kFirstUser + kUsers; ++uid) {
            const UserProfile* profile = users.find(uid);
            ASSERT_NE(profile, nullptr);
            ASSERT_EQ(profile->open_orders(), open[uid]) << where << ": uid " << uid;
        }
    }

    OrderCommand random_command() {
        OrderCommand cmd{};
        cmd.symbol = kSpotSymbol;
        cmd.uid = kFirstUser + static_cast<std::int64_t>(pick(kUsers));
        cmd.timestamp = ++now;
        const std::uint64_t roll = pick(100);
        const auto live = [&]() -> std::pair<std::int64_t, std::int64_t> {
            auto chosen = placed.empty() ? std::pair<std::int64_t, std::int64_t>{1, cmd.uid}
                                         : placed[pick(placed.size())];
            if (pick(10) == 0) {
                chosen.second = kFirstUser + (chosen.second - kFirstUser + 1) % kUsers;
            }
            return chosen;
        };
        if (roll < 3) {
            cmd.command = OrderCommandType::BALANCE_ADJUSTMENT;
            cmd.symbol = pick(2) == 0 ? spec.base_currency : spec.quote_currency;
            cmd.price = static_cast<std::int64_t>(pick(200'000)) - 50'000;
            cmd.order_id = transaction++;
            cmd.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::ADJUSTMENT));
        } else if (roll < 55) {
            cmd.command = OrderCommandType::PLACE_ORDER;
            cmd.order_id = next_id++;
            cmd.action = pick(2) == 0 ? OrderAction::ASK : OrderAction::BID;
            const std::int64_t price = 980 + static_cast<std::int64_t>(pick(40));
            cmd.price = price;
            cmd.size = 1 + static_cast<std::int64_t>(pick(20));
            cmd.reserve_bid_price =
                cmd.action == OrderAction::BID ? price + static_cast<std::int64_t>(pick(15)) : 0;
            const std::uint64_t type = pick(20);
            cmd.order_type = type < 12   ? OrderType::GTC
                             : type < 15 ? OrderType::IOC
                             : type < 16 ? OrderType::FOK
                                         : OrderType::GTC;
            if (type == 16) {
                cmd.order_type = OrderType::FOK_BUDGET;
                cmd.price = cmd.size * price + static_cast<std::int64_t>(pick(200)) - 100;
                cmd.reserve_bid_price = cmd.action == OrderAction::BID ? cmd.price : 0;
            } else if (type >= 17) {
                cmd.order_type = type == 17 ? OrderType::STOP_MARKET : OrderType::STOP_LIMIT;
                cmd.stop_price = price + static_cast<std::int64_t>(pick(21)) - 10;
            } else if (cmd.order_type == OrderType::GTC && pick(6) == 0) {
                cmd.display_size = 1 + static_cast<std::int64_t>(pick(5));
            }
            if (cmd.order_type == OrderType::GTC && pick(5) == 0) {
                cmd.expire_time = now + static_cast<std::int64_t>(pick(60));
            }
            if (pick(4) == 0) {
                cmd.stp = *from_code<SelfTradePrevention>(static_cast<std::int8_t>(pick(5)));
            }
            placed.emplace_back(cmd.order_id, cmd.uid);
        } else if (roll < 68) {
            const auto [id, uid] = live();
            cmd.command = OrderCommandType::CANCEL_ORDER;
            cmd.order_id = id;
            cmd.uid = uid;
        } else if (roll < 80) {
            const auto [id, uid] = live();
            cmd.command = OrderCommandType::MOVE_ORDER;
            cmd.order_id = id;
            cmd.uid = uid;
            cmd.price = 980 + static_cast<std::int64_t>(pick(40));
        } else if (roll < 86) {
            const auto [id, uid] = live();
            cmd.command = OrderCommandType::REDUCE_ORDER;
            cmd.order_id = id;
            cmd.uid = uid;
            cmd.size = 1 + static_cast<std::int64_t>(pick(8));
        } else if (roll < 94) {
            const auto [id, uid] = live();
            const std::optional<Order> order = book.find_order(id);
            cmd.command =
                pick(2) == 0 ? OrderCommandType::INCREASE_ORDER : OrderCommandType::REPLACE_ORDER;
            cmd.order_id = id;
            cmd.uid = uid;
            cmd.action = order.has_value() ? order->action : OrderAction::BID;
            cmd.reserve_bid_price = order.has_value() ? order->reserve_bid_price : 1'000;
            if (cmd.command == OrderCommandType::INCREASE_ORDER) {
                cmd.size = 1 + static_cast<std::int64_t>(pick(6));
            } else {
                cmd.size = static_cast<std::int64_t>(pick(13)) - 6;
                cmd.price = order.has_value() && pick(3) == 0
                                ? order->price
                                : 980 + static_cast<std::int64_t>(pick(40));
            }
        } else if (roll < 96) {
            cmd.command = OrderCommandType::CANCEL_ALL_ORDERS;
        } else {
            cmd.command = OrderCommandType::TIME_TICK;
            cmd.timestamp = now;
        }
        return cmd;
    }
};

TEST_P(RiskReference, EveryUserHoldsWhatTheirTradesAndOrdersSay) {
    for (std::int64_t uid = kFirstUser; uid < kFirstUser + kUsers; ++uid) {
        ASSERT_EQ(add_user(uid), CommandResultCode::SUCCESS);
        ASSERT_EQ(deposit(uid, spec.quote_currency, 1'000'000, transaction),
                  CommandResultCode::SUCCESS);
        ledger[{uid, spec.quote_currency}] += 1'000'000;
        ++transaction;
        ASSERT_EQ(deposit(uid, spec.base_currency, 10'000, transaction),
                  CommandResultCode::SUCCESS);
        ledger[{uid, spec.base_currency}] += 10'000;
        ++transaction;
    }
    for (int i = 0; i < 6'000; ++i) {
        OrderCommand cmd = random_command();
        const OrderCommandType type = cmd.command;
        const std::int64_t amount = cmd.price;
        const std::int32_t currency = cmd.symbol;
        const CommandResultCode code = run(cmd);
        if (type == OrderCommandType::BALANCE_ADJUSTMENT && code == CommandResultCode::SUCCESS) {
            ledger[{cmd.uid, currency}] += amount;
        }
        if (code != CommandResultCode::SUCCESS) {
            ++refused;
        }
        if (code == CommandResultCode::RISK_NSF) {
            ++short_of_funds;
        }
        post_trades(cmd);
        pool.release_chain(cmd.matcher_event);
        ASSERT_NO_FATAL_FAILURE(expect_ledger("command " + std::to_string(i) + " ("
                                              + std::string{name(type)} + " id "
                                              + std::to_string(cmd.order_id) + ")"));
        ASSERT_NO_FATAL_FAILURE(expect_open_orders("command " + std::to_string(i) + " ("
                                                   + std::string{name(type)} + " id "
                                                   + std::to_string(cmd.order_id) + ")"));
    }
    EXPECT_GT(trades, 1'000U) << "a reference that saw few trades checks little";
    EXPECT_GT(refused, 100U) << "nothing was ever refused";
    EXPECT_GT(short_of_funds, 2U) << "no order was ever refused for funds";
    EXPECT_GT(released_trades, 10U) << "no stop was ever released";
    EXPECT_GT(own_removed, 3U) << "no resting order was ever removed by its own user's taker";
    expect_balance_identity();
}

INSTANTIATE_TEST_SUITE_P(Seeds, RiskReference, ::testing::Values(1U, 2U, 3U, 4U, 5U, 6U));

} // namespace
} // namespace oeme::core::testing
