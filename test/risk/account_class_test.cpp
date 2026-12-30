// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/engine/exchange_core.hpp"
#include "oeme/core/pipeline/pipelined_exchange_core.hpp"
#include "oeme/core/persistence/snapshot.hpp"
#include "oeme/core/persistence/storage.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <random>
#include <string>

namespace oeme::core {
namespace {

using C = CommandResultCode;

constexpr std::int32_t kSpot = 241;
constexpr std::int32_t kFutures = 301;
constexpr std::int32_t kBase = 11;
constexpr std::int32_t kUsd = 15;
constexpr std::int64_t kAlice = 1;
constexpr std::int64_t kBob = 2;
constexpr std::int64_t kCarol = 3;

CoreSymbolSpecification spot_symbol(std::uint8_t group) {
    CoreSymbolSpecification spec{.base_scale_k = 1,
                                 .quote_scale_k = 1,
                                 .taker_fee = 2,
                                 .maker_fee = 1,
                                 .symbol_id = kSpot,
                                 .base_currency = kBase,
                                 .quote_currency = kUsd,
                                 .type = SymbolType::CURRENCY_EXCHANGE_PAIR};
    spec.group = group;
    return spec;
}

CoreSymbolSpecification futures_symbol(std::uint8_t group) {
    CoreSymbolSpecification spec{.base_scale_k = 1,
                                 .quote_scale_k = 1,
                                 .taker_fee = 3,
                                 .maker_fee = 1,
                                 .margin_buy = 100,
                                 .margin_sell = 100,
                                 .symbol_id = kFutures,
                                 .base_currency = kBase,
                                 .quote_currency = kUsd,
                                 .type = SymbolType::FUTURES_CONTRACT,
                                 .maintenance_margin_bps = 5'000};
    spec.group = group;
    return spec;
}

ExchangeCoreConfig config() {
    ExchangeCoreConfig out;
    out.risk.margin_trading_enabled = true;
    out.matching.send_l2_for_every_command = true;
    return out;
}

class AccountClass : public ::testing::Test {
protected:
    ExchangeCore core{config()};
    std::int64_t transaction = 0;

    void SetUp() override {
        ASSERT_EQ(core.add_symbol(spot_symbol(5)), C::SUCCESS);
        ASSERT_EQ(core.add_symbol(futures_symbol(9)), C::SUCCESS);
        for (const std::int64_t uid : {kAlice, kBob, kCarol}) {
            ASSERT_EQ(service(command(OrderCommandType::ADD_USER, uid)), C::SUCCESS);
            ASSERT_EQ(deposit(uid, kUsd, 10'000'000), C::SUCCESS);
            ASSERT_EQ(deposit(uid, kBase, 100'000), C::SUCCESS);
        }
    }

    static OrderCommand command(OrderCommandType type, std::int64_t uid) {
        OrderCommand cmd{};
        cmd.command = type;
        cmd.uid = uid;
        return cmd;
    }

    C service(OrderCommand cmd) {
        core.process_service(cmd);
        EXPECT_TRUE(core.validate_internal_state());
        return cmd.result_code;
    }

    C client(OrderCommand cmd) {
        core.process_client(cmd);
        EXPECT_TRUE(core.validate_internal_state());
        return cmd.result_code;
    }

    C deposit(std::int64_t uid, std::int32_t currency, std::int64_t amount) {
        OrderCommand cmd = command(OrderCommandType::BALANCE_ADJUSTMENT, uid);
        cmd.symbol = currency;
        cmd.price = amount;
        cmd.order_id = ++transaction;
        cmd.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::ADJUSTMENT));
        return service(cmd);
    }

    C set_class(std::int64_t uid, std::int64_t account_class) {
        OrderCommand cmd = command(OrderCommandType::SET_ACCOUNT_CLASS, uid);
        cmd.size = account_class;
        return service(cmd);
    }

    C set_rules(std::int32_t account_class,
                std::uint64_t groups,
                std::int64_t max_open_orders,
                std::int64_t max_position,
                AccountMode mode = AccountMode::TRADE) {
        OrderCommand cmd = command(OrderCommandType::SET_ACCOUNT_CLASS_RULES, 0);
        cmd.symbol = account_class;
        cmd.order_id = static_cast<std::int64_t>(groups);
        cmd.size = max_open_orders;
        cmd.price = max_position;
        cmd.reserve_bid_price = to_code(mode);
        return service(cmd);
    }

    C place(std::int32_t symbol,
            std::int64_t id,
            std::int64_t uid,
            OrderAction action,
            std::int64_t price,
            std::int64_t size,
            OrderType type = OrderType::GTC) {
        OrderCommand cmd = command(OrderCommandType::PLACE_ORDER, uid);
        cmd.symbol = symbol;
        cmd.order_id = id;
        cmd.action = action;
        cmd.price = price;
        cmd.size = size;
        cmd.order_type = type;
        cmd.reserve_bid_price = action == OrderAction::BID ? price : 0;
        return client(cmd);
    }

    C on_order(OrderCommandType type,
               std::int32_t symbol,
               std::int64_t id,
               std::int64_t uid,
               std::int64_t value = 0) {
        OrderCommand cmd = command(type, uid);
        cmd.symbol = symbol;
        cmd.order_id = id;
        if (type == OrderCommandType::MOVE_ORDER) {
            cmd.price = value;
        } else {
            cmd.size = value;
        }
        return client(cmd);
    }

    C increase(std::int32_t symbol,
               std::int64_t id,
               std::int64_t uid,
               OrderAction action,
               std::int64_t price,
               std::int64_t size) {
        OrderCommand cmd = command(OrderCommandType::INCREASE_ORDER, uid);
        cmd.symbol = symbol;
        cmd.order_id = id;
        cmd.action = action;
        cmd.size = size;
        cmd.reserve_bid_price = action == OrderAction::BID ? price : 0;
        return client(cmd);
    }

    C replace(std::int32_t symbol,
              std::int64_t id,
              std::int64_t uid,
              OrderAction action,
              std::int64_t price,
              std::int64_t change) {
        OrderCommand cmd = command(OrderCommandType::REPLACE_ORDER, uid);
        cmd.symbol = symbol;
        cmd.order_id = id;
        cmd.action = action;
        cmd.price = price;
        cmd.size = change;
        return client(cmd);
    }

    [[nodiscard]] std::optional<Order> spot_order(std::int64_t id) const {
        const OrderBook* book = core.matching().book(kSpot);
        for (const auto& side : {book->ask_orders(), book->bid_orders()}) {
            for (const Order& order : side) {
                if (order.order_id == id) {
                    return order;
                }
            }
        }
        return std::nullopt;
    }

    [[nodiscard]] std::int64_t open_orders(std::int64_t uid) const {
        return core.users().find(uid)->open_orders();
    }

    [[nodiscard]] std::map<std::int64_t, std::int64_t> booked() const {
        std::map<std::int64_t, std::int64_t> out;
        for (const std::int32_t symbol : {kSpot, kFutures}) {
            const OrderBook* book = core.matching().book(symbol);
            for (const Order& order : book->ask_orders()) {
                ++out[order.uid];
            }
            for (const Order& order : book->bid_orders()) {
                ++out[order.uid];
            }
            for (const StopOrder& stop : book->stop_orders()) {
                ++out[stop.uid];
            }
        }
        return out;
    }

    void expect_counts(const std::string& where) {
        std::map<std::int64_t, std::int64_t> held = booked();
        for (const std::int64_t uid : {kAlice, kBob, kCarol}) {
            ASSERT_EQ(open_orders(uid), held[uid]) << where << ": uid " << uid;
        }
    }
};

TEST_F(AccountClass, EveryUserStartsInClassZeroWhichHasNoRules) {
    EXPECT_EQ(core.users().find(kAlice)->account_class(), 0);
    EXPECT_EQ(core.risk().account_class_rules(0), RiskEngine::AccountClassRules{});
    EXPECT_EQ(core.risk().account_class_rules(255), RiskEngine::AccountClassRules{});
    EXPECT_EQ(set_rules(0, 0, 1, 1), C::RISK_INVALID_ACCOUNT_CLASS) << "class 0's rules are fixed";
    for (int i = 0; i < 20; ++i) {
        ASSERT_EQ(place(kSpot, 100 + i, kAlice, OrderAction::BID, 900, 1), C::SUCCESS);
    }
    EXPECT_EQ(open_orders(kAlice), 20);
}

TEST_F(AccountClass, TheCommandsAreChecked) {
    EXPECT_EQ(set_class(99, 1), C::AUTH_INVALID_USER);
    EXPECT_EQ(set_class(kAlice, -1), C::RISK_INVALID_ACCOUNT_CLASS);
    EXPECT_EQ(set_class(kAlice, 256), C::RISK_INVALID_ACCOUNT_CLASS);
    EXPECT_EQ(set_class(kAlice, 255), C::SUCCESS);
    EXPECT_EQ(core.users().find(kAlice)->account_class(), 255);

    EXPECT_EQ(set_rules(256, ~0ULL, 0, 0), C::RISK_INVALID_ACCOUNT_CLASS);
    EXPECT_EQ(set_rules(-1, ~0ULL, 0, 0), C::RISK_INVALID_ACCOUNT_CLASS);
    EXPECT_EQ(set_rules(3, ~0ULL, -1, 0), C::RISK_INVALID_ACCOUNT_CLASS);
    EXPECT_EQ(set_rules(3, ~0ULL, 0, -1), C::RISK_INVALID_ACCOUNT_CLASS);
    OrderCommand bad_mode = command(OrderCommandType::SET_ACCOUNT_CLASS_RULES, 0);
    bad_mode.symbol = 3;
    bad_mode.reserve_bid_price = 3;
    EXPECT_EQ(service(bad_mode), C::RISK_INVALID_ACCOUNT_CLASS);
    EXPECT_EQ(core.risk().account_class_rules(3), RiskEngine::AccountClassRules{})
        << "nothing refused was kept";

    ASSERT_EQ(set_rules(3, 0x21, 7, 40, AccountMode::CLOSE_ONLY), C::SUCCESS);
    EXPECT_EQ(core.risk().account_class_rules(3),
              (RiskEngine::AccountClassRules{.groups = 0x21,
                                             .max_open_orders = 7,
                                             .max_position = 40,
                                             .mode = AccountMode::CLOSE_ONLY}));

    OrderCommand from_client = command(OrderCommandType::SET_ACCOUNT_CLASS, kAlice);
    core.process_client(from_client);
    EXPECT_NE(from_client.result_code, C::SUCCESS);
    EXPECT_EQ(core.users().find(kAlice)->account_class(), 255);
}

TEST_F(AccountClass, AUserAddsOnlyInTheGroupsOfItsClass) {
    ASSERT_EQ(set_rules(1, ~(std::uint64_t{1} << 5), 0, 0), C::SUCCESS);
    ASSERT_EQ(place(kSpot, 1, kAlice, OrderAction::BID, 900, 1), C::SUCCESS);
    ASSERT_EQ(set_class(kAlice, 1), C::SUCCESS);
    EXPECT_EQ(place(kSpot, 2, kAlice, OrderAction::BID, 900, 1), C::RISK_SYMBOL_NOT_PERMITTED);
    EXPECT_EQ(increase(kSpot, 1, kAlice, OrderAction::BID, 900, 1), C::RISK_SYMBOL_NOT_PERMITTED);
    EXPECT_EQ(place(kFutures, 3, kAlice, OrderAction::BID, 900, 1), C::SUCCESS)
        << "group 9 is allowed";
    EXPECT_EQ(on_order(OrderCommandType::MOVE_ORDER, kSpot, 1, kAlice, 899), C::SUCCESS)
        << "a move adds nothing";
    EXPECT_EQ(on_order(OrderCommandType::CANCEL_ORDER, kSpot, 1, kAlice), C::SUCCESS);
    EXPECT_EQ(place(kSpot, 4, kBob, OrderAction::BID, 900, 1), C::SUCCESS) << "Bob is in class 0";
    ASSERT_NO_FATAL_FAILURE(expect_counts("end"));
}

TEST_F(AccountClass, CancelOnlyRefusesWhatAddsOrMovesAndNothingElse) {
    ASSERT_EQ(place(kSpot, 1, kAlice, OrderAction::BID, 900, 5), C::SUCCESS);
    ASSERT_EQ(set_rules(2, ~0ULL, 0, 0, AccountMode::CANCEL_ONLY), C::SUCCESS);
    ASSERT_EQ(set_class(kAlice, 2), C::SUCCESS);
    EXPECT_EQ(place(kSpot, 2, kAlice, OrderAction::ASK, 1'100, 1), C::RISK_ACCOUNT_CANCEL_ONLY);
    EXPECT_EQ(place(kFutures, 3, kAlice, OrderAction::BID, 900, 1), C::RISK_ACCOUNT_CANCEL_ONLY);
    EXPECT_EQ(increase(kSpot, 1, kAlice, OrderAction::BID, 900, 1), C::RISK_ACCOUNT_CANCEL_ONLY);
    EXPECT_EQ(on_order(OrderCommandType::MOVE_ORDER, kSpot, 1, kAlice, 895),
              C::RISK_ACCOUNT_CANCEL_ONLY);
    EXPECT_EQ(replace(kSpot, 1, kAlice, OrderAction::BID, 895, 0), C::RISK_ACCOUNT_CANCEL_ONLY);
    EXPECT_EQ(replace(kSpot, 1, kAlice, OrderAction::BID, 895, -1), C::RISK_ACCOUNT_CANCEL_ONLY);
    EXPECT_EQ(replace(kSpot, 1, kAlice, OrderAction::BID, 900, 1), C::RISK_ACCOUNT_CANCEL_ONLY);
    ASSERT_TRUE(spot_order(1).has_value());
    EXPECT_EQ(spot_order(1)->price, 900) << "nothing moved it";
    EXPECT_EQ(spot_order(1)->size, 5);
    EXPECT_EQ(replace(kSpot, 1, kAlice, OrderAction::BID, 900, -1), C::SUCCESS)
        << "a reduce in place";
    EXPECT_EQ(on_order(OrderCommandType::REDUCE_ORDER, kSpot, 1, kAlice, 2), C::SUCCESS);
    ASSERT_TRUE(spot_order(1).has_value());
    EXPECT_EQ(spot_order(1)->price, 900);
    EXPECT_EQ(spot_order(1)->size, 2);
    EXPECT_EQ(on_order(OrderCommandType::CANCEL_ORDER, kSpot, 1, kAlice), C::SUCCESS);
    EXPECT_EQ(open_orders(kAlice), 0);
    ASSERT_EQ(set_class(kAlice, 0), C::SUCCESS);
    EXPECT_EQ(place(kSpot, 4, kAlice, OrderAction::ASK, 1'100, 1), C::SUCCESS) << "back in class 0";
}

TEST_F(AccountClass, ASuspendedUserMayTakeAwayButNotMove) {
    constexpr std::int64_t kDave = 4;
    ASSERT_EQ(service(command(OrderCommandType::ADD_USER, kDave)), C::SUCCESS);
    ASSERT_EQ(deposit(kDave, kBase, 3), C::SUCCESS);
    ASSERT_EQ(place(kSpot, 1, kDave, OrderAction::ASK, 1'100, 3), C::SUCCESS) << "all it has, held";
    ASSERT_EQ(service(command(OrderCommandType::SUSPEND_USER, kDave)), C::SUCCESS);
    EXPECT_EQ(on_order(OrderCommandType::MOVE_ORDER, kSpot, 1, kDave, 1'090),
              C::USER_MGMT_USER_SUSPENDED);
    EXPECT_EQ(replace(kSpot, 1, kDave, OrderAction::ASK, 1'090, -1), C::USER_MGMT_USER_SUSPENDED);
    EXPECT_EQ(replace(kSpot, 1, kDave, OrderAction::ASK, 1'100, 1), C::USER_MGMT_USER_SUSPENDED);
    EXPECT_EQ(increase(kSpot, 1, kDave, OrderAction::ASK, 1'100, 1), C::USER_MGMT_USER_SUSPENDED);
    ASSERT_TRUE(spot_order(1).has_value());
    EXPECT_EQ(spot_order(1)->price, 1'100);
    EXPECT_EQ(replace(kSpot, 1, kDave, OrderAction::ASK, 1'100, -1), C::SUCCESS)
        << "a reduce in place";
    ASSERT_TRUE(spot_order(1).has_value());
    EXPECT_EQ(spot_order(1)->size, 2);
    EXPECT_EQ(on_order(OrderCommandType::REDUCE_ORDER, kSpot, 1, kDave, 1), C::SUCCESS);
    EXPECT_EQ(on_order(OrderCommandType::CANCEL_ORDER, kSpot, 1, kDave), C::SUCCESS);
    EXPECT_FALSE(spot_order(1).has_value());
}

TEST_F(AccountClass, AClassLimitsOpenOrdersAndAnOrdersEndGivesTheRoomBack) {
    ASSERT_EQ(set_rules(3, ~0ULL, 2, 0), C::SUCCESS);
    ASSERT_EQ(set_class(kAlice, 3), C::SUCCESS);
    ASSERT_EQ(place(kSpot, 1, kAlice, OrderAction::ASK, 1'000, 1), C::SUCCESS);
    ASSERT_EQ(place(kSpot, 2, kAlice, OrderAction::ASK, 1'010, 1), C::SUCCESS);
    EXPECT_EQ(place(kSpot, 3, kAlice, OrderAction::ASK, 1'020, 1), C::RISK_TOO_MANY_OPEN_ORDERS);
    EXPECT_EQ(place(kSpot, 4, kAlice, OrderAction::BID, 900, 1, OrderType::IOC),
              C::RISK_TOO_MANY_OPEN_ORDERS)
        << "an order counts while it is placed, IOC or not";
    EXPECT_EQ(increase(kSpot, 1, kAlice, OrderAction::ASK, 1'000, 3), C::SUCCESS)
        << "more to one is not one more";

    ASSERT_EQ(place(kSpot, 10, kBob, OrderAction::BID, 1'000, 4), C::SUCCESS);
    EXPECT_EQ(open_orders(kAlice), 1);
    EXPECT_EQ(open_orders(kBob), 0) << "his bid was filled whole";
    EXPECT_EQ(place(kSpot, 5, kAlice, OrderAction::ASK, 1'030, 1), C::SUCCESS);
    EXPECT_EQ(place(kSpot, 6, kAlice, OrderAction::ASK, 1'040, 1), C::RISK_TOO_MANY_OPEN_ORDERS);
    ASSERT_EQ(on_order(OrderCommandType::CANCEL_ORDER, kSpot, 2, kAlice), C::SUCCESS);
    EXPECT_EQ(place(kSpot, 6, kAlice, OrderAction::ASK, 1'040, 1), C::SUCCESS);
    ASSERT_NO_FATAL_FAILURE(expect_counts("end"));
}

TEST_F(AccountClass, AFuturesPositionIsLimitedOnEachSideWithEveryOpenOrderFilled) {
    ASSERT_EQ(set_rules(4, ~0ULL, 0, 5), C::SUCCESS);
    ASSERT_EQ(set_class(kAlice, 4), C::SUCCESS);
    ASSERT_EQ(place(kFutures, 1, kBob, OrderAction::ASK, 1'000, 3), C::SUCCESS);
    ASSERT_EQ(place(kFutures, 2, kAlice, OrderAction::BID, 1'000, 3), C::SUCCESS);
    ASSERT_EQ(place(kFutures, 3, kAlice, OrderAction::BID, 900, 1), C::SUCCESS)
        << "4 with it filled";
    EXPECT_EQ(place(kFutures, 4, kAlice, OrderAction::BID, 900, 2), C::RISK_POSITION_LIMIT) << "6";
    EXPECT_EQ(place(kFutures, 4, kAlice, OrderAction::BID, 900, 1), C::SUCCESS) << "5";
    EXPECT_EQ(increase(kFutures, 3, kAlice, OrderAction::BID, 900, 1), C::RISK_POSITION_LIMIT);
    EXPECT_EQ(place(kFutures, 5, kAlice, OrderAction::ASK, 1'100, 9), C::RISK_POSITION_LIMIT)
        << "short 6";
    EXPECT_EQ(place(kFutures, 5, kAlice, OrderAction::ASK, 1'100, 8), C::SUCCESS) << "short 5";
    EXPECT_EQ(place(kSpot, 6, kAlice, OrderAction::BID, 900, 50), C::SUCCESS);
    ASSERT_NO_FATAL_FAILURE(expect_counts("end"));
}

TEST_F(AccountClass, AnIncreasePastSixtyFourBitsIsPastTheLimit) {
    ASSERT_EQ(set_rules(4, ~0ULL, 0, 5), C::SUCCESS);
    ASSERT_EQ(set_class(kAlice, 4), C::SUCCESS);
    ASSERT_EQ(place(kFutures, 1, kAlice, OrderAction::BID, 900, 1), C::SUCCESS);
    const std::int64_t most = std::numeric_limits<std::int64_t>::max();
    EXPECT_EQ(increase(kFutures, 1, kAlice, OrderAction::BID, 900, most), C::RISK_POSITION_LIMIT);
    ASSERT_EQ(set_rules(5, ~0ULL, 0, 0, AccountMode::CLOSE_ONLY), C::SUCCESS);
    ASSERT_EQ(set_class(kAlice, 5), C::SUCCESS);
    EXPECT_EQ(increase(kFutures, 1, kAlice, OrderAction::BID, 900, most),
              C::RISK_ACCOUNT_CLOSE_ONLY);
    ASSERT_NO_FATAL_FAILURE(expect_counts("end"));
}

TEST_F(AccountClass, CloseOnlyLetsAPositionGoTowardsZeroAndNoFurther) {
    ASSERT_EQ(place(kFutures, 1, kBob, OrderAction::ASK, 1'000, 3), C::SUCCESS);
    ASSERT_EQ(place(kFutures, 2, kAlice, OrderAction::BID, 1'000, 3), C::SUCCESS);
    ASSERT_EQ(set_rules(5, ~0ULL, 0, 0, AccountMode::CLOSE_ONLY), C::SUCCESS);
    ASSERT_EQ(set_class(kAlice, 5), C::SUCCESS);
    EXPECT_EQ(place(kFutures, 3, kAlice, OrderAction::BID, 900, 1), C::RISK_ACCOUNT_CLOSE_ONLY);
    EXPECT_EQ(place(kFutures, 3, kAlice, OrderAction::ASK, 1'100, 4), C::RISK_ACCOUNT_CLOSE_ONLY)
        << "short 1";
    EXPECT_EQ(place(kFutures, 3, kAlice, OrderAction::ASK, 1'100, 2), C::SUCCESS);
    EXPECT_EQ(place(kFutures, 4, kAlice, OrderAction::ASK, 1'100, 2), C::RISK_ACCOUNT_CLOSE_ONLY)
        << "with the 2 resting, 4 to sell against 3 held";
    EXPECT_EQ(place(kFutures, 4, kAlice, OrderAction::ASK, 1'100, 1), C::SUCCESS);
    EXPECT_EQ(place(kSpot, 5, kAlice, OrderAction::ASK, 1'100, 1), C::RISK_ACCOUNT_CLOSE_ONLY)
        << "a spot order has nothing to close";
    ASSERT_NO_FATAL_FAILURE(expect_counts("end"));
}

TEST_F(AccountClass, TheCountIsWhatTheBooksHoldOnEveryPath) {
    std::mt19937_64 rng{132};
    const auto pick = [&rng](std::uint64_t n) { return rng() % n; };
    std::int64_t next_id = 1;
    std::size_t liquidations = 0;
    for (int i = 0; i < 4'000; ++i) {
        const std::int64_t uid = 1 + static_cast<std::int64_t>(pick(3));
        const std::int32_t symbol = pick(2) == 0 ? kSpot : kFutures;
        const std::uint64_t roll = pick(100);
        OrderCommand cmd = command(OrderCommandType::PLACE_ORDER, uid);
        cmd.symbol = symbol;
        if (roll < 50) {
            cmd.order_id = next_id++;
            cmd.action = pick(2) == 0 ? OrderAction::ASK : OrderAction::BID;
            cmd.price = 990 + static_cast<std::int64_t>(pick(20));
            cmd.size = 1 + static_cast<std::int64_t>(pick(5));
            cmd.reserve_bid_price = cmd.action == OrderAction::BID ? cmd.price + 5 : 0;
            const std::uint64_t type = pick(10);
            cmd.order_type = type < 7 ? OrderType::GTC : type < 9 ? OrderType::IOC : OrderType::FOK;
            if (pick(4) == 0) {
                cmd.stp = SelfTradePrevention::CANCEL_RESTING;
            }
            client(cmd);
        } else if (roll < 95) {
            const std::int64_t id =
                1 + static_cast<std::int64_t>(pick(static_cast<std::uint64_t>(next_id)));
            const OrderCommandType type = roll < 75   ? OrderCommandType::CANCEL_ORDER
                                          : roll < 85 ? OrderCommandType::MOVE_ORDER
                                                      : OrderCommandType::REDUCE_ORDER;
            on_order(type, symbol, id, uid,
                     type == OrderCommandType::MOVE_ORDER
                         ? 990 + static_cast<std::int64_t>(pick(20))
                         : 1 + static_cast<std::int64_t>(pick(3)));
        } else if (roll < 97) {
            OrderCommand mark = command(OrderCommandType::SET_MARK_PRICE, 0);
            mark.symbol = kFutures;
            mark.price = 400 + static_cast<std::int64_t>(pick(1'200));
            service(mark);
        } else {
            OrderCommand liquidate = command(OrderCommandType::LIQUIDATE, uid);
            liquidate.symbol = kFutures;
            liquidations += service(liquidate) == C::SUCCESS ? 1U : 0U;
        }
        ASSERT_NO_FATAL_FAILURE(expect_counts("command " + std::to_string(i)));
    }
    EXPECT_GT(next_id, 1'500);
    static_cast<void>(liquidations);
}

TEST_F(AccountClass, ALiquidationTakesTheUsersOrdersOffItsCountAndItsOwnOrderNeverOnIt) {
    constexpr std::int64_t kDave = 4;
    ASSERT_EQ(service(command(OrderCommandType::ADD_USER, kDave)), C::SUCCESS);
    ASSERT_EQ(deposit(kDave, kUsd, 700), C::SUCCESS);
    ASSERT_EQ(place(kFutures, 1, kBob, OrderAction::ASK, 1'000, 5), C::SUCCESS);
    ASSERT_EQ(place(kFutures, 2, kDave, OrderAction::BID, 1'000, 5), C::SUCCESS);
    ASSERT_EQ(place(kFutures, 3, kDave, OrderAction::BID, 900, 1), C::SUCCESS);
    ASSERT_EQ(place(kFutures, 4, kCarol, OrderAction::BID, 500, 5), C::SUCCESS);
    ASSERT_EQ(open_orders(kDave), 1);

    OrderCommand mark = command(OrderCommandType::SET_MARK_PRICE, 0);
    mark.symbol = kFutures;
    mark.price = 600;
    ASSERT_EQ(service(mark), C::SUCCESS);
    OrderCommand liquidate = command(OrderCommandType::LIQUIDATE, kDave);
    liquidate.symbol = kFutures;
    ASSERT_EQ(service(liquidate), C::SUCCESS);

    EXPECT_EQ(core.users().find(kDave)->position(kFutures), nullptr) << "closed";
    EXPECT_EQ(open_orders(kDave), 0) << "its bid was cleared; the closing order was never counted";
    EXPECT_EQ(open_orders(kCarol), 0) << "her bid was filled whole";
    std::map<std::int64_t, std::int64_t> held = booked();
    EXPECT_EQ(held[kDave], 0);
    EXPECT_EQ(held[kCarol], 0);
}

TEST_F(AccountClass, TheRulesAndTheCountsAreInTheStateAndComeBackFromASnapshot) {
    ASSERT_EQ(set_rules(7, 0x2FF, 11, 13, AccountMode::CLOSE_ONLY), C::SUCCESS);
    ASSERT_EQ(set_class(kBob, 7), C::SUCCESS);
    ASSERT_EQ(place(kSpot, 1, kAlice, OrderAction::BID, 900, 1), C::SUCCESS);
    const StateHash before = core.risk().state_hash();

    BytesWriter out;
    core.risk().write_snapshot(out);
    ExchangeCore other{config()};
    BytesReader in{out.bytes()};
    ASSERT_TRUE(other.risk().read_snapshot(in));
    EXPECT_EQ(other.risk().state_hash(), before);
    EXPECT_EQ(other.risk().account_class_rules(7), core.risk().account_class_rules(7));
    EXPECT_EQ(other.users().find(kBob)->account_class(), 7);
    EXPECT_EQ(other.users().find(kAlice)->open_orders(), 1);

    ASSERT_EQ(set_rules(7, 0x2FF, 12, 13, AccountMode::CLOSE_ONLY), C::SUCCESS);
    EXPECT_NE(core.risk().state_hash(), before) << "a class's rules are state";
}

TEST(AccountClassUnchecked, WithoutRiskProcessingACancelOnlyClassMayMove) {
    ExchangeCoreConfig unchecked = config();
    unchecked.risk.risk_processing_enabled = false;
    ExchangeCore core{unchecked};
    ASSERT_EQ(core.add_symbol(spot_symbol(5)), C::SUCCESS);
    const auto run = [&core](OrderCommandType type, auto&& fill) {
        OrderCommand cmd{};
        cmd.command = type;
        cmd.uid = kAlice;
        fill(cmd);
        if (type == OrderCommandType::PLACE_ORDER || type == OrderCommandType::MOVE_ORDER) {
            core.process_client(cmd);
        } else {
            core.process_service(cmd);
        }
        EXPECT_TRUE(core.validate_internal_state());
        return cmd.result_code;
    };
    const auto nothing = [](OrderCommand&) {};
    ASSERT_EQ(run(OrderCommandType::ADD_USER, nothing), C::SUCCESS);
    ASSERT_EQ(run(OrderCommandType::PLACE_ORDER,
                  [](OrderCommand& cmd) {
                      cmd.symbol = kSpot;
                      cmd.order_id = 1;
                      cmd.action = OrderAction::BID;
                      cmd.price = 900;
                      cmd.reserve_bid_price = 900;
                      cmd.size = 1;
                  }),
              C::SUCCESS);
    ASSERT_EQ(run(OrderCommandType::SET_ACCOUNT_CLASS_RULES,
                  [](OrderCommand& cmd) {
                      cmd.symbol = 2;
                      cmd.order_id = -1;
                      cmd.reserve_bid_price = to_code(AccountMode::CANCEL_ONLY);
                  }),
              C::SUCCESS);
    ASSERT_EQ(run(OrderCommandType::SET_ACCOUNT_CLASS, [](OrderCommand& cmd) { cmd.size = 2; }),
              C::SUCCESS);
    EXPECT_EQ(run(OrderCommandType::MOVE_ORDER,
                  [](OrderCommand& cmd) {
                      cmd.symbol = kSpot;
                      cmd.order_id = 1;
                      cmd.price = 890;
                  }),
              C::SUCCESS);
}

TEST(AccountClassPipelined, EveryRiskShardKeepsTheRulesAndEachUserItsClass) {
    PipelinedExchangeCore core{
        config(),
        PipelineConfig{.ring_buffer_size = 1'024, .matching_shards = 2, .risk_shards = 2}};
    ASSERT_EQ(core.add_symbol(spot_symbol(5)), CommandResultCode::SUCCESS);
    std::map<std::int64_t, CommandResultCode> answers;
    core.set_results_handler([&answers](const OrderCommand& cmd, const EventPoolView&) {
        answers[cmd.order_id * 100 + static_cast<std::int64_t>(to_code(cmd.command))] =
            cmd.result_code;
    });
    core.start();
    std::int64_t last = -1;
    std::int64_t transaction = 0;
    const auto send = [&](OrderCommand cmd) { last = core.submit_service(cmd); };
    for (const std::int64_t uid : {kAlice, kBob}) {
        OrderCommand add{};
        add.command = OrderCommandType::ADD_USER;
        add.uid = uid;
        send(add);
        OrderCommand money{};
        money.command = OrderCommandType::BALANCE_ADJUSTMENT;
        money.uid = uid;
        money.symbol = kUsd;
        money.price = 1'000'000;
        money.order_id = ++transaction;
        send(money);
    }
    OrderCommand rules{};
    rules.command = OrderCommandType::SET_ACCOUNT_CLASS_RULES;
    rules.symbol = 1;
    rules.order_id = -1;
    rules.size = 1;
    send(rules);
    for (const std::int64_t uid : {kAlice, kBob}) {
        OrderCommand set{};
        set.command = OrderCommandType::SET_ACCOUNT_CLASS;
        set.uid = uid;
        set.size = 1;
        send(set);
    }
    for (std::int64_t id = 1; id <= 4; ++id) {
        OrderCommand bid{};
        bid.command = OrderCommandType::PLACE_ORDER;
        bid.uid = id <= 2 ? kAlice : kBob;
        bid.symbol = kSpot;
        bid.order_id = id;
        bid.action = OrderAction::BID;
        bid.price = 900;
        bid.reserve_bid_price = 900;
        bid.size = 1;
        send(bid);
    }
    ASSERT_TRUE(core.await(last));
    core.stop();
    const auto place = static_cast<std::int64_t>(to_code(OrderCommandType::PLACE_ORDER));
    EXPECT_EQ(answers[100 + place], CommandResultCode::SUCCESS);
    EXPECT_EQ(answers[200 + place], CommandResultCode::RISK_TOO_MANY_OPEN_ORDERS);
    EXPECT_EQ(answers[300 + place], CommandResultCode::SUCCESS);
    EXPECT_EQ(answers[400 + place], CommandResultCode::RISK_TOO_MANY_OPEN_ORDERS);
    EXPECT_EQ(core.profile(kAlice)->account_class(), 1);
    EXPECT_EQ(core.profile(kBob)->open_orders(), 1);
}

class AccountClassPipelinedMoves : public ::testing::TestWithParam<bool> {};

TEST_P(AccountClassPipelinedMoves, TheShardThatHoldsTheOrderRefusesAMove) {
    PipelinedExchangeCore core{config(), PipelineConfig{.ring_buffer_size = 1'024,
                                                        .matching_shards = 2,
                                                        .risk_shards = 2,
                                                        .risk_ahead = GetParam()}};
    ASSERT_EQ(core.add_symbol(spot_symbol(5)), CommandResultCode::SUCCESS);
    std::map<std::int64_t, CommandResultCode> answers;
    core.set_results_handler([&answers](const OrderCommand& cmd, const EventPoolView&) {
        answers[cmd.order_id * 100 + static_cast<std::int64_t>(to_code(cmd.command))] =
            cmd.result_code;
    });
    core.start();
    std::int64_t last = -1;
    std::int64_t transaction = 0;
    const auto send = [&](OrderCommand cmd) { last = core.submit_service(cmd); };
    for (const std::int64_t uid : {kAlice, kBob}) {
        OrderCommand add{};
        add.command = OrderCommandType::ADD_USER;
        add.uid = uid;
        send(add);
        OrderCommand money{};
        money.command = OrderCommandType::BALANCE_ADJUSTMENT;
        money.uid = uid;
        money.symbol = kUsd;
        money.price = 1'000'000;
        money.order_id = ++transaction;
        send(money);
    }
    for (std::int64_t id = 1; id <= 2; ++id) {
        OrderCommand bid{};
        bid.command = OrderCommandType::PLACE_ORDER;
        bid.uid = id == 1 ? kAlice : kBob;
        bid.symbol = kSpot;
        bid.order_id = id;
        bid.action = OrderAction::BID;
        bid.price = 900;
        bid.reserve_bid_price = 950;
        bid.size = 1;
        send(bid);
    }
    OrderCommand rules{};
    rules.command = OrderCommandType::SET_ACCOUNT_CLASS_RULES;
    rules.symbol = 2;
    rules.order_id = -1;
    rules.reserve_bid_price = to_code(AccountMode::CANCEL_ONLY);
    send(rules);
    OrderCommand set{};
    set.command = OrderCommandType::SET_ACCOUNT_CLASS;
    set.uid = kAlice;
    set.size = 2;
    send(set);
    for (std::int64_t id = 1; id <= 2; ++id) {
        OrderCommand move{};
        move.command = OrderCommandType::MOVE_ORDER;
        move.uid = id == 1 ? kAlice : kBob;
        move.symbol = kSpot;
        move.order_id = id;
        move.price = 910;
        send(move);
    }
    ASSERT_TRUE(core.await(last));
    core.stop();
    const auto move = static_cast<std::int64_t>(to_code(OrderCommandType::MOVE_ORDER));
    EXPECT_EQ(answers[100 + move], CommandResultCode::RISK_ACCOUNT_CANCEL_ONLY);
    EXPECT_EQ(answers[200 + move], CommandResultCode::SUCCESS);
}

INSTANTIATE_TEST_SUITE_P(RiskAhead, AccountClassPipelinedMoves, ::testing::Bool());

TEST(AccountClassPipelined, WhoMayNotMoveComesBackFromASnapshot) {
    MemorySnapshotStorage storage;
    ASSERT_TRUE(storage.start_journal(0));
    const auto make_core = [&storage] {
        auto core = std::make_unique<PipelinedExchangeCore>(
            config(), PipelineConfig{.ring_buffer_size = 1'024,
                                     .matching_shards = 2,
                                     .risk_shards = 2,
                                     .journaling_enabled = true});
        core->set_storage(storage);
        EXPECT_EQ(core->add_symbol(spot_symbol(5)), CommandResultCode::SUCCESS);
        return core;
    };
    constexpr std::int64_t kDave = 4;
    std::int64_t transaction = 0;
    {
        auto core = make_core();
        core->start();
        std::int64_t last = -1;
        const auto send = [&](OrderCommand cmd) { last = core->submit_service(cmd); };
        for (const std::int64_t uid : {kAlice, kBob, kDave}) {
            OrderCommand add{};
            add.command = OrderCommandType::ADD_USER;
            add.uid = uid;
            send(add);
            OrderCommand money{};
            money.command = OrderCommandType::BALANCE_ADJUSTMENT;
            money.uid = uid;
            money.symbol = kBase;
            money.price = 5;
            money.order_id = ++transaction;
            send(money);
            OrderCommand ask{};
            ask.command = OrderCommandType::PLACE_ORDER;
            ask.uid = uid;
            ask.symbol = kSpot;
            ask.order_id = uid;
            ask.action = OrderAction::ASK;
            ask.price = 1'100;
            ask.size = 5;
            send(ask);
        }
        OrderCommand rules{};
        rules.command = OrderCommandType::SET_ACCOUNT_CLASS_RULES;
        rules.symbol = 2;
        rules.order_id = -1;
        rules.reserve_bid_price = to_code(AccountMode::CANCEL_ONLY);
        send(rules);
        OrderCommand set{};
        set.command = OrderCommandType::SET_ACCOUNT_CLASS;
        set.uid = kAlice;
        set.size = 2;
        send(set);
        OrderCommand suspend{};
        suspend.command = OrderCommandType::SUSPEND_USER;
        suspend.uid = kDave;
        send(suspend);
        ASSERT_TRUE(core->await(last));
        ASSERT_EQ(core->snapshot(7'001, 1), CommandResultCode::SUCCESS);
        core->stop();
        ASSERT_EQ(core->profile(kDave)->is_suspended(), true);
    }

    auto restored = make_core();
    ASSERT_TRUE(restored->recover(7'001));
    EXPECT_TRUE(restored->validate_internal_state());
    std::map<std::int64_t, CommandResultCode> answers;
    restored->set_results_handler([&answers](const OrderCommand& cmd, const EventPoolView&) {
        if (cmd.command == OrderCommandType::MOVE_ORDER) {
            answers[cmd.uid] = cmd.result_code;
        }
    });
    restored->start();
    std::int64_t last = -1;
    for (const std::int64_t uid : {kAlice, kBob, kDave}) {
        OrderCommand move{};
        move.command = OrderCommandType::MOVE_ORDER;
        move.uid = uid;
        move.symbol = kSpot;
        move.order_id = uid;
        move.price = 1'090;
        last = restored->submit_service(move);
    }
    ASSERT_TRUE(restored->await(last));
    restored->stop();
    EXPECT_EQ(answers[kAlice], CommandResultCode::RISK_ACCOUNT_CANCEL_ONLY);
    EXPECT_EQ(answers[kBob], CommandResultCode::SUCCESS);
    EXPECT_EQ(answers[kDave], CommandResultCode::USER_MGMT_USER_SUSPENDED);
}

} // namespace
} // namespace oeme::core
