// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/pipeline/core_clock.hpp"
#include "oeme/core/engine/exchange_core.hpp"
#include "oeme/core/persistence/snapshot.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <map>
#include <vector>

namespace oeme::core {
namespace {

using C = CommandResultCode;

constexpr std::int32_t kSymbol = 301;
constexpr std::int32_t kUsd = 15;
constexpr std::int64_t kAlice = 1;
constexpr std::int64_t kBob = 2;
constexpr std::int64_t kDealer = 9;

CoreSymbolSpecification futures_symbol() {
    return CoreSymbolSpecification{
        .base_scale_k = 1,
        .quote_scale_k = 1,
        .taker_fee = 3,
        .maker_fee = 1,
        .margin_buy = 100,
        .margin_sell = 100,
        .symbol_id = kSymbol,
        .base_currency = 11,
        .quote_currency = kUsd,
        .type = SymbolType::FUTURES_CONTRACT,
    };
}

ExchangeCoreConfig margin_config() {
    ExchangeCoreConfig config;
    config.risk.margin_trading_enabled = true;
    config.matching.send_l2_for_every_command = true;
    return config;
}

class Margin : public ::testing::Test {
protected:
    ExchangeCore core{margin_config()};
    std::vector<MatcherTradeEvent> events;
    std::int64_t transaction_id = 0;

    void SetUp() override {
        core.set_results_handler([this](const OrderCommand& cmd, const EventPoolView& pool) {
            events.clear();
            for (EventRef ref = cmd.matcher_event; ref != kNoEvent; ref = pool[ref].next) {
                events.push_back(pool[ref]);
            }
        });

        ASSERT_EQ(core.add_symbol(futures_symbol()), C::SUCCESS);
        ASSERT_EQ(add_user(kAlice), C::SUCCESS);
        ASSERT_EQ(add_user(kBob), C::SUCCESS);
        ASSERT_EQ(deposit(kAlice, 1'000'000), C::SUCCESS);
        ASSERT_EQ(deposit(kBob, 1'000'000), C::SUCCESS);
    }

    C run(OrderCommand& cmd) {
        core.process_service(cmd);
        EXPECT_TRUE(core.validate_internal_state());
        expect_balance_identity();
        return cmd.result_code;
    }

    C add_user(std::int64_t uid) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::ADD_USER;
        cmd.uid = uid;
        return run(cmd);
    }

    C deposit(std::int64_t uid, std::int64_t amount) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::BALANCE_ADJUSTMENT;
        cmd.uid = uid;
        cmd.symbol = kUsd;
        cmd.price = amount;
        cmd.order_id = ++transaction_id;
        cmd.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::ADJUSTMENT));
        return run(cmd);
    }

    C place_on(std::int32_t symbol,
               std::int64_t id,
               std::int64_t uid,
               OrderAction action,
               std::int64_t price,
               std::int64_t size,
               OrderType type = OrderType::GTC) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.order_id = id;
        cmd.uid = uid;
        cmd.symbol = symbol;
        cmd.action = action;
        cmd.order_type = type;
        cmd.price = price;
        cmd.size = size;
        return run(cmd);
    }

    C place(std::int64_t id,
            std::int64_t uid,
            OrderAction action,
            std::int64_t price,
            std::int64_t size,
            OrderType type = OrderType::GTC) {
        return place_on(kSymbol, id, uid, action, price, size, type);
    }

    void open_long_marked_at(std::int32_t symbol,
                             std::int64_t size,
                             std::int64_t entry,
                             std::int64_t mark,
                             std::int64_t base_id) {
        ASSERT_EQ(place_on(symbol, base_id, kBob, OrderAction::ASK, entry, size), C::SUCCESS);
        ASSERT_EQ(place_on(symbol, base_id + 1, kAlice, OrderAction::BID, entry, size), C::SUCCESS);
        if (core.users().find(kDealer) == nullptr) {
            ASSERT_EQ(add_user(kDealer), C::SUCCESS);
            ASSERT_EQ(deposit(kDealer, 1'000'000), C::SUCCESS);
        }
        ASSERT_EQ(place_on(symbol, base_id + 2, kDealer, OrderAction::ASK, mark, 1), C::SUCCESS);
        ASSERT_EQ(place_on(symbol, base_id + 3, kBob, OrderAction::BID, mark, 1), C::SUCCESS);
        ASSERT_EQ(core.risk().trade_price(symbol), mark);
    }

    [[nodiscard]] std::int64_t surplus_of(std::int64_t uid, std::int32_t symbol) const {
        const UserProfile* profile = core.users().find(uid);
        EXPECT_NE(profile, nullptr);
        const SymbolPositionRecord* record = profile->position(symbol);
        EXPECT_NE(record, nullptr);
        const CoreSymbolSpecification* spec = core.symbols().find(symbol);
        EXPECT_NE(spec, nullptr);
        if (record == nullptr || spec == nullptr) {
            return 0;
        }
        return record->estimate_profit(*spec, core.risk().valuation(symbol))
               - record->required_margin(*spec);
    }

    C cancel(std::int64_t id, std::int64_t uid) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::CANCEL_ORDER;
        cmd.order_id = id;
        cmd.uid = uid;
        cmd.symbol = kSymbol;
        return run(cmd);
    }

    [[nodiscard]] std::int64_t balance(std::int64_t uid) const {
        const UserProfile* profile = core.users().find(uid);
        return profile == nullptr ? 0 : profile->balance(kUsd);
    }

    [[nodiscard]] const SymbolPositionRecord* position(std::int64_t uid,
                                                       std::int32_t symbol = kSymbol) const {
        const UserProfile* profile = core.users().find(uid);
        return profile == nullptr ? nullptr : profile->position(symbol);
    }

    /// One price per symbol nets to zero; `estimate_profit`'s asymmetric fallback would not.
    [[nodiscard]] std::int64_t positions_value() const {
        std::int64_t total = 0;
        core.users().for_each_profile([&](std::int64_t, const UserProfile& profile) {
            profile.for_each_position([&](std::int32_t symbol_id,
                                          const SymbolPositionRecord& record) {
                const CoreSymbolSpecification* spec = core.symbols().find(symbol_id);
                if (spec == nullptr) {
                    return;
                }
                const LastPrice cached = core.risk().last_prices().get(symbol_id);
                const std::int64_t mark = cached.has_bid() && cached.has_ask()
                                              ? (cached.bid_price + cached.ask_price) / 2
                                              : 1;
                total +=
                    record.estimate_profit(*spec, LastPrice{.ask_price = mark, .bid_price = mark});
            });
        });
        return total;
    }

    void expect_balance_identity() const {
        std::map<std::int32_t, std::int64_t> totals;

        core.users().for_each_profile([&](std::int64_t, const UserProfile& profile) {
            profile.for_each_account(
                [&](std::int32_t currency, std::int64_t amount) { totals[currency] += amount; });
        });

        totals[kUsd] += positions_value();

        core.symbols().for_each([&](std::int32_t symbol_id, const CoreSymbolSpecification& spec) {
            const OrderBook* book = core.matching().book(symbol_id);
            if (!spec.is_spot() || book == nullptr) {
                return;
            }
            for (const Order& order : book->bid_orders()) {
                totals[spec.quote_currency] +=
                    (order.size - order.filled)
                    * (order.reserve_bid_price * spec.quote_scale_k + spec.taker_fee);
            }
            for (const Order& order : book->ask_orders()) {
                totals[spec.base_currency] += (order.size - order.filled) * spec.base_scale_k;
            }
        });

        core.risk().for_each_fee(
            [&](std::int32_t currency, std::int64_t amount) { totals[currency] += amount; });
        core.risk().for_each_insurance(
            [&](std::int32_t currency, std::int64_t amount) { totals[currency] += amount; });
        core.users().for_each_adjustment(
            [&](std::int32_t currency, std::int64_t amount) { totals[currency] += amount; });
        core.users().for_each_withdrawal([&](std::int64_t, const PendingWithdrawal& hold) {
            totals[hold.currency] += hold.amount;
        });

        for (const auto& [currency, total] : totals) {
            EXPECT_EQ(total, 0) << "balance identity broken for currency " << currency;
        }
    }

    void open_matched_pair(std::int64_t price, std::int64_t size, std::int64_t base_id = 100) {
        ASSERT_EQ(place(base_id, kBob, OrderAction::ASK, price, size), C::SUCCESS);
        ASSERT_EQ(place(base_id + 1, kAlice, OrderAction::BID, price, size), C::SUCCESS);
    }
};

TEST_F(Margin, PlacingAnOrderMovesNoMoney) {
    const std::int64_t before = balance(kBob);
    ASSERT_EQ(place(1, kBob, OrderAction::ASK, 1'000, 3), C::SUCCESS);

    EXPECT_EQ(balance(kBob), before) << "margin is a claim on the balance, not a deduction";
    ASSERT_NE(position(kBob), nullptr);
    EXPECT_EQ(position(kBob)->pending_sell_size, 3);
    EXPECT_EQ(position(kBob)->direction, PositionDirection::EMPTY);
}

TEST_F(Margin, CancellingReleasesThePendingExposure) {
    ASSERT_EQ(place(1, kBob, OrderAction::ASK, 1'000, 3), C::SUCCESS);
    ASSERT_EQ(cancel(1, kBob), C::SUCCESS);

    EXPECT_EQ(position(kBob), nullptr) << "an empty record is dropped rather than kept";
    EXPECT_EQ(balance(kBob), 1'000'000);
}

TEST_F(Margin, AnOrderBeyondTheAvailableMarginIsRefused) {
    // 100 of margin per lot against 1,000,000 of balance: 10,000 lots fit, 10,001 do not.
    EXPECT_EQ(place(1, kBob, OrderAction::ASK, 1'000, 10'000), C::SUCCESS);
    ASSERT_EQ(cancel(1, kBob), C::SUCCESS);

    EXPECT_EQ(place(2, kBob, OrderAction::ASK, 1'000, 10'001), C::RISK_NSF);
    EXPECT_EQ(position(kBob), nullptr) << "the record created by the check is cleaned up";
}

TEST_F(Margin, OpeningTakesTheFeeOnTheOpenedSizeOnly) {
    open_matched_pair(1'000, 2);

    ASSERT_NE(position(kAlice), nullptr);
    EXPECT_EQ(position(kAlice)->direction, PositionDirection::LONG);
    EXPECT_EQ(position(kAlice)->open_volume, 2);
    EXPECT_EQ(position(kAlice)->open_price_sum, 2'000);

    ASSERT_NE(position(kBob), nullptr);
    EXPECT_EQ(position(kBob)->direction, PositionDirection::SHORT);
    EXPECT_EQ(position(kBob)->open_volume, 2);

    EXPECT_EQ(balance(kAlice), 1'000'000 - 2 * 3);
    EXPECT_EQ(balance(kBob), 1'000'000 - 2 * 1);
    EXPECT_EQ(core.risk().fees(kUsd), 2 * 3 + 2 * 1);
}

TEST_F(Margin, ANegativeMakerFeeIsARebateOnTheOpenedSizeOnly) {
    constexpr std::int32_t kRebateSymbol = 303;
    CoreSymbolSpecification spec = futures_symbol();
    spec.symbol_id = kRebateSymbol;
    spec.maker_fee = -1;
    ASSERT_EQ(core.add_symbol(spec), C::SUCCESS);

    ASSERT_EQ(place_on(kRebateSymbol, 1, kBob, OrderAction::ASK, 1'000, 2), C::SUCCESS);
    ASSERT_EQ(place_on(kRebateSymbol, 2, kAlice, OrderAction::BID, 1'000, 2), C::SUCCESS);
    EXPECT_EQ(balance(kAlice), 1'000'000 - 2 * 3);
    EXPECT_EQ(balance(kBob), 1'000'000 + 2 * 1) << "the maker is paid";
    EXPECT_EQ(core.risk().fees(kUsd), 2 * 3 - 2 * 1);

    constexpr std::int64_t kCarol = 3;
    ASSERT_EQ(add_user(kCarol), C::SUCCESS);
    ASSERT_EQ(deposit(kCarol, 1'000'000), C::SUCCESS);
    ASSERT_EQ(place_on(kRebateSymbol, 3, kCarol, OrderAction::BID, 1'000, 2), C::SUCCESS);
    ASSERT_EQ(place_on(kRebateSymbol, 4, kAlice, OrderAction::ASK, 1'000, 2), C::SUCCESS);
    EXPECT_EQ(position(kAlice, kRebateSymbol), nullptr) << "Alice is flat";
    EXPECT_EQ(balance(kAlice), 1'000'000 - 2 * 3) << "closing is free";
    EXPECT_EQ(balance(kCarol), 1'000'000 + 2 * 1) << "opening as a maker is paid";
    EXPECT_EQ(core.risk().fees(kUsd), 2 * 3 - 2 * 1 - 2 * 1)
        << "the venue paid this rebate out of what it had";
}

TEST_F(Margin, IncreasingAPositionAveragesTheEntryPrice) {
    open_matched_pair(1'000, 2, 100);
    open_matched_pair(1'200, 2, 200);

    ASSERT_NE(position(kAlice), nullptr);
    EXPECT_EQ(position(kAlice)->open_volume, 4);
    EXPECT_EQ(position(kAlice)->open_price_sum, 2 * 1'000 + 2 * 1'200);
    EXPECT_EQ(position(kAlice)->average_open_price(), 1'100);
}

TEST_F(Margin, ReducingAPositionRealisesNothingYet) {
    open_matched_pair(1'000, 4, 100);

    ASSERT_EQ(place(200, kBob, OrderAction::BID, 1'500, 1), C::SUCCESS);
    ASSERT_EQ(place(201, kAlice, OrderAction::ASK, 1'500, 1), C::SUCCESS);

    ASSERT_NE(position(kAlice), nullptr);
    EXPECT_EQ(position(kAlice)->open_volume, 3);
    EXPECT_EQ(position(kAlice)->direction, PositionDirection::LONG);
    EXPECT_EQ(position(kAlice)->profit, 0)
        << "a partial close realises nothing: only flattening does";

    EXPECT_EQ(position(kAlice)->open_price_sum, 4 * 1'000 - 1'500);
}

TEST_F(Margin, ClosingRealisesProfitAndPaysItOut) {
    open_matched_pair(1'000, 2, 100);
    const std::int64_t alice_after_open = balance(kAlice);

    // Alice closes her 2 long lots at 1,500: profit (2 * 1500 - 2000) * (+1) = 1000.
    ASSERT_EQ(place(200, kBob, OrderAction::BID, 1'500, 2), C::SUCCESS);
    ASSERT_EQ(place(201, kAlice, OrderAction::ASK, 1'500, 2), C::SUCCESS);

    EXPECT_EQ(position(kAlice), nullptr) << "a flat record is removed";
    EXPECT_EQ(balance(kAlice), alice_after_open + 1'000);
}

TEST_F(Margin, ClosingIsFreeOfFees) {
    open_matched_pair(1'000, 2, 100);
    const std::int64_t fees_after_open = core.risk().fees(kUsd);

    ASSERT_EQ(place(200, kBob, OrderAction::BID, 1'000, 2), C::SUCCESS);
    ASSERT_EQ(place(201, kAlice, OrderAction::ASK, 1'000, 2), C::SUCCESS);

    EXPECT_EQ(position(kAlice), nullptr);
    EXPECT_EQ(position(kBob), nullptr);
    EXPECT_EQ(core.risk().fees(kUsd), fees_after_open) << "closing both sides charged nothing";
}

TEST_F(Margin, ALossIsRealisedToo) {
    open_matched_pair(1'000, 2, 100);
    const std::int64_t alice_after_open = balance(kAlice);

    // Alice closes at 800: profit (2 * 800 - 2000) = -400.
    ASSERT_EQ(place(200, kBob, OrderAction::BID, 800, 2), C::SUCCESS);
    ASSERT_EQ(place(201, kAlice, OrderAction::ASK, 800, 2), C::SUCCESS);

    EXPECT_EQ(balance(kAlice), alice_after_open - 400);
    EXPECT_EQ(position(kAlice), nullptr);
}

TEST_F(Margin, FlippingClosesAndReopensInOneTrade) {
    open_matched_pair(1'000, 2, 100);

    ASSERT_EQ(place(200, kBob, OrderAction::BID, 1'100, 5), C::SUCCESS);
    ASSERT_EQ(place(201, kAlice, OrderAction::ASK, 1'100, 5), C::SUCCESS);

    ASSERT_NE(position(kAlice), nullptr);
    EXPECT_EQ(position(kAlice)->direction, PositionDirection::SHORT);
    EXPECT_EQ(position(kAlice)->open_volume, 3);
    EXPECT_EQ(position(kAlice)->open_price_sum, 3 * 1'100);
    // (2 * 1100 - 2000) * (+1) = 200, still held in the record.
    EXPECT_EQ(position(kAlice)->profit, 200);
    EXPECT_TRUE(position(kAlice)->validate_internal_state());
}

TEST_F(Margin, RealisedProfitReachesTheBalanceOnlyWhenTheRecordGoes) {
    open_matched_pair(1'000, 2, 100);

    ASSERT_EQ(place(200, kBob, OrderAction::BID, 1'100, 5), C::SUCCESS);
    ASSERT_EQ(place(201, kAlice, OrderAction::ASK, 1'100, 5), C::SUCCESS);
    const std::int64_t while_flipped = balance(kAlice);
    ASSERT_NE(position(kAlice), nullptr);
    ASSERT_EQ(position(kAlice)->profit, 200);

    ASSERT_EQ(place(300, kBob, OrderAction::ASK, 1'100, 3), C::SUCCESS);
    ASSERT_EQ(place(301, kAlice, OrderAction::BID, 1'100, 3), C::SUCCESS);

    EXPECT_EQ(position(kAlice), nullptr);
    EXPECT_EQ(balance(kAlice), while_flipped + 200);
}

TEST_F(Margin, ReducingExposureNeedsNoAdditionalMargin) {
    const CoreSymbolSpecification spec = futures_symbol();
    SymbolPositionRecord shorted{};
    shorted.direction = PositionDirection::SHORT;
    shorted.open_volume = 10;
    shorted.open_price_sum = 10'000;

    EXPECT_FALSE(shorted.required_margin_for_order(spec, OrderAction::BID, 5).has_value());
    EXPECT_FALSE(shorted.required_margin_for_order(spec, OrderAction::BID, 10).has_value());

    EXPECT_FALSE(shorted.required_margin_for_order(spec, OrderAction::BID, 20).has_value());

    EXPECT_EQ(shorted.required_margin_for_order(spec, OrderAction::BID, 25), 1'500);

    EXPECT_EQ(shorted.required_margin_for_order(spec, OrderAction::ASK, 1), 1'100);
}

TEST_F(Margin, AUserWithNoBalanceLeftCanStillClose) {
    ASSERT_EQ(place(1, kAlice, OrderAction::BID, 1'000, 10'000), C::SUCCESS);
    ASSERT_EQ(place(2, kBob, OrderAction::ASK, 1'000, 10'000), C::SUCCESS);

    ASSERT_NE(position(kBob), nullptr);
    ASSERT_EQ(position(kBob)->open_volume, 10'000);
    ASSERT_EQ(position(kBob)->direction, PositionDirection::SHORT);

    ASSERT_EQ(deposit(kBob, -balance(kBob)), C::SUCCESS);
    ASSERT_EQ(balance(kBob), 0);

    EXPECT_EQ(place(3, kBob, OrderAction::ASK, 1'000, 1'000), C::RISK_NSF);

    EXPECT_EQ(place(4, kBob, OrderAction::BID, 1'000, 1'000), C::SUCCESS);
}

TEST_F(Margin, PositionsAreValuedAtTheLastTradeNotAtTheCachedMarket) {
    open_matched_pair(1'000, 2, 100);
    ASSERT_EQ(place(200, kBob, OrderAction::ASK, 1'400, 1), C::SUCCESS);
    ASSERT_EQ(place(201, kAlice, OrderAction::BID, 1'200, 1), C::SUCCESS);

    const LastPrice cached = core.risk().last_prices().get(kSymbol);
    EXPECT_EQ(cached.ask_price, 1'400);
    EXPECT_EQ(cached.bid_price, 1'200);

    const LastPrice valued = core.risk().valuation(kSymbol);
    EXPECT_EQ(valued, (LastPrice{.ask_price = 1'000, .bid_price = 1'000}));
    const CoreSymbolSpecification* spec = core.symbols().find(kSymbol);
    ASSERT_NE(spec, nullptr);
    ASSERT_NE(position(kAlice), nullptr);
    EXPECT_EQ(position(kAlice)->estimate_profit(*spec, valued), 0);
    ASSERT_NE(position(kBob), nullptr);
    EXPECT_EQ(position(kBob)->estimate_profit(*spec, valued), 0);

    ASSERT_EQ(place(202, kAlice, OrderAction::ASK, 1'300, 1), C::SUCCESS);
    ASSERT_EQ(place(203, kBob, OrderAction::BID, 1'300, 1), C::SUCCESS);
    EXPECT_EQ(core.risk().trade_price(kSymbol), 1'300);
    ASSERT_NE(position(kAlice), nullptr);
    ASSERT_EQ(position(kAlice)->open_volume, 1);
    EXPECT_EQ(position(kAlice)->estimate_profit(*spec, core.risk().valuation(kSymbol)),
              1 * 1'300 - (2 * 1'000 - 1'300))
        << "the lot left, its open sum less the lot sold, valued at the new trade";
}

TEST(MarginMarket, ABookRequestIsAQueryAndDoesNotMoveTheMark) {
    ExchangeCoreConfig config;
    config.risk.margin_trading_enabled = true;
    ExchangeCore core{config};
    ASSERT_EQ(core.add_symbol(futures_symbol()), C::SUCCESS);
    std::int64_t transaction = 0;
    for (const std::int64_t uid : {kAlice, kBob}) {
        OrderCommand add{};
        add.command = OrderCommandType::ADD_USER;
        add.uid = uid;
        core.process_service(add);
        OrderCommand deposit{};
        deposit.command = OrderCommandType::BALANCE_ADJUSTMENT;
        deposit.uid = uid;
        deposit.symbol = kUsd;
        deposit.price = 1'000'000;
        deposit.order_id = ++transaction;
        deposit.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::ADJUSTMENT));
        core.process_service(deposit);
        ASSERT_EQ(deposit.result_code, C::SUCCESS);
    }

    const auto place = [&core](std::int64_t id, std::int64_t uid, OrderAction action,
                               std::int64_t price, std::int32_t flags) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.order_id = id;
        cmd.uid = uid;
        cmd.symbol = kSymbol;
        cmd.action = action;
        cmd.order_type = OrderType::GTC;
        cmd.price = price;
        cmd.size = 1;
        cmd.service_flags = flags;
        core.process_service(cmd);
        return cmd.result_code;
    };
    ASSERT_EQ(place(1, kBob, OrderAction::ASK, 1'400, 0), C::SUCCESS);
    ASSERT_EQ(place(2, kAlice, OrderAction::BID, 1'200, 0), C::SUCCESS);
    ASSERT_EQ(core.risk().last_prices().get(kSymbol), LastPrice{}) << "nothing refreshed yet";
    const StateHash before = core.risk().state_hash();

    for (const std::int64_t depth : {5, 0, -1}) {
        OrderCommand request{};
        request.command = OrderCommandType::ORDER_BOOK_REQUEST;
        request.symbol = kSymbol;
        request.size = depth;
        core.process_service(request);
        ASSERT_EQ(request.result_code, C::SUCCESS);
        ASSERT_NE(request.market_data, nullptr);
        EXPECT_EQ(core.risk().last_prices().get(kSymbol), LastPrice{}) << "depth " << depth;
    }
    EXPECT_EQ(core.risk().state_hash(), before);

    ASSERT_EQ(place(3, kBob, OrderAction::ASK, 1'500, 1), C::SUCCESS);
    EXPECT_EQ(core.risk().last_prices().get(kSymbol),
              (LastPrice{.ask_price = 1'400, .bid_price = 1'200}));
}

TEST_F(Margin, WithoutAMarketAPositionIsValuedAtItsOwnMargin) {
    const CoreSymbolSpecification spec = futures_symbol();
    SymbolPositionRecord long_position{};
    long_position.direction = PositionDirection::LONG;
    long_position.open_volume = 2;
    long_position.open_price_sum = 2'000;

    const LastPrice no_market{};
    EXPECT_FALSE(no_market.has_bid());
    EXPECT_FALSE(no_market.has_ask());

    EXPECT_EQ(long_position.estimate_profit(spec, no_market), spec.margin_buy * 2);
    EXPECT_EQ(long_position.estimate_profit(spec, no_market) - long_position.required_margin(spec),
              0);
}

TEST_F(Margin, ASurplusInAnotherSymbolRaisesFreeMargin) {
    CoreSymbolSpecification second = futures_symbol();
    second.symbol_id = 302;
    ASSERT_EQ(core.add_symbol(second), C::SUCCESS);

    open_long_marked_at(kSymbol, 10, 1'000, 2'000, 100);
    const std::int64_t surplus = surplus_of(kAlice, kSymbol);
    ASSERT_EQ(surplus, 10 * 2'000 - 10'000 - 100 * 10);

    const std::int64_t available = balance(kAlice);
    const std::int64_t size = available / 100 + 1;
    ASSERT_GT(100 * size, available) << "the balance alone must not be enough";
    ASSERT_LE(100 * size, available + surplus) << "and the surplus must close the gap";

    EXPECT_EQ(place_on(302, 200, kAlice, OrderAction::BID, 1'000, size), C::SUCCESS);
}

TEST_F(Margin, ADeficitInAnotherSymbolLowersFreeMargin) {
    CoreSymbolSpecification second = futures_symbol();
    second.symbol_id = 302;
    ASSERT_EQ(core.add_symbol(second), C::SUCCESS);

    open_long_marked_at(kSymbol, 10, 1'000, 500, 100);
    const std::int64_t deficit = surplus_of(kAlice, kSymbol);
    ASSERT_EQ(deficit, 10 * 500 - 10'000 - 100 * 10);
    ASSERT_LT(deficit, 0);

    const std::int64_t available = balance(kAlice);
    const std::int64_t size = available / 100;
    ASSERT_LE(100 * size, available) << "the balance alone would allow this";
    ASSERT_GT(100 * size, available + deficit) << "counting the loss must not";

    EXPECT_EQ(place_on(302, 200, kAlice, OrderAction::BID, 1'000, size), C::RISK_NSF);
}

TEST_F(Margin, ASpotHoldCountsADeficitInTheSameCurrency) {
    constexpr std::int32_t kSpot = 401;
    ASSERT_EQ(core.add_symbol(CoreSymbolSpecification{
                  .base_scale_k = 1,
                  .quote_scale_k = 1,
                  .symbol_id = kSpot,
                  .base_currency = 12,
                  .quote_currency = kUsd,
                  .type = SymbolType::CURRENCY_EXCHANGE_PAIR,
              }),
              C::SUCCESS);

    open_long_marked_at(kSymbol, 10, 1'000, 500, 100);
    const std::int64_t deficit = surplus_of(kAlice, kSymbol);
    ASSERT_EQ(deficit, 10 * 500 - 10'000 - 100 * 10);

    const auto spot_bid = [&](std::int64_t id, std::int64_t total) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.order_id = id;
        cmd.uid = kAlice;
        cmd.symbol = kSpot;
        cmd.action = OrderAction::BID;
        cmd.order_type = OrderType::IOC;
        cmd.price = 1;
        cmd.reserve_bid_price = 1;
        cmd.size = total;
        return run(cmd);
    };

    const std::int64_t available = balance(kAlice);
    EXPECT_EQ(spot_bid(200, available + deficit + 1), C::RISK_NSF)
        << "the balance alone would carry this, the balance less the deficit does not";
    EXPECT_EQ(balance(kAlice), available) << "a refusal holds nothing";
    EXPECT_EQ(spot_bid(201, available + deficit), C::SUCCESS);
    EXPECT_EQ(balance(kAlice), available) << "nothing filled, so the hold came back";
}

TEST_F(Margin, AWithdrawalCountsADeficitInTheSameCurrency) {
    open_long_marked_at(kSymbol, 10, 1'000, 500, 100);
    const std::int64_t deficit = surplus_of(kAlice, kSymbol);
    ASSERT_EQ(deficit, 10 * 500 - 10'000 - 100 * 10);

    const auto hold = [&](std::int64_t id, std::int64_t amount) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::WITHDRAW_HOLD;
        cmd.uid = kAlice;
        cmd.symbol = kUsd;
        cmd.order_id = id;
        cmd.price = amount;
        return run(cmd);
    };
    const std::int64_t available = balance(kAlice);
    EXPECT_EQ(hold(1, available + deficit + 1), C::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_NSF)
        << "the balance alone would carry this, the balance less the deficit does not";
    EXPECT_EQ(balance(kAlice), available) << "a refusal holds nothing";
    EXPECT_EQ(hold(1, available + deficit), C::SUCCESS);
    EXPECT_EQ(balance(kAlice), -deficit);
    EXPECT_EQ(core.users().withdrawal_held(kAlice, kUsd), available + deficit);
}

TEST_F(Margin, AnIncreaseOrAReplaceOfASpotBidCountsADeficitInTheSameCurrency) {
    constexpr std::int32_t kSpot = 401;
    ASSERT_EQ(core.add_symbol(CoreSymbolSpecification{
                  .base_scale_k = 1,
                  .quote_scale_k = 1,
                  .symbol_id = kSpot,
                  .base_currency = 12,
                  .quote_currency = kUsd,
                  .type = SymbolType::CURRENCY_EXCHANGE_PAIR,
              }),
              C::SUCCESS);

    open_long_marked_at(kSymbol, 10, 1'000, 500, 100);
    const std::int64_t deficit = surplus_of(kAlice, kSymbol);
    ASSERT_LT(deficit, 0);

    const auto spot_bid = [&](OrderCommandType type, std::int64_t size) {
        OrderCommand cmd{};
        cmd.command = type;
        cmd.order_id = 200;
        cmd.uid = kAlice;
        cmd.symbol = kSpot;
        cmd.action = OrderAction::BID;
        cmd.order_type = OrderType::GTC;
        cmd.price = 1;
        cmd.reserve_bid_price = 1;
        cmd.size = size;
        return run(cmd);
    };

    const std::int64_t available = balance(kAlice);
    const std::int64_t room = available + deficit;
    ASSERT_GT(room, 2);
    ASSERT_EQ(spot_bid(OrderCommandType::PLACE_ORDER, 1), C::SUCCESS);

    EXPECT_EQ(spot_bid(OrderCommandType::INCREASE_ORDER, room), C::RISK_NSF)
        << "the balance alone would carry this, the balance less the deficit does not";
    EXPECT_EQ(spot_bid(OrderCommandType::REPLACE_ORDER, room), C::RISK_NSF);
    EXPECT_EQ(balance(kAlice), available - 1) << "a refusal holds nothing";
    EXPECT_EQ(spot_bid(OrderCommandType::INCREASE_ORDER, room - 1), C::SUCCESS)
        << "what fits is still taken";
}

TEST_F(Margin, ASpotHoldIsNotFundedByASurplusInTheSameCurrency) {
    constexpr std::int32_t kSpot = 401;
    ASSERT_EQ(core.add_symbol(CoreSymbolSpecification{
                  .base_scale_k = 1,
                  .quote_scale_k = 1,
                  .symbol_id = kSpot,
                  .base_currency = 12,
                  .quote_currency = kUsd,
                  .type = SymbolType::CURRENCY_EXCHANGE_PAIR,
              }),
              C::SUCCESS);

    open_long_marked_at(kSymbol, 10, 1'000, 2'000, 100);
    ASSERT_GT(surplus_of(kAlice, kSymbol), 0);

    OrderCommand cmd{};
    cmd.command = OrderCommandType::PLACE_ORDER;
    cmd.order_id = 200;
    cmd.uid = kAlice;
    cmd.symbol = kSpot;
    cmd.action = OrderAction::BID;
    cmd.order_type = OrderType::IOC;
    cmd.price = 1;
    cmd.reserve_bid_price = 1;
    cmd.size = balance(kAlice) + 1;
    EXPECT_EQ(run(cmd), C::RISK_NSF);
    EXPECT_GE(balance(kAlice), 0);
}

TEST_F(Margin, TheAnswerDoesNotDependOnWhichSymbolHasTheLowerId) {
    const auto decide = [](std::int32_t other_symbol, std::int32_t traded_symbol) {
        ExchangeCore fresh{margin_config()};

        CoreSymbolSpecification a = futures_symbol();
        a.symbol_id = other_symbol;
        CoreSymbolSpecification b = futures_symbol();
        b.symbol_id = traded_symbol;
        EXPECT_EQ(fresh.add_symbol(a), C::SUCCESS);
        EXPECT_EQ(fresh.add_symbol(b), C::SUCCESS);

        const auto submit = [&fresh](OrderCommand cmd) {
            fresh.process_service(cmd);
            return cmd.result_code;
        };

        const auto command = [](OrderCommandType type, std::int64_t uid) {
            OrderCommand cmd{};
            cmd.command = type;
            cmd.uid = uid;
            return cmd;
        };

        EXPECT_EQ(submit(command(OrderCommandType::ADD_USER, kAlice)), C::SUCCESS);
        EXPECT_EQ(submit(command(OrderCommandType::ADD_USER, kBob)), C::SUCCESS);

        std::int64_t transaction = 0;
        const auto fund = [&](std::int64_t uid, std::int64_t amount) {
            OrderCommand cmd = command(OrderCommandType::BALANCE_ADJUSTMENT, uid);
            cmd.symbol = kUsd;
            cmd.price = amount;
            cmd.order_id = ++transaction;
            cmd.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::ADJUSTMENT));
            EXPECT_EQ(submit(cmd), C::SUCCESS);
        };
        fund(kAlice, 1'000'000);
        fund(kBob, 1'000'000);

        const auto order = [&](std::int32_t symbol, std::int64_t id, std::int64_t uid,
                               OrderAction action, std::int64_t price, std::int64_t size) {
            OrderCommand cmd = command(OrderCommandType::PLACE_ORDER, uid);
            cmd.order_id = id;
            cmd.symbol = symbol;
            cmd.action = action;
            cmd.order_type = OrderType::GTC;
            cmd.price = price;
            cmd.size = size;
            return submit(cmd);
        };

        EXPECT_EQ(submit(command(OrderCommandType::ADD_USER, kDealer)), C::SUCCESS);
        fund(kDealer, 1'000'000);
        EXPECT_EQ(order(other_symbol, 1, kBob, OrderAction::ASK, 1'000, 10), C::SUCCESS);
        EXPECT_EQ(order(other_symbol, 2, kAlice, OrderAction::BID, 1'000, 10), C::SUCCESS);
        EXPECT_EQ(order(other_symbol, 3, kDealer, OrderAction::ASK, 2'000, 1), C::SUCCESS);
        EXPECT_EQ(order(other_symbol, 5, kBob, OrderAction::BID, 2'000, 1), C::SUCCESS);

        const UserProfile* alice = fresh.users().find(kAlice);
        EXPECT_NE(alice, nullptr);
        const std::int64_t available = alice == nullptr ? 0 : alice->balance(kUsd);

        return order(traded_symbol, 4, kAlice, OrderAction::BID, 1'000, available / 100 + 1);
    };

    const C traded_id_higher = decide(/*other=*/301, /*traded=*/302);
    const C traded_id_lower = decide(/*other=*/302, /*traded=*/301);

    EXPECT_EQ(traded_id_higher, traded_id_lower);
    EXPECT_EQ(traded_id_higher, C::SUCCESS) << "and the surplus is counted in both arrangements";
}

class MarginSelfTrade : public ::testing::Test {
protected:
    ExchangeCore core{[] {
        ExchangeCoreConfig config = margin_config();
        config.matching.self_trade_prevention = SelfTradePrevention::CANCEL_RESTING;
        return config;
    }()};

    C run(OrderCommand cmd) {
        core.process_service(cmd);
        return cmd.result_code;
    }

    C order(std::int64_t id, OrderAction action, std::int64_t price, std::int64_t size) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.order_id = id;
        cmd.uid = kAlice;
        cmd.symbol = kSymbol;
        cmd.action = action;
        cmd.order_type = OrderType::GTC;
        cmd.price = price;
        cmd.size = size;
        return run(cmd);
    }

    void SetUp() override {
        ASSERT_EQ(core.add_symbol(futures_symbol()), C::SUCCESS);
        OrderCommand user{};
        user.command = OrderCommandType::ADD_USER;
        user.uid = kAlice;
        ASSERT_EQ(run(user), C::SUCCESS);
        OrderCommand funds{};
        funds.command = OrderCommandType::BALANCE_ADJUSTMENT;
        funds.uid = kAlice;
        funds.symbol = kUsd;
        funds.price = 1'000'000;
        funds.order_id = 1;
        ASSERT_EQ(run(funds), C::SUCCESS);
    }
};

TEST_F(Margin, AFuturesStopHoldsExposureAndOpensAPositionWhenReleased) {
    ASSERT_EQ(place(1, kBob, OrderAction::ASK, 1'000, 5), C::SUCCESS);
    OrderCommand stop{};
    stop.command = OrderCommandType::PLACE_ORDER;
    stop.order_id = 2;
    stop.uid = kAlice;
    stop.symbol = kSymbol;
    stop.action = OrderAction::BID;
    stop.order_type = OrderType::STOP_LIMIT;
    stop.price = 1'000;
    stop.size = 3;
    stop.stop_price = 1'000;
    ASSERT_EQ(run(stop), C::SUCCESS);
    ASSERT_NE(position(kAlice), nullptr);
    EXPECT_EQ(position(kAlice)->pending_buy_size, 3);

    ASSERT_EQ(place(3, kBob, OrderAction::BID, 1'000, 1, OrderType::IOC), C::SUCCESS);

    ASSERT_NE(position(kAlice), nullptr);
    EXPECT_EQ(position(kAlice)->direction, PositionDirection::LONG);
    EXPECT_EQ(position(kAlice)->open_volume, 3);
    EXPECT_EQ(position(kAlice)->pending_buy_size, 0);
    ASSERT_NE(position(kBob), nullptr);
    EXPECT_EQ(position(kBob)->open_volume, 3);
    EXPECT_EQ(position(kBob)->direction, PositionDirection::SHORT);
}

TEST_F(Margin, AFuturesStopMarketReleasesTheExposureItCouldNotFill) {
    ASSERT_EQ(place(1, kBob, OrderAction::ASK, 1'000, 2), C::SUCCESS);
    OrderCommand stop{};
    stop.command = OrderCommandType::PLACE_ORDER;
    stop.order_id = 2;
    stop.uid = kAlice;
    stop.symbol = kSymbol;
    stop.action = OrderAction::BID;
    stop.order_type = OrderType::STOP_MARKET;
    stop.price = 1'050;
    stop.size = 6;
    stop.stop_price = 1'000;
    ASSERT_EQ(run(stop), C::SUCCESS);
    ASSERT_EQ(place(3, kBob, OrderAction::BID, 1'000, 1, OrderType::IOC), C::SUCCESS);

    ASSERT_NE(position(kAlice), nullptr);
    EXPECT_EQ(position(kAlice)->open_volume, 1);
    EXPECT_EQ(position(kAlice)->pending_buy_size, 0) << "the five it could not fill came off";
}

constexpr std::int32_t kLiquidSymbol = 302;
constexpr std::int64_t kCarol = 3;

class Liquidation : public Margin {
protected:
    void SetUp() override {
        Margin::SetUp();
        CoreSymbolSpecification spec = futures_symbol();
        spec.symbol_id = kLiquidSymbol;
        spec.maintenance_margin_bps = 5'000;
        ASSERT_EQ(core.add_symbol(spec), C::SUCCESS);
        ASSERT_EQ(add_user(kCarol), C::SUCCESS);
        ASSERT_EQ(deposit(kCarol, 1'000), C::SUCCESS);
    }

    C mark(std::int64_t price, std::int32_t symbol = kLiquidSymbol) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::SET_MARK_PRICE;
        cmd.symbol = symbol;
        cmd.price = price;
        return run(cmd);
    }

    C liquidate(std::int64_t uid, std::int64_t cap = 0, std::int32_t symbol = kLiquidSymbol) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::LIQUIDATE;
        cmd.uid = uid;
        cmd.symbol = symbol;
        cmd.order_id = 9'000;
        cmd.price = cap;
        return run(cmd);
    }

    C fund(std::int64_t amount, std::int64_t transaction) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::BALANCE_ADJUSTMENT;
        cmd.symbol = kUsd;
        cmd.price = amount;
        cmd.order_id = transaction;
        cmd.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::INSURANCE));
        return run(cmd);
    }

    [[nodiscard]] std::int64_t insurance() const {
        std::int64_t total = 0;
        core.risk().for_each_insurance([&](std::int32_t currency, std::int64_t amount) {
            if (currency == kUsd) {
                total += amount;
            }
        });
        return total;
    }

    [[nodiscard]] const SymbolPositionRecord* carol() const {
        const UserProfile* profile = core.users().find(kCarol);
        return profile == nullptr ? nullptr : profile->position(kLiquidSymbol);
    }

    void carol_long_and_a_bid_at_800(std::int64_t bid_size = 10) {
        ASSERT_EQ(place_on(kLiquidSymbol, 1, kBob, OrderAction::ASK, 1'000, 5), C::SUCCESS);
        ASSERT_EQ(place_on(kLiquidSymbol, 2, kCarol, OrderAction::BID, 1'000, 5), C::SUCCESS);
        ASSERT_EQ(core.users().find(kCarol)->balance(kUsd), 985);
        ASSERT_EQ(place_on(kLiquidSymbol, 3, kBob, OrderAction::BID, 800, bid_size), C::SUCCESS);
    }
};

TEST_F(Liquidation, AMarkPriceIsForAFuturesSymbolAndPositive) {
    EXPECT_EQ(mark(900, 999), C::INVALID_SYMBOL);
    EXPECT_EQ(mark(0), C::INVALID_ORDER_PRICE);
    EXPECT_EQ(mark(-5), C::INVALID_ORDER_PRICE);
    EXPECT_EQ(core.risk().mark_price(kLiquidSymbol), 0);
    ASSERT_EQ(mark(900), C::SUCCESS);
    EXPECT_EQ(core.risk().mark_price(kLiquidSymbol), 900);
}

TEST_F(Liquidation, ASpotSymbolHasNoMarkPrice) {
    CoreSymbolSpecification spot{};
    spot.symbol_id = 303;
    spot.type = SymbolType::CURRENCY_EXCHANGE_PAIR;
    spot.base_currency = 11;
    spot.quote_currency = kUsd;
    spot.base_scale_k = 1;
    spot.quote_scale_k = 1;
    ASSERT_EQ(core.add_symbol(spot), C::SUCCESS);
    EXPECT_EQ(mark(900, 303), C::UNSUPPORTED_SYMBOL_TYPE);
    EXPECT_EQ(core.risk().mark_price(303), 0);
}

TEST_F(Liquidation, AResetForgetsMarksAndTheFund) {
    ASSERT_EQ(mark(900), C::SUCCESS);
    ASSERT_EQ(fund(100, 7), C::SUCCESS);
    OrderCommand reset{};
    reset.command = OrderCommandType::RESET;
    core.process_service(reset);
    ASSERT_EQ(reset.result_code, C::SUCCESS);
    EXPECT_EQ(core.risk().mark_price(kLiquidSymbol), 0);
    EXPECT_EQ(insurance(), 0);
    EXPECT_EQ(fund(100, 1), C::SUCCESS) << "the fund's transaction ids start again too";
}

TEST_F(Liquidation, NothingIsLiquidatedWithoutAMarkPrice) {
    ASSERT_NO_FATAL_FAILURE(carol_long_and_a_bid_at_800());
    EXPECT_EQ(liquidate(kCarol), C::RISK_NO_MARK_PRICE);
    ASSERT_NE(carol(), nullptr);
    EXPECT_EQ(carol()->open_volume, 5);
}

TEST_F(Liquidation, AUserAboveMaintenanceIsNotLiquidated) {
    ASSERT_NO_FATAL_FAILURE(carol_long_and_a_bid_at_800());
    // 985 - 5 * 100 = 485 of equity against 250 to keep.
    ASSERT_EQ(mark(900), C::SUCCESS);
    EXPECT_EQ(liquidate(kCarol), C::RISK_LIQUIDATION_NOT_REQUIRED);
    // 985 - 5 * 147 = 250: exactly at it is still enough.
    ASSERT_EQ(mark(853), C::SUCCESS);
    EXPECT_EQ(liquidate(kCarol), C::RISK_LIQUIDATION_NOT_REQUIRED);
    EXPECT_EQ(carol()->open_volume, 5);
    EXPECT_EQ(carol()->pending_sell_size, 0) << "a refusal holds nothing";
}

TEST_F(Liquidation, ABreachedPositionIsClosedAndTheFundCoversTheDeficit) {
    ASSERT_NO_FATAL_FAILURE(carol_long_and_a_bid_at_800());
    ASSERT_EQ(fund(500, 1), C::SUCCESS);
    // 985 - 5 * 148 = 245 < 250; at 100 a lot to open, 245 keeps two lots, so three are sold.
    ASSERT_EQ(mark(852), C::SUCCESS);

    ASSERT_EQ(liquidate(kCarol), C::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::TRADE);
    EXPECT_EQ(events[0].price, 800);
    EXPECT_EQ(events[0].size, 3);
    EXPECT_EQ(events[0].matched_order_uid, kBob);
    ASSERT_NE(carol(), nullptr);
    EXPECT_EQ(carol()->open_volume, 2);
    EXPECT_EQ(carol()->pending_sell_size, 0);

    ASSERT_EQ(liquidate(kCarol), C::SUCCESS);
    EXPECT_EQ(carol(), nullptr) << "closed";
    EXPECT_EQ(core.users().find(kCarol)->balance(kUsd), 0);
    EXPECT_EQ(insurance(), 500 - 15);
}

TEST_F(Liquidation, ADeficitWithAnEmptyFundLeavesItNegative) {
    ASSERT_NO_FATAL_FAILURE(carol_long_and_a_bid_at_800());
    ASSERT_EQ(mark(800), C::SUCCESS);
    ASSERT_EQ(liquidate(kCarol), C::SUCCESS);
    EXPECT_EQ(core.users().find(kCarol)->balance(kUsd), 0);
    EXPECT_EQ(insurance(), -15) << "a loss nobody has covered yet, in the identity all the same";
}

TEST_F(Liquidation, ASurplusStaysWithItsOwner) {
    ASSERT_EQ(place_on(kLiquidSymbol, 1, kBob, OrderAction::ASK, 1'000, 5), C::SUCCESS);
    ASSERT_EQ(place_on(kLiquidSymbol, 2, kCarol, OrderAction::BID, 1'000, 5), C::SUCCESS);
    ASSERT_EQ(place_on(kLiquidSymbol, 3, kBob, OrderAction::BID, 990, 5), C::SUCCESS);
    ASSERT_EQ(mark(800), C::SUCCESS);
    ASSERT_EQ(liquidate(kCarol), C::SUCCESS);
    EXPECT_EQ(core.users().find(kCarol)->balance(kUsd), 985 - 50);
    EXPECT_EQ(insurance(), 0);
}

TEST_F(Liquidation, TheUsersOrdersGoFirst) {
    ASSERT_NO_FATAL_FAILURE(carol_long_and_a_bid_at_800());
    ASSERT_EQ(place_on(kLiquidSymbol, 4, kCarol, OrderAction::ASK, 2'000, 2), C::SUCCESS);
    ASSERT_EQ(carol()->pending_sell_size, 2);
    ASSERT_EQ(mark(800), C::SUCCESS);

    ASSERT_EQ(liquidate(kCarol), C::SUCCESS);
    ASSERT_EQ(events.size(), 2U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::MASS_CANCEL_ASK);
    EXPECT_EQ(events[0].matched_order_id, 4);
    EXPECT_EQ(events[1].event_type, MatcherEventType::TRADE);
    EXPECT_EQ(carol(), nullptr) << "nothing pending is left behind either";
}

TEST_F(Liquidation, AThinBookClosesWhatItCanAndKeepsNothingPending) {
    ASSERT_NO_FATAL_FAILURE(carol_long_and_a_bid_at_800(2));
    ASSERT_EQ(mark(800), C::SUCCESS);

    ASSERT_EQ(liquidate(kCarol), C::SUCCESS);
    ASSERT_EQ(events.size(), 2U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::REJECT);
    EXPECT_EQ(events[0].size, 3);
    ASSERT_NE(carol(), nullptr);
    EXPECT_EQ(carol()->open_volume, 3);
    EXPECT_EQ(carol()->pending_sell_size, 0);
    EXPECT_EQ(insurance(), 0) << "nothing realised yet, so nothing to cover";

    ASSERT_EQ(place_on(kLiquidSymbol, 5, kBob, OrderAction::BID, 800, 3), C::SUCCESS);
    ASSERT_EQ(liquidate(kCarol), C::SUCCESS);
    EXPECT_EQ(carol(), nullptr);
}

TEST_F(Liquidation, AWorstPriceIsRespected) {
    ASSERT_NO_FATAL_FAILURE(carol_long_and_a_bid_at_800());
    ASSERT_EQ(mark(800), C::SUCCESS);
    ASSERT_EQ(liquidate(kCarol, 850), C::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::REJECT);
    EXPECT_EQ(carol()->open_volume, 5);
    EXPECT_EQ(liquidate(kCarol, -1), C::INVALID_ORDER_PRICE);
}

TEST_F(Liquidation, AShortIsClosedByBuying) {
    ASSERT_EQ(place_on(kLiquidSymbol, 1, kBob, OrderAction::BID, 1'000, 5), C::SUCCESS);
    ASSERT_EQ(place_on(kLiquidSymbol, 2, kCarol, OrderAction::ASK, 1'000, 5), C::SUCCESS);
    ASSERT_EQ(place_on(kLiquidSymbol, 3, kBob, OrderAction::ASK, 1'100, 10), C::SUCCESS);
    ASSERT_EQ(mark(1'200), C::SUCCESS);

    ASSERT_EQ(liquidate(kCarol), C::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].price, 1'100);
    EXPECT_EQ(carol(), nullptr);
    EXPECT_EQ(core.users().find(kCarol)->balance(kUsd), 985 - 500);
}

TEST_F(Liquidation, OnlyASymbolWithAMaintenanceMarginLiquidates) {
    ASSERT_EQ(place(1, kBob, OrderAction::ASK, 1'000, 5), C::SUCCESS);
    ASSERT_EQ(place(2, kCarol, OrderAction::BID, 1'000, 5), C::SUCCESS);
    ASSERT_EQ(mark(10, kSymbol), C::SUCCESS);
    EXPECT_EQ(liquidate(kCarol, 0, kSymbol), C::RISK_LIQUIDATION_NOT_REQUIRED);
    EXPECT_EQ(liquidate(kCarol, 0, 999), C::MATCHING_INVALID_ORDER_BOOK_ID)
        << "as for a placement: the matching engine has the last word on a symbol it lacks";
    EXPECT_EQ(liquidate(77), C::AUTH_INVALID_USER);
    EXPECT_EQ(liquidate(kAlice), C::RISK_NO_MARK_PRICE)
        << "the mark is checked before the position";
    ASSERT_EQ(mark(900), C::SUCCESS);
    EXPECT_EQ(liquidate(kAlice), C::RISK_LIQUIDATION_NOT_REQUIRED) << "no position at all";
}

TEST_F(Liquidation, AGainElsewhereInTheSameCurrencyHoldsTheLineTooAndCountsByItsOwnMark) {
    ASSERT_EQ(place(10, kBob, OrderAction::BID, 1'000, 1), C::SUCCESS);
    ASSERT_EQ(place(11, kCarol, OrderAction::ASK, 1'000, 1), C::SUCCESS);
    ASSERT_EQ(place_on(kLiquidSymbol, 1, kBob, OrderAction::ASK, 1'000, 5), C::SUCCESS);
    ASSERT_EQ(place_on(kLiquidSymbol, 2, kCarol, OrderAction::BID, 1'000, 5), C::SUCCESS);
    ASSERT_EQ(place_on(kLiquidSymbol, 3, kBob, OrderAction::BID, 800, 10), C::SUCCESS);
    ASSERT_EQ(core.users().find(kCarol)->balance(kUsd), 1'000 - 3 - 15);
    // 982 - 5 * 148 + 300 = 542 against 250 to keep; the other symbol keeps nothing.
    ASSERT_EQ(mark(852), C::SUCCESS);
    ASSERT_EQ(mark(700, kSymbol), C::SUCCESS);
    EXPECT_EQ(liquidate(kCarol), C::RISK_LIQUIDATION_NOT_REQUIRED);
    // At 1000 the short is worth nothing: 242 against 250.
    ASSERT_EQ(mark(1'000, kSymbol), C::SUCCESS);
    EXPECT_EQ(liquidate(kCarol), C::SUCCESS);
}

TEST_F(Liquidation, ASymbolWhereTheUserOnlyHasOrdersIsNotLiquidated) {
    CoreSymbolSpecification other = futures_symbol();
    other.symbol_id = 304;
    other.maintenance_margin_bps = 5'000;
    ASSERT_EQ(core.add_symbol(other), C::SUCCESS);
    ASSERT_EQ(place_on(304, 20, kCarol, OrderAction::ASK, 2'000, 1), C::SUCCESS);
    ASSERT_NO_FATAL_FAILURE(carol_long_and_a_bid_at_800());
    ASSERT_EQ(mark(800), C::SUCCESS);
    ASSERT_EQ(mark(2'000, 304), C::SUCCESS);

    EXPECT_EQ(liquidate(kCarol, 0, 304), C::RISK_LIQUIDATION_NOT_REQUIRED);
    EXPECT_EQ(core.users().find(kCarol)->position(304)->pending_sell_size, 1);
    EXPECT_EQ(liquidate(kCarol), C::SUCCESS) << "the breached one is";
}

TEST_F(Liquidation, TheFundTakesPaymentsOnceEachAndOnlyIn) {
    EXPECT_EQ(fund(0, 1), C::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_NSF);
    EXPECT_EQ(fund(-5, 1), C::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_NSF);
    ASSERT_EQ(fund(300, 5), C::SUCCESS);
    EXPECT_EQ(fund(300, 5), C::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_SAME);
    EXPECT_EQ(fund(300, 4), C::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_MANY);
    ASSERT_EQ(fund(200, 6), C::SUCCESS);
    EXPECT_EQ(insurance(), 500);

    const auto report = core.total_balance_report();
    ASSERT_TRUE(report.has_value());
    EXPECT_EQ(report->insurance.at(kUsd), 500);
    EXPECT_TRUE(report->identity_holds()) << "a payment in is a deposit into nobody's account";
}

TEST_F(Liquidation, MarksAndTheFundAreStateAndSurviveASnapshot) {
    const StateHash before = core.risk().state_hash();
    ASSERT_EQ(mark(900), C::SUCCESS);
    const StateHash marked = core.risk().state_hash();
    EXPECT_NE(before, marked);
    ASSERT_EQ(mark(950), C::SUCCESS);
    EXPECT_NE(marked, core.risk().state_hash()) << "the price itself, not only that there is one";
    ASSERT_EQ(mark(900), C::SUCCESS);
    ASSERT_EQ(marked, core.risk().state_hash());
    ASSERT_EQ(fund(100, 1), C::SUCCESS);
    EXPECT_NE(marked, core.risk().state_hash());

    BytesWriter out;
    core.risk().write_snapshot(out);
    SymbolSpecificationProvider symbols;
    UserProfileService users;
    RiskEngine restored{symbols, users, margin_config().risk};
    BytesReader in{out.bytes()};
    ASSERT_TRUE(restored.read_snapshot(in));
    EXPECT_TRUE(in.exhausted());
    EXPECT_EQ(restored.state_hash(), core.risk().state_hash());
    EXPECT_EQ(restored.mark_price(kLiquidSymbol), 900);
    EXPECT_EQ(symbols.find(kLiquidSymbol)->maintenance_margin_bps, 5'000);
}

TEST_F(MarginSelfTrade, AMassCancelReleasesPendingExposureOnBothSides) {
    ASSERT_EQ(order(1, OrderAction::BID, 90, 5), C::SUCCESS);
    ASSERT_EQ(order(2, OrderAction::ASK, 110, 7), C::SUCCESS);
    const SymbolPositionRecord* position = core.users().find(kAlice)->position(kSymbol);
    ASSERT_NE(position, nullptr);
    ASSERT_EQ(position->pending_buy_size, 5);
    ASSERT_EQ(position->pending_sell_size, 7);

    OrderCommand cmd{};
    cmd.command = OrderCommandType::CANCEL_ALL_ORDERS;
    cmd.uid = kAlice;
    cmd.symbol = kSymbol;
    ASSERT_EQ(run(cmd), C::SUCCESS);

    EXPECT_EQ(core.users().find(kAlice)->position(kSymbol), nullptr)
        << "nothing pending and nothing open: the record is dropped, as after a cancel";
    EXPECT_EQ(core.users().find(kAlice)->balance(kUsd), 1'000'000);
}

TEST_F(MarginSelfTrade, AnExpiredOrderReleasesItsPendingExposure) {
    OrderCommand bid{};
    bid.command = OrderCommandType::PLACE_ORDER;
    bid.order_id = 1;
    bid.uid = kAlice;
    bid.symbol = kSymbol;
    bid.action = OrderAction::BID;
    bid.price = 90;
    bid.size = 5;
    bid.expire_time = 10;
    ASSERT_EQ(run(bid), C::SUCCESS);
    ASSERT_EQ(order(2, OrderAction::ASK, 110, 7), C::SUCCESS);

    OrderCommand tick{};
    tick.command = OrderCommandType::TIME_TICK;
    tick.symbol = kSymbol;
    tick.timestamp = 10;
    ASSERT_EQ(run(tick), C::AUTH_COMMAND_NOT_PERMITTED);
    ASSERT_NE(core.users().find(kAlice)->position(kSymbol), nullptr);
    EXPECT_EQ(core.users().find(kAlice)->position(kSymbol)->pending_buy_size, 5)
        << "a refused tick removes nothing";

    CoreClock<ExchangeCore> clock{core, [] { return std::int64_t{10}; }};
    ASSERT_EQ(clock.tick(kSymbol), C::SUCCESS);
    EXPECT_TRUE(core.validate_internal_state());

    const SymbolPositionRecord* position = core.users().find(kAlice)->position(kSymbol);
    ASSERT_NE(position, nullptr);
    EXPECT_EQ(position->pending_buy_size, 0);
    EXPECT_EQ(position->pending_sell_size, 7) << "the order that does not expire keeps its";
    EXPECT_EQ(core.users().find(kAlice)->balance(kUsd), 1'000'000);

    EXPECT_EQ(clock.tick(kSymbol + 1'000), C::MATCHING_INVALID_ORDER_BOOK_ID)
        << "a book that does not exist";
}

TEST_F(MarginSelfTrade, ACancelledRestingOrderReleasesItsPendingExposure) {
    ASSERT_EQ(order(1, OrderAction::BID, 100, 5), C::SUCCESS);
    const SymbolPositionRecord* position = core.users().find(kAlice)->position(kSymbol);
    ASSERT_NE(position, nullptr);
    ASSERT_EQ(position->pending_buy_size, 5);

    ASSERT_EQ(order(2, OrderAction::ASK, 100, 5), C::SUCCESS);
    position = core.users().find(kAlice)->position(kSymbol);
    ASSERT_NE(position, nullptr);
    EXPECT_EQ(position->pending_buy_size, 0);
    EXPECT_EQ(position->pending_sell_size, 5) << "the new ask rests";
    EXPECT_EQ(position->open_volume, 0) << "and nothing traded";
    EXPECT_EQ(core.users().find(kAlice)->balance(kUsd), 1'000'000) << "so nobody paid a fee";
}

} // namespace
} // namespace oeme::core
