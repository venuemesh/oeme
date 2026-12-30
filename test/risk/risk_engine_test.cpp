// SPDX-License-Identifier: Apache-2.0

/// Expectations are worked out by hand: baseScaleK 100, quoteScaleK 10, takerFee 2, makerFee 1.

#include "support/spot_core_fixture.hpp"

#include "oeme/core/common/bytes.hpp"

#include <cstdint>
#include <limits>
#include <vector>

namespace oeme::core {
namespace {

using C = CommandResultCode;
using testing::kUsd;
using testing::kXbt;
using testing::SpotCoreFixture;

constexpr std::int64_t kAlice = 1;
constexpr std::int64_t kBob = 2;

class Risk : public SpotCoreFixture {
protected:
    void SetUp() override {
        SpotCoreFixture::SetUp();
        ASSERT_EQ(add_user(kAlice), C::SUCCESS);
        ASSERT_EQ(add_user(kBob), C::SUCCESS);
        ASSERT_EQ(deposit(kAlice, kUsd, 1'000'000, 1), C::SUCCESS);
        ASSERT_EQ(deposit(kBob, kXbt, 1'000'000, 1), C::SUCCESS);
    }
};

OrderCommand for_user(OrderCommandType type, std::int64_t uid) {
    OrderCommand cmd{};
    cmd.command = type;
    cmd.uid = uid;
    return cmd;
}

TEST_F(Risk, LooksAheadOnlyForCommandsThatReadTheirUsersProfile) {
    using T = OrderCommandType;
    for (const T type : {T::PLACE_ORDER, T::CANCEL_ORDER, T::MOVE_ORDER, T::REDUCE_ORDER}) {
        const OrderCommand cmd = for_user(type, kAlice);
        EXPECT_NE(risk.prefetch_far(cmd), nullptr) << static_cast<int>(to_code(type));
        EXPECT_EQ(risk.prefetch_near(cmd), users.find(kAlice)) << static_cast<int>(to_code(type));
    }
    for (const T type : {T::ADD_USER, T::BALANCE_ADJUSTMENT, T::SUSPEND_USER, T::RESUME_USER,
                         T::ORDER_BOOK_REQUEST, T::TIME_TICK, T::NOP}) {
        const OrderCommand cmd = for_user(type, kAlice);
        EXPECT_EQ(risk.prefetch_far(cmd), nullptr) << static_cast<int>(to_code(type));
        EXPECT_EQ(risk.prefetch_near(cmd), nullptr) << static_cast<int>(to_code(type));
    }

    EXPECT_NE(risk.prefetch_far(for_user(T::PLACE_ORDER, 999)), nullptr);
    EXPECT_EQ(risk.prefetch_near(for_user(T::PLACE_ORDER, 999)), nullptr);
}

TEST_F(Risk, HoldsNothingForExactlyTheCommandsItSaysItHoldsNothingFor) {
    using T = OrderCommandType;
    for (const T type :
         {T::PLACE_ORDER, T::CANCEL_ORDER, T::MOVE_ORDER, T::REDUCE_ORDER, T::CANCEL_ALL_ORDERS,
          T::ORDER_BOOK_REQUEST, T::SET_MARK_PRICE, T::LIQUIDATE, T::TIME_TICK, T::ADD_USER,
          T::BALANCE_ADJUSTMENT, T::SUSPEND_USER, T::RESUME_USER, T::BINARY_DATA_QUERY,
          T::BINARY_DATA_COMMAND, T::NOP, T::MOVE_SYMBOL}) {
        if (!RiskEngine::holds_nothing(type)) {
            continue;
        }
        OrderCommand cmd = for_user(type, kAlice);
        cmd.symbol = testing::kSpotSymbol;
        cmd.order_id = 77;
        cmd.price = 15'000;
        cmd.size = 3;
        const StateHash before = risk.state_hash();
        risk.pre_process(cmd);
        EXPECT_EQ(cmd.result_code, C::NEW) << static_cast<int>(to_code(type));
        EXPECT_EQ(risk.state_hash(), before) << static_cast<int>(to_code(type));
    }
    EXPECT_FALSE(RiskEngine::holds_nothing(T::PLACE_ORDER));
    EXPECT_FALSE(RiskEngine::holds_nothing(T::BALANCE_ADJUSTMENT));
    EXPECT_FALSE(RiskEngine::holds_nothing(T::LIQUIDATE));
}

TEST_F(Risk, ACancelOfAUsersOrdersSaysWhenTheUserHasNoneOpen) {
    using T = OrderCommandType;
    OrderCommand none = for_user(T::CANCEL_ALL_ORDERS, kAlice);
    none.symbol = testing::kSpotSymbol;
    risk.pre_process(none);
    EXPECT_EQ(none.result_code, kNothingOpen);

    OrderCommand account = for_user(T::CANCEL_ACCOUNT_ORDERS, kAlice);
    account.size = 5;
    risk.pre_process(account);
    EXPECT_EQ(account.size, kNothingOpenSize);
    EXPECT_EQ(account.result_code, C::NEW) << "the leading matching shard answers in the code";

    OrderCommand unknown = for_user(T::CANCEL_ALL_ORDERS, 999);
    unknown.symbol = testing::kSpotSymbol;
    risk.pre_process(unknown);
    EXPECT_EQ(unknown.result_code, C::NEW) << "a user with no profile";
    OrderCommand unknown_account = for_user(T::CANCEL_ACCOUNT_ORDERS, 999);
    unknown_account.size = kNothingOpenSize;
    risk.pre_process(unknown_account);
    EXPECT_EQ(unknown_account.size, 0) << "a user with no profile: the books look";

    OrderCommand place = for_user(T::PLACE_ORDER, kAlice);
    place.symbol = testing::kSpotSymbol;
    place.order_id = 79;
    place.price = 15'000;
    place.size = 3;
    place.action = OrderAction::BID;
    place.reserve_bid_price = 15'000;
    risk.pre_process(place);
    ASSERT_EQ(place.result_code, C::VALID_FOR_MATCHING_ENGINE);

    OrderCommand some = for_user(T::CANCEL_ALL_ORDERS, kAlice);
    some.symbol = testing::kSpotSymbol;
    risk.pre_process(some);
    EXPECT_EQ(some.result_code, C::NEW) << "an order on its way to the book was forgotten";
    OrderCommand some_account = for_user(T::CANCEL_ACCOUNT_ORDERS, kAlice);
    some_account.size = kNothingOpenSize;
    risk.pre_process(some_account);
    EXPECT_EQ(some_account.size, 0) << "an order on its way to the book was forgotten";
    EXPECT_EQ(some_account.result_code, C::NEW);

    RiskEngine other{symbols, users, {}, ShardSpec::of(kBob % 2 == 0 ? 1 : 0, 2)};
    for (const T type : {T::CANCEL_ALL_ORDERS, T::CANCEL_ACCOUNT_ORDERS}) {
        OrderCommand elsewhere = for_user(type, kBob);
        elsewhere.symbol = testing::kSpotSymbol;
        elsewhere.size = 5;
        other.pre_process(elsewhere);
        EXPECT_EQ(elsewhere.result_code, C::NEW) << "a shard answered for another's user";
        EXPECT_EQ(elsewhere.size, 5) << "a shard wrote the word for another's user";
    }
}

TEST_F(Risk, AnotherShardsPlacementChangesNothing) {
    RiskEngine other{symbols, users, {}, ShardSpec::of(kAlice % 2 == 0 ? 1 : 0, 2)};
    OrderCommand cmd = for_user(OrderCommandType::PLACE_ORDER, kAlice);
    cmd.symbol = testing::kSpotSymbol;
    cmd.order_id = 78;
    cmd.price = 15'000;
    cmd.size = 3;
    cmd.action = OrderAction::BID;
    cmd.reserve_bid_price = 15'000;
    const StateHash before = other.state_hash();
    other.pre_process(cmd);
    EXPECT_EQ(cmd.result_code, C::NEW);
    EXPECT_EQ(other.state_hash(), before);
}

TEST_F(Risk, LooksAheadOnlyForTheUsersItsShardOwns) {
    // Another shard's profiles are written by another thread; prefetching one would steal its line.
    const RiskEngine odd{symbols, users, {}, ShardSpec::of(1, 2)};
    const RiskEngine even{symbols, users, {}, ShardSpec::of(0, 2)};
    const OrderCommand alice = for_user(OrderCommandType::PLACE_ORDER, kAlice);
    const OrderCommand bob = for_user(OrderCommandType::PLACE_ORDER, kBob);

    EXPECT_NE(odd.prefetch_far(alice), nullptr);
    EXPECT_EQ(odd.prefetch_near(alice), users.find(kAlice));
    EXPECT_EQ(odd.prefetch_far(bob), nullptr);
    EXPECT_EQ(odd.prefetch_near(bob), nullptr);

    EXPECT_NE(even.prefetch_far(bob), nullptr);
    EXPECT_EQ(even.prefetch_near(bob), users.find(kBob));
    EXPECT_EQ(even.prefetch_far(alice), nullptr);
    EXPECT_EQ(even.prefetch_near(alice), nullptr);
}

TEST_F(Risk, AnUnknownUserCannotPlace) {
    EXPECT_EQ(place(1, /*uid=*/999, OrderAction::BID, 100, 5, OrderType::GTC, 110),
              C::AUTH_INVALID_USER);
}

TEST_F(Risk, AnUnknownSymbolIsRefused) {
    OrderCommand cmd{};
    cmd.command = OrderCommandType::PLACE_ORDER;
    cmd.uid = kAlice;
    cmd.symbol = 9'999;
    cmd.action = OrderAction::BID;
    cmd.price = 100;
    cmd.size = 5;
    cmd.reserve_bid_price = 110;
    EXPECT_EQ(submit(cmd), C::INVALID_SYMBOL);
}

TEST_F(Risk, ABidReservingBelowItsLimitPriceIsRefused) {
    EXPECT_EQ(place(1, kAlice, OrderAction::BID, 100, 5, OrderType::GTC, /*reserve=*/99),
              C::RISK_INVALID_RESERVE_BID_PRICE);
    EXPECT_EQ(balance(kAlice, kUsd), 1'000'000) << "and holds nothing";
}

TEST_F(Risk, ABidReservingExactlyItsLimitPriceIsAllowed) {
    EXPECT_EQ(place(1, kAlice, OrderAction::BID, 100, 5, OrderType::GTC, /*reserve=*/100),
              C::SUCCESS);
}

TEST_F(Risk, AnAskAtTheLowestPriceStillCoversItsFee) {
    EXPECT_EQ(place(1, kBob, OrderAction::ASK, 0, 5), C::INVALID_ORDER_PRICE);
    EXPECT_EQ(balance(kBob, kXbt), 1'000'000);

    EXPECT_EQ(place(2, kBob, OrderAction::ASK, 1, 5), C::SUCCESS);
}

TEST_F(Risk, ABudgetOrderMustReserveExactlyItsBudget) {
    EXPECT_EQ(
        place(1, kAlice, OrderAction::BID, 5'000, 5, OrderType::FOK_BUDGET, /*reserve=*/6'000),
        C::RISK_INVALID_RESERVE_BID_PRICE);
}

TEST_F(Risk, ABidHoldsAtItsReservePriceAndTheTakerFee) {
    // 5 * (110 * 10 + 2) = 5 * 1102 = 5510
    ASSERT_EQ(place(1, kAlice, OrderAction::BID, 100, 5, OrderType::GTC, 110), C::SUCCESS);
    EXPECT_EQ(balance(kAlice, kUsd), 1'000'000 - 5'510);
}

TEST_F(Risk, AnAskHoldsBasePerLotRegardlessOfPrice) {
    ASSERT_EQ(place(1, kBob, OrderAction::ASK, 100, 5), C::SUCCESS);
    EXPECT_EQ(balance(kBob, kXbt), 1'000'000 - 500);

    ASSERT_EQ(place(2, kBob, OrderAction::ASK, 100'000, 5), C::SUCCESS);
    EXPECT_EQ(balance(kBob, kXbt), 1'000'000 - 1'000);
}

TEST_F(Risk, InsufficientFundsLeaveTheBalanceUntouched) {
    // Alice holds 1,000,000 USD; 1000 lots at reserve 110 need 1000 * 1102 = 1,102,000.
    EXPECT_EQ(place(1, kAlice, OrderAction::BID, 100, 1'000, OrderType::GTC, 110), C::RISK_NSF);
    EXPECT_EQ(balance(kAlice, kUsd), 1'000'000) << "the speculative hold was reverted";
}

TEST_F(Risk, AnOrderThatFitsExactlyIsAccepted) {
    // The boundary of the same case: 907 lots need 907 * 1102 = 999,514.
    ASSERT_EQ(place(1, kAlice, OrderAction::BID, 100, 907, OrderType::GTC, 110), C::SUCCESS);
    EXPECT_EQ(balance(kAlice, kUsd), 1'000'000 - 999'514);

    EXPECT_EQ(place(2, kAlice, OrderAction::BID, 100, 1, OrderType::GTC, 110), C::RISK_NSF);
}

TEST_F(Risk, ASnapshotKeepsEachClasssFeeDiscount) {
    OrderCommand rules{};
    rules.command = OrderCommandType::SET_ACCOUNT_CLASS_RULES;
    rules.symbol = 1;
    rules.order_id = -1;
    rules.reserve_bid_price = RiskEngine::pack_class_word(AccountMode::TRADE, 2'500);
    ASSERT_EQ(submit(rules), C::SUCCESS);
    ASSERT_EQ(risk.account_class_rules(1).fee_discount_bps, 2'500);

    BytesWriter out;
    risk.write_snapshot(out);
    RiskEngine restored{symbols, users};
    BytesReader in{out.bytes()};
    ASSERT_TRUE(restored.read_snapshot(in));
    EXPECT_EQ(restored.account_class_rules(1).fee_discount_bps, 2'500);
    EXPECT_EQ(restored.state_hash(), risk.state_hash());
}

TEST_F(Risk, AFuturesSymbolIsRefusedUntilMarginArrives) {
    CoreSymbolSpecification futures = testing::simple_spot();
    futures.symbol_id = 301;
    futures.type = SymbolType::FUTURES_CONTRACT;
    ASSERT_EQ(symbols.add_symbol(futures), C::SUCCESS);

    OrderCommand cmd{};
    cmd.command = OrderCommandType::PLACE_ORDER;
    cmd.uid = kAlice;
    cmd.symbol = 301;
    cmd.action = OrderAction::BID;
    cmd.price = 100;
    cmd.size = 1;
    cmd.reserve_bid_price = 100;

    risk.pre_process(cmd);
    EXPECT_EQ(cmd.result_code, C::RISK_MARGIN_TRADING_DISABLED);
}

TEST_F(Risk, AheadOfSettlementMarginIsLeftUndecidedAndASpotRefusalAskedAgain) {
    RiskEngine margin{symbols, users, RiskEngineConfig{.margin_trading_enabled = true}};
    CoreSymbolSpecification futures = testing::simple_spot();
    futures.symbol_id = 301;
    futures.type = SymbolType::FUTURES_CONTRACT;
    futures.margin_buy = 100;
    futures.margin_sell = 100;
    ASSERT_EQ(symbols.add_symbol(futures), C::SUCCESS);

    const auto order = [](OrderCommandType type, std::int32_t symbol, std::int64_t id,
                          std::int64_t size) {
        CoreCommand cmd{};
        cmd.command = type;
        cmd.uid = kAlice;
        cmd.symbol = symbol;
        cmd.order_id = id;
        cmd.action = OrderAction::BID;
        cmd.price = 100;
        cmd.size = size;
        cmd.reserve_bid_price = symbol == 301 ? 100 : 110;
        return cmd;
    };

    using T = OrderCommandType;
    for (const T type : {T::PLACE_ORDER, T::INCREASE_ORDER, T::REPLACE_ORDER}) {
        CoreCommand cmd = order(type, 301, 90, 1);
        const StateHash before = margin.state_hash();
        margin.pre_process_ahead(0, cmd);
        EXPECT_EQ(cmd.result_code, C::NEW) << static_cast<int>(to_code(type));
        EXPECT_EQ(margin.state_hash(), before) << static_cast<int>(to_code(type));
        EXPECT_TRUE(margin.decide_again(cmd)) << static_cast<int>(to_code(type));
    }

    CoreCommand fits = order(T::PLACE_ORDER, testing::kSpotSymbol, 92, 1);
    risk.pre_process_ahead(0, fits);
    EXPECT_EQ(fits.result_code, C::VALID_FOR_MATCHING_ENGINE);
    EXPECT_FALSE(risk.decide_again(fits));

    CoreCommand short_of = order(T::PLACE_ORDER, testing::kSpotSymbol, 93, 1'000);
    const std::int64_t held = balance(kAlice, kUsd);
    risk.pre_process_ahead(0, short_of);
    EXPECT_EQ(short_of.result_code, C::RISK_NSF);
    EXPECT_EQ(balance(kAlice, kUsd), held);
    EXPECT_TRUE(risk.decide_again(short_of));

    CoreCommand place = order(T::PLACE_ORDER, 301, 91, 1);
    margin.pre_process(place);
    EXPECT_EQ(place.result_code, C::VALID_FOR_MATCHING_ENGINE);
    EXPECT_FALSE(margin.decide_again(place));
    ASSERT_TRUE(users.find(kAlice)->has_positions());

    for (const T type : {T::PLACE_ORDER, T::INCREASE_ORDER, T::REPLACE_ORDER}) {
        CoreCommand spot = order(type, testing::kSpotSymbol, 94, 1);
        const StateHash before = risk.state_hash();
        risk.pre_process_ahead(0, spot);
        EXPECT_EQ(spot.result_code, C::NEW) << static_cast<int>(to_code(type));
        EXPECT_EQ(risk.state_hash(), before) << static_cast<int>(to_code(type));
        EXPECT_TRUE(risk.decide_again(spot)) << static_cast<int>(to_code(type));
    }
    CoreCommand spot = order(T::PLACE_ORDER, testing::kSpotSymbol, 95, 1);
    risk.pre_process(spot);
    EXPECT_EQ(spot.result_code, C::VALID_FOR_MATCHING_ENGINE);
    EXPECT_FALSE(risk.decide_again(spot));

    EXPECT_TRUE(RiskEngine::answered_ahead(T::PLACE_ORDER));
    EXPECT_TRUE(RiskEngine::answered_ahead(T::CANCEL_ORDER));
    for (const T type : {T::BALANCE_ADJUSTMENT, T::ADD_USER, T::SUSPEND_USER, T::SET_MARK_PRICE,
                         T::LIQUIDATE, T::BINARY_DATA_COMMAND, T::PERSIST_STATE_RISK, T::RESET}) {
        EXPECT_FALSE(RiskEngine::answered_ahead(type)) << static_cast<int>(to_code(type));
    }
}

TEST_F(Risk, AnAdjustmentThatWouldWrapIsRefusedAndChangesNothing) {
    const std::int64_t max = std::numeric_limits<std::int64_t>::max();
    EXPECT_EQ(deposit(kAlice, kUsd, max, 2), C::ORDER_AMOUNT_OVERFLOW) << "the balance would wrap";
    EXPECT_EQ(deposit(kBob, kUsd, std::numeric_limits<std::int64_t>::min(), 3),
              C::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_NSF)
        << "no balance covers this one, so its counter is never reached";
    EXPECT_EQ(balance(kAlice, kUsd), 1'000'000);
    EXPECT_EQ(balance(kBob, kUsd), 0);
    EXPECT_EQ(users.find(kAlice)->adjustments_counter(), 1) << "nor is the transaction spent";

    EXPECT_EQ(deposit(kBob, kUsd, max - 1'000'000, 4), C::SUCCESS);
    EXPECT_EQ(users.adjustments(kUsd), -max);
    ASSERT_EQ(add_user(3), C::SUCCESS);
    EXPECT_EQ(deposit(3, kUsd, 2, 5), C::ORDER_AMOUNT_OVERFLOW);
    EXPECT_EQ(balance(3, kUsd), 0);
}

TEST_F(Risk, AnInsurancePaymentThatWouldWrapIsRefused) {
    RiskEngine margin{symbols, users, RiskEngineConfig{.margin_trading_enabled = true}};
    OrderCommand cmd{};
    cmd.command = OrderCommandType::BALANCE_ADJUSTMENT;
    cmd.symbol = kXbt;
    cmd.price = std::numeric_limits<std::int64_t>::max();
    cmd.order_id = 1;
    cmd.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::INSURANCE));
    margin.pre_process(cmd);
    EXPECT_EQ(cmd.result_code, C::ORDER_AMOUNT_OVERFLOW)
        << "Bob's deposit already sits in the counter";
    EXPECT_EQ(users.adjustments(kXbt), -1'000'000);
    cmd.price = std::numeric_limits<std::int64_t>::max() - 1'000'000;
    cmd.order_id = 2;
    margin.pre_process(cmd);
    EXPECT_EQ(cmd.result_code, C::SUCCESS);
    cmd.price = 2;
    cmd.order_id = 3;
    margin.pre_process(cmd);
    EXPECT_EQ(cmd.result_code, C::ORDER_AMOUNT_OVERFLOW);
    EXPECT_EQ(users.adjustments(kXbt), std::numeric_limits<std::int64_t>::min() + 1);
}

TEST_F(Risk, ABalanceThatWouldWrapIsRefusedWhereItsCounterWouldNot) {
    OrderCommand cmd{};
    cmd.command = OrderCommandType::BALANCE_ADJUSTMENT;
    cmd.uid = kAlice;
    cmd.symbol = kUsd;
    cmd.price = std::numeric_limits<std::int64_t>::max() - 1'000'000 + 1;
    cmd.order_id = 2;
    cmd.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::SUSPEND));
    EXPECT_EQ(submit(cmd), C::ORDER_AMOUNT_OVERFLOW);
    EXPECT_EQ(balance(kAlice, kUsd), 1'000'000);
    EXPECT_EQ(users.suspends(kUsd), 0);
}

TEST_F(Risk, AnInsuranceFundThatWouldWrapIsRefusedWhereItsCounterWouldNot) {
    ASSERT_EQ(deposit(kBob, kXbt, -1'000'000, 2), C::SUCCESS);
    ASSERT_EQ(users.adjustments(kXbt), 0);
    RiskEngine margin{symbols, users, RiskEngineConfig{.margin_trading_enabled = true}};
    OrderCommand cmd{};
    cmd.command = OrderCommandType::BALANCE_ADJUSTMENT;
    cmd.symbol = kXbt;
    cmd.price = std::numeric_limits<std::int64_t>::max();
    cmd.order_id = 1;
    cmd.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::INSURANCE));
    margin.pre_process(cmd);
    ASSERT_EQ(cmd.result_code, C::SUCCESS);
    cmd.price = 1;
    cmd.order_id = 2;
    margin.pre_process(cmd);
    EXPECT_EQ(cmd.result_code, C::ORDER_AMOUNT_OVERFLOW)
        << "the counter had room for it, the fund had not";
    EXPECT_EQ(users.adjustments(kXbt), -std::numeric_limits<std::int64_t>::max());
}

TEST_F(Risk, AnAdjustmentOfAnUnknownTypeIsRefused) {
    OrderCommand cmd{};
    cmd.command = OrderCommandType::BALANCE_ADJUSTMENT;
    cmd.uid = kAlice;
    cmd.symbol = kUsd;
    cmd.price = 500;
    cmd.order_id = 2;
    cmd.order_type = static_cast<OrderType>(7);
    EXPECT_EQ(submit(cmd), C::INVALID_ORDER_TYPE);
    EXPECT_EQ(balance(kAlice, kUsd), 1'000'000);
    EXPECT_EQ(users.find(kAlice)->adjustments_counter(), 1);
}

TEST_F(Risk, AFuturesOrderWhoseMarginWouldWrapIsRefused) {
    // A margin of 4 a lot at price 1: 2^62 lots fit the notional bound, but the margin wraps to 0.
    RiskEngine margin{symbols, users, RiskEngineConfig{.margin_trading_enabled = true}};
    CoreSymbolSpecification futures = testing::simple_spot();
    futures.symbol_id = 302;
    futures.type = SymbolType::FUTURES_CONTRACT;
    futures.quote_scale_k = 1;
    futures.taker_fee = 0;
    futures.maker_fee = 0;
    futures.margin_buy = 4;
    futures.margin_sell = 4;
    ASSERT_EQ(symbols.add_symbol(futures), C::SUCCESS);

    for (const OrderAction action : {OrderAction::ASK, OrderAction::BID}) {
        for (const std::int64_t size : {std::int64_t{1} << 62, (std::int64_t{1} << 61) + 1}) {
            OrderCommand cmd{};
            cmd.command = OrderCommandType::PLACE_ORDER;
            cmd.uid = kBob;
            cmd.symbol = 302;
            cmd.order_id = 91;
            cmd.action = action;
            cmd.order_type = OrderType::GTC;
            cmd.price = 1;
            cmd.reserve_bid_price = 1;
            cmd.size = size;
            margin.pre_process(cmd);
            EXPECT_EQ(cmd.result_code, C::RISK_NSF) << static_cast<int>(action) << " " << size;
        }
    }
    EXPECT_EQ(users.find(kBob)->position(302), nullptr) << "a refusal leaves no record behind";
}

TEST_F(Risk, AFullFillSettlesBothSidesExactly) {
    ASSERT_EQ(place(1, kBob, OrderAction::ASK, 100, 5), C::SUCCESS);
    ASSERT_EQ(place(2, kAlice, OrderAction::BID, 100, 5, OrderType::GTC, 110), C::SUCCESS);

    // Held 5 * (110 * 10 + 2) = 5510, (550 - 500) * 10 = 500 back: 5000 of value, 10 of taker fee.
    EXPECT_EQ(balance(kAlice, kUsd), 1'000'000 - 5'010);
    EXPECT_EQ(balance(kAlice, kXbt), 5 * 100);

    EXPECT_EQ(balance(kBob, kXbt), 1'000'000 - 500);
    EXPECT_EQ(balance(kBob, kUsd), 4'995);

    EXPECT_EQ(risk.fees(kUsd), 5 * 2 + 5 * 1);
    EXPECT_EQ(risk.fees(kXbt), 0);
}

TEST_F(Risk, TheBuyerPaysTheTakerFeeAndTheSellerTheMakerFee) {
    ASSERT_EQ(place(1, kAlice, OrderAction::BID, 100, 5, OrderType::GTC, 110), C::SUCCESS);
    ASSERT_EQ(place(2, kBob, OrderAction::ASK, 100, 5), C::SUCCESS);

    // Alice was the maker: (110 - 100) * 10 per lot plus the fee difference (2 - 1): 5 * 101 = 505.
    EXPECT_EQ(balance(kAlice, kUsd), 1'000'000 - 5'510 + 505);
    EXPECT_EQ(balance(kAlice, kXbt), 500);

    EXPECT_EQ(balance(kBob, kUsd), 4'990);
    EXPECT_EQ(balance(kBob, kXbt), 1'000'000 - 500);

    EXPECT_EQ(risk.fees(kUsd), 5 * 2 + 5 * 1);
}

TEST_F(Risk, CancellingReleasesExactlyWhatWasHeld) {
    const std::int64_t before = balance(kAlice, kUsd);
    ASSERT_EQ(place(1, kAlice, OrderAction::BID, 100, 5, OrderType::GTC, 110), C::SUCCESS);
    ASSERT_NE(balance(kAlice, kUsd), before);

    ASSERT_EQ(cancel(1, kAlice), C::SUCCESS);
    EXPECT_EQ(balance(kAlice, kUsd), before) << "the release mirrors the hold exactly";
}

TEST_F(Risk, CancellingAnAskReleasesBase) {
    const std::int64_t before = balance(kBob, kXbt);
    ASSERT_EQ(place(1, kBob, OrderAction::ASK, 100, 5), C::SUCCESS);
    ASSERT_EQ(cancel(1, kBob), C::SUCCESS);
    EXPECT_EQ(balance(kBob, kXbt), before);
}

TEST_F(Risk, MovingAnAskDoesNotChangeTheHeldAmount) {
    ASSERT_EQ(place(1, kBob, OrderAction::ASK, 100, 5), C::SUCCESS);
    const std::int64_t held = balance(kBob, kXbt);

    ASSERT_EQ(move_to(1, kBob, 50'000), C::SUCCESS);
    EXPECT_EQ(balance(kBob, kXbt), held);

    ASSERT_EQ(move_to(1, kBob, 1), C::SUCCESS);
    EXPECT_EQ(balance(kBob, kXbt), held);
}

TEST_F(Risk, MovingABidBelowItsReserveTouchesNoBalance) {
    ASSERT_EQ(place(1, kAlice, OrderAction::BID, 100, 5, OrderType::GTC, 110), C::SUCCESS);
    const std::int64_t held = balance(kAlice, kUsd);

    ASSERT_EQ(move_to(1, kAlice, 105), C::SUCCESS);
    EXPECT_EQ(balance(kAlice, kUsd), held);
}

TEST_F(Risk, APartialFillLeavesTheRestHeld) {
    ASSERT_EQ(place(1, kBob, OrderAction::ASK, 100, 2), C::SUCCESS);
    ASSERT_EQ(place(2, kAlice, OrderAction::BID, 100, 5, OrderType::GTC, 110), C::SUCCESS);

    EXPECT_EQ(balance(kAlice, kUsd), 1'000'000 - 5'510 + 200);
    EXPECT_EQ(balance(kAlice, kXbt), 200);
    ASSERT_TRUE(book.find_order(2).has_value());
    EXPECT_EQ(book.find_order(2)->remaining(), 3);
}

TEST_F(Risk, AnIocRemainderIsReleasedByTheRejectEvent) {
    ASSERT_EQ(place(1, kBob, OrderAction::ASK, 100, 2), C::SUCCESS);
    ASSERT_EQ(place(2, kAlice, OrderAction::BID, 100, 5, OrderType::IOC, 110), C::SUCCESS);

    ASSERT_FALSE(events.empty());
    EXPECT_EQ(events.front().event_type, MatcherEventType::REJECT);

    EXPECT_EQ(balance(kAlice, kUsd), 1'000'000 - 5'510 + 200 + 3'306);
    EXPECT_EQ(balance(kAlice, kXbt), 200);
    EXPECT_FALSE(book.find_order(2).has_value());
}

TEST_F(Risk, AFullyRejectedIocReturnsEverything) {
    ASSERT_EQ(place(1, kAlice, OrderAction::BID, 100, 5, OrderType::IOC, 110), C::SUCCESS);
    EXPECT_EQ(balance(kAlice, kUsd), 1'000'000) << "nothing traded, nothing kept";
    EXPECT_EQ(risk.fees(kUsd), 0);
}

TEST_F(Risk, MatchingAcrossTwoPriceLevelsSettlesEachAtItsOwnPrice) {
    ASSERT_EQ(place(1, kBob, OrderAction::ASK, 100, 2), C::SUCCESS);
    ASSERT_EQ(place(2, kBob, OrderAction::ASK, 120, 3), C::SUCCESS);

    ASSERT_EQ(place(3, kAlice, OrderAction::BID, 120, 5, OrderType::GTC, 130), C::SUCCESS);
    ASSERT_EQ(events.size(), 2U);

    // Held 5 * 1302 = 6510; paid 2*100 + 3*120 = 560: (650 - 560) * 10 = 900 back, 10 of fee kept.
    EXPECT_EQ(balance(kAlice, kUsd), 1'000'000 - 6'510 + 900);
    EXPECT_EQ(balance(kAlice, kXbt), 500);
    EXPECT_EQ(risk.fees(kUsd), 5 * 2 + 5 * 1);
}

TEST_F(Risk, SettlementPaysASuspendedMaker) {
    ASSERT_EQ(place(1, kBob, OrderAction::ASK, 100, 5), C::SUCCESS);

    ASSERT_EQ(deposit(kBob, kXbt, -(1'000'000 - 500), 2), C::SUCCESS);
    ASSERT_EQ(balance(kBob, kXbt), 0);
    OrderCommand suspend{};
    suspend.command = OrderCommandType::SUSPEND_USER;
    suspend.uid = kBob;
    ASSERT_EQ(submit(suspend), C::SUCCESS);
    ASSERT_NE(users.find(kBob), nullptr) << "suspension marks the profile, it keeps it";
    ASSERT_EQ(users.find(kBob)->status(), UserStatus::SUSPENDED);

    ASSERT_EQ(place(2, kAlice, OrderAction::BID, 100, 5, OrderType::GTC, 110), C::SUCCESS);

    EXPECT_EQ(users.find(kBob)->status(), UserStatus::SUSPENDED) << "and settlement leaves it so";
    EXPECT_EQ(balance(kBob, kUsd), 4'995);
}

TEST_F(Risk, R1YieldsAnIntermediateCodeAndTheBookFinalisesIt) {
    OrderCommand cmd{};
    cmd.command = OrderCommandType::PLACE_ORDER;
    cmd.order_id = 1;
    cmd.uid = kAlice;
    cmd.symbol = testing::kSpotSymbol;
    cmd.action = OrderAction::BID;
    cmd.order_type = OrderType::GTC;
    cmd.price = 100;
    cmd.size = 5;
    cmd.reserve_bid_price = 110;

    risk.pre_process(cmd);
    ASSERT_EQ(cmd.result_code, C::VALID_FOR_MATCHING_ENGINE);
    EXPECT_FALSE(is_success_like(cmd.result_code));

    book.process(cmd);
    EXPECT_EQ(cmd.result_code, C::SUCCESS);
}

class RiskUncross : public Risk {
protected:
    C put(std::int64_t id,
          std::int64_t uid,
          OrderAction action,
          std::int64_t price,
          std::int64_t size,
          std::int64_t time) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.order_id = id;
        cmd.uid = uid;
        cmd.symbol = testing::kSpotSymbol;
        cmd.action = action;
        cmd.order_type = OrderType::GTC;
        cmd.price = price;
        cmd.size = size;
        cmd.reserve_bid_price = action == OrderAction::BID ? price : 0;
        cmd.timestamp = time;
        return submit(cmd);
    }
    C symbol_command(OrderCommandType type, SymbolStatus status) {
        OrderCommand cmd{};
        cmd.command = type;
        cmd.symbol = testing::kSpotSymbol;
        cmd.size = to_code(status);
        return submit(cmd);
    }
};

TEST_F(RiskUncross, TheLaterBidTakesAndPaysTheTakerFeeAtTheClearingPrice) {
    ASSERT_EQ(symbol_command(OrderCommandType::SET_SYMBOL_STATUS, SymbolStatus::AUCTION),
              C::SUCCESS);
    ASSERT_EQ(put(1, kBob, OrderAction::ASK, 100, 10, 1), C::SUCCESS);
    ASSERT_EQ(put(2, kAlice, OrderAction::BID, 105, 10, 2), C::SUCCESS);
    // Held at 105 and the taker fee: 10 x (105 x 10 + 2).
    EXPECT_EQ(balance(kAlice, kUsd), 1'000'000 - 10'520);

    ASSERT_EQ(symbol_command(OrderCommandType::UNCROSS, SymbolStatus::TRADING), C::SUCCESS);
    ASSERT_FALSE(events.empty());
    EXPECT_EQ(events[0].event_type, MatcherEventType::UNCROSS_BID);
    // Cleared at 100: 10 x 100 x 10 and the taker fee 10 x 2; the rest of the hold comes back.
    EXPECT_EQ(balance(kAlice, kUsd), 1'000'000 - 10'000 - 20);
    EXPECT_EQ(balance(kAlice, kXbt), 10 * 100);
    EXPECT_EQ(balance(kBob, kUsd), 10'000 - 10);
    EXPECT_EQ(balance(kBob, kXbt), 1'000'000 - 10 * 100);
    EXPECT_EQ(risk.fees(kUsd), 30);
}

TEST_F(RiskUncross, TheLaterAskTakesAndTheBidPaysOnlyTheMakerFee) {
    ASSERT_EQ(symbol_command(OrderCommandType::SET_SYMBOL_STATUS, SymbolStatus::AUCTION),
              C::SUCCESS);
    ASSERT_EQ(put(1, kAlice, OrderAction::BID, 105, 10, 1), C::SUCCESS);
    ASSERT_EQ(put(2, kBob, OrderAction::ASK, 100, 4, 2), C::SUCCESS);
    ASSERT_EQ(put(3, kBob, OrderAction::ASK, 101, 6, 3), C::SUCCESS);

    ASSERT_EQ(symbol_command(OrderCommandType::UNCROSS, SymbolStatus::TRADING), C::SUCCESS);
    std::size_t asks_taking = 0;
    for (const MatcherTradeEvent& e : events) {
        asks_taking += e.event_type == MatcherEventType::UNCROSS_ASK ? 1U : 0U;
        if (e.event_type == MatcherEventType::TRADE) {
            EXPECT_EQ(e.price, 101);
        }
    }
    EXPECT_EQ(asks_taking, 2U);
    EXPECT_EQ(balance(kAlice, kUsd), 1'000'000 - 10 * 101 * 10 - 10 * 1);
    EXPECT_EQ(balance(kBob, kUsd), 10 * 101 * 10 - 10 * 2);
    EXPECT_EQ(risk.fees(kUsd), 30);
    EXPECT_TRUE(book.bid_orders().empty());
}

TEST_F(RiskUncross, AnUncrossThatStaysInTheAuctionLeavesTheRestHeld) {
    ASSERT_EQ(symbol_command(OrderCommandType::SET_SYMBOL_STATUS, SymbolStatus::AUCTION),
              C::SUCCESS);
    ASSERT_EQ(put(1, kBob, OrderAction::ASK, 100, 4, 1), C::SUCCESS);
    ASSERT_EQ(put(2, kAlice, OrderAction::BID, 102, 10, 2), C::SUCCESS);
    ASSERT_EQ(symbol_command(OrderCommandType::UNCROSS, SymbolStatus::AUCTION), C::SUCCESS);
    EXPECT_EQ(balance(kAlice, kUsd), 1'000'000 - 4 * (100 * 10 + 2) - 6 * (102 * 10 + 2));
    EXPECT_EQ(book.status(), SymbolStatus::AUCTION);
}

TEST_F(RiskUncross, AnAuctionATickEndsSettlesItsTrades) {
    ASSERT_EQ(put(1, kBob, OrderAction::ASK, 100, 1, 1), C::SUCCESS);
    ASSERT_EQ(put(2, kAlice, OrderAction::BID, 100, 1, 2), C::SUCCESS);
    OrderCommand halt{};
    halt.command = OrderCommandType::SET_VOLATILITY_HALT;
    halt.symbol = testing::kSpotSymbol;
    halt.price = 100;
    halt.size = 50;
    ASSERT_EQ(book.process(halt), C::SUCCESS);
    ASSERT_EQ(put(3, kBob, OrderAction::ASK, 102, 5, 3), C::SUCCESS);
    ASSERT_EQ(put(4, kAlice, OrderAction::BID, 103, 5, 4), C::SUCCESS);
    ASSERT_EQ(book.status(), SymbolStatus::AUCTION);
    EXPECT_EQ(balance(kAlice, kUsd), 1'000'000 - 1'002 - 5 * (103 * 10 + 2));

    OrderCommand tick{};
    tick.command = OrderCommandType::TIME_TICK;
    tick.symbol = testing::kSpotSymbol;
    tick.timestamp = 1'000;
    ASSERT_EQ(submit(tick), C::SUCCESS);
    ASSERT_EQ(book.status(), SymbolStatus::TRADING);
    EXPECT_EQ(balance(kAlice, kUsd), 1'000'000 - 1'002 - 5 * (102 * 10 + 2));
    EXPECT_EQ(balance(kAlice, kXbt), 6 * 100);
    EXPECT_EQ(balance(kBob, kUsd), 999 + 5 * (102 * 10 - 1));
    EXPECT_EQ(risk.fees(kUsd), 3 + 5 * 3);
}

OrderCommand withdrawal(OrderCommandType type, std::int64_t uid, std::int64_t id) {
    OrderCommand cmd{};
    cmd.command = type;
    cmd.uid = uid;
    cmd.order_id = id;
    return cmd;
}

class Funds : public Risk {
protected:
    OrderCommand last{};

    C hold(std::int64_t uid, std::int64_t id, std::int64_t amount, std::int32_t currency = kUsd) {
        last = withdrawal(OrderCommandType::WITHDRAW_HOLD, uid, id);
        last.symbol = currency;
        last.price = amount;
        return submit(last);
    }

    C settle(std::int64_t uid, std::int64_t id) {
        last = withdrawal(OrderCommandType::WITHDRAW_SETTLE, uid, id);
        return submit(last);
    }

    C cancel_withdrawal(std::int64_t uid, std::int64_t id) {
        last = withdrawal(OrderCommandType::WITHDRAW_CANCEL, uid, id);
        return submit(last);
    }

    C suspend(std::int64_t uid) {
        OrderCommand cmd = for_user(OrderCommandType::SUSPEND_USER, uid);
        return submit(cmd);
    }
};

TEST_F(Funds, AHoldTakesTheAmountOffTheBalanceUntilItSettles) {
    ASSERT_EQ(hold(kAlice, 1, 300'000), C::SUCCESS);
    EXPECT_EQ(balance(kAlice, kUsd), 700'000);
    EXPECT_EQ(users.withdrawal_held(kAlice, kUsd), 300'000);
    EXPECT_EQ(last.size, 700'000) << "R1 writes the balance after it";
    EXPECT_EQ(last.reserve_bid_price, 300'000) << "and the holds after it";

    // The held money trades no more: a lot bid at 70,000 holds 70,000 x 10 + 2.
    EXPECT_EQ(place(1, kAlice, OrderAction::BID, 70'000, 1, OrderType::GTC, 70'000), C::RISK_NSF);
    EXPECT_EQ(balance(kAlice, kUsd), 700'000);

    ASSERT_EQ(settle(kAlice, 1), C::SUCCESS);
    EXPECT_EQ(last.symbol, kUsd) << "the hold's currency, written by R1";
    EXPECT_EQ(last.price, 300'000) << "and its amount";
    EXPECT_EQ(last.size, 700'000);
    EXPECT_EQ(last.reserve_bid_price, 0);
    EXPECT_EQ(balance(kAlice, kUsd), 700'000);
    EXPECT_EQ(users.withdrawal_held(kAlice, kUsd), 0);
    EXPECT_EQ(users.adjustments(kUsd), -700'000) << "the deposit less what left";
}

TEST_F(Funds, ACancelledHoldComesBackToTheBalance) {
    ASSERT_EQ(hold(kAlice, 1, 250'000), C::SUCCESS);
    ASSERT_EQ(hold(kAlice, 2, 50'000), C::SUCCESS);
    EXPECT_EQ(last.reserve_bid_price, 300'000) << "both holds";
    ASSERT_EQ(cancel_withdrawal(kAlice, 1), C::SUCCESS);
    EXPECT_EQ(last.symbol, kUsd);
    EXPECT_EQ(last.price, 250'000);
    EXPECT_EQ(last.size, 950'000);
    EXPECT_EQ(last.reserve_bid_price, 50'000);
    EXPECT_EQ(balance(kAlice, kUsd), 950'000);
    EXPECT_EQ(users.adjustments(kUsd), -1'000'000) << "nothing left the venue";
}

TEST_F(Funds, AHoldBeyondWhatIsFreeIsRefusedAndHoldsNothing) {
    EXPECT_EQ(hold(kAlice, 1, 1'000'001), C::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_NSF);
    EXPECT_EQ(hold(kAlice, 1, 5, kXbt), C::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_NSF)
        << "a currency it has none of";
    EXPECT_EQ(hold(kAlice, 1, std::numeric_limits<std::int64_t>::max()),
              C::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_NSF);
    EXPECT_EQ(balance(kAlice, kUsd), 1'000'000);
    EXPECT_EQ(users.withdrawal_held(kAlice, kUsd), 0);

    // What an open order holds is not free either: 10 x (5,000 x 10 + 2) = 500,020.
    ASSERT_EQ(place(1, kAlice, OrderAction::BID, 5'000, 10, OrderType::GTC, 5'000), C::SUCCESS);
    EXPECT_EQ(hold(kAlice, 1, 499'981), C::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_NSF);
    EXPECT_EQ(hold(kAlice, 1, 499'980), C::SUCCESS);
    EXPECT_EQ(balance(kAlice, kUsd), 0);
}

TEST_F(Funds, AFuturesDeficitReducesWhatAHoldMayTake) {
    RiskEngine margin{symbols, users, RiskEngineConfig{.margin_trading_enabled = true}};
    CoreSymbolSpecification futures = testing::simple_spot();
    futures.symbol_id = 301;
    futures.type = SymbolType::FUTURES_CONTRACT;
    futures.margin_buy = 100;
    futures.margin_sell = 100;
    ASSERT_EQ(symbols.add_symbol(futures), C::SUCCESS);
    OrderCommand bid{};
    bid.command = OrderCommandType::PLACE_ORDER;
    bid.uid = kAlice;
    bid.symbol = 301;
    bid.order_id = 91;
    bid.action = OrderAction::BID;
    bid.order_type = OrderType::GTC;
    bid.price = 100;
    bid.reserve_bid_price = 100;
    bid.size = 1'000;
    margin.pre_process(bid);
    ASSERT_EQ(bid.result_code, C::VALID_FOR_MATCHING_ENGINE);
    const std::int64_t free = balance(kAlice, kUsd) - 1'000 * 100;

    const auto hold_by_margin = [&](std::int64_t id, std::int64_t amount) {
        OrderCommand cmd = withdrawal(OrderCommandType::WITHDRAW_HOLD, kAlice, id);
        cmd.symbol = kUsd;
        cmd.price = amount;
        margin.pre_process(cmd);
        return cmd.result_code;
    };
    EXPECT_EQ(hold_by_margin(1, free + 1), C::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_NSF);
    EXPECT_EQ(users.withdrawal_held(kAlice, kUsd), 0);
    EXPECT_EQ(hold_by_margin(1, free), C::SUCCESS);
    EXPECT_EQ(balance(kAlice, kUsd), 1'000 * 100);
}

TEST_F(Funds, AnAmountThatIsNotPositiveIsRefused) {
    EXPECT_EQ(hold(kAlice, 1, 0), C::USER_MGMT_INVALID_AMOUNT);
    EXPECT_EQ(hold(kAlice, 1, -10), C::USER_MGMT_INVALID_AMOUNT);
    EXPECT_EQ(hold(kAlice, 1, 10), C::SUCCESS) << "the refusals took no id";
}

TEST_F(Funds, AWithdrawalIdIsUsedOnceAndARetryChangesNothing) {
    ASSERT_EQ(hold(kAlice, 5, 100), C::SUCCESS);
    EXPECT_EQ(hold(kAlice, 5, 100), C::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_SAME);
    EXPECT_EQ(hold(kAlice, 4, 100), C::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_MANY);
    EXPECT_EQ(users.withdrawal_held(kAlice, kUsd), 100);

    EXPECT_EQ(settle(kAlice, 6), C::USER_MGMT_UNKNOWN_WITHDRAWAL) << "never held";
    EXPECT_EQ(settle(kAlice, 3), C::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_SAME)
        << "below the last id: one that ended, or was never held, which cannot be told apart";
    EXPECT_EQ(settle(kBob, 5), C::USER_MGMT_UNKNOWN_WITHDRAWAL) << "ids are per user";
    EXPECT_EQ(cancel_withdrawal(999, 5), C::AUTH_INVALID_USER);

    ASSERT_EQ(settle(kAlice, 5), C::SUCCESS);
    const std::int64_t after = balance(kAlice, kUsd);
    const std::int64_t adjustments = users.adjustments(kUsd);
    EXPECT_EQ(settle(kAlice, 5), C::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_SAME);
    EXPECT_EQ(cancel_withdrawal(kAlice, 5),
              C::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_SAME)
        << "settled, so it cannot come back";
    EXPECT_EQ(balance(kAlice, kUsd), after);
    EXPECT_EQ(users.adjustments(kUsd), adjustments);

    EXPECT_EQ(deposit(kAlice, kUsd, 10, 2), C::SUCCESS);
}

TEST_F(Funds, AnUnknownOrSuspendedUserCannotHold) {
    EXPECT_EQ(hold(999, 1, 10), C::AUTH_INVALID_USER);
    ASSERT_EQ(add_user(3), C::SUCCESS);
    ASSERT_EQ(suspend(3), C::SUCCESS);
    EXPECT_EQ(hold(3, 1, 10), C::USER_MGMT_USER_SUSPENDED);
}

TEST_F(Funds, AUserWithAHoldCannotBeSuspended) {
    ASSERT_EQ(hold(kAlice, 1, 1'000'000), C::SUCCESS);
    ASSERT_EQ(balance(kAlice, kUsd), 0);
    EXPECT_EQ(suspend(kAlice), C::USER_MGMT_USER_NOT_SUSPENDABLE_NON_EMPTY_ACCOUNTS);
    ASSERT_EQ(settle(kAlice, 1), C::SUCCESS);
    EXPECT_EQ(suspend(kAlice), C::SUCCESS);
}

TEST_F(Funds, ADepositWritesTheBalanceAfterIt) {
    ASSERT_EQ(hold(kAlice, 1, 100), C::SUCCESS);
    OrderCommand cmd{};
    cmd.command = OrderCommandType::BALANCE_ADJUSTMENT;
    cmd.uid = kAlice;
    cmd.symbol = kUsd;
    cmd.price = 500;
    cmd.order_id = 2;
    cmd.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::ADJUSTMENT));
    ASSERT_EQ(submit(cmd), C::SUCCESS);
    EXPECT_EQ(cmd.size, 1'000'400);
    EXPECT_EQ(cmd.reserve_bid_price, 100);
}

TEST_F(Funds, AnotherShardsWithdrawalChangesNothing) {
    RiskEngine other{symbols, users, {}, ShardSpec::of(kAlice % 2 == 0 ? 1 : 0, 2)};
    for (const OrderCommandType type :
         {OrderCommandType::WITHDRAW_HOLD, OrderCommandType::WITHDRAW_SETTLE,
          OrderCommandType::WITHDRAW_CANCEL}) {
        OrderCommand cmd = withdrawal(type, kAlice, 1);
        cmd.symbol = kUsd;
        cmd.price = 10;
        const StateHash before = other.state_hash();
        other.pre_process(cmd);
        EXPECT_EQ(cmd.result_code, C::NEW) << static_cast<int>(to_code(type));
        EXPECT_EQ(other.state_hash(), before);
    }
}

TEST_F(Funds, TheReportsShowTheHolds) {
    ASSERT_EQ(hold(kAlice, 1, 300), C::SUCCESS);
    ASSERT_EQ(hold(kAlice, 2, 200), C::SUCCESS);
    ASSERT_EQ(cancel_withdrawal(kAlice, 1), C::SUCCESS);
    ASSERT_EQ(hold(kAlice, 3, 50), C::SUCCESS);

    std::vector<PendingWithdrawal> listed;
    users.for_each_withdrawal_of(kAlice,
                                 [&](const PendingWithdrawal& one) { listed.push_back(one); });
    const std::vector<PendingWithdrawal> expected{{.id = 2, .currency = kUsd, .amount = 200},
                                                  {.id = 3, .currency = kUsd, .amount = 50}};
    EXPECT_EQ(listed, expected) << "by id";
    EXPECT_EQ(withdrawal_holds().at(kUsd), 250);
    EXPECT_TRUE(users.validate_internal_state());
}

class RiskSettlement : public ::testing::Test {
protected:
    static constexpr std::int32_t kFutures = 401;
    static constexpr std::int64_t kCarol = 3;
    static constexpr std::int64_t kDan = 4;

    SymbolSpecificationProvider symbols;
    UserProfileService users;
    RiskEngine risk{symbols, users, RiskEngineConfig{.margin_trading_enabled = true}};
    MatcherEventPool pool{64};
    std::int64_t transaction = 0;

    void SetUp() override {
        ASSERT_EQ(symbols.add_symbol(CoreSymbolSpecification{
                      .base_scale_k = 1,
                      .quote_scale_k = 1,
                      .margin_buy = 100,
                      .margin_sell = 100,
                      .symbol_id = kFutures,
                      .base_currency = kXbt,
                      .quote_currency = kUsd,
                      .type = SymbolType::FUTURES_CONTRACT,
                  }),
                  C::SUCCESS);
        for (const std::int64_t uid : {kCarol, kDan}) {
            ASSERT_EQ(users.add_user(uid), C::SUCCESS);
        }
    }

    void deposit(std::int64_t uid, std::int64_t amount) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::BALANCE_ADJUSTMENT;
        cmd.uid = uid;
        cmd.symbol = kUsd;
        cmd.price = amount;
        cmd.order_id = ++transaction;
        cmd.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::ADJUSTMENT));
        risk.pre_process(cmd);
        ASSERT_EQ(cmd.result_code, C::SUCCESS);
    }

    SymbolPositionRecord& hold(std::int64_t uid,
                               PositionDirection direction,
                               std::int64_t volume,
                               std::int64_t price,
                               std::int64_t profit = 0) {
        SymbolPositionRecord& position = users.find(uid)->open_position(kFutures, kUsd);
        position.direction = direction;
        position.open_volume = volume;
        position.open_price_sum = volume * price;
        position.profit = profit;
        return position;
    }

    OrderCommand decided(std::int64_t uid,
                         std::int64_t id,
                         OrderAction side,
                         std::int64_t price,
                         std::int64_t size) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.uid = uid;
        cmd.symbol = kFutures;
        cmd.order_id = id;
        cmd.action = side;
        cmd.order_type = OrderType::GTC;
        cmd.price = price;
        cmd.size = size;
        risk.pre_process(cmd);
        EXPECT_EQ(cmd.result_code, C::VALID_FOR_MATCHING_ENGINE);
        return cmd;
    }

    OrderCommand ask_decided(std::int64_t uid, std::int64_t id, std::int64_t size) {
        return decided(uid, id, OrderAction::ASK, 2'000, size);
    }

    void ends(OrderCommand cmd, OrderCommandType command, MatcherEventType type) {
        const EventRef ref = pool.acquire();
        MatcherTradeEvent& event = pool[ref];
        event = MatcherTradeEvent{};
        event.event_type = type;
        if (type == MatcherEventType::REJECT) {
            event.reason = RejectReason::SYMBOL_HALTED;
        }
        event.active_order_completed = true;
        event.price = cmd.price;
        event.size = cmd.size;
        cmd.command = command;
        cmd.result_code = C::SUCCESS;
        cmd.matcher_event = ref;
        risk.post_process(cmd, pool);
        pool.release_chain(ref);
    }

    void deleverage(std::int64_t uid,
                    OrderAction side,
                    std::int64_t with,
                    std::int64_t size,
                    std::int64_t price) {
        const EventRef ref = pool.acquire();
        MatcherTradeEvent& trade = pool[ref];
        trade = MatcherTradeEvent{};
        trade.event_type = MatcherEventType::TRADE;
        trade.size = size;
        trade.price = price;
        trade.matched_order_uid = with;
        trade.active_order_completed = true;
        OrderCommand cmd{};
        cmd.command = OrderCommandType::DELEVERAGE;
        cmd.uid = uid;
        cmd.order_id = with;
        cmd.symbol = kFutures;
        cmd.action = side;
        cmd.size = size;
        cmd.price = price;
        cmd.result_code = C::SUCCESS;
        cmd.matcher_event = ref;
        risk.post_process(cmd, pool);
        pool.release_chain(ref);
    }

    [[nodiscard]] std::int64_t balance(std::int64_t uid) const {
        return users.find(uid)->balance(kUsd);
    }

    [[nodiscard]] const SymbolPositionRecord* position(std::int64_t uid) const {
        return users.find(uid)->position(kFutures);
    }

    [[nodiscard]] std::int64_t insurance() const {
        std::int64_t total = 0;
        risk.for_each_insurance([&](std::int32_t currency, std::int64_t amount) {
            total += currency == kUsd ? amount : 0;
        });
        return total;
    }

    [[nodiscard]] std::int64_t money() const {
        std::int64_t total = insurance();
        for (const std::int64_t uid : {kCarol, kDan}) {
            total += balance(uid);
            if (const SymbolPositionRecord* held = position(uid)) {
                total += held->profit;
            }
        }
        return total;
    }
};

TEST_F(RiskSettlement, ASettlementCoversALossInARecordThatPendingLotsKeep) {
    ASSERT_NO_FATAL_FAILURE(deposit(kCarol, 1'100));
    ASSERT_NO_FATAL_FAILURE(deposit(kDan, 1'000'000));
    hold(kCarol, PositionDirection::LONG, 10, 1'000);
    hold(kDan, PositionDirection::SHORT, 10, 1'000);
    const OrderCommand order = ask_decided(kCarol, 77, 1);
    ASSERT_EQ(position(kCarol)->pending_sell_size, 1);
    const std::int64_t before = money();

    OrderCommand settle{};
    settle.command = OrderCommandType::SETTLE_SYMBOL;
    settle.symbol = kFutures;
    settle.price = 800;
    risk.pre_process(settle);
    ASSERT_EQ(settle.result_code, C::VALID_FOR_MATCHING_ENGINE);
    settle.result_code = C::SUCCESS;
    risk.post_process(settle, pool);

    ASSERT_NE(position(kCarol), nullptr) << "her pending lot keeps the record";
    EXPECT_EQ(position(kCarol)->direction, PositionDirection::EMPTY);
    EXPECT_EQ(position(kCarol)->profit, 0) << "the loss is on the balance";
    EXPECT_EQ(balance(kCarol), 0);
    EXPECT_EQ(insurance(), -900);
    EXPECT_EQ(position(kDan), nullptr);
    EXPECT_EQ(balance(kDan), 1'000'000 + 2'000);
    EXPECT_EQ(money(), before);

    ends(order, OrderCommandType::PLACE_ORDER, MatcherEventType::REJECT);
    EXPECT_EQ(position(kCarol), nullptr);
    EXPECT_EQ(balance(kCarol), 0) << "no loss is left for later, uncovered";
    EXPECT_EQ(insurance(), -900) << "nor covered twice";
    EXPECT_EQ(money(), before);
    EXPECT_TRUE(users.validate_internal_state());
}

TEST_F(RiskSettlement, ADeleveragingCoversALossInARecordThatARestingOrderKeeps) {
    ASSERT_NO_FATAL_FAILURE(deposit(kCarol, 1'100));
    ASSERT_NO_FATAL_FAILURE(deposit(kDan, 1'000'000));
    hold(kCarol, PositionDirection::LONG, 10, 1'000);
    hold(kDan, PositionDirection::SHORT, 10, 1'000);
    const OrderCommand resting = ask_decided(kCarol, 78, 1);
    const std::int64_t before = money();

    deleverage(kCarol, OrderAction::ASK, kDan, 10, 800);
    ASSERT_NE(position(kCarol), nullptr) << "her resting ask keeps the record";
    EXPECT_EQ(position(kCarol)->profit, 0);
    EXPECT_EQ(balance(kCarol), 0);
    EXPECT_EQ(insurance(), -900);
    EXPECT_EQ(position(kDan), nullptr);
    EXPECT_EQ(balance(kDan), 1'000'000 + 2'000);
    EXPECT_EQ(money(), before);

    ends(resting, OrderCommandType::CANCEL_ORDER, MatcherEventType::REDUCE);
    EXPECT_EQ(position(kCarol), nullptr);
    EXPECT_EQ(balance(kCarol), 0);
    EXPECT_EQ(insurance(), -900);
    EXPECT_EQ(money(), before);
}

TEST_F(RiskSettlement, AnOpenPositionKeepsItsProfitThroughADeleveraging) {
    ASSERT_NO_FATAL_FAILURE(deposit(kCarol, 1'100));
    ASSERT_NO_FATAL_FAILURE(deposit(kDan, 100));
    hold(kCarol, PositionDirection::LONG, 4, 1'000);
    hold(kDan, PositionDirection::SHORT, 10, 1'000, /*profit=*/-300);

    deleverage(kCarol, OrderAction::ASK, kDan, 4, 800);
    ASSERT_NE(position(kDan), nullptr);
    EXPECT_EQ(position(kDan)->direction, PositionDirection::SHORT);
    EXPECT_EQ(position(kDan)->open_volume, 6);
    EXPECT_EQ(position(kDan)->profit, -300);
    EXPECT_EQ(balance(kDan), 100);
    EXPECT_EQ(insurance(), 0);
    EXPECT_EQ(position(kCarol), nullptr);
    EXPECT_EQ(balance(kCarol), 300);
}

TEST_F(RiskSettlement, ALiquidationCoversALossInARecordThatPendingLotsKeep) {
    ASSERT_NO_FATAL_FAILURE(deposit(kCarol, 1'100));
    ASSERT_NO_FATAL_FAILURE(deposit(kDan, 1'000'000));
    hold(kCarol, PositionDirection::LONG, 10, 1'000);
    hold(kDan, PositionDirection::SHORT, 10, 1'000);
    static_cast<void>(decided(kDan, 50, OrderAction::BID, 800, 10));
    const OrderCommand order = ask_decided(kCarol, 79, 1);
    users.find(kCarol)->position(kFutures)->pending_hold(OrderAction::ASK, 10);
    const std::int64_t before = money();

    const EventRef ref = pool.acquire();
    MatcherTradeEvent& trade = pool[ref];
    trade = MatcherTradeEvent{};
    trade.event_type = MatcherEventType::TRADE;
    trade.size = 10;
    trade.price = 800;
    trade.matched_order_id = 50;
    trade.matched_order_uid = kDan;
    trade.matched_order_completed = true;
    trade.active_order_completed = true;
    OrderCommand liquidation{};
    liquidation.command = OrderCommandType::LIQUIDATE;
    liquidation.uid = kCarol;
    liquidation.symbol = kFutures;
    liquidation.action = OrderAction::ASK;
    liquidation.size = 10;
    liquidation.result_code = C::SUCCESS;
    liquidation.matcher_event = ref;
    risk.post_process(liquidation, pool);
    pool.release_chain(ref);

    ASSERT_NE(position(kCarol), nullptr) << "her pending ask keeps the record";
    EXPECT_EQ(position(kCarol)->direction, PositionDirection::EMPTY);
    EXPECT_EQ(position(kCarol)->profit, 0);
    EXPECT_EQ(balance(kCarol), 0);
    EXPECT_EQ(insurance(), -900);
    EXPECT_EQ(position(kDan), nullptr);
    EXPECT_EQ(balance(kDan), 1'000'000 + 2'000);
    EXPECT_EQ(money(), before);

    ends(order, OrderCommandType::PLACE_ORDER, MatcherEventType::REJECT);
    EXPECT_EQ(position(kCarol), nullptr);
    EXPECT_EQ(balance(kCarol), 0);
    EXPECT_EQ(insurance(), -900);
    EXPECT_TRUE(users.validate_internal_state());
}

} // namespace
} // namespace oeme::core
