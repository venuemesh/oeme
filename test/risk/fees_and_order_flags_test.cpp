// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/engine/exchange_core.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <optional>
#include <vector>

namespace oeme::core {
namespace {

using C = CommandResultCode;

constexpr std::int32_t kSpot = 241;
constexpr std::int32_t kRebate = 242;
constexpr std::int32_t kFutures = 301;
constexpr std::int32_t kBase = 11;
constexpr std::int32_t kUsd = 15;
constexpr std::int64_t kAlice = 1;
constexpr std::int64_t kBob = 2;
constexpr std::int64_t kCarol = 3;
constexpr std::int64_t kStartUsd = 10'000'000;
constexpr std::int64_t kStartBase = 100'000;

CoreSymbolSpecification bps_symbol(std::int32_t id, std::int64_t maker_bps) {
    CoreSymbolSpecification spec{.base_scale_k = 1,
                                 .quote_scale_k = 1,
                                 .taker_fee = 10,
                                 .maker_fee = maker_bps,
                                 .symbol_id = id,
                                 .base_currency = kBase,
                                 .quote_currency = kUsd,
                                 .type = SymbolType::CURRENCY_EXCHANGE_PAIR};
    spec.fee_mode = FeeMode::BPS;
    return spec;
}

CoreSymbolSpecification futures_symbol() {
    return CoreSymbolSpecification{.base_scale_k = 1,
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
}

ExchangeCoreConfig config() {
    ExchangeCoreConfig out;
    out.risk.margin_trading_enabled = true;
    return out;
}

struct OrderSpec {
    std::int32_t symbol = kSpot;
    std::int64_t id = 0;
    std::int64_t uid = 0;
    OrderAction action = OrderAction::ASK;
    std::int64_t price = 0;
    std::int64_t size = 1;
    OrderType type = OrderType::GTC;
    std::uint8_t flags = 0;
    std::int64_t reserve = -1;
    std::int64_t stop_price = 0;
};

class FeesAndFlags : public ::testing::Test {
protected:
    ExchangeCore core{config()};
    std::int64_t transaction = 0;

    void SetUp() override {
        ASSERT_EQ(core.add_symbol(bps_symbol(kSpot, 5)), C::SUCCESS);
        ASSERT_EQ(core.add_symbol(bps_symbol(kRebate, -2)), C::SUCCESS);
        ASSERT_EQ(core.add_symbol(futures_symbol()), C::SUCCESS);
        for (const std::int64_t uid : {kAlice, kBob, kCarol}) {
            OrderCommand add{};
            add.command = OrderCommandType::ADD_USER;
            add.uid = uid;
            ASSERT_EQ(service(add), C::SUCCESS);
            ASSERT_EQ(deposit(uid, kUsd, kStartUsd), C::SUCCESS);
            ASSERT_EQ(deposit(uid, kBase, kStartBase), C::SUCCESS);
        }
    }

    void check_identity(const OrderCommand& cmd) {
        EXPECT_TRUE(core.validate_internal_state()) << "after " << name(cmd.command);
        const auto report = core.total_balance_report();
        EXPECT_TRUE(report.has_value() && report->identity_holds())
            << "after " << name(cmd.command);
    }

    C service(OrderCommand cmd) {
        core.process_service(cmd);
        check_identity(cmd);
        return cmd.result_code;
    }

    C client(OrderCommand cmd) {
        core.process_client(cmd);
        check_identity(cmd);
        return cmd.result_code;
    }

    C deposit(std::int64_t uid, std::int32_t currency, std::int64_t amount) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::BALANCE_ADJUSTMENT;
        cmd.uid = uid;
        cmd.symbol = currency;
        cmd.price = amount;
        cmd.order_id = ++transaction;
        cmd.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::ADJUSTMENT));
        return service(cmd);
    }

    C place(const OrderSpec& o) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.symbol = o.symbol;
        cmd.order_id = o.id;
        cmd.uid = o.uid;
        cmd.action = o.action;
        cmd.price = o.price;
        cmd.size = o.size;
        cmd.order_type = o.type;
        cmd.order_flags = o.flags;
        cmd.stop_price = o.stop_price;
        cmd.reserve_bid_price =
            o.reserve >= 0 ? o.reserve : (o.action == OrderAction::BID ? o.price : 0);
        return client(cmd);
    }

    C cancel(std::int32_t symbol, std::int64_t id, std::int64_t uid) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::CANCEL_ORDER;
        cmd.symbol = symbol;
        cmd.order_id = id;
        cmd.uid = uid;
        return client(cmd);
    }

    C set_class(std::int64_t uid, std::int64_t account_class) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::SET_ACCOUNT_CLASS;
        cmd.uid = uid;
        cmd.size = account_class;
        return service(cmd);
    }

    C set_discount(std::int32_t account_class, std::int32_t discount_bps) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::SET_ACCOUNT_CLASS_RULES;
        cmd.symbol = account_class;
        cmd.order_id = -1;
        cmd.reserve_bid_price = RiskEngine::pack_class_word(AccountMode::TRADE, discount_bps);
        return service(cmd);
    }

    C end_of_day(std::int32_t symbol, bool every_symbol) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::END_OF_DAY;
        cmd.symbol = symbol;
        cmd.size = every_symbol ? 1 : 0;
        return service(cmd);
    }

    [[nodiscard]] std::int64_t usd(std::int64_t uid) const {
        return core.users().find(uid)->balance(kUsd);
    }
    [[nodiscard]] std::int64_t base(std::int64_t uid) const {
        return core.users().find(uid)->balance(kBase);
    }
    [[nodiscard]] std::int64_t fees() {
        const auto report = core.total_balance_report();
        if (!report.has_value()) {
            return -1;
        }
        const auto found = report->fees.find(kUsd);
        return found == report->fees.end() ? 0 : found->second;
    }
    [[nodiscard]] std::int64_t open_orders(std::int64_t uid) const {
        return core.users().find(uid)->open_orders();
    }
};

TEST_F(FeesAndFlags, TakerAndMakerPayBasisPointsOfTheTradeRoundedUp) {
    ASSERT_EQ(place({.id = 1, .uid = kAlice, .action = OrderAction::ASK, .price = 10'001}),
              C::SUCCESS);
    ASSERT_EQ(place({.id = 2, .uid = kBob, .action = OrderAction::BID, .price = 10'001}),
              C::SUCCESS);
    // 10 bps of 10,001 is 10.001, charged 11; 5 bps is 5.0005, charged 6.
    EXPECT_EQ(usd(kBob), kStartUsd - 10'001 - 11);
    EXPECT_EQ(base(kBob), kStartBase + 1);
    EXPECT_EQ(usd(kAlice), kStartUsd + 10'001 - 6);
    EXPECT_EQ(base(kAlice), kStartBase - 1);
    EXPECT_EQ(fees(), 17);
}

TEST_F(FeesAndFlags, ARestingBidHoldsTheFeeAtItsPriceAndACancelGivesAllOfItBack) {
    ASSERT_EQ(place({.id = 1, .uid = kBob, .action = OrderAction::BID, .price = 10'001, .size = 2}),
              C::SUCCESS);
    EXPECT_EQ(usd(kBob), kStartUsd - 2 * (10'001 + 11));
    ASSERT_EQ(cancel(kSpot, 1, kBob), C::SUCCESS);
    EXPECT_EQ(usd(kBob), kStartUsd);
    EXPECT_EQ(fees(), 0);
}

TEST_F(FeesAndFlags, ABidHeldAtItsReservePriceGetsBackWhatItDidNotUse) {
    ASSERT_EQ(place({.id = 1, .uid = kAlice, .action = OrderAction::ASK, .price = 10'001}),
              C::SUCCESS);
    ASSERT_EQ(
        place(
            {.id = 2, .uid = kBob, .action = OrderAction::BID, .price = 10'001, .reserve = 12'000}),
        C::SUCCESS);
    EXPECT_EQ(usd(kBob), kStartUsd - 10'001 - 11);
}

TEST_F(FeesAndFlags, AMakerBidPaysTheMakerFeeAndGetsTheRestOfItsHoldBack) {
    ASSERT_EQ(place({.id = 1, .uid = kBob, .action = OrderAction::BID, .price = 10'001}),
              C::SUCCESS);
    ASSERT_EQ(place({.id = 2,
                     .uid = kAlice,
                     .action = OrderAction::ASK,
                     .price = 10'001,
                     .type = OrderType::IOC}),
              C::SUCCESS);
    EXPECT_EQ(usd(kBob), kStartUsd - 10'001 - 6);
    EXPECT_EQ(usd(kAlice), kStartUsd + 10'001 - 11);
    EXPECT_EQ(fees(), 17);
}

TEST_F(FeesAndFlags, AMakerBidHeldAboveItsPriceGetsBackTheFeeItHeldAtItsReserve) {
    ASSERT_EQ(
        place(
            {.id = 1, .uid = kBob, .action = OrderAction::BID, .price = 10'001, .reserve = 12'000}),
        C::SUCCESS);
    EXPECT_EQ(usd(kBob), kStartUsd - 12'000 - 12);
    ASSERT_EQ(place({.id = 2,
                     .uid = kAlice,
                     .action = OrderAction::ASK,
                     .price = 10'001,
                     .type = OrderType::IOC}),
              C::SUCCESS);
    EXPECT_EQ(usd(kBob), kStartUsd - 10'001 - 6);
    EXPECT_EQ(fees(), 17);
}

TEST_F(FeesAndFlags, ARebateIsRoundedTowardsTheVenue) {
    ASSERT_EQ(
        place(
            {.symbol = kRebate, .id = 1, .uid = kBob, .action = OrderAction::BID, .price = 10'001}),
        C::SUCCESS);
    ASSERT_EQ(place({.symbol = kRebate,
                     .id = 2,
                     .uid = kAlice,
                     .action = OrderAction::ASK,
                     .price = 10'001,
                     .type = OrderType::IOC}),
              C::SUCCESS);
    // -2 bps of 10,001 is -2.0002: the maker is paid 2, not 3.
    EXPECT_EQ(usd(kBob), kStartUsd - 10'001 + 2);
    EXPECT_EQ(fees(), 11 - 2);
}

TEST_F(FeesAndFlags, EachLotIsRoundedOnItsOwn) {
    ASSERT_EQ(place({.id = 1, .uid = kAlice, .action = OrderAction::ASK, .price = 1, .size = 3}),
              C::SUCCESS);
    ASSERT_EQ(place({.id = 2, .uid = kBob, .action = OrderAction::BID, .price = 1, .size = 3}),
              C::SUCCESS);
    EXPECT_EQ(usd(kBob), kStartUsd - 3 - 3);
    EXPECT_EQ(usd(kAlice), kStartUsd + 3 - 3);
    EXPECT_EQ(fees(), 6);
}

TEST_F(FeesAndFlags, AFillOrKillBudgetPaysItsTradesFees) {
    ASSERT_EQ(
        place({.id = 1, .uid = kAlice, .action = OrderAction::ASK, .price = 10'000, .size = 2}),
        C::SUCCESS);
    ASSERT_EQ(place({.id = 2,
                     .uid = kBob,
                     .action = OrderAction::BID,
                     .price = 20'000,
                     .size = 2,
                     .type = OrderType::FOK_BUDGET}),
              C::SUCCESS);
    EXPECT_EQ(usd(kBob), kStartUsd - 20'000 - 20);
    EXPECT_EQ(base(kBob), kStartBase + 2);
}

TEST_F(FeesAndFlags, AClassDiscountComesOffAPositiveFeeRoundedTowardsTheVenue) {
    ASSERT_EQ(set_discount(1, 5'000), C::SUCCESS);
    EXPECT_EQ(core.risk().account_class_rules(1).fee_discount_bps, 5'000);
    ASSERT_EQ(set_class(kBob, 1), C::SUCCESS);
    ASSERT_EQ(set_class(kAlice, 1), C::SUCCESS);
    ASSERT_EQ(place({.id = 1, .uid = kAlice, .action = OrderAction::ASK, .price = 10'001}),
              C::SUCCESS);
    ASSERT_EQ(place({.id = 2, .uid = kBob, .action = OrderAction::BID, .price = 10'001}),
              C::SUCCESS);
    // Half of 11 is 5.5, taken off as 5; half of 6 is 3.
    EXPECT_EQ(usd(kBob), kStartUsd - 10'001 - 6);
    EXPECT_EQ(usd(kAlice), kStartUsd + 10'001 - 3);
    EXPECT_EQ(fees(), 9);
}

TEST_F(FeesAndFlags, AClassDiscountLeavesARebateWhole) {
    ASSERT_EQ(set_discount(1, 5'000), C::SUCCESS);
    ASSERT_EQ(set_class(kBob, 1), C::SUCCESS);
    ASSERT_EQ(
        place(
            {.symbol = kRebate, .id = 1, .uid = kBob, .action = OrderAction::BID, .price = 10'001}),
        C::SUCCESS);
    ASSERT_EQ(place({.symbol = kRebate,
                     .id = 2,
                     .uid = kAlice,
                     .action = OrderAction::ASK,
                     .price = 10'001,
                     .type = OrderType::IOC}),
              C::SUCCESS);
    EXPECT_EQ(usd(kBob), kStartUsd - 10'001 + 2);
    EXPECT_EQ(fees(), 11 - 2);
}

TEST_F(FeesAndFlags, AClassChangeBetweenHoldAndReleaseBreaksNothing) {
    ASSERT_EQ(set_discount(1, 5'000), C::SUCCESS);
    ASSERT_EQ(place({.id = 1, .uid = kBob, .action = OrderAction::BID, .price = 10'001, .size = 2}),
              C::SUCCESS);
    ASSERT_EQ(set_class(kBob, 1), C::SUCCESS) << "held at the full fee, charged at the discount";
    ASSERT_EQ(place({.id = 2,
                     .uid = kAlice,
                     .action = OrderAction::ASK,
                     .price = 10'001,
                     .type = OrderType::IOC}),
              C::SUCCESS);
    EXPECT_EQ(usd(kBob), kStartUsd - (10'001 + 3) - (10'001 + 11));
    ASSERT_EQ(cancel(kSpot, 1, kBob), C::SUCCESS);
    EXPECT_EQ(usd(kBob), kStartUsd - 10'001 - 3);
    ASSERT_EQ(set_class(kBob, 0), C::SUCCESS);
    EXPECT_EQ(usd(kBob), kStartUsd - 10'001 - 3);
}

TEST_F(FeesAndFlags, AClassDiscountIsBounded) {
    EXPECT_EQ(set_discount(1, 10'001), C::RISK_INVALID_ACCOUNT_CLASS);
    EXPECT_EQ(set_discount(1, 10'000), C::SUCCESS);
    OrderCommand negative{};
    negative.command = OrderCommandType::SET_ACCOUNT_CLASS_RULES;
    negative.symbol = 2;
    negative.reserve_bid_price = -1;
    EXPECT_EQ(service(negative), C::RISK_INVALID_ACCOUNT_CLASS);
}

TEST_F(FeesAndFlags, AnIocBudgetBidPaysWhatItBoughtAndGetsTheRestOfItsHoldBack) {
    ASSERT_EQ(
        place({.id = 1, .uid = kAlice, .action = OrderAction::ASK, .price = 10'000, .size = 2}),
        C::SUCCESS);
    ASSERT_EQ(
        place({.id = 2, .uid = kAlice, .action = OrderAction::ASK, .price = 10'001, .size = 2}),
        C::SUCCESS);
    // 30,001 buys two at 10,000 and one at 10,001; the fourth lot would pass it.
    ASSERT_EQ(place({.id = 3,
                     .uid = kBob,
                     .action = OrderAction::BID,
                     .price = 30'001,
                     .size = 5,
                     .type = OrderType::IOC_BUDGET}),
              C::SUCCESS);
    EXPECT_EQ(usd(kBob), kStartUsd - 30'001 - (10 + 10 + 11));
    EXPECT_EQ(base(kBob), kStartBase + 3);
    EXPECT_EQ(usd(kAlice), kStartUsd + 30'001 - (5 + 5 + 6));
    EXPECT_EQ(open_orders(kBob), 0);
    EXPECT_EQ(open_orders(kAlice), 1);
    EXPECT_EQ(fees(), 31 + 16);
}

TEST_F(FeesAndFlags, AnIocBudgetThatBuysNothingGivesItsWholeHoldBack) {
    ASSERT_EQ(place({.id = 1, .uid = kAlice, .action = OrderAction::ASK, .price = 10'000}),
              C::SUCCESS);
    ASSERT_EQ(place({.id = 2,
                     .uid = kBob,
                     .action = OrderAction::BID,
                     .price = 9'999,
                     .size = 5,
                     .type = OrderType::IOC_BUDGET}),
              C::SUCCESS);
    EXPECT_EQ(usd(kBob), kStartUsd);
    EXPECT_EQ(base(kBob), kStartBase);
    EXPECT_EQ(open_orders(kAlice), 1);
}

TEST_F(FeesAndFlags, AnIocBudgetAskSellsWithinItsBudgetAndKeepsTheRest) {
    ASSERT_EQ(
        place({.id = 1, .uid = kAlice, .action = OrderAction::BID, .price = 10'000, .size = 2}),
        C::SUCCESS);
    ASSERT_EQ(
        place({.id = 2, .uid = kAlice, .action = OrderAction::BID, .price = 9'999, .size = 2}),
        C::SUCCESS);
    ASSERT_EQ(place({.id = 3,
                     .uid = kBob,
                     .action = OrderAction::ASK,
                     .price = 29'999,
                     .size = 5,
                     .type = OrderType::IOC_BUDGET}),
              C::SUCCESS);
    EXPECT_EQ(base(kBob), kStartBase - 3);
    EXPECT_EQ(usd(kBob), kStartUsd + 29'999 - (10 + 10 + 10));
    EXPECT_EQ(base(kAlice), kStartBase + 3);
}

TEST_F(FeesAndFlags, FlagsThatDoNotFitTheOrderAreRefused) {
    EXPECT_EQ(place({.id = 1, .uid = kBob, .action = OrderAction::BID, .price = 100, .flags = 16}),
              C::INVALID_ORDER_TYPE)
        << "an unknown bit";
    EXPECT_EQ(place({.id = 2,
                     .uid = kBob,
                     .action = OrderAction::BID,
                     .price = 100,
                     .type = OrderType::IOC,
                     .flags = order_flags::kDay}),
              C::INVALID_ORDER_TYPE);
    EXPECT_EQ(place({.id = 3,
                     .uid = kBob,
                     .action = OrderAction::BID,
                     .price = 100,
                     .flags = order_flags::kTrailing}),
              C::INVALID_ORDER_TYPE)
        << "trailing on a limit order";
    EXPECT_EQ(place({.id = 4,
                     .uid = kBob,
                     .action = OrderAction::ASK,
                     .price = 90,
                     .type = OrderType::STOP_LIMIT,
                     .flags = order_flags::kMarkTrigger,
                     .stop_price = 95}),
              C::INVALID_ORDER_TYPE)
        << "a spot symbol has no mark";
    EXPECT_EQ(place({.id = 5,
                     .uid = kBob,
                     .action = OrderAction::ASK,
                     .price = 90,
                     .flags = order_flags::kReduceOnly}),
              C::RISK_REDUCE_ONLY)
        << "a spot account has no position to reduce";
    EXPECT_EQ(usd(kBob), kStartUsd);
    EXPECT_EQ(open_orders(kBob), 0);
}

TEST_F(FeesAndFlags, AReduceOnlyOrderMayOnlyShrinkThePositionAndRefusesAnIncrease) {
    const OrderSpec reduce_only{.symbol = kFutures,
                                .uid = kCarol,
                                .action = OrderAction::ASK,
                                .price = 1'100,
                                .flags = order_flags::kReduceOnly};
    OrderSpec flat = reduce_only;
    flat.id = 1;
    EXPECT_EQ(place(flat), C::RISK_REDUCE_ONLY) << "nothing to reduce";

    ASSERT_EQ(place({.symbol = kFutures,
                     .id = 2,
                     .uid = kBob,
                     .action = OrderAction::ASK,
                     .price = 1'000,
                     .size = 2}),
              C::SUCCESS);
    ASSERT_EQ(place({.symbol = kFutures,
                     .id = 3,
                     .uid = kCarol,
                     .action = OrderAction::BID,
                     .price = 1'000,
                     .size = 2}),
              C::SUCCESS);

    OrderSpec closes = reduce_only;
    closes.id = 4;
    closes.size = 2;
    EXPECT_EQ(place(closes), C::SUCCESS) << "long two, selling two";
    OrderSpec beyond = reduce_only;
    beyond.id = 5;
    EXPECT_EQ(place(beyond), C::RISK_REDUCE_ONLY) << "the two already offered count";
    EXPECT_EQ(place({.symbol = kFutures,
                     .id = 6,
                     .uid = kCarol,
                     .action = OrderAction::BID,
                     .price = 900,
                     .flags = order_flags::kReduceOnly}),
              C::RISK_REDUCE_ONLY)
        << "a buy adds to a long";

    OrderCommand increase{};
    increase.command = OrderCommandType::INCREASE_ORDER;
    increase.symbol = kFutures;
    increase.order_id = 4;
    increase.uid = kCarol;
    increase.action = OrderAction::ASK;
    increase.size = 1;
    EXPECT_EQ(client(increase), C::MATCHING_SIZE_INCREASE_REFUSED);
    EXPECT_EQ(open_orders(kCarol), 1);
}

TEST_F(FeesAndFlags, EndOfDayExpiresTheDayOrdersOfASymbolAndGivesTheirHoldsBack) {
    ASSERT_EQ(place({.id = 1,
                     .uid = kAlice,
                     .action = OrderAction::BID,
                     .price = 10'000,
                     .size = 2,
                     .flags = order_flags::kDay}),
              C::SUCCESS);
    ASSERT_EQ(place({.id = 2,
                     .uid = kAlice,
                     .action = OrderAction::ASK,
                     .price = 11'000,
                     .flags = order_flags::kDay}),
              C::SUCCESS);
    ASSERT_EQ(place({.id = 3, .uid = kAlice, .action = OrderAction::BID, .price = 9'000}),
              C::SUCCESS);
    ASSERT_EQ(place({.symbol = kFutures,
                     .id = 4,
                     .uid = kCarol,
                     .action = OrderAction::BID,
                     .price = 1'000,
                     .flags = order_flags::kDay}),
              C::SUCCESS);

    ASSERT_EQ(end_of_day(kSpot, false), C::SUCCESS);
    EXPECT_EQ(usd(kAlice), kStartUsd - 9'000 - 9) << "only the plain bid is still held";
    EXPECT_EQ(base(kAlice), kStartBase);
    EXPECT_EQ(open_orders(kAlice), 1);
    EXPECT_EQ(open_orders(kCarol), 1) << "another symbol's DAY order stays";

    ASSERT_EQ(end_of_day(kSpot, true), C::SUCCESS);
    EXPECT_EQ(open_orders(kCarol), 0);
    EXPECT_EQ(usd(kCarol), kStartUsd);
    EXPECT_EQ(open_orders(kAlice), 1);

    EXPECT_EQ(end_of_day(999, false), C::SUCCESS) << "an unknown symbol has nothing to expire";
}

TEST_F(FeesAndFlags, AMarkStopIsReleasedBySetMarkPriceThroughTheCore) {
    ASSERT_EQ(
        place({.symbol = kFutures, .id = 1, .uid = kBob, .action = OrderAction::BID, .price = 990}),
        C::SUCCESS);
    ASSERT_EQ(place({.symbol = kFutures,
                     .id = 2,
                     .uid = kCarol,
                     .action = OrderAction::ASK,
                     .price = 900,
                     .type = OrderType::STOP_MARKET,
                     .flags = order_flags::kMarkTrigger,
                     .stop_price = 995}),
              C::SUCCESS);
    const OrderBook* book = core.matching().book(kFutures);
    ASSERT_EQ(book->stop_orders().size(), 1U);

    OrderCommand mark{};
    mark.command = OrderCommandType::SET_MARK_PRICE;
    mark.symbol = kFutures;
    mark.price = 995;
    ASSERT_EQ(service(mark), C::SUCCESS);

    EXPECT_TRUE(book->stop_orders().empty());
    EXPECT_TRUE(book->bid_orders().empty()) << "the stop sold into Bob's bid";
    const SymbolPositionRecord* position = core.users().find(kCarol)->position(kFutures);
    ASSERT_NE(position, nullptr);
    EXPECT_EQ(position->direction, PositionDirection::SHORT);
    EXPECT_EQ(open_orders(kCarol), 0);
}

TEST_F(FeesAndFlags, ABpsSellerAlwaysCoversItsFee) {
    ASSERT_EQ(place({.id = 1, .uid = kAlice, .action = OrderAction::ASK, .price = 1}), C::SUCCESS);
    ASSERT_EQ(place({.id = 2, .uid = kBob, .action = OrderAction::BID, .price = 1}), C::SUCCESS);
    // 10 bps and 5 bps of 1 are both charged 1.
    EXPECT_EQ(usd(kBob), kStartUsd - 1 - 1);
    EXPECT_EQ(usd(kAlice), kStartUsd + 1 - 1);
    EXPECT_EQ(fees(), 2);

    constexpr std::int32_t kPerLot = 243;
    CoreSymbolSpecification per_lot = bps_symbol(kPerLot, 5);
    per_lot.fee_mode = FeeMode::PER_LOT;
    ASSERT_EQ(core.add_symbol(per_lot), C::SUCCESS);
    EXPECT_EQ(
        place({.symbol = kPerLot, .id = 3, .uid = kAlice, .action = OrderAction::ASK, .price = 9}),
        C::RISK_ASK_PRICE_LOWER_THAN_FEE);
    EXPECT_EQ(
        place({.symbol = kPerLot, .id = 4, .uid = kAlice, .action = OrderAction::ASK, .price = 10}),
        C::SUCCESS);
}

TEST_F(FeesAndFlags, ARestingReduceOnlyStopRefusesAnIncrease) {
    ASSERT_EQ(place({.symbol = kFutures,
                     .id = 1,
                     .uid = kBob,
                     .action = OrderAction::ASK,
                     .price = 1'000,
                     .size = 2}),
              C::SUCCESS);
    ASSERT_EQ(place({.symbol = kFutures,
                     .id = 2,
                     .uid = kCarol,
                     .action = OrderAction::BID,
                     .price = 1'000,
                     .size = 2}),
              C::SUCCESS);
    ASSERT_EQ(place({.symbol = kFutures,
                     .id = 3,
                     .uid = kCarol,
                     .action = OrderAction::ASK,
                     .price = 800,
                     .size = 2,
                     .type = OrderType::STOP_LIMIT,
                     .flags = order_flags::kReduceOnly,
                     .stop_price = 900}),
              C::SUCCESS);
    const OrderBook* book = core.matching().book(kFutures);
    ASSERT_EQ(book->stop_orders().size(), 1U);
    const std::int64_t before = usd(kCarol);

    OrderCommand increase{};
    increase.command = OrderCommandType::INCREASE_ORDER;
    increase.symbol = kFutures;
    increase.order_id = 3;
    increase.uid = kCarol;
    increase.action = OrderAction::ASK;
    increase.size = 1;
    EXPECT_EQ(client(increase), C::MATCHING_SIZE_INCREASE_REFUSED);
    const std::vector<StopOrder> stops = book->stop_orders();
    ASSERT_EQ(stops.size(), 1U);
    EXPECT_EQ(stops[0].order_id, 3);
    EXPECT_EQ(stops[0].size, 2);
    EXPECT_EQ(usd(kCarol), before) << "what the increase held is given back";
}

TEST_F(FeesAndFlags, AReplaceThatAddsToAReduceOnlyOrderIsRefused) {
    ASSERT_EQ(place({.symbol = kFutures,
                     .id = 1,
                     .uid = kBob,
                     .action = OrderAction::ASK,
                     .price = 1'000,
                     .size = 2}),
              C::SUCCESS);
    ASSERT_EQ(place({.symbol = kFutures,
                     .id = 2,
                     .uid = kCarol,
                     .action = OrderAction::BID,
                     .price = 1'000,
                     .size = 2}),
              C::SUCCESS);
    ASSERT_EQ(place({.symbol = kFutures,
                     .id = 3,
                     .uid = kCarol,
                     .action = OrderAction::ASK,
                     .price = 1'100,
                     .size = 2,
                     .flags = order_flags::kReduceOnly}),
              C::SUCCESS);
    const auto replace = [this](std::int64_t price, std::int64_t change) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::REPLACE_ORDER;
        cmd.symbol = kFutures;
        cmd.order_id = 3;
        cmd.uid = kCarol;
        cmd.action = OrderAction::ASK;
        cmd.price = price;
        cmd.size = change;
        return client(cmd);
    };
    const OrderBook* book = core.matching().book(kFutures);
    const std::int64_t before = usd(kCarol);

    EXPECT_EQ(replace(1'100, 1), C::MATCHING_SIZE_INCREASE_REFUSED) << "adding in place";
    EXPECT_EQ(replace(1'200, 1), C::MATCHING_SIZE_INCREASE_REFUSED) << "adding as it moves";
    std::optional<Order> kept = book->find_order(3);
    ASSERT_TRUE(kept.has_value());
    EXPECT_EQ(kept->size - kept->filled, 2);
    EXPECT_EQ(kept->price, 1'100);
    EXPECT_EQ(usd(kCarol), before);

    EXPECT_EQ(replace(1'100, -1), C::SUCCESS) << "a reduction";
    kept = book->find_order(3);
    ASSERT_TRUE(kept.has_value());
    EXPECT_EQ(kept->size - kept->filled, 1);
    EXPECT_EQ(replace(1'150, 0), C::SUCCESS) << "a move that adds nothing";
    kept = book->find_order(3);
    ASSERT_TRUE(kept.has_value());
    EXPECT_EQ(kept->price, 1'150);
    EXPECT_EQ(kept->size - kept->filled, 1);
    EXPECT_EQ(open_orders(kCarol), 1);
}

} // namespace
} // namespace oeme::core
