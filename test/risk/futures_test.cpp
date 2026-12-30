// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/api/reports.hpp"
#include "oeme/core/engine/exchange_core.hpp"
#include "oeme/core/persistence/snapshot.hpp"
#include "oeme/core/pipeline/core_clock.hpp"

#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <limits>
#include <map>
#include <span>
#include <vector>

namespace oeme::core {
namespace {

using C = CommandResultCode;

constexpr std::int32_t kSymbol = 401;
constexpr std::int32_t kUsd = 15;
constexpr std::int64_t kAlice = 1;
constexpr std::int64_t kBob = 2;
constexpr std::int64_t kCarol = 3;

CoreSymbolSpecification percent_symbol() {
    return CoreSymbolSpecification{
        .base_scale_k = 1,
        .quote_scale_k = 1,
        .symbol_id = kSymbol,
        .base_currency = 11,
        .quote_currency = kUsd,
        .type = SymbolType::FUTURES_CONTRACT,
        .maintenance_margin_bps = 5'000,
        .initial_margin_bps = 1'000,
    };
}

ExchangeCoreConfig futures_config() {
    ExchangeCoreConfig config;
    config.risk.margin_trading_enabled = true;
    config.matching.send_l2_for_every_command = true;
    return config;
}

class Futures : public ::testing::Test {
protected:
    ExchangeCore core{futures_config()};
    std::vector<MatcherTradeEvent> events;
    std::int64_t transaction_id = 0;
    std::int64_t order_id = 0;

    void SetUp() override {
        core.set_results_handler([this](const OrderCommand& cmd, const EventPoolView& pool) {
            if (cmd.command == OrderCommandType::BINARY_DATA_QUERY) {
                return;
            }
            events.clear();
            for (EventRef ref = cmd.matcher_event; ref != kNoEvent; ref = pool[ref].next) {
                events.push_back(pool[ref]);
            }
        });
        add_symbol(percent_symbol());
        for (const std::int64_t uid : {kAlice, kBob, kCarol}) {
            OrderCommand cmd{};
            cmd.command = OrderCommandType::ADD_USER;
            cmd.uid = uid;
            ASSERT_EQ(run(cmd), C::SUCCESS);
        }
    }

    void add_symbol(const CoreSymbolSpecification& spec) {
        ASSERT_EQ(core.add_symbol(spec), C::SUCCESS);
    }

    C run(OrderCommand& cmd) {
        core.process_service(cmd);
        EXPECT_TRUE(core.validate_internal_state());
        const auto report = core.total_balance_report();
        EXPECT_TRUE(report.has_value() && report->identity_holds())
            << "after " << name(cmd.command);
        return cmd.result_code;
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

    C fund(std::int64_t amount) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::BALANCE_ADJUSTMENT;
        cmd.symbol = kUsd;
        cmd.price = amount;
        cmd.order_id = ++transaction_id;
        cmd.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::INSURANCE));
        return run(cmd);
    }

    C place(std::int64_t uid,
            OrderAction action,
            std::int64_t price,
            std::int64_t size,
            std::int32_t symbol = kSymbol) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.order_id = ++order_id;
        cmd.uid = uid;
        cmd.symbol = symbol;
        cmd.action = action;
        cmd.order_type = OrderType::GTC;
        cmd.price = price;
        cmd.size = size;
        return run(cmd);
    }

    C mark(std::int64_t price, std::int32_t symbol = kSymbol) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::SET_MARK_PRICE;
        cmd.symbol = symbol;
        cmd.price = price;
        return run(cmd);
    }

    C liquidate(std::int64_t uid, std::int64_t worst = 0) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::LIQUIDATE;
        cmd.uid = uid;
        cmd.symbol = kSymbol;
        cmd.price = worst;
        return run(cmd);
    }

    C deleverage(std::int64_t uid, std::int64_t counterparty) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::DELEVERAGE;
        cmd.uid = uid;
        cmd.symbol = kSymbol;
        cmd.order_id = counterparty;
        return run(cmd);
    }

    C funding(std::int64_t rate, std::int64_t number, std::int32_t symbol = kSymbol) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::FUNDING;
        cmd.symbol = symbol;
        cmd.price = rate;
        cmd.order_id = number;
        return run(cmd);
    }

    C settle(std::int64_t price) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::SETTLE_SYMBOL;
        cmd.symbol = kSymbol;
        cmd.price = price;
        return run(cmd);
    }

    C set_status(SymbolStatus status, std::int32_t symbol = kSymbol) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::SET_SYMBOL_STATUS;
        cmd.symbol = symbol;
        cmd.size = to_code(status);
        return run(cmd);
    }

    C uncross(std::int32_t symbol = kSymbol) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::UNCROSS;
        cmd.symbol = symbol;
        cmd.size = to_code(SymbolStatus::TRADING);
        return run(cmd);
    }

    C withdraw_hold(std::int64_t uid, std::int64_t id, std::int64_t amount) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::WITHDRAW_HOLD;
        cmd.uid = uid;
        cmd.symbol = kUsd;
        cmd.order_id = id;
        cmd.price = amount;
        return run(cmd);
    }

    [[nodiscard]] SymbolStatus book_status(std::int32_t symbol = kSymbol) const {
        return core.matching().book(symbol)->status();
    }

    [[nodiscard]] std::int64_t balance(std::int64_t uid) const {
        return core.users().find(uid)->balance(kUsd);
    }

    [[nodiscard]] const SymbolPositionRecord* position(std::int64_t uid) const {
        const UserProfile* profile = core.users().find(uid);
        return profile == nullptr ? nullptr : profile->position(kSymbol);
    }

    [[nodiscard]] std::int64_t insurance() const {
        std::int64_t total = 0;
        core.risk().for_each_insurance([&](std::int32_t currency, std::int64_t amount) {
            total += currency == kUsd ? amount : 0;
        });
        return total;
    }

    void carol_long(std::int64_t size, std::int64_t carol_balance) {
        ASSERT_EQ(deposit(kCarol, carol_balance), C::SUCCESS);
        ASSERT_EQ(deposit(kBob, 1'000'000), C::SUCCESS);
        ASSERT_EQ(mark(1'000), C::SUCCESS);
        ASSERT_EQ(place(kBob, OrderAction::ASK, 1'000, size), C::SUCCESS);
        ASSERT_EQ(place(kCarol, OrderAction::BID, 1'000, size), C::SUCCESS);
        ASSERT_EQ(position(kCarol)->open_volume, size);
    }
};

TEST(FuturesMargin, IsAShareOfTheMarkWithTheFixedAmountAsAFloor) {
    CoreSymbolSpecification spec = percent_symbol();
    EXPECT_EQ(spec.margin_per_lot(0).buy, 0) << "no mark: the fixed amounts";
    EXPECT_EQ(spec.margin_per_lot(1'000).buy, 100);
    EXPECT_EQ(spec.margin_per_lot(1'001).sell, 101) << "100.1, rounded up";
    EXPECT_EQ(spec.maintenance_per_lot(PositionDirection::LONG, 1'000), 50);
    spec.margin_buy = 150;
    EXPECT_EQ(spec.margin_per_lot(1'000).buy, 150) << "the fixed amount is a floor";
    EXPECT_EQ(spec.margin_per_lot(1'000).sell, 100);
    spec.initial_margin_bps = 10'000;
    EXPECT_EQ(spec.margin_per_lot(std::numeric_limits<std::int64_t>::max()).sell,
              std::numeric_limits<std::int64_t>::max())
        << "saturated, not wrapped";
    spec.initial_margin_bps = 0;
    EXPECT_EQ(spec.margin_per_lot(1'000).buy, 150) << "without a rate the fixed amounts stand";
}

TEST(FuturesMargin, TheNewFieldsAreBoundedAndHashedOnlyWhenSet) {
    CoreSymbolSpecification spec = percent_symbol();
    spec.initial_margin_bps = 0;
    const StateHash plain = spec.state_hash();
    spec.initial_margin_bps = 1'000;
    EXPECT_NE(spec.state_hash(), plain);
    spec.initial_margin_bps = 0;
    spec.expiry_time = 5;
    EXPECT_NE(spec.state_hash(), plain);
    spec.expiry_time = 0;
    EXPECT_EQ(spec.state_hash(), plain);
    for (const auto bad : {std::int16_t{-1}, std::int16_t{10'001}}) {
        CoreSymbolSpecification refused = percent_symbol();
        refused.initial_margin_bps = bad;
        EXPECT_FALSE(refused.margins_are_consistent()) << bad;
        refused = percent_symbol();
        refused.liquidation_fee_bps = bad;
        EXPECT_FALSE(refused.margins_are_consistent()) << bad;
    }
    spec.expiry_time = -1;
    EXPECT_FALSE(spec.margins_are_consistent());
}

TEST_F(Futures, AnOrderThatAddsExposureNeedsAMark) {
    ASSERT_EQ(deposit(kAlice, 1'000), C::SUCCESS);
    EXPECT_EQ(place(kAlice, OrderAction::BID, 900, 1), C::RISK_NO_MARK_PRICE);
    EXPECT_EQ(position(kAlice), nullptr) << "a refusal leaves no record behind";
}

TEST_F(Futures, TheMarginFollowsTheMark) {
    ASSERT_EQ(deposit(kAlice, 1'000), C::SUCCESS);
    ASSERT_EQ(mark(1'000), C::SUCCESS);
    ASSERT_EQ(place(kAlice, OrderAction::BID, 900, 10), C::SUCCESS);
    EXPECT_EQ(place(kAlice, OrderAction::BID, 900, 1), C::RISK_NSF);
    ASSERT_EQ(mark(500), C::SUCCESS);
    EXPECT_EQ(place(kAlice, OrderAction::BID, 400, 10), C::SUCCESS);
    EXPECT_EQ(place(kAlice, OrderAction::BID, 400, 1), C::RISK_NSF);
    EXPECT_EQ(place(kAlice, OrderAction::ASK, 2'000, 20), C::SUCCESS);
}

TEST_F(Futures, AListingTakesItsFirstMarkFromTheOperatorNotTheBook) {
    ASSERT_EQ(deposit(kBob, 1'000'000), C::SUCCESS);
    CoreSymbolSpecification other = percent_symbol();
    other.symbol_id = kSymbol + 1;
    add_symbol(other);
    EXPECT_EQ(place(kBob, OrderAction::BID, 1'990, 1, other.symbol_id), C::RISK_NO_MARK_PRICE);
    EXPECT_EQ(place(kBob, OrderAction::ASK, 2'010, 1, other.symbol_id), C::RISK_NO_MARK_PRICE);
    ASSERT_EQ(mark(2'000, other.symbol_id), C::SUCCESS);
    ASSERT_EQ(deposit(kAlice, 1'000), C::SUCCESS);
    EXPECT_EQ(place(kAlice, OrderAction::BID, 1'000, 5, other.symbol_id), C::SUCCESS);
    EXPECT_EQ(place(kAlice, OrderAction::BID, 1'000, 1, other.symbol_id), C::RISK_NSF);
    CoreSymbolSpecification fixed = percent_symbol();
    fixed.symbol_id = kSymbol + 5;
    fixed.initial_margin_bps = 0;
    fixed.margin_buy = 10;
    fixed.margin_sell = 10;
    add_symbol(fixed);
    EXPECT_EQ(place(kBob, OrderAction::BID, 1'990, 1, fixed.symbol_id), C::SUCCESS);
}

TEST_F(Futures, ALiquidationClosesWhatBringsTheAccountBackToOpeningMargin) {
    // Ten lots at 1000 on 1100: equity 1100 against 500 to keep.
    ASSERT_NO_FATAL_FAILURE(carol_long(10, 1'100));
    ASSERT_EQ(place(kBob, OrderAction::BID, 940, 100), C::SUCCESS);
    // At 940: 1100 - 600 = 500 against 470, not breached.
    ASSERT_EQ(mark(940), C::SUCCESS);
    EXPECT_EQ(liquidate(kCarol), C::RISK_LIQUIDATION_NOT_REQUIRED);
    // Marked at 930: 400 against 470; at 93 a lot to open, 400 keeps four lots.
    ASSERT_EQ(mark(930), C::SUCCESS);
    ASSERT_EQ(liquidate(kCarol), C::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::TRADE);
    EXPECT_EQ(events[0].size, 6);
    EXPECT_EQ(events[0].price, 940);
    EXPECT_EQ(position(kCarol)->open_volume, 4);
    EXPECT_EQ(position(kCarol)->pending_sell_size, 0);
}

TEST_F(Futures, AnAccountWithNothingLeftIsClosedWhole) {
    ASSERT_NO_FATAL_FAILURE(carol_long(10, 1'100));
    ASSERT_EQ(place(kBob, OrderAction::BID, 880, 100), C::SUCCESS);
    ASSERT_EQ(mark(880), C::SUCCESS);
    ASSERT_EQ(liquidate(kCarol), C::SUCCESS);
    EXPECT_EQ(position(kCarol), nullptr);
    EXPECT_EQ(balance(kCarol), 0);
    EXPECT_EQ(insurance(), -100) << "the loss beyond the balance";
}

TEST_F(Futures, ALiquidationPaysItsFeeIntoTheFund) {
    CoreSymbolSpecification spec = percent_symbol();
    spec.symbol_id = kSymbol + 2;
    spec.liquidation_fee_bps = 100;
    add_symbol(spec);
    ASSERT_EQ(deposit(kCarol, 1'100), C::SUCCESS);
    ASSERT_EQ(deposit(kBob, 1'000'000), C::SUCCESS);
    ASSERT_EQ(mark(1'000, spec.symbol_id), C::SUCCESS);
    ASSERT_EQ(place(kBob, OrderAction::ASK, 1'000, 10, spec.symbol_id), C::SUCCESS);
    ASSERT_EQ(place(kCarol, OrderAction::BID, 1'000, 10, spec.symbol_id), C::SUCCESS);
    ASSERT_EQ(place(kBob, OrderAction::BID, 940, 100, spec.symbol_id), C::SUCCESS);
    ASSERT_EQ(mark(930, spec.symbol_id), C::SUCCESS);
    OrderCommand cmd{};
    cmd.command = OrderCommandType::LIQUIDATE;
    cmd.uid = kCarol;
    cmd.symbol = spec.symbol_id;
    ASSERT_EQ(run(cmd), C::SUCCESS);
    // Six lots at 940 closed: 5640, 1% of it is 56.4, rounded up.
    EXPECT_EQ(balance(kCarol), 1'100 - 57);
    EXPECT_EQ(insurance(), 57);
    EXPECT_EQ(spec.liquidation_fee(5'640), 57);
    EXPECT_EQ(spec.liquidation_fee(0), 0);
}

TEST_F(Futures, ABankruptPositionClosesAgainstTheCounterpartyAtItsBankruptcyPrice) {
    ASSERT_NO_FATAL_FAILURE(carol_long(10, 1'100));
    ASSERT_EQ(mark(850), C::SUCCESS);
    ASSERT_EQ(fund(1'000), C::SUCCESS);
    ASSERT_EQ(deleverage(kCarol, kBob), C::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::TRADE);
    EXPECT_EQ(events[0].size, 10);
    // Where her equity is zero: 850 + 400 / 10.
    EXPECT_EQ(events[0].price, 890);
    EXPECT_EQ(events[0].matched_order_uid, kBob);
    EXPECT_EQ(events[0].trade_id, 0) << "not a trade of the market";
    EXPECT_EQ(position(kCarol), nullptr);
    EXPECT_EQ(balance(kCarol), 0);
    EXPECT_EQ(position(kBob), nullptr) << "his short is closed with hers";
    EXPECT_EQ(balance(kBob), 1'000'000 + 1'100) << "short from 1000 to 890, nothing more";
    EXPECT_EQ(insurance(), 1'000) << "the fund paid nothing";
}

TEST_F(Futures, ADeleveragingNeedsABreachAMarkAndAnOpposingCounterparty) {
    ASSERT_NO_FATAL_FAILURE(carol_long(10, 1'100));
    EXPECT_EQ(deleverage(kCarol, kBob), C::RISK_LIQUIDATION_NOT_REQUIRED) << "at 1000 she is fine";
    EXPECT_EQ(deleverage(kCarol, kCarol), C::RISK_NO_COUNTERPARTY) << "herself, breached or not";
    ASSERT_EQ(mark(850), C::SUCCESS);
    EXPECT_EQ(deleverage(kCarol, kCarol), C::RISK_NO_COUNTERPARTY);
    EXPECT_EQ(deleverage(kCarol, kAlice), C::RISK_NO_COUNTERPARTY) << "Alice holds nothing";
    EXPECT_EQ(deleverage(77, kBob), C::AUTH_INVALID_USER);
    EXPECT_EQ(position(kCarol)->open_volume, 10) << "nothing moved";
    ASSERT_EQ(deposit(kAlice, 1'000'000), C::SUCCESS);
    ASSERT_EQ(place(kBob, OrderAction::ASK, 860, 3), C::SUCCESS);
    ASSERT_EQ(place(kAlice, OrderAction::BID, 860, 3), C::SUCCESS);
    EXPECT_EQ(deleverage(kCarol, kAlice), C::RISK_NO_COUNTERPARTY);
}

TEST_F(Futures, ADeleveragingDoesNotSetTheTradePrice) {
    ASSERT_NO_FATAL_FAILURE(carol_long(10, 1'100));
    ASSERT_EQ(core.risk().trade_price(kSymbol), 1'000);
    ASSERT_EQ(mark(850), C::SUCCESS);
    ASSERT_EQ(fund(1'000), C::SUCCESS);
    ASSERT_EQ(deleverage(kCarol, kBob), C::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    ASSERT_EQ(events[0].price, 890);
    EXPECT_EQ(core.risk().trade_price(kSymbol), 1'000) << "still the opening trade's";
}

TEST_F(Futures, ASmallerCounterpartyClosesPartOfTheBankruptPosition) {
    ASSERT_NO_FATAL_FAILURE(carol_long(10, 1'100));
    ASSERT_EQ(deposit(kAlice, 1'000'000), C::SUCCESS);
    ASSERT_EQ(place(kBob, OrderAction::BID, 1'000, 4), C::SUCCESS);
    ASSERT_EQ(place(kAlice, OrderAction::ASK, 1'000, 4), C::SUCCESS);
    ASSERT_EQ(mark(850), C::SUCCESS);
    ASSERT_EQ(deleverage(kCarol, kAlice), C::SUCCESS);
    EXPECT_EQ(events[0].size, 4);
    EXPECT_FALSE(events[0].active_order_completed);
    EXPECT_EQ(position(kCarol)->open_volume, 6);
    EXPECT_EQ(position(kAlice), nullptr);
}

TEST_F(Futures, FundingMovesFromLongsToShortsAtTheMark) {
    ASSERT_NO_FATAL_FAILURE(carol_long(10, 10'000));
    ASSERT_EQ(funding(1'000'000, 1), C::SUCCESS);
    EXPECT_EQ(balance(kCarol), 10'000 - 100);
    EXPECT_EQ(balance(kBob), 1'000'000 + 100);
    EXPECT_EQ(insurance(), 0);
    ASSERT_EQ(funding(-500'000, 2), C::SUCCESS);
    EXPECT_EQ(balance(kCarol), 10'000 - 50);
    EXPECT_EQ(balance(kBob), 1'000'000 + 50);
}

TEST_F(Futures, APayerRoundsUpAReceiverDownAndTheFundKeepsTheRest) {
    ASSERT_NO_FATAL_FAILURE(carol_long(10, 10'000));
    // 10 * 1000 * 333e-8 = 0.0333: one paid, nothing received.
    ASSERT_EQ(funding(333, 1), C::SUCCESS);
    EXPECT_EQ(balance(kCarol), 10'000 - 1);
    EXPECT_EQ(balance(kBob), 1'000'000);
    EXPECT_EQ(insurance(), 1);
}

TEST_F(Futures, AFundingAppliesOnceAndNeedsAMarkAndAFuturesSymbol) {
    ASSERT_NO_FATAL_FAILURE(carol_long(10, 10'000));
    ASSERT_EQ(funding(1'000'000, 7), C::SUCCESS);
    EXPECT_EQ(funding(1'000'000, 7), C::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_SAME);
    EXPECT_EQ(funding(1'000'000, 6), C::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_MANY);
    EXPECT_EQ(balance(kCarol), 10'000 - 100) << "once";
    EXPECT_EQ(funding(100'000'001, 8), C::INVALID_ORDER_PRICE) << "more than the whole mark";
    EXPECT_EQ(funding(1, 1, 999), C::INVALID_SYMBOL);
    CoreSymbolSpecification other = percent_symbol();
    other.symbol_id = kSymbol + 3;
    add_symbol(other);
    EXPECT_EQ(funding(1, 1, other.symbol_id), C::RISK_NO_MARK_PRICE);
    CoreSymbolSpecification spot{};
    spot.symbol_id = 499;
    spot.base_currency = 11;
    spot.quote_currency = kUsd;
    spot.base_scale_k = 1;
    spot.quote_scale_k = 1;
    add_symbol(spot);
    EXPECT_EQ(funding(1, 1, spot.symbol_id), C::UNSUPPORTED_SYMBOL_TYPE);
}

TEST_F(Futures, SettlementClosesEveryPositionAtThePriceAndTheBook) {
    ASSERT_NO_FATAL_FAILURE(carol_long(10, 1'100));
    ASSERT_EQ(place(kBob, OrderAction::BID, 900, 5), C::SUCCESS);
    EXPECT_EQ(settle(0), C::INVALID_ORDER_PRICE);
    ASSERT_EQ(settle(1'050), C::SUCCESS);
    ASSERT_EQ(events.size(), 1U) << "Bob's bid";
    EXPECT_EQ(events[0].event_type, MatcherEventType::MASS_CANCEL_BID);
    EXPECT_EQ(position(kCarol), nullptr);
    EXPECT_EQ(position(kBob), nullptr);
    EXPECT_EQ(balance(kCarol), 1'100 + 500);
    EXPECT_EQ(balance(kBob), 1'000'000 - 500);
    EXPECT_EQ(book_status(), SymbolStatus::CLOSED);
    ASSERT_EQ(place(kBob, OrderAction::BID, 900, 1), C::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::REJECT);
}

TEST_F(Futures, ASettlementBelowWhatAnAccountHasIsMadeWholeByTheFund) {
    ASSERT_NO_FATAL_FAILURE(carol_long(10, 1'100));
    ASSERT_EQ(settle(800), C::SUCCESS);
    EXPECT_EQ(balance(kCarol), 0);
    EXPECT_EQ(insurance(), -900);
}

TEST_F(Futures, AContractStopsTradingAtItsExpiryByBookTime) {
    CoreSymbolSpecification spec = percent_symbol();
    spec.symbol_id = kSymbol + 4;
    spec.expiry_time = 1'000;
    add_symbol(spec);
    ASSERT_EQ(deposit(kBob, 1'000'000), C::SUCCESS);
    ASSERT_EQ(mark(1'000, spec.symbol_id), C::SUCCESS);
    std::int64_t now = 999;
    CoreClock<ExchangeCore> clock{core, [&now] { return now; }};
    ASSERT_EQ(clock.tick(spec.symbol_id), C::SUCCESS);
    ASSERT_EQ(place(kBob, OrderAction::BID, 900, 1, spec.symbol_id), C::SUCCESS);
    EXPECT_TRUE(events.empty()) << "still trading";
    now = 1'000;
    ASSERT_EQ(clock.tick(spec.symbol_id), C::SUCCESS);
    ASSERT_FALSE(events.empty());
    EXPECT_EQ(events.back().event_type, MatcherEventType::STATUS_CHANGED);
    EXPECT_EQ(events.back().size, to_code(SymbolStatus::HALTED));
    EXPECT_EQ(book_status(spec.symbol_id), SymbolStatus::HALTED);
    ASSERT_EQ(place(kBob, OrderAction::BID, 900, 1, spec.symbol_id), C::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].reason, RejectReason::SYMBOL_HALTED);
}

TEST_F(Futures, AnExpiredContractIsNotReopenedByResumeAll) {
    CoreSymbolSpecification spec = percent_symbol();
    spec.symbol_id = kSymbol + 7;
    spec.expiry_time = 1'000;
    add_symbol(spec);
    std::int64_t now = 999;
    CoreClock<ExchangeCore> clock{core, [&now] { return now; }};
    ASSERT_EQ(clock.tick(spec.symbol_id), C::SUCCESS);
    ASSERT_EQ(set_status(SymbolStatus::AUCTION, spec.symbol_id), C::SUCCESS) << "not expired yet";

    now = 1'000;
    ASSERT_EQ(clock.tick(spec.symbol_id), C::SUCCESS);
    ASSERT_FALSE(events.empty());
    EXPECT_EQ(events.back().event_type, MatcherEventType::STATUS_CHANGED);
    EXPECT_EQ(events.back().size, to_code(SymbolStatus::HALTED));
    EXPECT_EQ(book_status(spec.symbol_id), SymbolStatus::HALTED) << "an auction halts too";

    EXPECT_EQ(set_status(SymbolStatus::AUCTION, spec.symbol_id), C::SYMBOL_MGMT_INVALID_STATUS);
    EXPECT_EQ(set_status(SymbolStatus::TRADING, spec.symbol_id), C::SYMBOL_MGMT_INVALID_STATUS);
    EXPECT_EQ(uncross(spec.symbol_id), C::SYMBOL_MGMT_INVALID_STATUS);
    EXPECT_EQ(book_status(spec.symbol_id), SymbolStatus::HALTED);
    EXPECT_EQ(set_status(SymbolStatus::CLOSED, spec.symbol_id), C::SUCCESS) << "it may close";
}

TEST_F(Futures, SettlingADelistedContractKeepsItDelisted) {
    ASSERT_NO_FATAL_FAILURE(carol_long(10, 1'100));
    ASSERT_EQ(set_status(SymbolStatus::DELISTED), C::SUCCESS);
    ASSERT_EQ(settle(1'050), C::SUCCESS);
    EXPECT_EQ(position(kCarol), nullptr) << "the positions close all the same";
    EXPECT_EQ(balance(kCarol), 1'100 + 500);
    EXPECT_EQ(book_status(), SymbolStatus::DELISTED);

    EXPECT_EQ(set_status(SymbolStatus::TRADING), C::SYMBOL_MGMT_INVALID_STATUS)
        << "a settled delisted contract is never reopened";
    EXPECT_EQ(book_status(), SymbolStatus::DELISTED);
    ASSERT_EQ(place(kBob, OrderAction::BID, 900, 1), C::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::REJECT);
    EXPECT_EQ(events[0].reason, RejectReason::SYMBOL_HALTED);
}

constexpr std::int64_t kMost = std::numeric_limits<std::int64_t>::max();

TEST_F(Futures, AMistypedMarkSaturatesEquityInsteadOfFlippingIt) {
    // 10 000 lots at a mark of 1e15 are worth 1e19, past 64 bits.
    ASSERT_NO_FATAL_FAILURE(carol_long(10'000, 2'000'000));
    ASSERT_EQ(mark(1'000'000'000'000'000), C::SUCCESS);

    const auto report = core.futures_risk_report();
    ASSERT_TRUE(report.has_value());
    ASSERT_EQ(report->candidates.size(), 1U) << "Bob alone is below maintenance";
    const FuturesRiskReport::Candidate& bob = report->candidates[0];
    EXPECT_EQ(bob.uid, kBob);
    EXPECT_EQ(bob.equity, 1'000'000 - kMost);
    EXPECT_EQ(bob.maintenance, 500'000'000'000'000'000);
    bool carol_ranked = false;
    for (const FuturesRiskReport::Ranked& ranked : report->ranked) {
        carol_ranked =
            carol_ranked || (ranked.uid == kCarol && ranked.direction == PositionDirection::LONG);
        EXPECT_NE(ranked.uid, kBob) << "a loss is not ranked as a profit";
    }
    EXPECT_TRUE(carol_ranked) << "Carol's gain is a gain";

    EXPECT_EQ(withdraw_hold(kBob, 1, 1), C::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_NSF);
    EXPECT_EQ(balance(kBob), 1'000'000);
}

TEST_F(Futures, ASumOfHugeLossesInTwoSymbolsIsStillADeficit) {
    // Each free margin is about -INT64_MAX; their sum in 64 bits would wrap to a surplus.
    CoreSymbolSpecification other = percent_symbol();
    other.symbol_id = kSymbol + 5;
    add_symbol(other);
    ASSERT_EQ(deposit(kCarol, 1'000'000), C::SUCCESS);
    ASSERT_EQ(deposit(kBob, 1'000'000), C::SUCCESS);
    for (const std::int32_t symbol : {kSymbol, other.symbol_id}) {
        ASSERT_EQ(mark(1'000, symbol), C::SUCCESS);
        ASSERT_EQ(place(kBob, OrderAction::ASK, 1'000, 1'000, symbol), C::SUCCESS);
        ASSERT_EQ(place(kCarol, OrderAction::BID, 1'000, 1'000, symbol), C::SUCCESS);
    }
    ASSERT_EQ(withdraw_hold(kBob, 1, 1), C::SUCCESS);

    for (const std::int32_t symbol : {kSymbol, other.symbol_id}) {
        ASSERT_EQ(mark(10'000'000'000'000'000, symbol), C::SUCCESS);
    }
    EXPECT_EQ(withdraw_hold(kBob, 2, 1), C::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_NSF);
    EXPECT_EQ(balance(kBob), 1'000'000 - 1) << "only the first hold";
}

TEST_F(Futures, ASpotBidPastTheBalanceOfAnAccountWithASaturatedLossIsRefused) {
    ASSERT_NO_FATAL_FAILURE(carol_long(10'000, 2'000'000));
    ASSERT_EQ(mark(1'000'000'000'000'000), C::SUCCESS);
    CoreSymbolSpecification spot{};
    spot.symbol_id = 499;
    spot.base_currency = 11;
    spot.quote_currency = kUsd;
    spot.base_scale_k = 1;
    spot.quote_scale_k = 1;
    add_symbol(spot);

    OrderCommand bid{};
    bid.command = OrderCommandType::PLACE_ORDER;
    bid.order_id = ++order_id;
    bid.uid = kBob;
    bid.symbol = spot.symbol_id;
    bid.action = OrderAction::BID;
    bid.order_type = OrderType::GTC;
    bid.price = 1;
    bid.reserve_bid_price = 1;
    bid.size = 2'000'000;
    EXPECT_EQ(run(bid), C::RISK_NSF);
    EXPECT_EQ(balance(kBob), 1'000'000) << "the hold is put back";
}

TEST_F(Futures, FundingOfAHugePositionAtAHugeMarkSaturatesWithTheRightSign) {
    // Size times mark times rate passes 128 bits here: 1e12 x 9e18 x 1e8.
    CoreSymbolSpecification unmargined = percent_symbol();
    unmargined.symbol_id = kSymbol + 6;
    unmargined.maintenance_margin_bps = 0;
    unmargined.initial_margin_bps = 0;
    add_symbol(unmargined);
    constexpr std::int64_t kLots = 1'000'000'000'000;
    ASSERT_EQ(place(kBob, OrderAction::ASK, 1'000, kLots, unmargined.symbol_id), C::SUCCESS);
    ASSERT_EQ(place(kCarol, OrderAction::BID, 1'000, kLots, unmargined.symbol_id), C::SUCCESS);
    const SymbolPositionRecord* opened = core.users().find(kCarol)->position(unmargined.symbol_id);
    ASSERT_NE(opened, nullptr);
    ASSERT_EQ(opened->open_volume, kLots);
    ASSERT_EQ(mark(9'000'000'000'000'000'000, unmargined.symbol_id), C::SUCCESS);

    ASSERT_EQ(funding(100'000'000, 1, unmargined.symbol_id), C::SUCCESS);
    EXPECT_EQ(balance(kCarol), -kMost) << "the long pays, saturated";
    EXPECT_EQ(balance(kBob), kMost) << "the short receives as much";
    EXPECT_EQ(insurance(), 0);
}

TEST_F(Futures, ANegativeRateRoundsAPayerUpAndAReceiverDownToo) {
    ASSERT_NO_FATAL_FAILURE(carol_long(10, 10'000));
    // 10 * 1000 * -333e-8 = -0.0333: Bob's short pays one, Carol's long receives nothing.
    ASSERT_EQ(funding(-333, 1), C::SUCCESS);
    EXPECT_EQ(balance(kCarol), 10'000);
    EXPECT_EQ(balance(kBob), 1'000'000 - 1);
    EXPECT_EQ(insurance(), 1);
}

TEST_F(Futures, TheRiskReportListsBreachedAccountsAndRanksTheProfitable) {
    ASSERT_NO_FATAL_FAILURE(carol_long(10, 1'100));
    ASSERT_EQ(fund(300), C::SUCCESS);
    ASSERT_EQ(mark(930), C::SUCCESS);
    const auto report = core.futures_risk_report();
    ASSERT_TRUE(report.has_value());
    ASSERT_EQ(report->candidates.size(), 1U);
    const FuturesRiskReport::Candidate& candidate = report->candidates[0];
    EXPECT_EQ(candidate.uid, kCarol);
    EXPECT_EQ(candidate.symbol, kSymbol);
    EXPECT_EQ(candidate.currency, kUsd);
    EXPECT_EQ(candidate.equity, 400);
    EXPECT_EQ(candidate.maintenance, 470) << "46.5 a lot, rounded up";
    EXPECT_EQ(candidate.direction, PositionDirection::LONG);
    EXPECT_EQ(candidate.open_volume, 10);
    ASSERT_EQ(report->ranked.size(), 1U) << "Bob's short is in profit, Carol's long is not";
    EXPECT_EQ(report->ranked[0].uid, kBob);
    EXPECT_EQ(report->ranked[0].direction, PositionDirection::SHORT);
    EXPECT_GT(report->ranked[0].score, 0);
    EXPECT_EQ(report->insurance.at(kUsd), 300);
    EXPECT_EQ(report->marks, (std::map<std::int32_t, std::int64_t>{{kSymbol, 930}}))
        << "the core's mark, for a desk that has seen none";

    const auto again = deserialize_futures_risk(serialize(*report));
    ASSERT_TRUE(again.has_value());
    EXPECT_EQ(again->candidates, report->candidates);
    EXPECT_EQ(again->ranked, report->ranked);
    EXPECT_EQ(again->insurance, report->insurance);
    EXPECT_EQ(again->marks, report->marks);
}

TEST(FuturesRiskReport, MergesBestFirstWithinASymbolAndSide) {
    FuturesRiskReport a;
    a.ranked = {{.uid = 1, .symbol = 5, .direction = PositionDirection::LONG, .score = 10},
                {.uid = 2, .symbol = 5, .direction = PositionDirection::SHORT, .score = 30}};
    a.insurance[1] = 5;
    FuturesRiskReport b;
    b.ranked = {{.uid = 3, .symbol = 5, .direction = PositionDirection::LONG, .score = 20},
                {.uid = 4, .symbol = 4, .direction = PositionDirection::LONG, .score = 1}};
    b.insurance[1] = -7;
    a.merge(b);
    ASSERT_EQ(a.ranked.size(), 4U);
    EXPECT_EQ(a.ranked[0].uid, 4);
    EXPECT_EQ(a.ranked[1].uid, 2);
    EXPECT_EQ(a.ranked[2].uid, 3) << "the better long first";
    EXPECT_EQ(a.ranked[3].uid, 1);
    EXPECT_EQ(a.insurance.at(1), -2);
    EXPECT_FALSE(deserialize_futures_risk(std::vector<std::byte>(3)).has_value());
}

TEST(FuturesRiskReport, CarriesEveryMarkAndMergesThem) {
    FuturesRiskReport a;
    a.marks = {{5, 1'000}, {6, 2'000}};
    FuturesRiskReport b;
    b.marks = {{6, 2'000}, {7, 3'000}};
    a.merge(b);
    const std::map<std::int32_t, std::int64_t> all{{5, 1'000}, {6, 2'000}, {7, 3'000}};
    EXPECT_EQ(a.marks, all);
    FuturesRiskReport empty;
    empty.merge(a);
    EXPECT_EQ(empty.marks, all) << "a shard's answer merged into none";

    const std::vector<std::byte> bytes = serialize(a);
    const auto again = deserialize_futures_risk(bytes);
    ASSERT_TRUE(again.has_value());
    EXPECT_EQ(again->marks, all);
    EXPECT_FALSE(deserialize_futures_risk(std::span{bytes.data(), bytes.size() - 1}).has_value());
    std::vector<std::byte> longer = bytes;
    longer.push_back(std::byte{0});
    EXPECT_FALSE(deserialize_futures_risk(longer).has_value());
    EXPECT_FALSE(
        deserialize_futures_risk(std::span{bytes.data(), bytes.size() - 4 - 3 * 12}).has_value());
}

TEST_F(Futures, TheRiskReportListsNoMarkForASymbolNobodyMarked) {
    CoreSymbolSpecification other = percent_symbol();
    other.symbol_id = kSymbol + 1;
    ASSERT_NO_FATAL_FAILURE(add_symbol(other));
    ASSERT_NO_FATAL_FAILURE(carol_long(10, 1'100));
    const auto report = core.futures_risk_report();
    ASSERT_TRUE(report.has_value());
    EXPECT_EQ(report->marks.size(), 1U);
    EXPECT_EQ(report->marks.at(kSymbol), 1'000);
    EXPECT_FALSE(report->marks.contains(kSymbol + 1)) << "0 is no mark, and is not listed";
}

TEST_F(Futures, FundingNumbersAndTheNewFieldsSurviveASnapshot) {
    ASSERT_NO_FATAL_FAILURE(carol_long(10, 10'000));
    const StateHash before = core.risk().state_hash();
    ASSERT_EQ(funding(1'000'000, 3), C::SUCCESS);
    EXPECT_NE(core.risk().state_hash(), before) << "the funding number is state";

    BytesWriter out;
    core.risk().write_snapshot(out);
    SymbolSpecificationProvider symbols;
    UserProfileService users;
    RiskEngine restored{symbols, users, futures_config().risk};
    BytesReader in{out.bytes()};
    ASSERT_TRUE(restored.read_snapshot(in));
    EXPECT_TRUE(in.exhausted());
    EXPECT_EQ(restored.state_hash(), core.risk().state_hash());
    EXPECT_EQ(symbols.find(kSymbol)->initial_margin_bps, 1'000);
}

TEST(FuturesSnapshot, ASpecificationWithoutTheFuturesFieldsIsRefused) {
    CoreSymbolSpecification spec = percent_symbol();
    spec.initial_margin_bps = 2'000;
    spec.liquidation_fee_bps = 30;
    spec.expiry_time = 1'234;
    BytesWriter full;
    write_snapshot(full, spec);
    CoreSymbolSpecification restored;
    BytesReader in{full.bytes()};
    ASSERT_TRUE(read_snapshot(in, restored));
    EXPECT_TRUE(in.exhausted());
    EXPECT_EQ(restored, spec);
    const std::vector<std::byte> cut{full.bytes().begin(), full.bytes().end() - 17};
    BytesReader short_read{cut};
    EXPECT_FALSE(read_snapshot(short_read, restored));
}

TEST_F(Futures, AnUncrossOpensPositionsAtTheClearingPriceWithTheIdentityHeld) {
    ASSERT_EQ(deposit(kAlice, 1'000'000), C::SUCCESS);
    ASSERT_EQ(deposit(kBob, 1'000'000), C::SUCCESS);
    ASSERT_EQ(deposit(kCarol, 1'000'000), C::SUCCESS);
    ASSERT_EQ(mark(1'000), C::SUCCESS);
    OrderCommand auction{};
    auction.command = OrderCommandType::SET_SYMBOL_STATUS;
    auction.symbol = kSymbol;
    auction.size = to_code(SymbolStatus::AUCTION);
    ASSERT_EQ(run(auction), C::SUCCESS);

    ASSERT_EQ(place(kBob, OrderAction::ASK, 990, 5), C::SUCCESS);
    ASSERT_EQ(place(kAlice, OrderAction::BID, 1'010, 5), C::SUCCESS);
    ASSERT_EQ(place(kCarol, OrderAction::BID, 1'000, 3), C::SUCCESS);
    EXPECT_TRUE(position(kAlice) == nullptr || position(kAlice)->open_volume == 0)
        << "nothing traded in the auction";

    OrderCommand uncross{};
    uncross.command = OrderCommandType::UNCROSS;
    uncross.symbol = kSymbol;
    uncross.size = to_code(SymbolStatus::TRADING);
    ASSERT_EQ(run(uncross), C::SUCCESS);
    ASSERT_NE(position(kAlice), nullptr);
    EXPECT_EQ(position(kAlice)->direction, PositionDirection::LONG);
    EXPECT_EQ(position(kAlice)->open_volume, 5);
    EXPECT_EQ(position(kAlice)->open_price_sum, 5 * 1'001);
    ASSERT_NE(position(kBob), nullptr);
    EXPECT_EQ(position(kBob)->direction, PositionDirection::SHORT);
    EXPECT_EQ(position(kBob)->open_volume, 5);
    EXPECT_EQ(position(kCarol) == nullptr ? 0 : position(kCarol)->open_volume, 0)
        << "Carol's bid at 1000 rests";
    EXPECT_EQ(core.risk().trade_price(kSymbol), 1'001) << "the clearing price is a book trade";
}

constexpr std::int32_t kFixed = 402;

CoreSymbolSpecification fixed_symbol() {
    return CoreSymbolSpecification{
        .base_scale_k = 1,
        .quote_scale_k = 1,
        .margin_buy = 100,
        .margin_sell = 100,
        .symbol_id = kFixed,
        .base_currency = 11,
        .quote_currency = kUsd,
        .type = SymbolType::FUTURES_CONTRACT,
    };
}

std::vector<std::byte> without_trade_prices(const std::vector<std::byte>& whole,
                                            std::size_t entries) {
    std::vector<std::byte> cut{whole.begin(),
                               whole.end() - static_cast<std::ptrdiff_t>(4 + 12 * entries)};
    cut.resize(cut.size() + 4, std::byte{0});
    return cut;
}

class FuturesValuation : public Futures {
protected:
    void SetUp() override {
        Futures::SetUp();
        add_symbol(fixed_symbol());
        ASSERT_EQ(deposit(kAlice, 2'000), C::SUCCESS);
        ASSERT_EQ(deposit(kBob, 1'000'000), C::SUCCESS);
        ASSERT_EQ(deposit(kCarol, 1'000'000), C::SUCCESS);
    }

    [[nodiscard]] std::int64_t traded() const { return core.risk().trade_price(kFixed); }
    [[nodiscard]] LastPrice valued() const { return core.risk().valuation(kFixed); }

    [[nodiscard]] static LastPrice both(std::int64_t price) {
        return LastPrice{.ask_price = price, .bid_price = price};
    }

    void alice_long_ten() {
        ASSERT_EQ(place(kBob, OrderAction::ASK, 1'000, 10, kFixed), C::SUCCESS);
        ASSERT_EQ(place(kAlice, OrderAction::BID, 1'000, 10, kFixed), C::SUCCESS);
        const SymbolPositionRecord* held = core.users().find(kAlice)->position(kFixed);
        ASSERT_NE(held, nullptr);
        ASSERT_EQ(held->open_volume, 10);
        ASSERT_EQ(traded(), 1'000);
    }

    void trade_one_at(std::int64_t price) {
        ASSERT_EQ(place(kCarol, OrderAction::ASK, price, 1, kFixed), C::SUCCESS);
        ASSERT_EQ(place(kBob, OrderAction::BID, price, 1, kFixed), C::SUCCESS);
        ASSERT_EQ(traded(), price);
    }

    C alice_bids(std::int64_t size) { return place(kAlice, OrderAction::BID, 900, size, kFixed); }
};

TEST_F(FuturesValuation, WithoutAMarkAPositionIsValuedAtTheLastTrade) {
    ASSERT_NO_FATAL_FAILURE(alice_long_ten());
    ASSERT_NO_FATAL_FAILURE(trade_one_at(1'500));
    EXPECT_EQ(valued(), both(1'500));
    EXPECT_EQ(alice_bids(61), C::RISK_NSF);
    EXPECT_EQ(alice_bids(60), C::SUCCESS);
}

TEST_F(FuturesValuation, AnL2RefreshDoesNotMoveTheValuation) {
    ASSERT_NO_FATAL_FAILURE(alice_long_ten());
    ASSERT_EQ(place(kCarol, OrderAction::BID, 3'000, 1, kFixed), C::SUCCESS);
    ASSERT_EQ(place(kBob, OrderAction::ASK, 3'500, 1, kFixed), C::SUCCESS);
    ASSERT_EQ(core.risk().last_prices().get(kFixed),
              (LastPrice{.ask_price = 3'500, .bid_price = 3'000}))
        << "the cache still follows the refreshes, for the balance report";
    EXPECT_EQ(valued(), both(1'000)) << "the last trade";
    EXPECT_EQ(alice_bids(11), C::RISK_NSF);
    EXPECT_EQ(alice_bids(10), C::SUCCESS);
}

TEST_F(FuturesValuation, TheMarkWinsOverTheLastTrade) {
    ASSERT_NO_FATAL_FAILURE(alice_long_ten());
    ASSERT_EQ(mark(1'200, kFixed), C::SUCCESS);
    ASSERT_NO_FATAL_FAILURE(trade_one_at(1'500));
    EXPECT_EQ(valued(), both(1'200)) << "the mark, though the market traded at 1500 since";
    EXPECT_EQ(alice_bids(31), C::RISK_NSF);
    EXPECT_EQ(alice_bids(30), C::SUCCESS);
}

TEST_F(FuturesValuation, AFlatAccountTradesAFreshSymbolAtTheFixedMargins) {
    ASSERT_EQ(traded(), 0);
    ASSERT_EQ(valued(), LastPrice{});
    EXPECT_EQ(place(kAlice, OrderAction::BID, 1'000, 21, kFixed), C::RISK_NSF)
        << "2100 at 100 a lot is more than her 2000";
    ASSERT_EQ(place(kAlice, OrderAction::BID, 1'000, 20, kFixed), C::SUCCESS);
    ASSERT_EQ(place(kBob, OrderAction::ASK, 1'000, 20, kFixed), C::SUCCESS);
    EXPECT_EQ(core.users().find(kAlice)->position(kFixed)->open_volume, 20);
    EXPECT_EQ(traded(), 1'000) << "the first trade gives the price";
    EXPECT_EQ(valued(), both(1'000));
}

TEST_F(FuturesValuation, AnOpenPositionWithNoPriceTakesNothingMoreButMayClose) {
    ASSERT_NO_FATAL_FAILURE(alice_long_ten());
    BytesWriter out;
    core.risk().write_snapshot(out);
    const std::vector<std::byte> bare = without_trade_prices(out.bytes(), 1);
    BytesReader in{bare};
    ASSERT_TRUE(core.risk().read_snapshot(in));
    ASSERT_TRUE(in.exhausted());
    ASSERT_EQ(traded(), 0);
    ASSERT_EQ(valued(), LastPrice{});

    EXPECT_EQ(alice_bids(1), C::RISK_NO_MARK_PRICE) << "her long would grow";
    EXPECT_EQ(place(kBob, OrderAction::ASK, 2'500, 1, kFixed), C::RISK_NO_MARK_PRICE)
        << "his short would grow";
    EXPECT_EQ(place(kAlice, OrderAction::ASK, 2'000, 5, kFixed), C::SUCCESS)
        << "closing needs no price";
    EXPECT_EQ(place(kCarol, OrderAction::BID, 2'000, 5, kFixed), C::SUCCESS);
    EXPECT_EQ(traded(), 2'000);
    EXPECT_EQ(alice_bids(1), C::SUCCESS) << "her five left are valued at 2000 now";
}

TEST_F(FuturesValuation, TheMarkAlsoLetsAnOpenPositionWithNoPriceGrow) {
    ASSERT_NO_FATAL_FAILURE(alice_long_ten());
    BytesWriter out;
    core.risk().write_snapshot(out);
    const std::vector<std::byte> bare = without_trade_prices(out.bytes(), 1);
    BytesReader in{bare};
    ASSERT_TRUE(core.risk().read_snapshot(in));
    ASSERT_EQ(alice_bids(1), C::RISK_NO_MARK_PRICE);
    ASSERT_EQ(mark(1'000, kFixed), C::SUCCESS);
    EXPECT_EQ(alice_bids(1), C::SUCCESS);
    EXPECT_EQ(traded(), 0) << "a mark is not a trade";
}

TEST_F(FuturesValuation, EveryTradeOfTheSymbolMovesThePriceWhoeverTrades) {
    ASSERT_NO_FATAL_FAILURE(alice_long_ten());
    ASSERT_NO_FATAL_FAILURE(trade_one_at(1'300));
    ASSERT_NO_FATAL_FAILURE(trade_one_at(1'100));
    EXPECT_EQ(valued(), both(1'100)) << "the latest, not the highest";
    EXPECT_EQ(core.risk().trade_price(kSymbol), 0) << "another symbol's price is its own";
}

TEST_F(FuturesValuation, AnOrderThatSweepsLevelsLeavesItsLastFillAsThePrice) {
    ASSERT_NO_FATAL_FAILURE(alice_long_ten());
    ASSERT_EQ(place(kCarol, OrderAction::ASK, 1'100, 2, kFixed), C::SUCCESS);
    ASSERT_EQ(place(kCarol, OrderAction::ASK, 1'200, 3, kFixed), C::SUCCESS);
    ASSERT_EQ(place(kBob, OrderAction::BID, 1'200, 5, kFixed), C::SUCCESS);
    ASSERT_EQ(events.size(), 2U);
    ASSERT_EQ(events[0].price, 1'100);
    ASSERT_EQ(events[1].price, 1'200);
    EXPECT_EQ(traded(), 1'200);
    EXPECT_EQ(valued(), both(1'200));
}

TEST_F(FuturesValuation, ACancelOrARejectionLeavesThePrice) {
    ASSERT_NO_FATAL_FAILURE(alice_long_ten());
    ASSERT_EQ(place(kCarol, OrderAction::BID, 900, 1, kFixed), C::SUCCESS);
    OrderCommand cancel{};
    cancel.command = OrderCommandType::CANCEL_ORDER;
    cancel.uid = kCarol;
    cancel.symbol = kFixed;
    cancel.order_id = order_id;
    ASSERT_EQ(run(cancel), C::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    ASSERT_EQ(events[0].event_type, MatcherEventType::REDUCE);
    EXPECT_EQ(traded(), 1'000) << "after a cancel";

    OrderCommand ioc{};
    ioc.command = OrderCommandType::PLACE_ORDER;
    ioc.order_id = ++order_id;
    ioc.uid = kCarol;
    ioc.symbol = kFixed;
    ioc.action = OrderAction::BID;
    ioc.order_type = OrderType::IOC;
    ioc.price = 800;
    ioc.size = 1;
    ASSERT_EQ(run(ioc), C::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    ASSERT_EQ(events[0].event_type, MatcherEventType::REJECT) << "no ask to take";
    EXPECT_EQ(traded(), 1'000) << "after a rejection";
    EXPECT_EQ(valued(), both(1'000));
}

TEST_F(FuturesValuation, TheTradePricesAndTheirHashSurviveASnapshot) {
    {
        BytesWriter out;
        core.risk().write_snapshot(out);
        SymbolSpecificationProvider symbols;
        UserProfileService users;
        RiskEngine older{symbols, users, futures_config().risk};
        const std::vector<std::byte> bare = without_trade_prices(out.bytes(), 0);
        BytesReader in{bare};
        ASSERT_TRUE(older.read_snapshot(in));
        EXPECT_TRUE(in.exhausted());
        EXPECT_EQ(older.state_hash(), core.risk().state_hash()) << "no trade prices, no hash term";
    }

    ASSERT_NO_FATAL_FAILURE(alice_long_ten());
    ASSERT_NO_FATAL_FAILURE(trade_one_at(1'500));
    BytesWriter out;
    core.risk().write_snapshot(out);

    SymbolSpecificationProvider symbols;
    UserProfileService users;
    RiskEngine restored{symbols, users, futures_config().risk};
    BytesReader in{out.bytes()};
    ASSERT_TRUE(restored.read_snapshot(in));
    EXPECT_TRUE(in.exhausted());
    EXPECT_EQ(restored.trade_price(kFixed), 1'500);
    EXPECT_EQ(restored.valuation(kFixed), both(1'500));
    EXPECT_EQ(restored.state_hash(), core.risk().state_hash());

    SymbolSpecificationProvider older_symbols;
    UserProfileService older_users;
    RiskEngine older{older_symbols, older_users, futures_config().risk};
    const std::vector<std::byte> bare = without_trade_prices(out.bytes(), 1);
    BytesReader old_in{bare};
    ASSERT_TRUE(older.read_snapshot(old_in));
    EXPECT_EQ(older.trade_price(kFixed), 0);
    EXPECT_NE(older.state_hash(), core.risk().state_hash()) << "the trade prices are state";
}

TEST_F(FuturesValuation, ATradePriceSectionThatDoesNotReadIsRefused) {
    ASSERT_NO_FATAL_FAILURE(alice_long_ten());
    BytesWriter out;
    core.risk().write_snapshot(out);
    const std::vector<std::byte>& whole = out.bytes();
    const std::size_t section = whole.size() - 16;
    {
        BytesReader tail{std::span<const std::byte>{whole}.subspan(section)};
        ASSERT_EQ(tail.read_i32(), 1);
        ASSERT_EQ(tail.read_i32(), kFixed);
        ASSERT_EQ(tail.read_i64(), 1'000);
    }
    const auto refused = [](const std::vector<std::byte>& bytes) {
        SymbolSpecificationProvider symbols;
        UserProfileService users;
        RiskEngine restored{symbols, users, futures_config().risk};
        BytesReader in{bytes};
        return !restored.read_snapshot(in);
    };
    ASSERT_FALSE(refused(whole));

    const std::vector<std::byte> missing{whole.begin(),
                                         whole.begin() + static_cast<std::ptrdiff_t>(section)};
    EXPECT_TRUE(refused(missing)) << "without the section";

    std::vector<std::byte> negative = whole;
    for (std::size_t i = section; i < section + 4; ++i) {
        negative[i] = std::byte{0xFF};
    }
    EXPECT_TRUE(refused(negative)) << "a count of -1";

    std::vector<std::byte> longer = whole;
    longer[section + 3] = std::byte{2};
    EXPECT_TRUE(refused(longer)) << "two entries counted, one written";

    const std::vector<std::byte> cut{whole.begin(), whole.end() - 1};
    EXPECT_TRUE(refused(cut)) << "the last price cut short";
}

} // namespace
} // namespace oeme::core
