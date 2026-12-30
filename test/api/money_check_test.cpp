// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/api/money_check.hpp"
#include "oeme/core/engine/exchange_core.hpp"

#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <initializer_list>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace oeme::core {
namespace {

using C = CommandResultCode;
using T = OrderCommandType;

constexpr std::int32_t kSpot = 241;
constexpr std::int32_t kFutures = 301;
constexpr std::int32_t kUsd = 15;
constexpr std::int32_t kXbt = 11;

CoreSymbolSpecification spot_symbol() {
    return CoreSymbolSpecification{
        .base_scale_k = 100,
        .quote_scale_k = 10,
        .taker_fee = 2,
        .maker_fee = 1,
        .symbol_id = kSpot,
        .base_currency = kXbt,
        .quote_currency = kUsd,
        .type = SymbolType::CURRENCY_EXCHANGE_PAIR,
    };
}

CoreSymbolSpecification futures_symbol() {
    return CoreSymbolSpecification{
        .base_scale_k = 1,
        .quote_scale_k = 1,
        .taker_fee = 2,
        .maker_fee = 1,
        .margin_buy = 100,
        .margin_sell = 100,
        .symbol_id = kFutures,
        .base_currency = kXbt,
        .quote_currency = kUsd,
        .type = SymbolType::FUTURES_CONTRACT,
    };
}

const CoreSymbolSpecification* spec_of(std::int32_t symbol) {
    static const CoreSymbolSpecification spot = spot_symbol();
    static const CoreSymbolSpecification futures = futures_symbol();
    return symbol == kSpot ? &spot : symbol == kFutures ? &futures : nullptr;
}

MoneyState state(std::initializer_list<std::pair<std::int64_t, std::int64_t>> balances) {
    MoneyState out;
    std::int64_t sum = 0;
    for (const auto& [uid, amount] : balances) {
        SingleUserReport& account = out.accounts[uid];
        account.uid = uid;
        account.found = true;
        account.balances[kUsd] = amount;
        sum += amount;
    }
    out.totals.account_balances[kUsd] = sum;
    out.totals.adjustments[kUsd] = -sum;
    return out;
}

OrderCommand command(T type, std::int64_t uid = 0, C result = C::SUCCESS) {
    OrderCommand cmd{};
    cmd.command = type;
    cmd.uid = uid;
    cmd.result_code = result;
    return cmd;
}

OrderCommand deposit(std::int64_t uid, std::int64_t amount, C result = C::SUCCESS) {
    OrderCommand cmd = command(T::BALANCE_ADJUSTMENT, uid, result);
    cmd.symbol = kUsd;
    cmd.price = amount;
    cmd.order_id = 1;
    cmd.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::ADJUSTMENT));
    return cmd;
}

OrderCommand funds(T type, std::int64_t uid, std::int64_t id, std::int64_t amount) {
    OrderCommand cmd = command(type, uid);
    cmd.symbol = kUsd;
    cmd.order_id = id;
    cmd.price = amount;
    return cmd;
}

void hold_long(MoneyState& into, std::int64_t uid, std::int64_t volume) {
    SymbolPositionRecord position{};
    position.uid = uid;
    position.symbol = kFutures;
    position.currency = kUsd;
    position.direction = PositionDirection::LONG;
    position.open_volume = volume;
    position.open_price_sum = volume * 1'000;
    into.accounts[uid].positions.push_back(position);
    into.totals.open_interest_long[kFutures] += volume;
    into.totals.open_interest_short[kFutures] += volume;
}

bool says(const std::optional<std::string>& broken, const std::string& what) {
    return broken.has_value() && broken->find(what) != std::string::npos;
}

class Money : public ::testing::Test {
protected:
    MatcherEventPool pool{16};
    MoneyCheck money{spec_of, false};

    std::optional<std::string> after(const OrderCommand& cmd, MoneyState next) {
        return money.check(cmd, EventPoolView{pool}, std::move(next));
    }

    EventRef trade(std::int64_t size, std::int64_t price, std::int64_t maker) {
        const EventRef ref = pool.acquire();
        pool[ref] = MatcherTradeEvent{};
        pool[ref].event_type = MatcherEventType::TRADE;
        pool[ref].size = size;
        pool[ref].price = price;
        pool[ref].matched_order_id = 99;
        pool[ref].matched_order_uid = maker;
        pool[ref].next = kNoEvent;
        return ref;
    }
};

TEST_F(Money, ADepositMovesItsAccountByExactlyItsAmount) {
    money.start(state({{1, 100}, {2, 50}}));
    EXPECT_EQ(after(deposit(1, 25), state({{1, 125}, {2, 50}})), std::nullopt);

    const auto broken = after(deposit(1, 25), state({{1, 160}, {2, 50}}));
    EXPECT_TRUE(says(broken, "account 1 currency 15: BALANCE_ADJUSTMENT moved its total by 35, "
                             "which it explains by 25"))
        << broken.value_or("nothing");
}

TEST_F(Money, MoneyMovedFromOneAccountToAnotherIsFoundThoughTheSumsHold) {
    money.start(state({{1, 100}, {2, 100}}));
    const auto broken = after(command(T::TIME_TICK), state({{1, 90}, {2, 110}}));
    EXPECT_TRUE(says(broken, "which nothing in the command explains"))
        << broken.value_or("nothing");
}

TEST_F(Money, ARefusedDepositMovesNothing) {
    money.start(state({{1, 100}}));
    const auto broken =
        after(deposit(1, 25, C::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_SAME),
              state({{1, 125}}));
    EXPECT_TRUE(says(broken, "account 1")) << broken.value_or("nothing");
}

TEST_F(Money, AHoldMovesMoneyToTheHoldAndASettlementOutOfTheVenue) {
    money.start(state({{1, 100}}));
    MoneyState held = state({{1, 70}});
    held.accounts[1].withdrawals = {{.id = 7, .currency = kUsd, .amount = 30}};
    held.totals.withdrawal_holds[kUsd] = 30;
    held.totals.adjustments[kUsd] = -100;
    EXPECT_EQ(after(funds(T::WITHDRAW_HOLD, 1, 7, 30), held), std::nullopt);

    EXPECT_EQ(after(funds(T::WITHDRAW_SETTLE, 1, 7, 30), state({{1, 70}})), std::nullopt)
        << "the account and the adjustments move by the amount, the hold goes";
}

TEST_F(Money, ACancelledHoldComesBackWhole) {
    money.start(state({{1, 100}}));
    MoneyState held = state({{1, 70}});
    held.accounts[1].withdrawals = {{.id = 7, .currency = kUsd, .amount = 30}};
    held.totals.withdrawal_holds[kUsd] = 30;
    held.totals.adjustments[kUsd] = -100;
    ASSERT_EQ(after(funds(T::WITHDRAW_HOLD, 1, 7, 30), held), std::nullopt);

    MoneyState short_back = state({{1, 90}});
    short_back.totals.adjustments[kUsd] = -100;
    short_back.totals.positions_value[kUsd] = 10;
    const auto broken = after(funds(T::WITHDRAW_CANCEL, 1, 7, 30), short_back);
    EXPECT_TRUE(says(broken, "WITHDRAW_CANCEL moved its total by -10, which it explains by 0"))
        << broken.value_or("nothing");
}

TEST_F(Money, AHoldOfAnotherAmountThanItsCommandIsFound) {
    money.start(state({{1, 100}}));
    MoneyState held = state({{1, 60}});
    held.accounts[1].withdrawals = {{.id = 7, .currency = kUsd, .amount = 40}};
    held.totals.withdrawal_holds[kUsd] = 40;
    held.totals.adjustments[kUsd] = -100;
    const auto broken = after(funds(T::WITHDRAW_HOLD, 1, 7, 30), held);
    EXPECT_TRUE(says(broken, "moved the withdrawal holds by 40, not 30"))
        << broken.value_or("nothing");
}

TEST_F(Money, AWithdrawalEndedWithAnotherAmountThanItWasHeldWithIsFound) {
    MoneyState start = state({{1, 100}});
    start.totals.withdrawal_holds[kUsd] = 10;
    start.totals.adjustments[kUsd] = -110;
    money.start(start);
    MoneyState held = state({{1, 70}});
    held.accounts[1].withdrawals = {{.id = 7, .currency = kUsd, .amount = 30}};
    held.totals.withdrawal_holds[kUsd] = 40;
    held.totals.adjustments[kUsd] = -110;
    ASSERT_EQ(after(funds(T::WITHDRAW_HOLD, 1, 7, 30), held), std::nullopt);

    MoneyState settled = state({{1, 60}});
    settled.totals.account_balances[kUsd] = 70;
    settled.totals.adjustments[kUsd] = -70;
    const auto broken = after(funds(T::WITHDRAW_SETTLE, 1, 7, 40), settled);
    EXPECT_TRUE(says(broken, "withdrawal 7 ended with another amount or currency"))
        << broken.value_or("nothing");
}

MoneyState with_unfollowed_hold() {
    MoneyState out = state({{1, 100}});
    out.totals.withdrawal_holds[kUsd] = 30;
    out.totals.adjustments[kUsd] = -130;
    return out;
}

TEST_F(Money, AHoldNoCommandMadeIsFound) {
    money.start(with_unfollowed_hold());
    MoneyState next = with_unfollowed_hold();
    next.accounts[1].balances[kUsd] = 70;
    next.accounts[1].withdrawals = {{.id = 5, .currency = kUsd, .amount = 30}};
    const auto broken = after(command(T::TIME_TICK), next);
    EXPECT_TRUE(says(broken, "account 1: its withdrawal holds are not the ones the commands made"))
        << broken.value_or("nothing");
}

TEST_F(Money, ASettlementOfAHoldNoCommandMadeIsFound) {
    money.start(with_unfollowed_hold());
    MoneyState next = state({{1, 70}});
    next.totals.account_balances[kUsd] = 100;
    next.totals.adjustments[kUsd] = -100;
    const auto broken = after(funds(T::WITHDRAW_SETTLE, 1, 5, 30), next);
    EXPECT_TRUE(says(broken, "ended withdrawal 5, which no command held"))
        << broken.value_or("nothing");
}

TEST_F(Money, AHoldIsPositiveAndItsIdItsOwn) {
    MoneyState negative = state({{1, 100}});
    negative.accounts[1].withdrawals = {{.id = 1, .currency = kUsd, .amount = -5}};
    EXPECT_TRUE(says(money.check_state(negative), "a withdrawal hold is not positive"));

    MoneyState twice = state({{1, 100}});
    twice.accounts[1].withdrawals = {{.id = 1, .currency = kUsd, .amount = 5},
                                     {.id = 1, .currency = kUsd, .amount = 5}};
    twice.totals.withdrawal_holds[kUsd] = 10;
    twice.totals.adjustments[kUsd] = -110;
    EXPECT_TRUE(says(money.check_state(twice), "two withdrawal holds share an id"));
}

TEST_F(Money, TheHoldsSumToTheTotalsWhenEveryAccountIsFollowed) {
    MoneyState s = state({{1, 70}});
    s.accounts[1].withdrawals = {{.id = 1, .currency = kUsd, .amount = 30}};
    s.totals.withdrawal_holds[kUsd] = 40;
    s.totals.adjustments[kUsd] = -110;
    const MoneyCheck every{spec_of, true};
    EXPECT_TRUE(says(every.check_state(s), "the accounts' withdrawal holds sum to 30, the totals "
                                           "count 40"));
    EXPECT_EQ(money.check_state(s), std::nullopt) << "another account may hold the other 10";

    s.totals.withdrawal_holds[kUsd] = 20;
    s.totals.adjustments[kUsd] = -90;
    EXPECT_TRUE(says(money.check_state(s), "sum to 30, the totals count 20"))
        << "more than the totals is wrong either way";
}

TEST_F(Money, TheOrdersHoldNoMoreThanTheBooksCount) {
    MoneyState s = state({{1, 100}});
    Order ask{};
    ask.order_id = 1;
    ask.uid = 1;
    ask.action = OrderAction::ASK;
    ask.price = 50;
    ask.size = 5;
    s.accounts[1].orders[kSpot] = {ask};
    s.totals.orders_balances[kXbt] = 400;
    s.totals.adjustments[kXbt] = -400;
    EXPECT_TRUE(says(money.check_state(s), "currency 11: the accounts' order holds sum to 500"));

    s.totals.orders_balances[kXbt] = 500;
    s.totals.adjustments[kXbt] = -500;
    EXPECT_EQ(money.check_state(s), std::nullopt);

    // A bid holds its reserve price and the taker fee a lot: 2 x (60 x 10 + 2).
    Order bid = ask;
    bid.order_id = 2;
    bid.action = OrderAction::BID;
    bid.size = 2;
    bid.reserve_bid_price = 60;
    s.accounts[1].orders[kSpot].push_back(bid);
    s.totals.orders_balances[kUsd] = 1'204;
    s.totals.adjustments[kUsd] = -1'304;
    EXPECT_EQ(MoneyCheck(spec_of, true).check_state(s), std::nullopt);
}

TEST_F(Money, ASpotTradeMovesTheBaseExactlyAndTheQuoteByThePriceAndFees) {
    const auto two_currencies = [](std::int64_t usd1, std::int64_t xbt1, std::int64_t usd2,
                                   std::int64_t xbt2, std::int64_t fees) {
        MoneyState s = state({{1, usd1}, {2, usd2}});
        s.accounts[1].balances[kXbt] = xbt1;
        s.accounts[2].balances[kXbt] = xbt2;
        s.totals.account_balances[kXbt] = xbt1 + xbt2;
        s.totals.adjustments[kXbt] = -1'000;
        s.totals.fees[kUsd] = fees;
        s.totals.adjustments[kUsd] = -10'000;
        return s;
    };
    money.start(two_currencies(10'000, 0, 0, 1'000, 0));
    OrderCommand bid = command(T::PLACE_ORDER, 1);
    bid.symbol = kSpot;
    bid.action = OrderAction::BID;
    // 2 lots at 200: 4,000 and a taker fee of 4 from the buyer, the maker's fee of 2 off 4,000.
    bid.matcher_event = trade(2, 200, 2);
    EXPECT_EQ(after(bid, two_currencies(5'996, 200, 3'998, 800, 6)), std::nullopt);

    bid.matcher_event = trade(2, 200, 2);
    const auto broken = after(bid, two_currencies(1'992, 401, 7'996, 599, 12));
    EXPECT_TRUE(says(broken, "account 1 currency 11: PLACE_ORDER moved its total by 201, which "
                             "it explains by 200"))
        << broken.value_or("nothing");
}

TEST_F(Money, AnUncrossFillMovesTheBaseOfTheOrderItsMarkerNames) {
    const auto two_currencies = [](std::int64_t usd1, std::int64_t xbt1, std::int64_t usd2,
                                   std::int64_t xbt2, std::int64_t fees) {
        MoneyState s = state({{1, usd1}, {2, usd2}});
        s.accounts[1].balances[kXbt] = xbt1;
        s.accounts[2].balances[kXbt] = xbt2;
        s.totals.account_balances[kXbt] = xbt1 + xbt2;
        s.totals.adjustments[kXbt] = -1'000;
        s.totals.fees[kUsd] = fees;
        s.totals.adjustments[kUsd] = -10'000;
        return s;
    };
    const auto fill = [this] {
        const EventRef marker = pool.acquire();
        pool[marker] = MatcherTradeEvent{};
        pool[marker].event_type = MatcherEventType::UNCROSS_BID;
        pool[marker].matched_order_id = 7;
        pool[marker].matched_order_uid = 1;
        pool[marker].size = 2;
        pool[marker].price = 200;
        pool[marker].next = trade(2, 200, 2);
        return marker;
    };
    money.start(two_currencies(10'000, 0, 0, 1'000, 0));
    OrderCommand uncross = command(T::UNCROSS, 2);
    uncross.symbol = kSpot;
    uncross.size = to_code(SymbolStatus::TRADING);
    uncross.matcher_event = fill();
    EXPECT_EQ(after(uncross, two_currencies(5'996, 200, 3'998, 800, 6)), std::nullopt);

    uncross.matcher_event = fill();
    const auto broken = after(uncross, two_currencies(1'992, 0, 7'996, 1'000, 12));
    EXPECT_TRUE(says(broken, "account 1 currency 11: UNCROSS moved its total by -200"))
        << broken.value_or("nothing");
}

TEST_F(Money, FeesMoveOnlyWithATrade) {
    money.start(state({{1, 100}}));
    MoneyState next = state({{1, 100}});
    next.totals.fees[kUsd] = 5;
    next.totals.positions_value[kUsd] = -5;
    const auto broken = after(command(T::TIME_TICK), next);
    EXPECT_TRUE(says(broken, "currency 15: TIME_TICK moved the fees by 5, not 0"))
        << broken.value_or("nothing");
}

TEST_F(Money, TheLedgersMoveOnlyWithTheirCommands) {
    money.start(state({{1, 100}}));
    MoneyState next = state({{1, 100}});
    next.totals.insurance[kUsd] = 5;
    next.totals.positions_value[kUsd] = -5;
    EXPECT_TRUE(says(after(command(T::TIME_TICK), next), "moved the insurance fund by 5, not 0"));

    money.start(state({{1, 100}}));
    OrderCommand funding = command(T::FUNDING);
    funding.symbol = kFutures;
    funding.price = 1'000;
    EXPECT_EQ(after(funding, next), std::nullopt) << "a funding's remainder is the fund's";

    money.start(state({{1, 100}}));
    MoneyState suspended = state({{1, 100}});
    suspended.totals.suspends[kUsd] = 5;
    suspended.totals.positions_value[kUsd] = -5;
    EXPECT_TRUE(says(after(command(T::TIME_TICK), suspended), "moved the suspends by 5, not 0"));
}

TEST_F(Money, FundingPaysOnlyTheWayTheRateSays) {
    MoneyState before = state({{1, 100}});
    hold_long(before, 1, 2);
    money.start(before);
    OrderCommand funding = command(T::FUNDING);
    funding.symbol = kFutures;
    funding.price = 1'000;

    MoneyState received = before;
    received.accounts[1].balances[kUsd] = 110;
    received.totals.account_balances[kUsd] = 110;
    received.totals.insurance[kUsd] = -10;
    const auto broken = after(funding, received);
    EXPECT_TRUE(says(broken, "funding moved its total by 10, against the direction of the rate"))
        << broken.value_or("nothing");

    money.start(before);
    MoneyState paid = before;
    paid.accounts[1].balances[kUsd] = 90;
    paid.totals.account_balances[kUsd] = 90;
    paid.totals.insurance[kUsd] = 10;
    EXPECT_EQ(after(funding, paid), std::nullopt);
}

TEST_F(Money, AnAccountASettlementClosedIsLeftNoLowerThanZero) {
    MoneyState before = state({{1, 100}});
    hold_long(before, 1, 2);
    money.start(before);
    OrderCommand settle = command(T::SETTLE_SYMBOL);
    settle.symbol = kFutures;
    settle.price = 900;

    MoneyState short_of = state({{1, -5}});
    short_of.totals.adjustments[kUsd] = -100;
    short_of.totals.insurance[kUsd] = 105;
    const auto broken = after(settle, short_of);
    EXPECT_TRUE(says(broken, "SETTLE_SYMBOL left its balance at -5, which the insurance fund "
                             "should have made whole"))
        << broken.value_or("nothing");

    money.start(before);
    MoneyState whole = state({{1, 0}});
    whole.totals.adjustments[kUsd] = -100;
    whole.totals.insurance[kUsd] = 100;
    EXPECT_EQ(after(settle, whole), std::nullopt);
}

TEST_F(Money, AnAccountThatNeverHeldAPositionIsNeverBelowZero) {
    EXPECT_TRUE(
        says(money.check_state(state({{1, -5}, {2, 5}})), "account 1 never held a position"));
    MoneyState with_position = state({{1, -5}, {2, 5}});
    hold_long(with_position, 1, 1);
    EXPECT_EQ(money.check_state(with_position), std::nullopt) << "a loss may take it there";
}

TEST_F(Money, TheTotalsAloneHoldTheIdentityAndTheOpenInterest) {
    EXPECT_EQ(MoneyCheck::check_totals(state({{1, 100}}).totals), std::nullopt);

    MoneyState broken = state({{1, 100}});
    broken.totals.fees[kUsd] = 1;
    EXPECT_TRUE(
        says(MoneyCheck::check_totals(broken.totals), "the balance identity does not hold"));

    MoneyState interest = state({{1, 100}});
    interest.totals.open_interest_long[kFutures] = 3;
    interest.totals.open_interest_short[kFutures] = 2;
    EXPECT_TRUE(says(MoneyCheck::check_totals(interest.totals), "open interest differ"));

    MoneyState negative = state({{1, 100}});
    negative.totals.withdrawal_holds[kUsd] = -5;
    negative.totals.positions_value[kUsd] = 5;
    EXPECT_TRUE(
        says(MoneyCheck::check_totals(negative.totals), "the withdrawal holds are negative"));
}

TEST_F(Money, AResetStartsAgainFromTheStateAfterIt) {
    money.start(state({{1, 100}}));
    EXPECT_EQ(after(command(T::RESET), state({{1, 0}})), std::nullopt);
    EXPECT_EQ(after(deposit(1, 5), state({{1, 5}})), std::nullopt) << "measured from the reset";
}

class MoneyOnACore : public ::testing::Test {
protected:
    ExchangeCore core{ExchangeCoreConfig{}};
    MoneyCheck money{[this](std::int32_t symbol) { return core.symbols().find(symbol); }, true};
    static constexpr std::array<std::int64_t, 2> kUids{1, 2};
    std::int64_t transaction = 0;

    void SetUp() override {
        ASSERT_EQ(core.add_symbol(spot_symbol()), C::SUCCESS);
        std::optional<MoneyState> first = money_state(core, kUids);
        ASSERT_TRUE(first.has_value());
        money.start(std::move(*first));
    }

    C run(OrderCommand cmd) {
        core.process_service(cmd);
        std::optional<MoneyState> next = money_state(core, kUids);
        EXPECT_TRUE(next.has_value());
        if (next.has_value()) {
            const std::optional<std::string> broken =
                money.check(cmd, EventPoolView{core.event_pool()}, std::move(*next));
            EXPECT_EQ(broken, std::nullopt) << name(cmd.command);
        }
        core.event_pool().release_chain(cmd.matcher_event);
        return cmd.result_code;
    }

    C add_user(std::int64_t uid) { return run(command(T::ADD_USER, uid, C::NEW)); }

    C adjust(std::int64_t uid, std::int32_t currency, std::int64_t amount) {
        OrderCommand cmd = command(T::BALANCE_ADJUSTMENT, uid, C::NEW);
        cmd.symbol = currency;
        cmd.price = amount;
        cmd.order_id = ++transaction;
        cmd.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::ADJUSTMENT));
        return run(cmd);
    }

    C place(std::int64_t id,
            std::int64_t uid,
            OrderAction action,
            std::int64_t price,
            std::int64_t size,
            std::int64_t reserve = 0) {
        OrderCommand cmd = command(T::PLACE_ORDER, uid, C::NEW);
        cmd.symbol = kSpot;
        cmd.order_id = id;
        cmd.action = action;
        cmd.order_type = OrderType::GTC;
        cmd.price = price;
        cmd.size = size;
        cmd.reserve_bid_price = reserve;
        return run(cmd);
    }

    C withdraw(T type,
               std::int64_t uid,
               std::int64_t id,
               std::int64_t amount = 0,
               std::int32_t currency = kUsd) {
        OrderCommand cmd = funds(type, uid, id, amount);
        cmd.symbol = currency;
        cmd.result_code = C::NEW;
        return run(cmd);
    }
};

TEST_F(MoneyOnACore, DepositsTradesFeesAndWithdrawalsAllKeepTheMoneyWhereItBelongs) {
    ASSERT_EQ(add_user(1), C::SUCCESS);
    ASSERT_EQ(add_user(2), C::SUCCESS);
    ASSERT_EQ(adjust(1, kUsd, 1'000'000), C::SUCCESS);
    ASSERT_EQ(adjust(2, kXbt, 1'000'000), C::SUCCESS);

    ASSERT_EQ(place(1, 2, OrderAction::ASK, 100, 10), C::SUCCESS);
    ASSERT_EQ(place(2, 1, OrderAction::BID, 110, 4, 120), C::SUCCESS) << "takes 4 at 100";
    ASSERT_EQ(place(3, 1, OrderAction::BID, 90, 5, 95), C::SUCCESS) << "rests";

    ASSERT_EQ(withdraw(T::WITHDRAW_HOLD, 1, 1, 300'000), C::SUCCESS);
    ASSERT_EQ(withdraw(T::WITHDRAW_HOLD, 1, 2, 10'000'000),
              C::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_NSF);
    ASSERT_EQ(withdraw(T::WITHDRAW_HOLD, 1, 2, 100), C::SUCCESS);
    ASSERT_EQ(withdraw(T::WITHDRAW_CANCEL, 1, 1), C::SUCCESS);
    ASSERT_EQ(withdraw(T::WITHDRAW_SETTLE, 1, 2), C::SUCCESS);
    ASSERT_EQ(withdraw(T::WITHDRAW_SETTLE, 1, 2),
              C::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_SAME);
    ASSERT_EQ(withdraw(T::WITHDRAW_SETTLE, 2, 9), C::USER_MGMT_UNKNOWN_WITHDRAWAL);
    ASSERT_EQ(withdraw(T::WITHDRAW_HOLD, 2, 1, 500, kXbt), C::SUCCESS) << "the seller's base";

    ASSERT_EQ(place(4, 2, OrderAction::ASK, 90, 2), C::SUCCESS) << "fills the resting bid";
    ASSERT_EQ(adjust(1, kUsd, -1'000), C::SUCCESS) << "a withdrawal by adjustment";
}

TEST_F(MoneyOnACore, AnAuctionAHaltTheirUncrossesAndTheEndOfDayKeepTheMoneyWhereItBelongs) {
    ASSERT_EQ(add_user(1), C::SUCCESS);
    ASSERT_EQ(add_user(2), C::SUCCESS);
    ASSERT_EQ(adjust(1, kUsd, 1'000'000), C::SUCCESS);
    ASSERT_EQ(adjust(2, kXbt, 1'000'000), C::SUCCESS);
    const auto put = [this](std::int64_t id, std::int64_t uid, OrderAction action,
                            std::int64_t price, std::int64_t size, std::uint8_t flags) {
        OrderCommand cmd = command(T::PLACE_ORDER, uid, C::NEW);
        cmd.symbol = kSpot;
        cmd.order_id = id;
        cmd.action = action;
        cmd.order_type = OrderType::GTC;
        cmd.price = price;
        cmd.size = size;
        cmd.reserve_bid_price = action == OrderAction::BID ? price + 10 : 0;
        cmd.timestamp = id;
        cmd.order_flags = flags;
        return run(cmd);
    };
    const auto uncross = [this] {
        OrderCommand cmd = command(T::UNCROSS, 2, C::NEW);
        cmd.symbol = kSpot;
        cmd.size = to_code(SymbolStatus::TRADING);
        return run(cmd);
    };

    OrderCommand auction = command(T::SET_SYMBOL_STATUS, 0, C::NEW);
    auction.symbol = kSpot;
    auction.size = to_code(SymbolStatus::AUCTION);
    ASSERT_EQ(run(auction), C::SUCCESS);
    ASSERT_EQ(put(1, 2, OrderAction::ASK, 100, 4, 0), C::SUCCESS);
    ASSERT_EQ(put(2, 1, OrderAction::BID, 100, 4, 0), C::SUCCESS) << "rests, crossed";
    ASSERT_EQ(uncross(), C::SUCCESS) << "account 1's bid takes, under account 2's command";
    EXPECT_EQ(core.users().find(1)->balance(kXbt), 4 * 100);

    OrderCommand halt = command(T::SET_VOLATILITY_HALT, 0, C::NEW);
    halt.symbol = kSpot;
    halt.price = 100;
    halt.size = 50;
    ASSERT_EQ(run(halt), C::SUCCESS);
    ASSERT_EQ(put(3, 2, OrderAction::ASK, 100, 1, 0), C::SUCCESS);
    ASSERT_EQ(put(4, 2, OrderAction::ASK, 120, 1, 0), C::SUCCESS);
    ASSERT_EQ(put(5, 1, OrderAction::BID, 130, 2, 0), C::SUCCESS) << "one trade, then the halt";
    ASSERT_EQ(uncross(), C::SUCCESS) << "the halt left the symbol in an auction";
    EXPECT_EQ(core.users().find(1)->balance(kXbt), 6 * 100);

    ASSERT_EQ(put(6, 1, OrderAction::BID, 50, 2, order_flags::kDay), C::SUCCESS);
    OrderCommand day = command(T::END_OF_DAY, 0, C::NEW);
    day.symbol = kSpot;
    ASSERT_EQ(run(day), C::SUCCESS);
    EXPECT_EQ(core.matching().book(kSpot)->order_count(), 0U) << "the DAY bid is gone";
}

void set_balance(MoneyState& into, std::int64_t uid, std::int64_t amount) {
    std::int64_t& balance = into.accounts[uid].balances[kUsd];
    into.totals.account_balances[kUsd] += amount - balance;
    balance = amount;
}

TEST_F(Money, ADeleverageMovesOnlyTheAccountsItNames) {
    MoneyState before = state({{1, 100}, {2, 100}, {3, 100}});
    hold_long(before, 1, 2);
    hold_long(before, 3, 1);
    money.start(before);
    OrderCommand deleverage = command(T::DELEVERAGE, 1);
    deleverage.symbol = kFutures;
    deleverage.order_id = 2;

    MoneyState named = before;
    set_balance(named, 1, 80);
    set_balance(named, 2, 120);
    EXPECT_EQ(after(deleverage, named), std::nullopt);

    money.start(before);
    MoneyState other = before;
    set_balance(other, 1, 80);
    set_balance(other, 3, 120);
    const auto broken = after(deleverage, other);
    EXPECT_TRUE(says(broken, "account 3 currency 15: DELEVERAGE moved its total by 20, which "
                             "nothing in the command explains"))
        << broken.value_or("nothing");
}

TEST_F(Money, ALiquidationMovesOnlyItsAccount) {
    MoneyState before = state({{1, 100}, {2, 100}});
    hold_long(before, 1, 2);
    hold_long(before, 2, 1);
    money.start(before);
    OrderCommand liquidate = command(T::LIQUIDATE, 1);
    liquidate.symbol = kFutures;

    MoneyState own = before;
    set_balance(own, 1, 90);
    own.totals.insurance[kUsd] = 10;
    EXPECT_EQ(after(liquidate, own), std::nullopt);

    money.start(before);
    MoneyState other = before;
    set_balance(other, 2, 90);
    other.totals.insurance[kUsd] = 10;
    const auto broken = after(liquidate, other);
    EXPECT_TRUE(says(broken, "account 2 currency 15: LIQUIDATE moved its total by -10, which "
                             "nothing in the command explains"))
        << broken.value_or("nothing");
}

} // namespace
} // namespace oeme::core
