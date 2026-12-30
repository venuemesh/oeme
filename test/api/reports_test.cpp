// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/engine/exchange_core.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <limits>
#include <tuple>
#include <vector>

namespace oeme::core {
namespace {

using C = CommandResultCode;

constexpr std::int32_t kSpot = 241;
constexpr std::int32_t kFutures = 301;
constexpr std::int32_t kUsd = 15;
constexpr std::int32_t kXbt = 11;
constexpr std::int64_t kAlice = 1;
constexpr std::int64_t kBob = 2;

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
    CoreSymbolSpecification spec = spot_symbol();
    spec.symbol_id = kFutures;
    spec.type = SymbolType::FUTURES_CONTRACT;
    spec.quote_scale_k = 1;
    spec.margin_buy = 100;
    spec.margin_sell = 100;
    return spec;
}

class Reports : public ::testing::Test {
protected:
    ExchangeCore core{[] {
        ExchangeCoreConfig config;
        config.risk.margin_trading_enabled = true;
        config.matching.send_l2_for_every_command = true;
        return config;
    }()};
    std::int64_t transaction_id = 0;

    void SetUp() override {
        ASSERT_EQ(core.add_symbol(spot_symbol()), C::SUCCESS);
        ASSERT_EQ(core.add_symbol(futures_symbol()), C::SUCCESS);
        ASSERT_EQ(add_user(kAlice), C::SUCCESS);
        ASSERT_EQ(add_user(kBob), C::SUCCESS);
        ASSERT_EQ(deposit(kAlice, kUsd, 1'000'000), C::SUCCESS);
        ASSERT_EQ(deposit(kBob, kXbt, 1'000'000), C::SUCCESS);
        ASSERT_EQ(deposit(kBob, kUsd, 1'000'000), C::SUCCESS);
    }

    C run(OrderCommand& cmd) {
        core.process_service(cmd);
        return cmd.result_code;
    }

    C add_user(std::int64_t uid) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::ADD_USER;
        cmd.uid = uid;
        return run(cmd);
    }

    C deposit(std::int64_t uid, std::int32_t currency, std::int64_t amount) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::BALANCE_ADJUSTMENT;
        cmd.uid = uid;
        cmd.symbol = currency;
        cmd.price = amount;
        cmd.order_id = ++transaction_id;
        cmd.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::ADJUSTMENT));
        return run(cmd);
    }

    C place(std::int32_t symbol,
            std::int64_t id,
            std::int64_t uid,
            OrderAction action,
            std::int64_t price,
            std::int64_t size,
            std::int64_t reserve = 0) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.order_id = id;
        cmd.uid = uid;
        cmd.symbol = symbol;
        cmd.action = action;
        cmd.order_type = OrderType::GTC;
        cmd.price = price;
        cmd.size = size;
        cmd.reserve_bid_price = reserve;
        return run(cmd);
    }
};

TEST_F(Reports, TotalBalanceReproducesTheIdentityOnAQuietCore) {
    const auto report = core.total_balance_report();
    ASSERT_TRUE(report.has_value());
    EXPECT_TRUE(report->identity_holds());

    EXPECT_EQ(report->account_balances.at(kUsd), 2'000'000);
    EXPECT_EQ(report->adjustments.at(kUsd), -2'000'000);
    EXPECT_EQ(report->imbalance(kUsd), 0);
}

TEST_F(Reports, TotalBalanceCountsRestingOrdersAsHeldFunds) {
    ASSERT_EQ(place(kSpot, 1, kBob, OrderAction::ASK, 100, 5), C::SUCCESS);
    ASSERT_EQ(place(kSpot, 2, kAlice, OrderAction::BID, 90, 4, 110), C::SUCCESS);

    const auto report = core.total_balance_report();
    ASSERT_TRUE(report.has_value());

    EXPECT_EQ(report->orders_balances.at(kXbt), 500);
    // The bid holds quote at its reserve price plus the taker fee: 4 * (110 * 10 + 2).
    EXPECT_EQ(report->orders_balances.at(kUsd), 4'408);

    EXPECT_TRUE(report->identity_holds()) << "held funds are part of the identity, not outside it";
}

TEST_F(Reports, TotalBalanceStillClosesAfterTradingAndFees) {
    ASSERT_EQ(place(kSpot, 1, kBob, OrderAction::ASK, 100, 5), C::SUCCESS);
    ASSERT_EQ(place(kSpot, 2, kAlice, OrderAction::BID, 100, 5, 110), C::SUCCESS);

    const auto report = core.total_balance_report();
    ASSERT_TRUE(report.has_value());

    EXPECT_EQ(report->fees.at(kUsd), 5 * 2 + 5 * 1) << "one taker and one maker fee per lot";
    EXPECT_TRUE(report->identity_holds())
        << "the fees the exchange kept are counted, so nothing went missing";
}

TEST_F(Reports, TotalBalanceClosesWithOpenPositions) {
    ASSERT_EQ(place(kFutures, 1, kBob, OrderAction::ASK, 1'000, 3), C::SUCCESS);
    ASSERT_EQ(place(kFutures, 2, kAlice, OrderAction::BID, 1'000, 3), C::SUCCESS);

    const auto report = core.total_balance_report();
    ASSERT_TRUE(report.has_value());

    EXPECT_TRUE(report->identity_holds()) << "positions carry value the identity must see";
    EXPECT_EQ(report->open_interest_long.at(kFutures), 3);
    EXPECT_EQ(report->open_interest_short.at(kFutures), 3);
    EXPECT_TRUE(report->open_interest_balances())
        << "every long is somebody's short once all shards are merged";
}

TEST_F(Reports, TotalBalanceIgnoresMarginOrdersInTheHeldFunds) {
    ASSERT_EQ(place(kFutures, 1, kBob, OrderAction::ASK, 1'000, 3), C::SUCCESS);

    const auto report = core.total_balance_report();
    ASSERT_TRUE(report.has_value());
    EXPECT_TRUE(report->orders_balances.empty());
    EXPECT_TRUE(report->identity_holds());
}

TEST_F(Reports, TotalBalanceCountsPendingStopsAsHeldFunds) {
    for (const auto& [id, action, reserve] :
         {std::tuple{1, OrderAction::ASK, 0}, std::tuple{2, OrderAction::BID, 110}}) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.order_id = id;
        cmd.uid = action == OrderAction::ASK ? kBob : kAlice;
        cmd.symbol = kSpot;
        cmd.action = action;
        cmd.order_type = OrderType::STOP_LIMIT;
        cmd.price = action == OrderAction::ASK ? 100 : 105;
        cmd.size = action == OrderAction::ASK ? 5 : 4;
        cmd.reserve_bid_price = reserve;
        cmd.stop_price = action == OrderAction::ASK ? 90 : 120;
        ASSERT_EQ(run(cmd), C::SUCCESS);
    }

    const auto report = core.total_balance_report();
    ASSERT_TRUE(report.has_value());
    EXPECT_EQ(report->orders_balances.at(kXbt), 5 * 100);
    EXPECT_EQ(report->orders_balances.at(kUsd), 4 * (110 * 10 + 2)) << "at the reserve price";
    EXPECT_TRUE(report->identity_holds());

    const auto alice = core.single_user_report(kAlice);
    ASSERT_TRUE(alice.has_value());
    ASSERT_EQ(alice->orders.at(kSpot).size(), 1U) << "a pending stop is a working order";
    EXPECT_EQ(alice->orders.at(kSpot)[0].order_id, 2);
    EXPECT_EQ(alice->orders.at(kSpot)[0].remaining(), 4);
    EXPECT_EQ(alice->orders.at(kSpot)[0].reserve_bid_price, 110);
}

TEST_F(Reports, SingleUserReportGathersBothEngines) {
    ASSERT_EQ(place(kSpot, 1, kAlice, OrderAction::BID, 90, 4, 110), C::SUCCESS);
    ASSERT_EQ(place(kFutures, 2, kBob, OrderAction::ASK, 1'000, 3), C::SUCCESS);
    ASSERT_EQ(place(kFutures, 3, kAlice, OrderAction::BID, 1'000, 3), C::SUCCESS);

    const auto report = core.single_user_report(kAlice);
    ASSERT_TRUE(report.has_value());

    EXPECT_TRUE(report->found) << "the risk engine knows the profile exists";
    EXPECT_EQ(report->uid, kAlice);
    EXPECT_EQ(report->status, UserStatus::ACTIVE);

    EXPECT_EQ(report->balances.at(kUsd), core.users().find(kAlice)->balance(kUsd));
    ASSERT_EQ(report->positions.size(), 1U);
    EXPECT_EQ(report->positions[0].symbol, kFutures);
    EXPECT_EQ(report->positions[0].open_volume, 3);
    EXPECT_EQ(report->positions[0].direction, PositionDirection::LONG);

    ASSERT_EQ(report->orders.size(), 1U);
    ASSERT_EQ(report->orders.at(kSpot).size(), 1U);
    EXPECT_EQ(report->orders.at(kSpot)[0].order_id, 1);
    EXPECT_EQ(report->orders.at(kSpot)[0].remaining(), 4);
}

TEST_F(Reports, SingleUserReportOfAnUnknownUserIsNotFound) {
    const auto report = core.single_user_report(9'999);
    ASSERT_TRUE(report.has_value()) << "the query itself succeeds";
    EXPECT_FALSE(report->found);
    EXPECT_TRUE(report->balances.empty());
    EXPECT_TRUE(report->orders.empty());
}

TEST_F(Reports, SingleUserReportSeesASuspendedProfile) {
    ASSERT_EQ(deposit(kAlice, kUsd, -1'000'000), C::SUCCESS);

    OrderCommand suspend{};
    suspend.command = OrderCommandType::SUSPEND_USER;
    suspend.uid = kAlice;
    ASSERT_EQ(run(suspend), C::SUCCESS);

    const auto suspended = core.single_user_report(kAlice);
    ASSERT_TRUE(suspended.has_value());
    EXPECT_TRUE(suspended->found) << "suspension marks the profile, it keeps it";
    EXPECT_EQ(suspended->status, UserStatus::SUSPENDED);

    OrderCommand resume{};
    resume.command = OrderCommandType::RESUME_USER;
    resume.uid = kAlice;
    ASSERT_EQ(run(resume), C::SUCCESS);

    const auto back = core.single_user_report(kAlice);
    ASSERT_TRUE(back.has_value());
    EXPECT_TRUE(back->found);
    EXPECT_EQ(back->status, UserStatus::ACTIVE);
}

TEST_F(Reports, SingleUserReportMatchesTheStateAfterATrade) {
    ASSERT_EQ(place(kSpot, 1, kBob, OrderAction::ASK, 100, 5), C::SUCCESS);
    ASSERT_EQ(place(kSpot, 2, kAlice, OrderAction::BID, 100, 3, 110), C::SUCCESS);

    const auto report = core.single_user_report(kBob);
    ASSERT_TRUE(report.has_value());
    ASSERT_TRUE(report->found);

    ASSERT_EQ(report->orders.at(kSpot).size(), 1U);
    EXPECT_EQ(report->orders.at(kSpot)[0].filled, 3);
    EXPECT_EQ(report->orders.at(kSpot)[0].remaining(), 2);

    for (const auto& [currency, amount] : report->balances) {
        EXPECT_EQ(amount, core.users().find(kBob)->balance(currency)) << "currency " << currency;
    }
}

TEST_F(Reports, StateHashCoversBothEngines) {
    const auto report = core.state_hash_report();
    ASSERT_TRUE(report.has_value());

    EXPECT_GE(report->hashes.size(), 4U) << "three risk submodules and the matching engine";
    EXPECT_TRUE(report->hashes.contains({0, 0})) << "risk shard 0 answered";
    EXPECT_TRUE(report->hashes.contains({kMatchingSectionBase, 0})) << "matching shard 0 answered";
}

TEST_F(Reports, StateHashChangesWithTheStateAndReturnsWithIt) {
    const auto cancel_order = [this](std::int64_t id) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::CANCEL_ORDER;
        cmd.order_id = id;
        cmd.uid = kAlice;
        cmd.symbol = kSpot;
        return run(cmd);
    };

    ASSERT_EQ(place(kSpot, 100, kAlice, OrderAction::BID, 90, 1, 110), C::SUCCESS);
    ASSERT_EQ(cancel_order(100), C::SUCCESS);

    const StateHash before = core.state_hash_report()->combined();

    ASSERT_EQ(place(kSpot, 1, kAlice, OrderAction::BID, 90, 4, 110), C::SUCCESS);
    EXPECT_NE(core.state_hash_report()->combined(), before);

    ASSERT_EQ(cancel_order(1), C::SUCCESS);
    EXPECT_EQ(core.state_hash_report()->combined(), before)
        << "placing and cancelling leaves the core where it was";
}

TEST_F(Reports, AskingForAReportDoesNotChangeTheState) {
    const StateHash before = core.state_hash_report()->combined();
    static_cast<void>(core.total_balance_report());
    static_cast<void>(core.single_user_report(kAlice));
    EXPECT_EQ(core.state_hash_report()->combined(), before);
}

TEST_F(Reports, ReportsReturnTheirEventChainsToThePool) {
    const std::size_t in_use_before = core.event_pool().in_use();

    for (int i = 0; i < 50; ++i) {
        static_cast<void>(core.total_balance_report());
        static_cast<void>(core.single_user_report(kAlice));
        static_cast<void>(core.state_hash_report());
    }

    EXPECT_EQ(core.event_pool().in_use(), in_use_before);
    EXPECT_TRUE(core.event_pool().validate_internal_state());
}

TEST_F(Reports, TheReportsShowTheWithdrawalsHeld) {
    const auto withdraw = [&](OrderCommandType type, std::int64_t id, std::int64_t amount) {
        OrderCommand cmd{};
        cmd.command = type;
        cmd.uid = kAlice;
        cmd.symbol = kUsd;
        cmd.order_id = id;
        cmd.price = amount;
        return run(cmd);
    };
    ASSERT_EQ(withdraw(OrderCommandType::WITHDRAW_HOLD, 1, 300), C::SUCCESS);
    ASSERT_EQ(withdraw(OrderCommandType::WITHDRAW_HOLD, 2, 200), C::SUCCESS);
    ASSERT_EQ(withdraw(OrderCommandType::WITHDRAW_SETTLE, 1, 0), C::SUCCESS);

    const auto account = core.single_user_report(kAlice);
    ASSERT_TRUE(account.has_value());
    const std::vector<PendingWithdrawal> expected{{.id = 2, .currency = kUsd, .amount = 200}};
    EXPECT_EQ(account->withdrawals, expected);
    EXPECT_EQ(account->balances.at(kUsd), 1'000'000 - 500);

    const auto totals = core.total_balance_report();
    ASSERT_TRUE(totals.has_value());
    EXPECT_EQ(totals->withdrawal_holds.at(kUsd), 200);
    EXPECT_EQ(totals->adjustments.at(kUsd), -2'000'000 + 300) << "the settled one left";
    EXPECT_TRUE(totals->identity_holds()) << "the holds are a term of the identity";

    const auto bob = core.single_user_report(kBob);
    ASSERT_TRUE(bob.has_value());
    EXPECT_TRUE(bob->withdrawals.empty());
}

TEST(ReportMerge, TotalBalanceSumsElementWise) {
    TotalCurrencyBalanceReport a;
    a.account_balances = {{kUsd, 100}, {kXbt, 5}};
    a.fees = {{kUsd, 3}};

    TotalCurrencyBalanceReport b;
    b.account_balances = {{kUsd, 50}};
    b.adjustments = {{kUsd, -153}, {kXbt, -5}};

    a.merge(b);
    EXPECT_EQ(a.account_balances.at(kUsd), 150);
    EXPECT_EQ(a.account_balances.at(kXbt), 5) << "a currency only one side mentions survives";
    EXPECT_EQ(a.fees.at(kUsd), 3);
    EXPECT_EQ(a.adjustments.at(kUsd), -153);
    EXPECT_TRUE(a.identity_holds());
}

TEST(ReportMerge, ASingleShardMaySeeAnOpenInterestImbalance) {
    TotalCurrencyBalanceReport shard_a;
    shard_a.open_interest_long = {{kFutures, 3}};

    EXPECT_FALSE(shard_a.open_interest_balances());

    TotalCurrencyBalanceReport shard_b;
    shard_b.open_interest_short = {{kFutures, 3}};
    shard_a.merge(shard_b);

    EXPECT_TRUE(shard_a.open_interest_balances());
}

TEST(ReportMerge, SingleUserFoundSurvivesAShardThatDoesNotKnowTheUser) {
    SingleUserReport from_risk;
    from_risk.uid = 7;
    from_risk.found = true;
    from_risk.status = UserStatus::SUSPENDED;
    from_risk.balances = {{kUsd, 10}};

    SingleUserReport from_matching;
    from_matching.uid = 7;
    from_matching.orders[kSpot] = {Order{}};

    SingleUserReport merged;
    merged.merge(from_risk);
    merged.merge(from_matching);

    EXPECT_TRUE(merged.found);
    EXPECT_EQ(merged.status, UserStatus::SUSPENDED);
    EXPECT_EQ(merged.balances.at(kUsd), 10);
    EXPECT_EQ(merged.orders.at(kSpot).size(), 1U);
}

TEST(ReportCodec, TotalBalanceRoundTrips) {
    TotalCurrencyBalanceReport original;
    original.account_balances = {{kUsd, 100}, {kXbt, -5}};
    original.positions_value = {{kUsd, 7}};
    original.orders_balances = {{kXbt, 500}};
    original.fees = {{kUsd, 3}};
    original.adjustments = {{kUsd, -110}};
    original.suspends = {{kUsd, 0}};
    original.open_interest_long = {{kFutures, 3}};
    original.open_interest_short = {{kFutures, 3}};

    const auto restored = deserialize_total_balance(serialize(original));
    ASSERT_TRUE(restored.has_value());
    EXPECT_EQ(restored->account_balances, original.account_balances);
    EXPECT_EQ(restored->orders_balances, original.orders_balances);
    EXPECT_EQ(restored->open_interest_short, original.open_interest_short);
    EXPECT_EQ(restored->imbalance(kUsd), original.imbalance(kUsd));
}

TEST(ReportCodec, SingleUserRoundTrips) {
    SingleUserReport original;
    original.uid = 7;
    original.found = true;
    original.status = UserStatus::SUSPENDED;
    original.balances = {{kUsd, 100}};

    SymbolPositionRecord position{};
    position.symbol = kFutures;
    position.currency = kUsd;
    position.direction = PositionDirection::SHORT;
    position.open_volume = 4;
    position.open_price_sum = 4'000;
    original.positions.push_back(position);

    Order order{};
    order.order_id = 11;
    order.price = 90;
    order.size = 7;
    order.filled = 2;
    order.reserve_bid_price = 110;
    order.action = OrderAction::BID;
    order.uid = 7;
    order.timestamp = 1'234;
    order.post_only = true;
    order.flags = order_flags::kReduceOnly | order_flags::kDay;
    original.orders[kSpot] = {order};

    const auto restored = deserialize_single_user(serialize(original));
    ASSERT_TRUE(restored.has_value());
    EXPECT_TRUE(restored->found);
    EXPECT_EQ(restored->status, UserStatus::SUSPENDED);
    ASSERT_EQ(restored->positions.size(), 1U);
    EXPECT_EQ(restored->positions[0], position);
    ASSERT_EQ(restored->orders.at(kSpot).size(), 1U);
    EXPECT_EQ(restored->orders.at(kSpot)[0], order);
    EXPECT_EQ(restored->orders.at(kSpot)[0].timestamp, 1'234) << "the gateway tells it a client";
    EXPECT_TRUE(restored->orders.at(kSpot)[0].post_only);
    EXPECT_EQ(restored->orders.at(kSpot)[0].flags, order_flags::kReduceOnly | order_flags::kDay)
        << "the gateway's ORDER_STATUS tells them";
}

TEST(ReportCodec, TheWithdrawalsTravelInBothReports) {
    TotalCurrencyBalanceReport totals;
    totals.account_balances = {{kUsd, 70}};
    totals.withdrawal_holds = {{kUsd, 30}};
    totals.adjustments = {{kUsd, -100}};
    const auto restored_totals = deserialize_total_balance(serialize(totals));
    ASSERT_TRUE(restored_totals.has_value());
    EXPECT_EQ(restored_totals->withdrawal_holds, totals.withdrawal_holds);
    EXPECT_TRUE(restored_totals->identity_holds());
    EXPECT_EQ(totals.imbalance(kUsd), 0);
    totals.withdrawal_holds.clear();
    EXPECT_EQ(totals.imbalance(kUsd), -30) << "the holds are in the identity";

    SingleUserReport account;
    account.uid = 7;
    account.found = true;
    account.withdrawals = {{.id = 3, .currency = kUsd, .amount = 30},
                           {.id = 9, .currency = kXbt, .amount = 1}};
    const auto restored = deserialize_single_user(serialize(account));
    ASSERT_TRUE(restored.has_value());
    EXPECT_EQ(restored->withdrawals, account.withdrawals);

    std::vector<std::byte> bytes = serialize(account);
    bytes.resize(bytes.size() - 1);
    EXPECT_FALSE(deserialize_single_user(bytes).has_value());
}

TEST(ReportMerge, WithdrawalsFromEveryShardAreSummedAndListedById) {
    TotalCurrencyBalanceReport a;
    a.withdrawal_holds = {{kUsd, 30}};
    TotalCurrencyBalanceReport b;
    b.withdrawal_holds = {{kUsd, 5}, {kXbt, 1}};
    a.merge(b);
    EXPECT_EQ(a.withdrawal_holds.at(kUsd), 35);
    EXPECT_EQ(a.withdrawal_holds.at(kXbt), 1);
    const std::vector<std::int32_t> currencies = a.currencies();
    EXPECT_NE(std::ranges::find(currencies, kXbt), currencies.end());

    SingleUserReport first;
    first.withdrawals = {{.id = 4, .currency = kUsd, .amount = 1}};
    SingleUserReport second;
    second.withdrawals = {{.id = 2, .currency = kUsd, .amount = 2}};
    SingleUserReport merged;
    merged.merge(first);
    merged.merge(second);
    ASSERT_EQ(merged.withdrawals.size(), 2U);
    EXPECT_EQ(merged.withdrawals[0].id, 2);
    EXPECT_EQ(merged.withdrawals[1].id, 4);
}

TEST(ReportCodec, AnUnknownQueryCodeIsRefused) {
    BytesWriter writer;
    writer.write_i32(99'999);
    writer.write_i64(0);
    EXPECT_FALSE(decode_report_query(writer.bytes()).has_value());
}

TEST(ReportCodec, ATruncatedReportIsRefused) {
    std::vector<std::byte> payload = serialize(TotalCurrencyBalanceReport{});
    payload.resize(payload.size() / 2);
    EXPECT_FALSE(deserialize_total_balance(payload).has_value());
}

TEST(ReportFanIn, ASectionThatDoesNotUnpackFailsTheWholeReport) {
    MatcherEventPool pool;
    const std::vector<std::byte> payload = serialize(TotalCurrencyBalanceReport{});
    EventChain whole;
    append_binary_events(pool, whole, 0, payload);
    append_binary_events(pool, whole, 1024, payload);
    const auto both = collect_report_sections(pool, whole.head());
    ASSERT_TRUE(both.has_value());
    EXPECT_EQ(both->size(), 2U);

    EventChain damaged;
    append_binary_events(pool, damaged, 0, payload);
    append_binary_events(pool, damaged, 1024, payload);
    // A section's first word holds its unpacked length in the high half; a negative one is refused.
    EventRef first_of_second = damaged.head();
    while (pool[first_of_second].section != 1024) {
        first_of_second = pool[first_of_second].next;
    }
    pool[first_of_second].matched_order_id |= std::numeric_limits<std::int64_t>::min();
    EXPECT_FALSE(collect_report_sections(pool, damaged.head()).has_value());
}

} // namespace
} // namespace oeme::core
