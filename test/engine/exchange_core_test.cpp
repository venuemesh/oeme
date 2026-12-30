// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/engine/exchange_core.hpp"

#include "oeme/core/api/binary_commands.hpp"
#include "oeme/core/api/binary_transfer.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <map>
#include <set>
#include <vector>

namespace oeme::core {
namespace {

using C = CommandResultCode;

constexpr std::int32_t kSymbol = 241;
constexpr std::int32_t kXbt = 11;
constexpr std::int32_t kUsd = 15;
constexpr std::int64_t kAlice = 1;
constexpr std::int64_t kBob = 2;

CoreSymbolSpecification xbt_usd() {
    return CoreSymbolSpecification{
        .base_scale_k = 1,
        .quote_scale_k = 1,
        .taker_fee = 2,
        .maker_fee = 1,
        .symbol_id = kSymbol,
        .base_currency = kXbt,
        .quote_currency = kUsd,
        .type = SymbolType::CURRENCY_EXCHANGE_PAIR,
    };
}

struct Level {
    std::int64_t price;
    std::int64_t volume;

    friend bool operator==(const Level&, const Level&) = default;
};

class Core : public ::testing::Test {
protected:
    ExchangeCore core;
    std::vector<MatcherTradeEvent> events;
    std::int64_t transaction_id = 0;

    void SetUp() override {
        core.set_results_handler([this](const OrderCommand& cmd, const EventPoolView& pool) {
            events.clear();
            for (EventRef ref = cmd.matcher_event; ref != kNoEvent; ref = pool[ref].next) {
                events.push_back(pool[ref]);
            }
        });

        ASSERT_EQ(core.add_symbol(xbt_usd()), C::SUCCESS);
        ASSERT_EQ(add_user(kAlice), C::SUCCESS);
        ASSERT_EQ(add_user(kBob), C::SUCCESS);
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

    C place(std::int64_t id,
            std::int64_t uid,
            OrderAction action,
            std::int64_t price,
            std::int64_t size,
            OrderType type = OrderType::GTC,
            std::int64_t reserve = 0,
            std::int32_t symbol = kSymbol) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.order_id = id;
        cmd.uid = uid;
        cmd.symbol = symbol;
        cmd.action = action;
        cmd.order_type = type;
        cmd.price = price;
        cmd.size = size;
        cmd.reserve_bid_price = reserve;
        return run(cmd);
    }

    C move_to(std::int64_t id, std::int64_t uid, std::int64_t price) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::MOVE_ORDER;
        cmd.order_id = id;
        cmd.uid = uid;
        cmd.symbol = kSymbol;
        cmd.price = price;
        return run(cmd);
    }

    [[nodiscard]] std::int64_t balance(std::int64_t uid, std::int32_t currency) const {
        const UserProfile* profile = core.users().find(uid);
        return profile == nullptr ? 0 : profile->balance(currency);
    }

    [[nodiscard]] std::vector<Level> asks() const { return levels(true); }
    [[nodiscard]] std::vector<Level> bids() const { return levels(false); }

    [[nodiscard]] std::vector<Order> user_orders(std::int64_t uid) const {
        const OrderBook* book = core.matching().book(kSymbol);
        return book == nullptr ? std::vector<Order>{} : book->find_user_orders(uid);
    }

    void expect_balance_identity() const {
        std::map<std::int32_t, std::int64_t> totals;

        core.users().for_each_profile([&](std::int64_t, const UserProfile& profile) {
            profile.for_each_account(
                [&](std::int32_t currency, std::int64_t amount) { totals[currency] += amount; });
        });

        core.matching().for_each_book([&](std::int32_t, const OrderBook& book) {
            const CoreSymbolSpecification& spec = book.symbol_spec();
            for (const Order& order : book.ask_orders()) {
                totals[spec.base_currency] += order.remaining() * spec.base_scale_k;
            }
            for (const Order& order : book.bid_orders()) {
                totals[spec.quote_currency] +=
                    order.remaining()
                    * (order.reserve_bid_price * spec.quote_scale_k + spec.taker_fee);
            }
        });

        core.risk().for_each_fee(
            [&](std::int32_t currency, std::int64_t amount) { totals[currency] += amount; });
        core.users().for_each_adjustment(
            [&](std::int32_t currency, std::int64_t amount) { totals[currency] += amount; });
        core.users().for_each_suspend(
            [&](std::int32_t currency, std::int64_t amount) { totals[currency] += amount; });

        for (const auto& [currency, total] : totals) {
            EXPECT_EQ(total, 0) << "balance identity broken for currency " << currency;
        }
    }

private:
    [[nodiscard]] std::vector<Level> levels(bool ask_side) const {
        const OrderBook* book = core.matching().book(kSymbol);
        std::vector<Level> out;
        if (book == nullptr) {
            return out;
        }
        L2MarketData l2;
        book->fill_l2(-1, l2);
        for (const L2Level& level : ask_side ? l2.asks() : l2.bids()) {
            out.push_back({level.price, level.volume});
        }
        return out;
    }
};

TEST_F(Core, BasicCycle) {
    ASSERT_EQ(deposit(kAlice, kUsd, 1'000'000), C::SUCCESS);
    ASSERT_EQ(deposit(kAlice, kXbt, 100'000'000), C::SUCCESS);
    ASSERT_EQ(deposit(kBob, kUsd, 2'000'000), C::SUCCESS);
    ASSERT_EQ(deposit(kBob, kXbt, 100'000'000), C::SUCCESS);

    ASSERT_EQ(place(101, kAlice, OrderAction::ASK, 1'600, 7), C::SUCCESS);
    ASSERT_EQ(place(102, kAlice, OrderAction::BID, 1'550, 4, OrderType::GTC, 1'561), C::SUCCESS);

    EXPECT_EQ(asks(), (std::vector<Level>{{1'600, 7}}));
    EXPECT_EQ(bids(), (std::vector<Level>{{1'550, 4}}));
    EXPECT_TRUE(events.empty()) << "nothing crossed";
    EXPECT_EQ(user_orders(kAlice).size(), 2U);

    ASSERT_EQ(place(201, kBob, OrderAction::BID, 1'700, 2, OrderType::IOC, 1'800), C::SUCCESS);

    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::TRADE);
    EXPECT_EQ(events[0].matched_order_id, 101);
    EXPECT_EQ(events[0].price, 1'600) << "the maker's price, not the taker's 1700";
    EXPECT_EQ(events[0].size, 2);

    EXPECT_EQ(asks(), (std::vector<Level>{{1'600, 5}}));
    EXPECT_EQ(bids(), (std::vector<Level>{{1'550, 4}}));

    ASSERT_EQ(place(202, kBob, OrderAction::BID, 1'583, 4, OrderType::GTC, 1'583), C::SUCCESS);

    EXPECT_EQ(asks(), (std::vector<Level>{{1'600, 5}}));
    EXPECT_EQ(bids(), (std::vector<Level>{{1'583, 4}, {1'550, 4}}));
    EXPECT_TRUE(events.empty());

    ASSERT_EQ(move_to(101, kAlice, 1'580), C::SUCCESS);

    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::TRADE);
    EXPECT_EQ(events[0].matched_order_id, 202);
    EXPECT_EQ(events[0].size, 4);
    EXPECT_EQ(events[0].price, 1'583)
        << "the resting bid's price, not the 1580 the ask was moved to";

    EXPECT_EQ(asks(), (std::vector<Level>{{1'580, 1}}));
    EXPECT_EQ(bids(), (std::vector<Level>{{1'550, 4}}));
}

TEST_F(Core, AnOrderBeyondTheBalanceIsRefusedAndChangesNothing) {
    ASSERT_EQ(deposit(kAlice, kUsd, 1'000), C::SUCCESS);

    // 1 lot at reserve 1561 needs 1561 + 2 = 1563.
    EXPECT_EQ(place(101, kAlice, OrderAction::BID, 1'550, 1, OrderType::GTC, 1'561), C::RISK_NSF);
    EXPECT_EQ(balance(kAlice, kUsd), 1'000);
    EXPECT_TRUE(bids().empty());
}

TEST_F(Core, AfterADepositTheSameOrderFitsExactly) {
    ASSERT_EQ(deposit(kAlice, kUsd, 1'563), C::SUCCESS);

    ASSERT_EQ(place(101, kAlice, OrderAction::BID, 1'550, 1, OrderType::GTC, 1'561), C::SUCCESS);
    EXPECT_EQ(balance(kAlice, kUsd), 0) << "the hold consumes the balance exactly";
}

TEST_F(Core, ACounterOrderShortByOneUnitIsRefusedThenAcceptedAfterADeposit) {
    ASSERT_EQ(deposit(kAlice, kUsd, 1'563), C::SUCCESS);
    ASSERT_EQ(place(101, kAlice, OrderAction::BID, 1'550, 1, OrderType::GTC, 1'561), C::SUCCESS);

    EXPECT_EQ(place(201, kBob, OrderAction::ASK, 1'550, 1), C::RISK_NSF);

    ASSERT_EQ(deposit(kBob, kXbt, 1), C::SUCCESS);
    ASSERT_EQ(place(202, kBob, OrderAction::ASK, 1'550, 1), C::SUCCESS);

    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].price, 1'550);

    // Held 1563 at reserve 1561, traded at 1550: refunded 11 of price improvement and 1 of fee.
    EXPECT_EQ(balance(kAlice, kUsd), 12);
    EXPECT_EQ(balance(kAlice, kXbt), 1);
    EXPECT_EQ(balance(kBob, kUsd), 1'548);
    EXPECT_EQ(balance(kBob, kXbt), 0);
}

TEST_F(Core, CancellingReturnsExactlyWhatWasHeld) {
    ASSERT_EQ(deposit(kAlice, kUsd, 10'000), C::SUCCESS);
    ASSERT_EQ(place(101, kAlice, OrderAction::BID, 1'550, 4, OrderType::GTC, 1'561), C::SUCCESS);

    OrderCommand cancel{};
    cancel.command = OrderCommandType::CANCEL_ORDER;
    cancel.order_id = 101;
    cancel.uid = kAlice;
    cancel.symbol = kSymbol;
    ASSERT_EQ(run(cancel), C::SUCCESS);

    EXPECT_EQ(balance(kAlice, kUsd), 10'000);
}

TEST_F(Core, AnUnknownSymbolHasNoBook) {
    ASSERT_EQ(deposit(kAlice, kUsd, 10'000), C::SUCCESS);

    OrderCommand cmd{};
    cmd.command = OrderCommandType::CANCEL_ORDER;
    cmd.order_id = 1;
    cmd.uid = kAlice;
    cmd.symbol = 9'999;
    EXPECT_EQ(run(cmd), C::MATCHING_INVALID_ORDER_BOOK_ID);
}

TEST_F(Core, RegisteringASymbolTwiceIsRefused) {
    EXPECT_EQ(core.add_symbol(xbt_usd()), C::SYMBOL_MGMT_SYMBOL_ALREADY_EXISTS);
    EXPECT_EQ(core.matching().symbol_count(), 1U);
}

TEST_F(Core, AFuturesSymbolIsRefusedWhileMarginIsOff) {
    CoreSymbolSpecification futures = xbt_usd();
    futures.symbol_id = 301;
    futures.type = SymbolType::FUTURES_CONTRACT;

    EXPECT_EQ(core.add_symbol(futures), C::RISK_MARGIN_TRADING_DISABLED);
    EXPECT_EQ(core.symbols().find(301), nullptr) << "and neither engine learns about it";
    EXPECT_EQ(core.matching().book(301), nullptr);
}

TEST_F(Core, ASymbolWithInconsistentFeesIsRefused) {
    CoreSymbolSpecification broken = xbt_usd();
    broken.symbol_id = 302;
    broken.maker_fee = broken.taker_fee + 1;

    EXPECT_EQ(core.add_symbol(broken), C::BINARY_COMMAND_FAILED);
    EXPECT_EQ(core.symbols().find(302), nullptr);
}

constexpr std::int32_t kRebateSymbol = 243;

CoreSymbolSpecification xbt_usd_with_rebate() {
    CoreSymbolSpecification spec = xbt_usd();
    spec.symbol_id = kRebateSymbol;
    spec.maker_fee = -1;
    return spec;
}

TEST_F(Core, ASymbolWithANegativeMakerFeeIsAccepted) {
    EXPECT_EQ(core.add_symbol(xbt_usd_with_rebate()), C::SUCCESS);
    ASSERT_NE(core.symbols().find(kRebateSymbol), nullptr);
    EXPECT_EQ(core.symbols().find(kRebateSymbol)->maker_fee, -1);
}

TEST_F(Core, ASymbolWithANegativeTakerFeeIsRefused) {
    CoreSymbolSpecification spec = xbt_usd_with_rebate();
    spec.taker_fee = -2;
    spec.maker_fee = -2;
    EXPECT_NE(core.add_symbol(spec), C::SUCCESS);
    EXPECT_EQ(core.symbols().find(kRebateSymbol), nullptr);
}

TEST_F(Core, ARestingSellerIsPaidTheRebateOnTopOfThePrice) {
    ASSERT_EQ(core.add_symbol(xbt_usd_with_rebate()), C::SUCCESS);
    ASSERT_EQ(deposit(kAlice, kXbt, 2), C::SUCCESS);
    ASSERT_EQ(deposit(kBob, kUsd, 10'000), C::SUCCESS);

    ASSERT_EQ(place(101, kAlice, OrderAction::ASK, 1'600, 2, OrderType::GTC, 0, kRebateSymbol),
              C::SUCCESS);
    ASSERT_EQ(place(201, kBob, OrderAction::BID, 1'700, 2, OrderType::IOC, 1'700, kRebateSymbol),
              C::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].price, 1'600);

    EXPECT_EQ(balance(kAlice, kUsd), 2 * 1'600 + 2 * 1);
    EXPECT_EQ(balance(kAlice, kXbt), 0);
    EXPECT_EQ(balance(kBob, kUsd), 10'000 - 2 * 1'600 - 2 * 2);
    EXPECT_EQ(balance(kBob, kXbt), 2);
    EXPECT_EQ(core.risk().fees(kUsd), 2 * 2 - 2 * 1);
}

TEST_F(Core, ARestingBuyerIsRefundedTheRebateWithItsHold) {
    ASSERT_EQ(core.add_symbol(xbt_usd_with_rebate()), C::SUCCESS);
    ASSERT_EQ(deposit(kAlice, kUsd, 10'000), C::SUCCESS);
    ASSERT_EQ(deposit(kBob, kXbt, 4), C::SUCCESS);

    ASSERT_EQ(place(102, kAlice, OrderAction::BID, 1'550, 4, OrderType::GTC, 1'561, kRebateSymbol),
              C::SUCCESS);
    EXPECT_EQ(balance(kAlice, kUsd), 10'000 - 4 * (1'561 + 2));

    ASSERT_EQ(place(202, kBob, OrderAction::ASK, 1'550, 4, OrderType::IOC, 0, kRebateSymbol),
              C::SUCCESS);
    ASSERT_EQ(events.size(), 1U);

    // She made: refunded 11 a lot of price improvement and 2 - (-1) = 3 a lot of fee.
    EXPECT_EQ(balance(kAlice, kUsd), 10'000 - 4 * 1'550 + 4 * 1);
    EXPECT_EQ(balance(kAlice, kXbt), 4);
    EXPECT_EQ(balance(kBob, kUsd), 4 * 1'550 - 4 * 2);
    EXPECT_EQ(core.risk().fees(kUsd), 4 * 2 - 4 * 1);
}

TEST_F(Core, PublishAndDrainRunEverythingInOrder) {
    ASSERT_EQ(deposit(kAlice, kUsd, 1'000'000), C::SUCCESS);
    ASSERT_EQ(deposit(kBob, kXbt, 100), C::SUCCESS);

    std::vector<CommandResultCode> outcomes;
    core.set_results_handler([&](const OrderCommand& cmd, const EventPoolView&) {
        outcomes.push_back(cmd.result_code);
    });

    OrderCommand ask{};
    ask.command = OrderCommandType::PLACE_ORDER;
    ask.order_id = 1;
    ask.uid = kBob;
    ask.symbol = kSymbol;
    ask.action = OrderAction::ASK;
    ask.order_type = OrderType::GTC;
    ask.price = 1'600;
    ask.size = 5;

    OrderCommand bid = ask;
    bid.order_id = 2;
    bid.uid = kAlice;
    bid.action = OrderAction::BID;
    bid.reserve_bid_price = 1'700;

    core.publish_service(ask);
    core.publish_service(bid);
    EXPECT_EQ(core.queue_depth(), 2U);

    EXPECT_EQ(core.drain(), 2U);
    EXPECT_EQ(core.queue_depth(), 0U);
    EXPECT_EQ(outcomes, (std::vector<CommandResultCode>{C::SUCCESS, C::SUCCESS}));
    expect_balance_identity();
}

TEST_F(Core, AReusedCommandDoesNotCarryItsOldTradeIntoTheNextRun) {
    ASSERT_EQ(deposit(kAlice, kUsd, 1'000'000), C::SUCCESS);
    ASSERT_EQ(deposit(kBob, kXbt, 100), C::SUCCESS);
    ASSERT_EQ(place(101, kBob, OrderAction::ASK, 1'600, 2), C::SUCCESS);

    OrderCommand cmd{};
    cmd.command = OrderCommandType::PLACE_ORDER;
    cmd.order_id = 201;
    cmd.uid = kAlice;
    cmd.symbol = kSymbol;
    cmd.action = OrderAction::BID;
    cmd.order_type = OrderType::IOC;
    cmd.price = 1'700;
    cmd.reserve_bid_price = 1'800;
    cmd.size = 2;
    ASSERT_EQ(run(cmd), C::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    const EventRef old_chain = cmd.matcher_event;
    ASSERT_NE(old_chain, kNoEvent) << "the caller keeps the chain";

    const std::int64_t alice_usd = balance(kAlice, kUsd);
    const std::int64_t alice_xbt = balance(kAlice, kXbt);
    const std::int64_t bob_usd = balance(kBob, kUsd);

    cmd.order_id = 202;
    cmd.size = 1'000'000;
    EXPECT_EQ(run(cmd), C::RISK_NSF);
    EXPECT_TRUE(events.empty()) << "a refused order has no events of its own";
    EXPECT_EQ(balance(kAlice, kUsd), alice_usd);
    EXPECT_EQ(balance(kAlice, kXbt), alice_xbt);
    EXPECT_EQ(balance(kBob, kUsd), bob_usd);

    OrderCommand reused = cmd;
    reused.matcher_event = old_chain;
    reused.command = OrderCommandType::BALANCE_ADJUSTMENT;
    reused.symbol = kUsd;
    reused.price = 5;
    reused.order_id = ++transaction_id;
    reused.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::ADJUSTMENT));
    EXPECT_EQ(run(reused), C::SUCCESS);
    EXPECT_TRUE(events.empty());
    EXPECT_EQ(balance(kAlice, kUsd), alice_usd + 5);
    EXPECT_EQ(balance(kAlice, kXbt), alice_xbt);
}

TEST_F(Core, GroupingControlIsAnswered) {
    OrderCommand cmd{};
    cmd.command = OrderCommandType::GROUPING_CONTROL;
    cmd.order_id = 1;
    EXPECT_EQ(run(cmd), C::SUCCESS);
}

TEST_F(Core, ABinaryCommandLeftOpenDoesNotSpoilAReport) {
    ASSERT_EQ(deposit(kAlice, kUsd, 1'000), C::SUCCESS);
    const std::optional<TotalCurrencyBalanceReport> before = core.total_balance_report();
    ASSERT_TRUE(before.has_value());
    ASSERT_EQ(before->account_balances.at(kUsd), 1'000);
    for (std::int32_t id = 1; id <= 4; ++id) {
        OrderCommand frame{};
        frame.command = OrderCommandType::BINARY_DATA_COMMAND;
        frame.user_cookie = id;
        frame.symbol = 0;
        frame.order_id = 1'234;
        EXPECT_EQ(run(frame), C::ACCEPTED);
    }
    for (int i = 0; i < 3; ++i) {
        const std::optional<TotalCurrencyBalanceReport> report = core.total_balance_report();
        ASSERT_TRUE(report.has_value()) << i;
        EXPECT_TRUE(report->identity_holds());
        EXPECT_EQ(report->account_balances, before->account_balances) << i;
        EXPECT_EQ(report->adjustments, before->adjustments) << i;
    }
}

TEST_F(Core, AnAccountLoadLeavesTheUsersOwnDepositsTheirNumbers) {
    AddAccountsCommand load;
    load.accounts = {{.uid = 7, .balances = {{kUsd, 500}, {kXbt, 3}}}};
    const std::vector<BinaryFrame> frames = split_into_frames(pack_payload(serialize(load)));
    for (std::size_t i = 0; i < frames.size(); ++i) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::BINARY_DATA_COMMAND;
        cmd.user_cookie = 31;
        cmd.symbol = frames[i].last ? -1 : 0;
        cmd.order_id = frames[i].words[0];
        cmd.price = frames[i].words[1];
        cmd.reserve_bid_price = frames[i].words[2];
        cmd.size = frames[i].words[3];
        cmd.uid = frames[i].words[4];
        EXPECT_EQ(run(cmd), frames[i].last ? C::SUCCESS : C::ACCEPTED) << i;
    }
    ASSERT_EQ(balance(7, kUsd), 500);
    ASSERT_EQ(balance(7, kXbt), 3);
    transaction_id = 0;
    EXPECT_EQ(deposit(7, kUsd, 25), C::SUCCESS);
    EXPECT_EQ(balance(7, kUsd), 525);
    EXPECT_EQ(deposit(7, kUsd, 25), C::SUCCESS);
    transaction_id = 1;
    EXPECT_EQ(deposit(7, kUsd, 25), C::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_SAME);
    EXPECT_EQ(balance(7, kUsd), 550);
}

TEST_F(Core, ACommandTransferGivenUpBeforeItsLastFrameIsDroppedByTheNextOne) {
    const auto load_of = [](std::int64_t first_uid) {
        AddAccountsCommand load;
        for (std::int64_t i = 0; i < 20; ++i) {
            load.accounts.push_back(
                {.uid = first_uid + i, .balances = {{kUsd, 1'000 + 7 * i}, {kXbt, i + 1}}});
        }
        return split_into_frames(pack_payload(serialize(load)));
    };
    const auto deliver = [](ExchangeCore& to, std::int32_t id, const BinaryFrame& frame) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::BINARY_DATA_COMMAND;
        cmd.user_cookie = id;
        cmd.symbol = frame.last ? -1 : 0;
        cmd.order_id = frame.words[0];
        cmd.price = frame.words[1];
        cmd.reserve_bid_price = frame.words[2];
        cmd.size = frame.words[3];
        cmd.uid = frame.words[4];
        to.process_service(cmd);
        return cmd.result_code;
    };
    const std::vector<BinaryFrame> given_up = load_of(200);
    const std::vector<BinaryFrame> whole = load_of(300);
    ASSERT_GT(given_up.size(), 1U);

    ExchangeCore twin;
    ASSERT_EQ(twin.add_symbol(xbt_usd()), C::SUCCESS);
    for (const std::int64_t uid : {kAlice, kBob}) {
        OrderCommand add{};
        add.command = OrderCommandType::ADD_USER;
        add.uid = uid;
        twin.process_service(add);
        ASSERT_EQ(add.result_code, C::SUCCESS);
    }
    for (const BinaryFrame& frame : whole) {
        ASSERT_EQ(deliver(twin, 42, frame), frame.last ? C::SUCCESS : C::ACCEPTED);
    }

    const StateHash before = core.state_hash();
    ASSERT_EQ(deliver(core, 41, given_up[0]), C::ACCEPTED);
    EXPECT_NE(core.state_hash(), before) << "an unfinished transfer is state";
    for (const BinaryFrame& frame : whole) {
        ASSERT_EQ(deliver(core, 42, frame), frame.last ? C::SUCCESS : C::ACCEPTED);
    }
    EXPECT_TRUE(core.validate_internal_state());
    EXPECT_EQ(balance(300, kUsd), 1'000);
    EXPECT_EQ(balance(319, kXbt), 20);
    EXPECT_EQ(balance(200, kUsd), 0) << "the transfer given up applied";
    EXPECT_EQ(core.state_hash(), twin.state_hash()) << "its frame is still held";
}

TEST_F(Core, ACallersL2BufferIsNotWrittenThrough) {
    L2MarketData own{4};
    OrderCommand cmd{};
    cmd.command = OrderCommandType::ORDER_BOOK_REQUEST;
    cmd.symbol = kSymbol;
    cmd.size = 3;
    cmd.l2_buffer = &own;
    core.process_client(cmd);
    EXPECT_EQ(cmd.result_code, C::SUCCESS);
    EXPECT_NE(cmd.market_data, nullptr);
    EXPECT_NE(cmd.market_data, &own);
    EXPECT_EQ(cmd.l2_buffer, nullptr);
}

TEST_F(Core, DrainingRecyclesEventChains) {
    ASSERT_EQ(deposit(kAlice, kUsd, 1'000'000), C::SUCCESS);
    ASSERT_EQ(deposit(kBob, kXbt, 100'000), C::SUCCESS);

    core.set_results_handler(nullptr);

    for (std::int64_t i = 0; i < 200; ++i) {
        OrderCommand ask{};
        ask.command = OrderCommandType::PLACE_ORDER;
        ask.order_id = 2 * i + 1;
        ask.uid = kBob;
        ask.symbol = kSymbol;
        ask.action = OrderAction::ASK;
        ask.order_type = OrderType::GTC;
        ask.price = 1'600;
        ask.size = 1;

        OrderCommand bid = ask;
        bid.order_id = 2 * i + 2;
        bid.uid = kAlice;
        bid.action = OrderAction::BID;
        bid.reserve_bid_price = 1'700;

        core.publish_service(ask);
        core.publish_service(bid);
        ASSERT_EQ(core.drain(), 2U);
    }

    EXPECT_EQ(core.event_pool().in_use(), 0U) << "every chain came back";
    EXPECT_TRUE(core.event_pool().validate_internal_state());
    expect_balance_identity();
}

TEST_F(Core, ResetClearsEverything) {
    ASSERT_EQ(deposit(kAlice, kUsd, 1'000'000), C::SUCCESS);
    ASSERT_EQ(place(101, kAlice, OrderAction::BID, 1'550, 4, OrderType::GTC, 1'561), C::SUCCESS);

    core.reset();

    EXPECT_EQ(core.symbols().size(), 0U);
    EXPECT_EQ(core.users().profile_count(), 0U);
    EXPECT_EQ(core.matching().symbol_count(), 0U);
    EXPECT_EQ(core.state_hash(), ExchangeCore{}.state_hash());
}

} // namespace
} // namespace oeme::core
