// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/pipeline/core_clock.hpp"
#include "oeme/core/engine/exchange_core.hpp"
#include "oeme/core/pipeline/pipelined_exchange_core.hpp"
#include "oeme/core/persistence/storage.hpp"

#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <string>
#include <thread>
#include <vector>

namespace oeme::core {
namespace {

using C = CommandResultCode;
using Type = OrderCommandType;

constexpr std::int32_t kSymbol = 241;
constexpr std::int32_t kXbt = 11;
constexpr std::int32_t kUsd = 15;
constexpr std::int64_t kAlice = 1;
constexpr std::int64_t kBob = 2;

CoreSymbolSpecification xbt_usd() {
    return CoreSymbolSpecification{
        .base_scale_k = 1,
        .quote_scale_k = 1,
        .taker_fee = 0,
        .maker_fee = 0,
        .symbol_id = kSymbol,
        .base_currency = kXbt,
        .quote_currency = kUsd,
        .type = SymbolType::CURRENCY_EXCHANGE_PAIR,
    };
}

OrderCommand command(Type type, std::int64_t uid = kAlice) {
    OrderCommand cmd{};
    cmd.command = type;
    cmd.uid = uid;
    cmd.symbol = kSymbol;
    return cmd;
}

OrderCommand deposit(std::int64_t uid, std::int64_t amount) {
    OrderCommand cmd = command(Type::BALANCE_ADJUSTMENT, uid);
    cmd.symbol = kUsd;
    cmd.price = amount;
    cmd.order_id = uid;
    cmd.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::ADJUSTMENT));
    return cmd;
}

OrderCommand bid(std::int64_t id, std::int64_t price, std::int64_t expire_time = 0) {
    OrderCommand cmd = command(Type::PLACE_ORDER);
    cmd.order_id = id;
    cmd.action = OrderAction::BID;
    cmd.order_type = OrderType::GTC;
    cmd.price = price;
    cmd.reserve_bid_price = price;
    cmd.size = 1;
    cmd.expire_time = expire_time;
    return cmd;
}

template <typename Allowed>
std::vector<Type> types_refused_by(Allowed allowed) {
    std::vector<Type> refused;
    for (const auto& entry : EnumTraits<Type>::entries) {
        if (!allowed(entry.value)) {
            refused.push_back(entry.value);
        }
    }
    return refused;
}

class SyncEntries : public ::testing::Test {
protected:
    ExchangeCore core;
    std::vector<Type> delivered;
    std::vector<std::size_t> delivered_events;

    void SetUp() override {
        core.set_results_handler([this](const OrderCommand& cmd, const EventPoolView& pool) {
            delivered.push_back(cmd.command);
            std::size_t events = 0;
            for (EventRef ref = cmd.matcher_event; ref != kNoEvent; ref = pool[ref].next) {
                ++events;
            }
            delivered_events.push_back(events);
        });
        ASSERT_EQ(core.add_symbol(xbt_usd()), C::SUCCESS);

        OrderCommand add = command(Type::ADD_USER);
        core.process_service(add);
        ASSERT_EQ(add.result_code, C::SUCCESS);
        OrderCommand funds = deposit(kAlice, 1'000);
        core.process_service(funds);
        ASSERT_EQ(funds.result_code, C::SUCCESS);
        delivered.clear();
        delivered_events.clear();
    }
};

TEST_F(SyncEntries, TheClientEntryTakesATradersOwnTradingAndNothingElse) {
    const StateHash before = core.state_hash();
    for (const Type type : types_refused_by(client_may_send)) {
        SCOPED_TRACE(std::string{name(type)});
        OrderCommand cmd = command(type);
        core.process_client(cmd);
        EXPECT_EQ(cmd.result_code, C::AUTH_COMMAND_NOT_PERMITTED);
        EXPECT_FALSE(core.publish_client(command(type)));
    }
    EXPECT_TRUE(delivered.empty()) << "a refused command reaches no results handler";
    EXPECT_EQ(core.queue_depth(), 0U);
    EXPECT_EQ(core.state_hash(), before);

    OrderCommand order = bid(1, 100);
    core.process_client(order);
    EXPECT_EQ(order.result_code, C::SUCCESS);
    EXPECT_TRUE(core.publish_client(command(Type::ORDER_BOOK_REQUEST)));
    EXPECT_EQ(core.drain(), 1U);
    EXPECT_EQ(delivered, (std::vector{Type::PLACE_ORDER, Type::ORDER_BOOK_REQUEST}));
}

TEST_F(SyncEntries, TheServiceEntryTakesAClientsAndAServicesCommandsButNoTick) {
    const StateHash before = core.state_hash();
    const std::vector<Type> refused = types_refused_by(service_may_send);
    EXPECT_EQ(refused.size(), 5U) << "the tick and the core's own four";
    for (const Type type : refused) {
        SCOPED_TRACE(std::string{name(type)});
        OrderCommand cmd = command(type);
        core.process_service(cmd);
        EXPECT_EQ(cmd.result_code, C::AUTH_COMMAND_NOT_PERMITTED);
        EXPECT_FALSE(core.publish_service(command(type)));
    }
    EXPECT_TRUE(delivered.empty());
    EXPECT_EQ(core.state_hash(), before);

    OrderCommand add = command(Type::ADD_USER, kBob);
    core.process_service(add);
    EXPECT_EQ(add.result_code, C::SUCCESS);
    OrderCommand order = bid(1, 100);
    core.process_service(order);
    EXPECT_EQ(order.result_code, C::SUCCESS) << "a service may trade on a client's behalf";
    EXPECT_TRUE(core.publish_service(deposit(kBob, 5)));
    EXPECT_EQ(core.drain(), 1U);
    EXPECT_EQ(delivered,
              (std::vector{Type::ADD_USER, Type::PLACE_ORDER, Type::BALANCE_ADJUSTMENT}));
}

TEST_F(SyncEntries, AClockTickComesAfterEverythingPublishedBeforeIt) {
    ASSERT_TRUE(core.publish_client(bid(1, 100, 5)));
    ASSERT_EQ(core.queue_depth(), 1U);

    CoreClock<ExchangeCore> clock{core, [] { return std::int64_t{5}; }};
    EXPECT_EQ(clock.tick(kSymbol), C::SUCCESS);

    EXPECT_EQ(core.queue_depth(), 0U);
    EXPECT_EQ(delivered, (std::vector{Type::PLACE_ORDER, Type::TIME_TICK}));
    EXPECT_EQ(delivered_events.back(), 1U) << "the tick removed the order placed before it";
    EXPECT_EQ(core.matching().book(kSymbol)->now(), 5);
    EXPECT_EQ(core.users().find(kAlice)->balance(kUsd), 1'000) << "and gave its hold back";
    EXPECT_EQ(core.event_pool().in_use(), 0U) << "the tick's events went back to the pool";
}

class PipelinedEntries : public ::testing::Test {
protected:
    MemorySnapshotStorage storage;
    PipelinedExchangeCore core{{},
                               {.ring_buffer_size = 64,
                                .matching_shards = 2,
                                .risk_shards = 2,
                                .msgs_in_group_limit = 16}};

    /// Written by the results thread; read only after an `await` that covers it.
    std::vector<Type> delivered;

    void SetUp() override {
        core.set_results_handler([this](const OrderCommand& cmd, const EventPoolView&) {
            delivered.push_back(cmd.command);
        });
        ASSERT_EQ(core.add_symbol(xbt_usd()), C::SUCCESS);
        core.set_storage(storage);
        core.start();
    }

    void TearDown() override { core.stop(); }
};

TEST_F(PipelinedEntries, ACommandAnEntryRefusesIsNeverSequenced) {
    const std::int64_t first = core.submit_service(command(Type::ADD_USER));
    ASSERT_GE(first, 0);

    for (const Type type : types_refused_by(client_may_send)) {
        SCOPED_TRACE(std::string{name(type)});
        EXPECT_EQ(core.submit_client(command(type)), PipelinedExchangeCore::kNotPermitted);
    }
    for (const Type type : types_refused_by(service_may_send)) {
        SCOPED_TRACE(std::string{name(type)});
        EXPECT_EQ(core.submit_service(command(type)), PipelinedExchangeCore::kNotPermitted);
    }

    const std::int64_t second = core.submit_client(command(Type::ORDER_BOOK_REQUEST));
    EXPECT_EQ(second, first + 1) << "nothing refused took a sequence";
    ASSERT_TRUE(core.await(second));
    EXPECT_EQ(delivered, (std::vector{Type::ADD_USER, Type::ORDER_BOOK_REQUEST}));

    EXPECT_FALSE(core.await(PipelinedExchangeCore::kNotPermitted));
    EXPECT_TRUE(core.running()) << "a refused SHUTDOWN_SIGNAL stopped nothing";
}

TEST_F(PipelinedEntries, TheClockIsRefusedWhileTheCoreIsStopped) {
    CoreClock<PipelinedExchangeCore> clock{core, [] { return std::int64_t{7}; }};
    const std::int64_t tick = clock.tick(kSymbol);
    ASSERT_GE(tick, 0);
    ASSERT_TRUE(core.await(tick));
    EXPECT_EQ(delivered, std::vector{Type::TIME_TICK});

    core.stop();
    EXPECT_EQ(clock.tick(kSymbol), PipelinedExchangeCore::kRefused);
    EXPECT_EQ(core.book(kSymbol)->now(), 7);
}

TEST_F(PipelinedEntries, NoCommandComesBetweenTheTwoHalvesOfASnapshot) {
    constexpr int kSnapshots = 200;
    std::atomic<bool> done = false;
    std::thread client{[this, &done] {
        while (!done.load(std::memory_order_relaxed)) {
            static_cast<void>(core.submit_client(command(Type::ORDER_BOOK_REQUEST)));
        }
    }};
    for (int i = 0; i < kSnapshots; ++i) {
        EXPECT_EQ(core.snapshot(i + 1, 0), C::SUCCESS);
    }
    done = true;
    client.join();
    ASSERT_TRUE(core.await(core.submit_service(command(Type::NOP))));

    int pairs = 0;
    for (std::size_t i = 0; i < delivered.size(); ++i) {
        if (delivered[i] == Type::PERSIST_STATE_MATCHING) {
            ASSERT_LT(i + 1, delivered.size());
            EXPECT_EQ(delivered[i + 1], Type::PERSIST_STATE_RISK) << "at " << i;
            ++pairs;
        }
    }
    EXPECT_EQ(pairs, kSnapshots);
}

TEST_F(PipelinedEntries, AReportComesBackWhileAnotherProducerKeepsTheRingBusy) {
    ASSERT_TRUE(core.await(core.submit_service(command(Type::ADD_USER))));
    ASSERT_TRUE(core.await(core.submit_service(deposit(kAlice, 1'234))));

    std::atomic<bool> done = false;
    std::thread client{[this, &done] {
        while (!done.load(std::memory_order_relaxed)) {
            static_cast<void>(core.submit_client(command(Type::ORDER_BOOK_REQUEST)));
        }
    }};
    int answered = 0;
    for (int i = 0; i < 100; ++i) {
        const auto report = core.single_user_report(kAlice);
        if (report.has_value() && report->found && report->balances.at(kUsd) == 1'234) {
            ++answered;
        }
    }
    done = true;
    client.join();
    EXPECT_EQ(answered, 100);
}

} // namespace
} // namespace oeme::core
