// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/engine/exchange_core.hpp"
#include "oeme/core/pipeline/pipelined_exchange_core.hpp"

#include "support/stream_feed.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <future>
#include <map>
#include <memory>
#include <thread>
#include <random>
#include <set>
#include <string>
#include <vector>

#include <gtest/gtest.h>
#include "pipeline/pipelined_core_support.hpp"

namespace oeme::core {
namespace {
using namespace pipelined_testing;

TEST(PipelinedCore, AFailingStageStopsThePipelineRatherThanHanging) {
    PipelinedExchangeCore core{{}, {.matching_shards = 2, .risk_shards = 2}};
    ASSERT_EQ(core.add_symbol(symbol_at(0)), CommandResultCode::SUCCESS);

    core.set_results_handler([](const OrderCommand& cmd, const EventPoolView&) {
        if (cmd.uid == 999) {
            throw std::runtime_error{"delivery refused"};
        }
    });

    core.start();
    OrderCommand add{};
    add.command = OrderCommandType::ADD_USER;
    add.uid = 999;
    const std::int64_t sequence = core.submit_service(add);
    static_cast<void>(core.await(sequence));

    EXPECT_TRUE(core.failed());
    EXPECT_EQ(core.failure().what, "delivery refused");

    core.stop();
    SUCCEED() << "and it came back rather than hanging";
}

// A thread stuck in the pipeline cannot be joined or cancelled: on timeout, end the process.
template <typename Body>
void within(std::chrono::seconds limit, const char* what, Body body) {
    auto finished = std::make_shared<std::promise<void>>();
    std::future<void> done = finished->get_future();
    std::thread runner{[finished, body = std::move(body)]() mutable {
        body();
        finished->set_value();
    }};
    if (done.wait_for(limit) == std::future_status::timeout) {
        std::fprintf(stderr, "FAILED: %s did not return within %lld s\n", what,
                     static_cast<long long>(limit.count()));
        std::fflush(nullptr);
        std::_Exit(1);
    }
    runner.join();
}

TEST(PipelinedCore, AnOrderWithMoreEventsThanTheRegionHoldsChangesNothing) {
    // Five thousand makers need more nodes than the region holds; the rest come from the free list.
    std::vector<OrderCommand> stream;
    std::int64_t transaction = 1;
    for (const std::int64_t uid : {100, 101}) {
        OrderCommand add{};
        add.command = OrderCommandType::ADD_USER;
        add.uid = uid;
        stream.push_back(add);
        for (const std::int32_t currency : {kXbt, kUsd}) {
            OrderCommand deposit{};
            deposit.command = OrderCommandType::BALANCE_ADJUSTMENT;
            deposit.uid = uid;
            deposit.symbol = currency;
            deposit.price = 400'000'000;
            deposit.order_id = transaction++;
            deposit.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::ADJUSTMENT));
            stream.push_back(deposit);
        }
    }
    constexpr int kMakers = 5'000;
    for (int i = 0; i < kMakers; ++i) {
        OrderCommand ask{};
        ask.command = OrderCommandType::PLACE_ORDER;
        ask.uid = 100;
        ask.symbol = kFirstSymbol;
        ask.action = OrderAction::ASK;
        ask.order_type = OrderType::GTC;
        ask.price = 1'000 + i / 10;
        ask.size = 1;
        ask.order_id = i + 1;
        stream.push_back(ask);
    }
    OrderCommand sweep{};
    sweep.command = OrderCommandType::PLACE_ORDER;
    sweep.uid = 101;
    sweep.symbol = kFirstSymbol;
    sweep.action = OrderAction::BID;
    sweep.order_type = OrderType::IOC;
    sweep.price = 2'000;
    sweep.reserve_bid_price = 2'000;
    sweep.size = kMakers;
    sweep.order_id = kMakers + 1;
    stream.push_back(sweep);
    const std::size_t sweep_at = stream.size() - 1;
    for (int i = 0; i < 200; ++i) {
        OrderCommand ask = stream[stream.size() - 1 - static_cast<std::size_t>(i % 2)];
        ask.command = OrderCommandType::PLACE_ORDER;
        ask.uid = 100;
        ask.action = OrderAction::ASK;
        ask.order_type = OrderType::GTC;
        ask.reserve_bid_price = 0;
        ask.price = 3'000 + i;
        ask.size = 1;
        ask.order_id = 20'000 + i;
        stream.push_back(ask);
    }

    Snapshot oracle_state;
    const std::vector<Outcome> oracle = run_synchronous(stream, oracle_state);
    ASSERT_GT(oracle.size(), sweep_at);
    ASSERT_GE(oracle[sweep_at].events.size(), static_cast<std::size_t>(kMakers))
        << "the order traded with every maker";

    Snapshot actual_state;
    const std::vector<Outcome> actual = run_pipelined(
        stream, actual_state, {.risk_shards = 1, .matching_shards = 2, .ring_size = 64});
    ASSERT_NO_FATAL_FAILURE(expect_same(oracle, actual, stream));
    EXPECT_EQ(actual_state, oracle_state);
}

TEST(PipelinedCore, ReportSectionsComeRoundAgainWhileTheCoreRuns) {
    PipelinedExchangeCore core{
        {}, {.ring_buffer_size = 64, .risk_shards = 2, .msgs_in_group_limit = 16}};
    ASSERT_EQ(core.add_symbol(symbol_at(0)), CommandResultCode::SUCCESS);
    core.start();
    OrderCommand add{};
    add.command = OrderCommandType::ADD_USER;
    add.uid = 100;
    ASSERT_TRUE(core.await(core.submit_service(add)));
    for (int i = 0; i < 5'000; ++i) {
        ASSERT_TRUE(core.single_user_report(100).has_value()) << i;
    }
    EXPECT_LT(core.events_in_use(), 100U) << "report sections are being kept";
    core.stop();
    ASSERT_FALSE(core.failed()) << core.failure().what;
}

TEST(PipelinedCore, ChainsComeBackAsFastAsEveryCommandLeavesOne) {
    within(std::chrono::seconds{60}, "a stream in which every command leaves a chain", [] {
        PipelinedExchangeCore core{{}, {.ring_buffer_size = 64, .msgs_in_group_limit = 16}};
        ASSERT_EQ(core.add_symbol(symbol_at(0)), CommandResultCode::SUCCESS);

        std::atomic<int> with_chain{0};
        core.set_results_handler([&with_chain](const OrderCommand& cmd, const EventPoolView&) {
            if (cmd.matcher_event != kNoEvent) {
                with_chain.fetch_add(1, std::memory_order_relaxed);
            }
        });
        core.start();

        OrderCommand add{};
        add.command = OrderCommandType::ADD_USER;
        add.uid = 100;
        ASSERT_TRUE(core.await(core.submit_service(add)));
        OrderCommand deposit{};
        deposit.command = OrderCommandType::BALANCE_ADJUSTMENT;
        deposit.uid = 100;
        deposit.symbol = kXbt;
        deposit.price = 1'000'000;
        deposit.order_id = 1;
        deposit.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::ADJUSTMENT));
        ASSERT_TRUE(core.await(core.submit_service(deposit)));

        constexpr int kCommands = 5'000;
        std::int64_t last = -1;
        for (int i = 0; i < kCommands; ++i) {
            OrderCommand ioc{};
            ioc.command = OrderCommandType::PLACE_ORDER;
            ioc.uid = 100;
            ioc.symbol = kFirstSymbol;
            ioc.action = OrderAction::ASK;
            ioc.order_type = OrderType::IOC;
            ioc.price = 1'000;
            ioc.size = 1;
            ioc.order_id = i + 1;
            last = core.submit_service(ioc);
        }
        ASSERT_TRUE(core.await(last));
        core.stop();

        ASSERT_FALSE(core.failed()) << core.failure().what;
        EXPECT_EQ(with_chain.load(), kCommands) << "the stream did what it is for";
        EXPECT_LT(core.events_in_use(), 1'000U) << "the chains are not coming back";
    });
}

TEST(PipelinedCore, TurningGroupingOffDoesNotStallThePipeline) {
    within(std::chrono::seconds{30}, "a core with grouping turned off", [] {
        PipelinedExchangeCore core{{}, {.ring_buffer_size = 64, .msgs_in_group_limit = 16}};
        ASSERT_EQ(core.add_symbol(symbol_at(0)), CommandResultCode::SUCCESS);
        core.start();

        OrderCommand off{};
        off.command = OrderCommandType::GROUPING_CONTROL;
        off.order_id = 0;
        ASSERT_TRUE(core.await(core.submit_service(off)));

        OrderCommand nop{};
        nop.command = OrderCommandType::NOP;
        std::int64_t last = -1;
        for (int i = 0; i < 1'000; ++i) {
            last = core.submit_service(nop);
        }
        EXPECT_TRUE(core.await(last));
        core.stop();
        EXPECT_FALSE(core.failed()) << core.failure().what;
    });
}

TEST(PipelinedCore, AFailedStageDoesNotTrapItsProducers) {
    within(std::chrono::seconds{30}, "submitting to a core whose results stage has died", [] {
        PipelinedExchangeCore core{{}, {.ring_buffer_size = 64, .msgs_in_group_limit = 16}};
        core.set_results_handler([](const OrderCommand& cmd, const EventPoolView&) {
            if (cmd.uid == 999) {
                throw std::runtime_error{"delivery refused"};
            }
        });
        core.start();

        OrderCommand poison{};
        poison.command = OrderCommandType::ADD_USER;
        poison.uid = 999;
        EXPECT_FALSE(core.await(core.submit_service(poison)));
        ASSERT_TRUE(core.failed());

        OrderCommand nop{};
        nop.command = OrderCommandType::NOP;
        EXPECT_EQ(core.submit_service(nop), PipelinedExchangeCore::kRefused)
            << "refused from the first submit, not once the ring has filled";
        std::int64_t last = 0;
        for (int i = 0; i < 1'000; ++i) {
            last = core.submit_service(nop);
        }
        EXPECT_EQ(last, PipelinedExchangeCore::kRefused)
            << "a dead core refuses work rather than queueing it for nobody";
        EXPECT_FALSE(core.await(last));
        core.stop();
    });
}

TEST(PipelinedCore, ADeadCoreRefusesABatch) {
    within(std::chrono::seconds{30}, "submitting a batch to a core whose results stage has died",
           [] {
               PipelinedExchangeCore core{{}, {.ring_buffer_size = 64, .msgs_in_group_limit = 16}};
               core.set_results_handler([](const OrderCommand& cmd, const EventPoolView&) {
                   if (cmd.uid == 999) {
                       throw std::runtime_error{"delivery refused"};
                   }
               });
               core.start();

               OrderCommand poison{};
               poison.command = OrderCommandType::ADD_USER;
               poison.uid = 999;
               EXPECT_FALSE(core.await(core.submit_service(poison)));
               ASSERT_TRUE(core.failed());

               std::vector<OrderCommand> nops(100);
               for (OrderCommand& nop : nops) {
                   nop.command = OrderCommandType::NOP;
               }
               EXPECT_EQ(core.submit_service(std::span<const OrderCommand>{nops}),
                         PipelinedExchangeCore::kRefused);
               core.stop();
           });
}

TEST(PipelinedCore, AProducerAlreadyWaitingIsReleasedWhenAStageFails) {
    within(std::chrono::seconds{30}, "a producer waiting on a stage that then died", [] {
        std::atomic<bool> release{false};
        PipelinedExchangeCore core{{}, {.ring_buffer_size = 64, .msgs_in_group_limit = 16}};
        core.set_results_handler([&release](const OrderCommand& cmd, const EventPoolView&) {
            if (cmd.uid == 999) {
                while (!release.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                throw std::runtime_error{"delivery refused"};
            }
        });
        core.start();

        OrderCommand poison{};
        poison.command = OrderCommandType::ADD_USER;
        poison.uid = 999;
        static_cast<void>(core.submit_service(poison));

        // Several: the dying stage frees exactly one slot, enough for one waiter by luck.
        constexpr int kProducers = 4;
        std::atomic<int> refused{0};
        std::vector<std::thread> producers;
        for (int p = 0; p < kProducers; ++p) {
            producers.emplace_back([&core, &refused] {
                OrderCommand nop{};
                nop.command = OrderCommandType::NOP;
                std::int64_t last = 0;
                for (int i = 0; i < 200; ++i) {
                    last = core.submit_service(nop);
                }
                if (last == PipelinedExchangeCore::kRefused) {
                    refused.fetch_add(1, std::memory_order_relaxed);
                }
            });
        }

        std::this_thread::sleep_for(std::chrono::milliseconds{200});
        release.store(true, std::memory_order_release);
        for (std::thread& producer : producers) {
            producer.join();
        }

        EXPECT_TRUE(core.failed());
        EXPECT_EQ(refused.load(), kProducers);
        core.stop();
    });
}

} // namespace
} // namespace oeme::core
