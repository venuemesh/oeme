// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/pipeline/pipelined_exchange_core.hpp"

#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <string>
#include <system_error>
#include <thread>
#include <vector>

#include <pthread.h>
#include <sched.h>

namespace oeme::core {
namespace {

constexpr std::int32_t kXbt = 11;
constexpr std::int32_t kUsd = 15;
constexpr std::int32_t kSymbol = 241;
constexpr std::int64_t kFirstUid = 100;
constexpr std::int64_t kUsers = 8;

CoreSymbolSpecification symbol() {
    return CoreSymbolSpecification{
        .base_scale_k = 100,
        .quote_scale_k = 10,
        .taker_fee = 2,
        .maker_fee = 1,
        .symbol_id = kSymbol,
        .base_currency = kXbt,
        .quote_currency = kUsd,
        .type = SymbolType::CURRENCY_EXCHANGE_PAIR,
    };
}

std::vector<int> available_cpus() {
    cpu_set_t allowed;
    CPU_ZERO(&allowed);
    if (::sched_getaffinity(0, sizeof(allowed), &allowed) != 0) {
        return {};
    }
    std::vector<int> cpus;
    for (int cpu = 0; cpu < CPU_SETSIZE; ++cpu) {
        if (CPU_ISSET(static_cast<std::size_t>(cpu), &allowed)) {
            cpus.push_back(cpu);
        }
    }
    return cpus;
}

std::vector<OrderCommand> stream() {
    std::vector<OrderCommand> out;
    std::int64_t transaction = 1;
    for (std::int64_t uid = kFirstUid; uid < kFirstUid + kUsers; ++uid) {
        OrderCommand add{};
        add.command = OrderCommandType::ADD_USER;
        add.uid = uid;
        out.push_back(add);
        for (const std::int32_t currency : {kXbt, kUsd}) {
            OrderCommand deposit{};
            deposit.command = OrderCommandType::BALANCE_ADJUSTMENT;
            deposit.uid = uid;
            deposit.symbol = currency;
            deposit.price = currency == kXbt ? 2'000'000 : 400'000'000;
            deposit.order_id = transaction++;
            deposit.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::ADJUSTMENT));
            out.push_back(deposit);
        }
    }
    for (int i = 0; i < 2'000; ++i) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.uid = kFirstUid + (i % kUsers);
        cmd.symbol = kSymbol;
        cmd.action = (i % 2 == 0) ? OrderAction::ASK : OrderAction::BID;
        cmd.order_type = OrderType::GTC;
        cmd.price = 1'000 + (i % 40);
        cmd.size = 1 + (i % 5);
        cmd.reserve_bid_price = cmd.action == OrderAction::BID ? cmd.price + 50 : 0;
        cmd.order_id = 100'000 + i;
        cmd.timestamp = 1'700'000'000'000 + i;
        out.push_back(cmd);
    }
    return out;
}

std::size_t process_threads() {
    std::size_t count = 0;
    for ([[maybe_unused]] const auto& entry :
         std::filesystem::directory_iterator{"/proc/self/task"}) {
        ++count;
    }
    return count;
}

void run(PipelinedExchangeCore& core, const std::vector<OrderCommand>& commands) {
    std::int64_t last = -1;
    for (const OrderCommand& cmd : commands) {
        last = core.submit_service(cmd);
    }
    if (last >= 0) {
        EXPECT_TRUE(core.await(last));
    }
}

TEST(Affinity, TheThreadCountIsTheOneTheSpecificationGives) {
    // Grouping and results plus one per shard (R2 runs inline in R1); journaling adds one.
    const auto count = [](std::int32_t risk, std::int32_t matching, bool journaling) {
        return PipelinedExchangeCore::stage_thread_count(PipelineConfig{
            .matching_shards = matching, .risk_shards = risk, .journaling_enabled = journaling});
    };

    EXPECT_EQ(count(1, 1, false), 4U);
    EXPECT_EQ(count(1, 1, true), 5U);
    EXPECT_EQ(count(2, 4, false), 8U);
    EXPECT_EQ(count(2, 4, true), 9U);

    for (const std::int32_t risk : {1, 2}) {
        for (const std::int32_t matching : {1, 2, 4}) {
            EXPECT_EQ(count(risk, matching, false), static_cast<std::size_t>(2 + risk + matching))
                << risk << " risk, " << matching << " matching";
        }
    }
}

TEST(Affinity, TheCountMatchesTheThreadsThatAreActuallyCreated) {
    for (const bool journaling : {false, true}) {
        for (const std::int32_t matching : {1, 2}) {
            const PipelineConfig config{.ring_buffer_size = 1'024,
                                        .matching_shards = matching,
                                        .risk_shards = 2,
                                        .journaling_enabled = journaling,
                                        .msgs_in_group_limit = 64};
            PipelinedExchangeCore core{ExchangeCoreConfig{}, config};
            EXPECT_EQ(core.thread_count(), 0U) << "threads before start";

            core.start();
            EXPECT_EQ(core.thread_count(), PipelinedExchangeCore::stage_thread_count(config))
                << matching << " matching shards, journaling " << journaling;
            core.stop();
        }
    }
}

TEST(Affinity, AThreadTheSystemWillNotPinSaysWhy) {
    MemorySnapshotStorage storage;
    ASSERT_TRUE(storage.start_journal(0));
    PipelinedExchangeCore core{ExchangeCoreConfig{}, PipelineConfig{.ring_buffer_size = 1'024,
                                                                    .journaling_enabled = true,
                                                                    .group_commit = true,
                                                                    .flush_cpu = 100'000,
                                                                    .journal_compressors = 0,
                                                                    .msgs_in_group_limit = 64}};
    core.set_storage(storage);
    try {
        core.start();
        ADD_FAILURE() << "a flusher was pinned to CPU 100000";
    } catch (const std::system_error& error) {
        EXPECT_EQ(error.code(), std::errc::invalid_argument) << error.what();
    }
}

TEST(Affinity, AStartThatFailsAtAnyThreadLeavesACoreThatCanStartAgain) {
    const std::size_t baseline = process_threads();
    // A joined thread leaves the process's list a moment after the join.
    const auto settle = [](std::size_t threads) {
        const auto until = std::chrono::steady_clock::now() + std::chrono::seconds{5};
        while (process_threads() != threads && std::chrono::steady_clock::now() < until) {
            std::this_thread::yield();
        }
        return process_threads();
    };
    for (const bool journaling : {false, true}) {
        PipelineConfig config{.ring_buffer_size = 1'024,
                              .matching_shards = 2,
                              .risk_shards = 2,
                              .journaling_enabled = journaling,
                              .journal_compressors = 1,
                              .msgs_in_group_limit = 64};
        const std::size_t threads = PipelinedExchangeCore::stage_thread_count(config);
        for (std::size_t fail_at = 0; fail_at < threads; ++fail_at) {
            SCOPED_TRACE("journaling " + std::to_string(journaling) + ", thread "
                         + std::to_string(fail_at));
            auto made = std::make_shared<std::size_t>(0);
            auto armed = std::make_shared<bool>(true);
            config.before_stage_thread = [made, armed, fail_at](const std::string&) {
                if (*armed && (*made)++ == fail_at) {
                    throw std::system_error{
                        std::make_error_code(std::errc::resource_unavailable_try_again)};
                }
            };
            MemorySnapshotStorage storage;
            ASSERT_TRUE(storage.start_journal(0));
            {
                PipelinedExchangeCore core{ExchangeCoreConfig{}, config};
                if (journaling) {
                    core.set_storage(storage);
                }
                ASSERT_EQ(core.add_symbol(symbol()), CommandResultCode::SUCCESS);
                const std::size_t before = settle(baseline);
                EXPECT_THROW(core.start(), std::system_error);
                EXPECT_FALSE(core.running());
                EXPECT_EQ(core.thread_count(), 0U);
                EXPECT_EQ(settle(before), before) << "a helper of the journal still runs";
                EXPECT_FALSE(core.failed()) << core.failure().what;

                *armed = false;
                core.start();
                EXPECT_EQ(core.thread_count(), threads);
                run(core, stream());
                core.stop();
                EXPECT_FALSE(core.failed()) << core.failure().what;
            }
            {
                *armed = true;
                *made = 0;
                PipelinedExchangeCore core{ExchangeCoreConfig{}, config};
                if (journaling) {
                    core.set_storage(storage);
                }
                EXPECT_THROW(core.start(), std::system_error);
            }
        }
    }
}

TEST(Affinity, AStartThatFailsWithCommandsWaitingLeavesThemToTheNextStart) {
    std::vector<OrderCommand> commands;
    for (const OrderCommand& cmd : stream()) {
        if (commands.size() == 424) {
            break;
        }
        commands.push_back(cmd);
    }
    for (std::int64_t uid = kFirstUid; uid < kFirstUid + kUsers; ++uid) {
        OrderCommand deposit{};
        deposit.command = OrderCommandType::BALANCE_ADJUSTMENT;
        deposit.uid = uid;
        deposit.symbol = kUsd;
        deposit.price = 1'000;
        deposit.order_id = 1'000 + uid;
        deposit.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::ADJUSTMENT));
        commands.push_back(deposit);
    }

    struct Answer {
        std::int32_t shard;
        std::int64_t shard_sequence;
        std::int64_t order_id;
        CommandResultCode code;
        bool operator==(const Answer&) const = default;
    };
    const auto make = [&commands](PipelineConfig config, std::vector<Answer>& answers,
                                  std::int64_t& last) {
        auto core =
            std::make_unique<PipelinedExchangeCore>(ExchangeCoreConfig{}, std::move(config));
        EXPECT_EQ(core->add_symbol(symbol()), CommandResultCode::SUCCESS);
        core->set_results_handler([&answers](const OrderCommand& cmd, const EventPoolView&) {
            if (cmd.command != OrderCommandType::SHUTDOWN_SIGNAL) {
                answers.push_back(Answer{cmd.matching_shard, cmd.shard_sequence(), cmd.order_id,
                                         cmd.result_code});
            }
        });
        for (const OrderCommand& cmd : commands) {
            last = core->submit_service(cmd);
        }
        return core;
    };

    for (const bool ahead : {false, true}) {
        const PipelineConfig config{.ring_buffer_size = 1'024,
                                    .matching_shards = 2,
                                    .risk_shards = 2,
                                    .msgs_in_group_limit = 64,
                                    .risk_ahead = ahead};
        std::vector<Answer> expected;
        std::int64_t last = -1;
        auto reference = make(config, expected, last);
        reference->start();
        ASSERT_TRUE(reference->await(last));
        reference->stop();
        const StateHashReport expected_hash = reference->state_hash_stopped();
        ASSERT_EQ(expected.size(), commands.size());

        const std::size_t threads = PipelinedExchangeCore::stage_thread_count(config);
        for (std::size_t fail_at = 0; fail_at < threads; ++fail_at) {
            SCOPED_TRACE("ahead " + std::to_string(ahead) + ", thread " + std::to_string(fail_at));
            PipelineConfig failing = config;
            auto made = std::make_shared<std::size_t>(0);
            auto armed = std::make_shared<bool>(true);
            failing.before_stage_thread = [made, armed, fail_at](const std::string&) {
                if (*armed && (*made)++ == fail_at) {
                    std::this_thread::sleep_for(std::chrono::milliseconds{50});
                    throw std::system_error{
                        std::make_error_code(std::errc::resource_unavailable_try_again)};
                }
            };
            std::vector<Answer> answers;
            auto core = make(failing, answers, last);
            EXPECT_THROW(core->start(), std::system_error);
            EXPECT_FALSE(core->failed()) << core->failure().what;
            EXPECT_TRUE(answers.empty());

            *armed = false;
            core->start();
            ASSERT_TRUE(core->await(last));
            core->stop();
            EXPECT_FALSE(core->failed()) << core->failure().what;
            EXPECT_EQ(answers, expected);
            EXPECT_EQ(core->state_hash_stopped().hashes, expected_hash.hashes);
        }
    }
}

TEST(Affinity, AListShorterThanThePipelineIsRefused) {
    EXPECT_THROW(
        (PipelinedExchangeCore{ExchangeCoreConfig{}, PipelineConfig{.ring_buffer_size = 1'024,
                                                                    .pinned_cpus = {0, 1, 2},
                                                                    .msgs_in_group_limit = 64}}),
        std::invalid_argument);

    EXPECT_NO_THROW(
        (PipelinedExchangeCore{ExchangeCoreConfig{}, PipelineConfig{.ring_buffer_size = 1'024,
                                                                    .pinned_cpus = {0, 1, 2, 3},
                                                                    .msgs_in_group_limit = 64}}));
}

TEST(Affinity, ACpuThisProcessMayNotUseIsRefused) {
    PipelinedExchangeCore core{ExchangeCoreConfig{},
                               PipelineConfig{.ring_buffer_size = 1'024,
                                              .pinned_cpus = {0, 1, 2, 100'000},
                                              .msgs_in_group_limit = 64}};
    EXPECT_THROW(core.start(), std::invalid_argument);
    EXPECT_EQ(core.thread_count(), 0U) << "a refused start left threads behind";
}

TEST(Affinity, AnEmptyListMeansNoPinningAtAll) {
    PipelinedExchangeCore core{
        ExchangeCoreConfig{}, PipelineConfig{.ring_buffer_size = 1'024, .msgs_in_group_limit = 64}};
    ASSERT_EQ(core.add_symbol(symbol()), CommandResultCode::SUCCESS);
    core.start();
    run(core, stream());
    core.stop();
    EXPECT_FALSE(core.failed()) << core.failure().what;
}

TEST(Affinity, APinnedCoreProducesWhatAnUnpinnedOneDoes) {
    const std::vector<int> cpus = available_cpus();
    const PipelineConfig unpinned{.ring_buffer_size = 1'024, .msgs_in_group_limit = 64};
    const std::size_t needed = PipelinedExchangeCore::stage_thread_count(unpinned);

    if (cpus.size() < needed) {
        GTEST_SKIP() << "this process has " << cpus.size() << " CPUs and the pipeline needs "
                     << needed;
    }

    const std::vector<OrderCommand> commands = stream();

    const auto observe = [&commands](const PipelineConfig& config) {
        PipelinedExchangeCore core{ExchangeCoreConfig{}, config};
        EXPECT_EQ(core.add_symbol(symbol()), CommandResultCode::SUCCESS);
        core.start();
        run(core, commands);
        core.stop();
        EXPECT_FALSE(core.failed()) << core.failure().what;
        EXPECT_TRUE(core.validate_internal_state());

        const OrderBook* book = core.book(kSymbol);
        return book == nullptr ? StateHash{} : book->state_hash();
    };

    PipelineConfig pinned = unpinned;
    pinned.pinned_cpus.assign(cpus.begin(), cpus.begin() + static_cast<std::ptrdiff_t>(needed));

    EXPECT_EQ(observe(pinned), observe(unpinned));
}

TEST(Affinity, EveryStageLandsOnTheCpuItWasGiven) {
    const std::vector<int> cpus = available_cpus();
    const PipelineConfig base{.ring_buffer_size = 1'024, .msgs_in_group_limit = 64};
    const std::size_t needed = PipelinedExchangeCore::stage_thread_count(base);

    if (cpus.size() < needed) {
        GTEST_SKIP() << "this process has " << cpus.size() << " CPUs and the pipeline needs "
                     << needed;
    }

    PipelineConfig config = base;
    config.pinned_cpus.assign(cpus.begin(), cpus.begin() + static_cast<std::ptrdiff_t>(needed));

    PipelinedExchangeCore core{ExchangeCoreConfig{}, config};
    ASSERT_EQ(core.add_symbol(symbol()), CommandResultCode::SUCCESS);
    core.start();
    ASSERT_EQ(core.thread_count(), needed);

    std::vector<int> distinct = config.pinned_cpus;
    std::ranges::sort(distinct);
    EXPECT_EQ(std::ranges::unique(distinct).begin() - distinct.begin(),
              static_cast<std::ptrdiff_t>(needed))
        << "the same CPU was handed to two stages";

    core.stop();
    EXPECT_FALSE(core.failed()) << core.failure().what;
}

} // namespace
} // namespace oeme::core
