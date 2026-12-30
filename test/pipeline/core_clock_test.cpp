// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/pipeline/core_clock.hpp"

#include "oeme/core/common/failpoint.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <thread>
#include <type_traits>
#include <vector>

namespace oeme::core {
namespace {

using C = CommandResultCode;

constexpr std::int32_t kFirst = 241;
constexpr std::int32_t kSecond = 242;
constexpr std::int32_t kThird = 243;

CoreSymbolSpecification symbol(std::int32_t id) {
    return CoreSymbolSpecification{
        .base_scale_k = 1,
        .quote_scale_k = 1,
        .symbol_id = id,
        .base_currency = 11,
        .quote_currency = 15,
        .type = SymbolType::CURRENCY_EXCHANGE_PAIR,
    };
}

struct Tick {
    std::int32_t symbol;
    std::int64_t time;

    friend bool operator==(const Tick&, const Tick&) = default;
};

class Clock : public ::testing::Test {
protected:
    ExchangeCore core;
    std::vector<Tick> ticks;

    std::int64_t now = 0;
    int readings = 0;
    CoreClock<ExchangeCore> clock{core, [this] {
                                      ++readings;
                                      return now;
                                  }};

    void SetUp() override {
        core.set_results_handler([this](const OrderCommand& cmd, const EventPoolView&) {
            if (cmd.command == OrderCommandType::TIME_TICK) {
                ticks.push_back({cmd.symbol, cmd.timestamp});
            }
        });
        for (const std::int32_t id : {kFirst, kSecond, kThird}) {
            ASSERT_EQ(core.add_symbol(symbol(id)), C::SUCCESS);
        }
    }
};

TEST(ClockKeyRules, NothingButTheClockCanMakeOne) {
    EXPECT_FALSE(std::is_default_constructible_v<ClockKey>);
}

TEST_F(Clock, ATickCarriesTheTimeItsSourceReads) {
    now = 42;
    EXPECT_EQ(clock.tick(kSecond), C::SUCCESS);
    EXPECT_EQ(ticks, (std::vector<Tick>{{kSecond, 42}}));
    EXPECT_EQ(clock.last_time(), 42);
    EXPECT_EQ(core.matching().book(kSecond)->now(), 42);
    EXPECT_EQ(core.matching().book(kFirst)->now(), 0) << "only the symbol named";
    EXPECT_TRUE(clock.tracked().empty()) << "a symbol needs no tracking to be ticked by name";
}

TEST_F(Clock, TheTimeItSendsNeverGoesBack) {
    EXPECT_EQ(clock.last_time(), 0);
    now = 10;
    static_cast<void>(clock.tick(kFirst));
    now = 5;
    static_cast<void>(clock.tick(kFirst));
    now = 12;
    static_cast<void>(clock.tick(kFirst));
    EXPECT_EQ(ticks, (std::vector<Tick>{{kFirst, 10}, {kFirst, 10}, {kFirst, 12}}));
}

TEST_F(Clock, TickAllTicksEveryTrackedSymbolInOrderAtOneReading) {
    clock.track(kThird);
    clock.track(kFirst);
    clock.track(kSecond);
    clock.track(kFirst);
    EXPECT_EQ(clock.tracked(), (std::vector{kFirst, kSecond, kThird}));

    now = 100;
    EXPECT_EQ(clock.tick_all(), 100);
    EXPECT_EQ(readings, 1);
    EXPECT_EQ(ticks, (std::vector<Tick>{{kFirst, 100}, {kSecond, 100}, {kThird, 100}}));

    clock.untrack(kSecond);
    now = 50;
    ticks.clear();
    EXPECT_EQ(clock.tick_all(), 100) << "a reading earlier than the last is not sent";
    EXPECT_EQ(ticks, (std::vector<Tick>{{kFirst, 100}, {kThird, 100}}));
}

TEST_F(Clock, TheDefaultSourceIsNanosecondsSinceTheEpoch) {
    const auto read = [] {
        return std::chrono::duration_cast<std::chrono::nanoseconds>(
                   std::chrono::system_clock::now().time_since_epoch())
            .count();
    };
    const std::int64_t before = read();
    CoreClock<ExchangeCore> system{core};
    static_cast<void>(system.tick(kFirst));
    const std::int64_t after = read();

    EXPECT_GE(system.last_time(), before);
    EXPECT_LE(system.last_time(), after);
    EXPECT_GE(CoreClock<ExchangeCore>::system_time(), after);
}

TEST(PipelinedClock, ItsThreadTicksEveryTrackedSymbolUntilStopped) {
    PipelinedExchangeCore core{{},
                               {.ring_buffer_size = 64,
                                .matching_shards = 2,
                                .risk_shards = 1,
                                .msgs_in_group_limit = 16}};
    std::array<std::atomic<int>, 3> counts{};
    std::atomic<bool> wrong_time = false;
    core.set_results_handler([&](const OrderCommand& cmd, const EventPoolView&) {
        if (cmd.command == OrderCommandType::TIME_TICK) {
            counts[static_cast<std::size_t>(cmd.symbol - kFirst)].fetch_add(1);
            if (cmd.timestamp != 77) {
                wrong_time = true;
            }
        }
    });
    for (const std::int32_t id : {kFirst, kSecond, kThird}) {
        ASSERT_EQ(core.add_symbol(symbol(id)), C::SUCCESS);
    }
    core.start();

    {
        CoreClock<PipelinedExchangeCore> clock{core, [] { return std::int64_t{77}; }};
        clock.track(kFirst);
        clock.track(kThird);
        EXPECT_FALSE(clock.running());
        clock.start(std::chrono::milliseconds{1});
        clock.start(std::chrono::hours{1});
        EXPECT_TRUE(clock.running());

        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds{30};
        while ((counts[0].load() < 3 || counts[2].load() < 3)
               && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds{1});
        }
        clock.stop();
        EXPECT_FALSE(clock.running());
        clock.stop();
    }
    ASSERT_TRUE(core.await(core.submit_service([] {
        OrderCommand nop{};
        nop.command = OrderCommandType::NOP;
        return nop;
    }())));
    const int first = counts[0].load();
    const int third = counts[2].load();
    EXPECT_GE(first, 3);
    EXPECT_GE(third, 3);
    EXPECT_EQ(counts[1].load(), 0) << "an untracked symbol is not ticked";
    EXPECT_FALSE(wrong_time.load());

    std::this_thread::sleep_for(std::chrono::milliseconds{20});
    EXPECT_EQ(counts[0].load(), first) << "nothing ticks after the clock has stopped";
    core.stop();
    EXPECT_EQ(core.book(kFirst)->now(), 77);
    EXPECT_EQ(core.book(kSecond)->now(), 0);
}

TEST(PipelinedClock, StoppingDoesNotWaitOutTheIntervalAndItStartsAgain) {
    PipelinedExchangeCore core{{},
                               {.ring_buffer_size = 64,
                                .matching_shards = 1,
                                .risk_shards = 1,
                                .msgs_in_group_limit = 16}};
    std::atomic<int> ticks = 0;
    core.set_results_handler([&ticks](const OrderCommand& cmd, const EventPoolView&) {
        if (cmd.command == OrderCommandType::TIME_TICK) {
            ticks.fetch_add(1);
        }
    });
    ASSERT_EQ(core.add_symbol(symbol(kFirst)), C::SUCCESS);
    core.start();
    {
        CoreClock<PipelinedExchangeCore> clock{core, [] { return std::int64_t{5}; }};
        clock.track(kFirst);
        clock.start(std::chrono::hours{1});
        // The first tick is sent at once; after it the thread waits out the hour.
        const auto first_tick = std::chrono::steady_clock::now() + std::chrono::seconds{30};
        while (ticks.load() < 1 && std::chrono::steady_clock::now() < first_tick) {
            std::this_thread::sleep_for(std::chrono::milliseconds{1});
        }
        ASSERT_EQ(ticks.load(), 1);
        const auto begun = std::chrono::steady_clock::now();
        clock.stop();
        EXPECT_LT(std::chrono::steady_clock::now() - begun, std::chrono::seconds{10});
        EXPECT_EQ(ticks.load(), 1) << "one tick at the start, and the hour never came";

        clock.start(std::chrono::milliseconds{1});
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds{30};
        while (ticks.load() < 4 && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds{1});
        }
        clock.stop();
        EXPECT_GE(ticks.load(), 4) << "a stopped clock starts again";
    }
    core.stop();
}

TEST(PipelinedClock, TicksFromTwoThreadsAreSequencedInTheOrderOfTheirTimes) {
    PipelinedExchangeCore core{{},
                               {.ring_buffer_size = 64,
                                .matching_shards = 2,
                                .risk_shards = 1,
                                .msgs_in_group_limit = 16}};
    std::vector<std::int64_t> times;
    core.set_results_handler([&times](const OrderCommand& cmd, const EventPoolView&) {
        if (cmd.command == OrderCommandType::TIME_TICK) {
            times.push_back(cmd.timestamp);
        }
    });
    for (const std::int32_t id : {kFirst, kSecond, kThird}) {
        ASSERT_EQ(core.add_symbol(symbol(id)), C::SUCCESS);
    }
    core.start();

    std::atomic<std::int64_t> source{0};
    {
        CoreClock<PipelinedExchangeCore> clock{core, [&source] { return source.fetch_add(1) + 1; }};
        clock.track(kFirst);
        clock.track(kThird);
        clock.start(std::chrono::microseconds{1});
        std::vector<std::thread> tickers;
        for (int t = 0; t < 2; ++t) {
            tickers.emplace_back([&clock, t] {
                for (int i = 0; i < 2'000; ++i) {
                    if ((i + t) % 2 == 0) {
                        static_cast<void>(clock.tick(kSecond));
                    } else {
                        static_cast<void>(clock.tick_all());
                    }
                }
            });
        }
        for (std::thread& ticker : tickers) {
            ticker.join();
        }
        clock.stop();
    }
    OrderCommand nop{};
    nop.command = OrderCommandType::NOP;
    ASSERT_TRUE(core.await(core.submit_service(nop)));
    core.stop();
    ASSERT_FALSE(core.failed()) << core.failure().what;

    ASSERT_GE(times.size(), 4'000U);
    EXPECT_TRUE(std::ranges::is_sorted(times)) << "a tick sequenced before an earlier one";
    CoreClock<PipelinedExchangeCore> late{core, [] { return std::int64_t{1} << 40; }};
    EXPECT_EQ(late.tick(kFirst), PipelinedExchangeCore::kRefused);
    EXPECT_LT(core.book(kFirst)->now(), std::int64_t{1} << 40);
}

#if OEME_FAILPOINTS

struct WallClockShifted {
    WallClockShifted() { failpoint::clear_all(); }
    ~WallClockShifted() { failpoint::clear_all(); }
    WallClockShifted(const WallClockShifted&) = delete;
    WallClockShifted& operator=(const WallClockShifted&) = delete;
};

TEST(PipelinedClock, TicksFollowAShiftedWallClock) {
    const WallClockShifted shifted;
    PipelinedExchangeCore core{{},
                               {.ring_buffer_size = 64,
                                .matching_shards = 1,
                                .risk_shards = 1,
                                .msgs_in_group_limit = 16}};
    std::atomic<std::int64_t> told{0};
    core.set_results_handler([&told](const OrderCommand& cmd, const EventPoolView&) {
        if (cmd.command == OrderCommandType::TIME_TICK && cmd.symbol == kFirst) {
            told.store(cmd.timestamp);
        }
    });
    ASSERT_EQ(core.add_symbol(symbol(kFirst)), C::SUCCESS);
    core.start();
    const auto system_now = [] {
        return std::chrono::duration_cast<std::chrono::nanoseconds>(
                   std::chrono::system_clock::now().time_since_epoch())
            .count();
    };
    constexpr std::int64_t kHour = 3'600'000'000'000;
    std::int64_t ahead = 0;
    {
        CoreClock<PipelinedExchangeCore> clock{core};

        const std::int64_t before = system_now();
        ASSERT_TRUE(core.await(clock.tick(kFirst)));
        const std::int64_t after = system_now();
        EXPECT_GE(told.load(), before);
        EXPECT_LE(told.load(), after);

        failpoint::set_wall_clock_offset_ns(kHour);
        const std::int64_t shifted_before = system_now() + kHour;
        ASSERT_TRUE(core.await(clock.tick(kFirst)));
        const std::int64_t shifted_after = system_now() + kHour;
        ahead = told.load();
        EXPECT_GE(ahead, shifted_before) << "an hour forwards is followed";
        EXPECT_LE(ahead, shifted_after);
        EXPECT_EQ(clock.last_time(), ahead);

        failpoint::set_wall_clock_offset_ns(-kHour);
        ASSERT_TRUE(core.await(clock.tick(kFirst)));
        EXPECT_EQ(told.load(), ahead) << "two hours back from there: the time stays where it was";
        EXPECT_EQ(clock.last_time(), ahead);
    }
    core.stop();
    EXPECT_EQ(core.book(kFirst)->now(), ahead);
}

#else

TEST(PipelinedClock, TheShiftedWallClockNeedsABuildWithFailpoints) {
    GTEST_SKIP() << "OEME_FAILPOINTS is off in this build";
}

#endif

} // namespace
} // namespace oeme::core
