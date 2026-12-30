// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/common/live_histogram.hpp"
#include "oeme/core/common/tick_rate.hpp"

#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <thread>
#include <utility>

namespace oeme::core {
namespace {

TEST(LiveHistogram, CountsEachValueAtEveryBoundAtOrAboveIt) {
    LiveHistogram histogram;
    for (const std::int64_t value : {1, 5, 5, 40, 100, 1'000, 100'000}) {
        histogram.record(value);
    }
    const std::array<std::int64_t, 5> bounds{0, 5, 99, 1'000, 1'000'000};
    std::array<std::uint64_t, 5> counts{};
    EXPECT_EQ(histogram.cumulative(bounds, counts), 7U);
    EXPECT_EQ(counts[0], 0U);
    EXPECT_EQ(counts[1], 3U) << "1, 5, 5";
    EXPECT_EQ(counts[2], 4U) << "and 40";
    EXPECT_EQ(counts[3], 6U) << "and 100, 1000";
    EXPECT_EQ(counts[4], 7U);
    EXPECT_EQ(histogram.count(), 7U);
    EXPECT_EQ(histogram.sum(), 1U + 5 + 5 + 40 + 100 + 1'000 + 100'000);
}

TEST(LiveHistogram, AValueIsCountedAtABoundItsBucketStartsAtOrBelow) {
    LiveHistogram histogram;
    histogram.record(1'010'000);
    const std::array<std::int64_t, 2> bounds{1'000'000, 2'000'000};
    std::array<std::uint64_t, 2> counts{};
    static_cast<void>(histogram.cumulative(bounds, counts));
    EXPECT_EQ(LatencyHistogram::bucket_floor(1'010'000) <= 1'000'000 ? 1U : 0U, counts[0]);
    EXPECT_EQ(counts[1], 1U);
}

TEST(LiveHistogram, ANegativeValueIsZero) {
    LiveHistogram histogram;
    histogram.record(-5);
    const std::array<std::int64_t, 1> bounds{0};
    std::array<std::uint64_t, 1> counts{};
    EXPECT_EQ(histogram.cumulative(bounds, counts), 1U);
    EXPECT_EQ(counts[0], 1U);
    EXPECT_EQ(histogram.sum(), 0U);
}

TEST(LiveHistogram, AReaderWhileItIsWrittenSeesCountsThatOnlyGrow) {
    LiveHistogram histogram;
    std::atomic<bool> done{false};
    std::thread writer{[&] {
        for (std::int64_t i = 0; i < 200'000; ++i) {
            histogram.record(i % 5'000);
        }
        done.store(true, std::memory_order_release);
    }};
    std::uint64_t last = 0;
    while (!done.load(std::memory_order_acquire)) {
        const std::uint64_t now = histogram.count();
        EXPECT_GE(now, last);
        last = now;
    }
    writer.join();
    EXPECT_EQ(histogram.count(), 200'000U);
}

TEST(TickRate, IsTheNominalRateBeforeTheClocksHaveMoved) {
    const TickRate rate;
    EXPECT_DOUBLE_EQ(rate.ticks_per_second(), 1e9);
}

/// Within 50 us, so that a thread taken away between the two reads cannot skew the pair.
std::pair<std::uint64_t, std::chrono::steady_clock::time_point> read_together() {
    while (true) {
        const auto before = std::chrono::steady_clock::now();
        const std::uint64_t ticks = platform::ticks();
        const auto after = std::chrono::steady_clock::now();
        if (after - before < std::chrono::microseconds{50}) {
            return {ticks, before + (after - before) / 2};
        }
    }
}

TEST(TickRate, AgreesWithTheSteadyClockOverAnInterval) {
    // 200 ms: the rate's own start reads may be milliseconds apart on a loaded host.
    const TickRate rate;
    std::this_thread::sleep_for(std::chrono::milliseconds{200});
    const double per_second = rate.ticks_per_second();
    // A TSC runs at the processor's base clock, 0.1 to 10 GHz; elsewhere ticks are nanoseconds.
    EXPECT_GT(per_second, 1e8);
    EXPECT_LT(per_second, 1e10);
    const auto [t0, n0] = read_together();
    std::this_thread::sleep_for(std::chrono::milliseconds{200});
    const auto [t1, n1] = read_together();
    const double seconds = std::chrono::duration<double>(n1 - n0).count();
    const double measured = static_cast<double>(t1 - t0) / seconds;
    EXPECT_NEAR(rate.ticks_per_second() / measured, 1.0, 0.05);
}

} // namespace
} // namespace oeme::core
