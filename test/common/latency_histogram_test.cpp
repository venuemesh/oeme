// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/common/latency_histogram.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <random>
#include <vector>

namespace oeme::core {
namespace {

std::int64_t percentile_of(std::vector<std::int64_t> values, double fraction) {
    std::ranges::sort(values);
    auto rank = static_cast<std::size_t>(fraction * static_cast<double>(values.size()) + 0.999999);
    if (rank == 0) {
        rank = 1;
    }
    if (rank > values.size()) {
        rank = values.size();
    }
    return values[rank - 1];
}

TEST(LatencyHistogram, StartsEmpty) {
    const LatencyHistogram histogram;
    EXPECT_EQ(histogram.count(), 0U);
    EXPECT_EQ(histogram.max(), 0);
    EXPECT_EQ(histogram.min(), 0);
    EXPECT_EQ(histogram.percentile(0.5), 0);
    EXPECT_DOUBLE_EQ(histogram.mean(), 0.0);
}

TEST(LatencyHistogram, SmallValuesAreExact) {
    LatencyHistogram histogram;
    for (std::int64_t value = 0; value < 64; ++value) {
        histogram.record(value);
        EXPECT_EQ(LatencyHistogram::bucket_floor(value), value) << value;
    }
    EXPECT_EQ(histogram.count(), 64U);
    EXPECT_EQ(histogram.max(), 63);
    EXPECT_EQ(histogram.min(), 0);
}

TEST(LatencyHistogram, NothingIsEverReportedAboveItsTrueValue) {
    std::mt19937_64 rng{0x1057};
    for (int i = 0; i < 200'000; ++i) {
        const auto value = static_cast<std::int64_t>(rng() % 100'000'000'000ULL);
        const std::int64_t reported = LatencyHistogram::bucket_floor(value);

        ASSERT_LE(reported, value) << value;
        // At most one part in sixty-four below: the sub-division count.
        ASSERT_GE(reported * 64, value * 63) << value << " read as " << reported;
    }
}

TEST(LatencyHistogram, PercentilesMatchASortedVector) {
    std::mt19937_64 rng{0xBEEF};
    LatencyHistogram histogram;
    std::vector<std::int64_t> values;

    for (int i = 0; i < 100'000; ++i) {
        const std::int64_t value = (rng() % 100 == 0)
                                       ? static_cast<std::int64_t>(500 + rng() % 500'000)
                                       : static_cast<std::int64_t>(200 + rng() % 800);
        values.push_back(value);
        histogram.record(value);
    }

    for (const double fraction : {0.0, 0.5, 0.9, 0.99, 0.999, 1.0}) {
        const std::int64_t want = percentile_of(values, fraction);
        const std::int64_t got = histogram.percentile(fraction);

        EXPECT_LE(got, want) << "p" << fraction << " read above the true value";
        EXPECT_GE(got * 64, want * 63) << "p" << fraction << ": " << got << " against " << want;
    }
}

TEST(LatencyHistogram, PercentilesOfAUniformSpread) {
    LatencyHistogram histogram;
    for (std::int64_t value = 1; value <= 10'000; ++value) {
        histogram.record(value);
    }

    EXPECT_EQ(histogram.count(), 10'000U);
    EXPECT_EQ(histogram.max(), 10'000);
    EXPECT_EQ(histogram.min(), 1);

    const std::int64_t median = histogram.percentile(0.5);
    EXPECT_LE(median, 5'000);
    EXPECT_GE(median * 64, 5'000 * 63) << median;
}

TEST(LatencyHistogram, EveryValueIsCounted) {
    LatencyHistogram histogram;
    const std::vector<std::int64_t> values = {
        0, 1, 63, 64, 65, 1'000, 1'000'000, 1'000'000'000, 1'000'000'000'000LL};
    for (const std::int64_t value : values) {
        histogram.record(value);
    }
    EXPECT_EQ(histogram.count(), values.size());
    EXPECT_EQ(histogram.max(), 1'000'000'000'000LL);
    EXPECT_EQ(histogram.percentile(1.0), LatencyHistogram::bucket_floor(1'000'000'000'000LL));
}

TEST(LatencyHistogram, ANegativeMeasurementIsZeroRatherThanLost) {
    LatencyHistogram histogram;
    histogram.record(-5);
    histogram.record(10);

    EXPECT_EQ(histogram.count(), 2U);
    EXPECT_EQ(histogram.min(), 0);
    EXPECT_EQ(histogram.percentile(0.5), 0);
}

TEST(LatencyHistogram, MergingAddsUp) {
    LatencyHistogram first;
    LatencyHistogram second;
    LatencyHistogram both;

    std::mt19937_64 rng{0x5EED};
    for (int i = 0; i < 20'000; ++i) {
        const auto value = static_cast<std::int64_t>(100 + rng() % 10'000);
        LatencyHistogram& target = (i % 2 == 0) ? first : second;
        target.record(value);
        both.record(value);
    }

    LatencyHistogram merged = first;
    merged.merge(second);

    EXPECT_EQ(merged.count(), both.count());
    EXPECT_EQ(merged.max(), both.max());
    EXPECT_EQ(merged.min(), both.min());
    for (const double fraction : {0.5, 0.99, 0.999}) {
        EXPECT_EQ(merged.percentile(fraction), both.percentile(fraction)) << fraction;
    }
}

TEST(LatencyHistogram, MergingWithAnEmptyOneChangesNothing) {
    LatencyHistogram histogram;
    for (std::int64_t value = 1; value <= 1'000; ++value) {
        histogram.record(value);
    }
    const std::int64_t before = histogram.percentile(0.99);

    histogram.merge(LatencyHistogram{});
    EXPECT_EQ(histogram.count(), 1'000U);
    EXPECT_EQ(histogram.min(), 1);
    EXPECT_EQ(histogram.percentile(0.99), before);
}

TEST(LatencyHistogram, ResetGivesABlankOne) {
    LatencyHistogram histogram;
    for (std::int64_t value = 1; value <= 1'000; ++value) {
        histogram.record(value);
    }
    histogram.reset();

    EXPECT_EQ(histogram.count(), 0U);
    EXPECT_EQ(histogram.max(), 0);
    EXPECT_EQ(histogram.min(), 0);
    EXPECT_EQ(histogram.percentile(0.5), 0);

    histogram.record(7);
    EXPECT_EQ(histogram.count(), 1U);
    EXPECT_EQ(histogram.percentile(0.5), 7);
}

TEST(LatencyHistogram, TheMeanIsTheMean) {
    LatencyHistogram histogram;
    for (std::int64_t value = 1; value <= 100; ++value) {
        histogram.record(value);
    }
    EXPECT_DOUBLE_EQ(histogram.mean(), 50.5);
}

TEST(LatencyHistogram, PercentilesOutsideTheRangeAreClamped) {
    LatencyHistogram histogram;
    for (std::int64_t value = 1; value <= 100; ++value) {
        histogram.record(value);
    }
    EXPECT_EQ(histogram.percentile(-1.0), histogram.percentile(0.0));
    EXPECT_EQ(histogram.percentile(2.0), histogram.percentile(1.0));
}

} // namespace
} // namespace oeme::core
