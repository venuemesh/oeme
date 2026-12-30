// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/pipeline/stage_trace.hpp"

#include <gtest/gtest.h>

#include <cstdint>

namespace oeme::core {
namespace {

TEST(StageTrace, KeepsOnlyTheWindowAndStopsOnceItIsReleased) {
    StageTrace trace{"M.0", 100, 110};
    trace.pickup(90, 99);
    trace.release(99);
    trace.pickup(95, 104);
    trace.release(104);
    EXPECT_FALSE(trace.complete());
    trace.pickup(105, 120);
    trace.release(108);
    trace.release(112);
    EXPECT_TRUE(trace.complete());
    trace.pickup(121, 130);
    trace.release(130);

    ASSERT_EQ(trace.pickups().size(), 2U);
    EXPECT_EQ(trace.pickups()[0].sequence, 104);
    EXPECT_EQ(trace.pickups()[1].sequence, 120);
    ASSERT_EQ(trace.releases().size(), 3U);
    EXPECT_EQ(trace.releases()[0].sequence, 104);
    EXPECT_EQ(trace.releases()[2].sequence, 112);
    EXPECT_LE(trace.releases()[0].ticks, trace.releases()[2].ticks);
}

TEST(StageTrace, ABatchThatStartsPastTheWindowIsNotKept) {
    StageTrace trace{"G", 0, 10};
    trace.pickup(10, 20);
    EXPECT_TRUE(trace.pickups().empty());
}

TEST(StageTrace, StopsWritingWhenFullAndSaysItIsNotWhole) {
    StageTrace trace{"R1.0", 0, 4};
    for (std::int64_t i = 0; i < 1'000; ++i) {
        trace.release(0);
    }
    EXPECT_FALSE(trace.complete());
    EXPECT_LT(trace.releases().size(), 1'000U);
}

} // namespace
} // namespace oeme::core
