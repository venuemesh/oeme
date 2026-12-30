// SPDX-License-Identifier: Apache-2.0

// No test here clears the points: that would also clear what the environment set.

#include "oeme/core/common/failpoint.hpp"

#include <gtest/gtest.h>

#include <cerrno>
#include <cstdlib>

namespace oeme::core {
namespace {

#if OEME_FAILPOINTS

const bool kEnvironmentSet = [] {
    ::setenv("OEME_FAILPOINTS",
             "env.second=eio@2#1;env.full=enospc,env.bad=nonsense;=eio;env.count=eio#x;"
             "env.files=emfile#1",
             1);
    ::setenv("OEME_WALL_CLOCK_OFFSET_MS", "-1500", 1);
    return true;
}();

TEST(FailpointEnvironment, TheVariableSetsItsPointsAndSkipsTheEntriesThatDoNotRead) {
    ASSERT_TRUE(kEnvironmentSet);
    EXPECT_TRUE(failpoint::pass("env.second"));
    errno = 0;
    EXPECT_FALSE(failpoint::pass("env.second")) << "fires at its second hit";
    EXPECT_EQ(errno, EIO);
    EXPECT_TRUE(failpoint::pass("env.second")) << "and once";

    EXPECT_FALSE(failpoint::pass("env.full"));
    EXPECT_EQ(errno, ENOSPC);
    EXPECT_FALSE(failpoint::pass("env.full")) << "without a count, every hit";

    EXPECT_FALSE(failpoint::pass("env.files"));
    EXPECT_EQ(errno, EMFILE);
    EXPECT_TRUE(failpoint::pass("env.files"));

    EXPECT_TRUE(failpoint::pass("env.bad")) << "an unknown action sets nothing";
    EXPECT_TRUE(failpoint::pass("env.count")) << "a count that is not a number sets nothing";
}

TEST(FailpointEnvironment, TheClockStartsAtItsOffset) {
    ASSERT_TRUE(kEnvironmentSet);
    EXPECT_EQ(failpoint::wall_clock_offset_ns(), -1'500'000'000);
}

#else

TEST(FailpointEnvironment, NeedsABuildWithFailpoints) {
    GTEST_SKIP() << "OEME_FAILPOINTS is off in this build";
}

#endif

} // namespace
} // namespace oeme::core
