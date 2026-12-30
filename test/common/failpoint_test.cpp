// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/common/failpoint.hpp"
#include "oeme/core/common/wall_clock.hpp"

#include <gtest/gtest.h>

#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdint>

namespace oeme::core {
namespace {

#if OEME_FAILPOINTS

class Failpoint : public ::testing::Test {
protected:
    void SetUp() override { failpoint::clear_all(); }
    void TearDown() override { failpoint::clear_all(); }
};

using FailpointDeathTest = Failpoint;

TEST_F(Failpoint, APointNotSetPassesAndCountsItsHits) {
    errno = 0;
    EXPECT_TRUE(failpoint::pass("test.free"));
    EXPECT_TRUE(failpoint::pass("test.free"));
    EXPECT_EQ(errno, 0);
    EXPECT_EQ(failpoint::hits("test.free"), 2U);
    EXPECT_EQ(failpoint::hits("test.never"), 0U);
}

TEST_F(Failpoint, AFailingPointReturnsFalseWithItsErrno) {
    for (const int error : {EIO, ENOSPC, EMFILE}) {
        failpoint::set("test.fail", failpoint::Action::FAIL, error);
        errno = 0;
        EXPECT_FALSE(failpoint::pass("test.fail"));
        EXPECT_EQ(errno, error);
    }
    failpoint::set("test.fail", failpoint::Action::FAIL, 0);
    EXPECT_FALSE(failpoint::pass("test.fail"));
    EXPECT_EQ(errno, EIO) << "a point set to fail without an error fails with EIO";
    EXPECT_TRUE(failpoint::pass("test.other")) << "one point set leaves the others alone";
}

TEST_F(Failpoint, APointFiresFromItsNthHitForKHits) {
    failpoint::set("test.count", failpoint::Action::FAIL, ENOSPC, 3, 2);
    EXPECT_TRUE(failpoint::pass("test.count"));
    EXPECT_TRUE(failpoint::pass("test.count"));
    EXPECT_FALSE(failpoint::pass("test.count"));
    EXPECT_FALSE(failpoint::pass("test.count"));
    EXPECT_TRUE(failpoint::pass("test.count")) << "it fires twice and no more";
    EXPECT_EQ(failpoint::hits("test.count"), 5U);
}

TEST_F(Failpoint, TheNthHitIsCountedFromWhenThePointIsSet) {
    EXPECT_TRUE(failpoint::pass("test.later"));
    EXPECT_TRUE(failpoint::pass("test.later"));
    failpoint::set("test.later", failpoint::Action::FAIL, EIO, 2);
    EXPECT_TRUE(failpoint::pass("test.later")) << "the hits before it was set do not count";
    EXPECT_FALSE(failpoint::pass("test.later"));
    EXPECT_FALSE(failpoint::pass("test.later")) << "without a count it fires every hit after";
    EXPECT_EQ(failpoint::hits("test.later"), 5U) << "the hits keep counting through a set";
}

TEST_F(Failpoint, APointSetAgainCountsItsNthHitAfresh) {
    failpoint::set("test.again", failpoint::Action::FAIL, EIO, 2);
    EXPECT_TRUE(failpoint::pass("test.again"));
    EXPECT_FALSE(failpoint::pass("test.again"));
    failpoint::set("test.again", failpoint::Action::FAIL, EIO, 2);
    EXPECT_TRUE(failpoint::pass("test.again")) << "the hits while it was set before do not count";
    EXPECT_FALSE(failpoint::pass("test.again"));
}

TEST_F(Failpoint, AnEntryReadsAsTheEnvironmentVariableIsWritten) {
    ASSERT_TRUE(failpoint::set("test.entry=enospc@2#1"));
    EXPECT_TRUE(failpoint::pass("test.entry"));
    errno = 0;
    EXPECT_FALSE(failpoint::pass("test.entry"));
    EXPECT_EQ(errno, ENOSPC);
    EXPECT_TRUE(failpoint::pass("test.entry"));

    ASSERT_TRUE(failpoint::set("test.files=emfile"));
    EXPECT_FALSE(failpoint::pass("test.files"));
    EXPECT_EQ(errno, EMFILE);
    ASSERT_TRUE(failpoint::set("test.files=off"));
    EXPECT_TRUE(failpoint::pass("test.files"));
    ASSERT_TRUE(failpoint::set("test.disk=eio"));
    EXPECT_FALSE(failpoint::pass("test.disk"));
    EXPECT_EQ(errno, EIO);

    for (const char* refused : {"test.none", "=eio", "test.x=nonsense", "test.x=eio@",
                                "test.x=eio@two", "test.x=eio#", "test.x=eio#-1", "test.x="}) {
        EXPECT_FALSE(failpoint::set(refused)) << refused;
    }
    EXPECT_TRUE(failpoint::pass("test.x")) << "a refused entry sets nothing";
}

TEST_F(Failpoint, ClearDisarmsAPointAndZeroesItsCount) {
    failpoint::set("test.clear", failpoint::Action::FAIL, EIO);
    EXPECT_FALSE(failpoint::pass("test.clear"));
    failpoint::clear("test.clear");
    EXPECT_EQ(failpoint::hits("test.clear"), 0U);
    EXPECT_TRUE(failpoint::pass("test.clear"));
    failpoint::set("test.clear", failpoint::Action::FAIL, EIO);
    failpoint::set_wall_clock_offset_ns(5);
    failpoint::clear_all();
    EXPECT_TRUE(failpoint::pass("test.clear"));
    EXPECT_EQ(failpoint::wall_clock_offset_ns(), 0);
}

TEST_F(FailpointDeathTest, AbortEndsTheProcessAtThePoint) {
    EXPECT_DEATH(
        {
            failpoint::set("test.abort", failpoint::Action::ABORT);
            static_cast<void>(failpoint::pass("test.abort"));
        },
        "");
}

TEST_F(FailpointDeathTest, KillEndsTheProcessWithSigkill) {
    EXPECT_EXIT(
        {
            failpoint::set("test.kill", failpoint::Action::KILL);
            static_cast<void>(failpoint::pass("test.kill"));
        },
        ::testing::KilledBySignal(SIGKILL), "");
}

TEST_F(Failpoint, TheWallClockMovesByItsOffsetForwardAndBack) {
    const auto system_ns = [] {
        return std::chrono::duration_cast<std::chrono::nanoseconds>(
                   std::chrono::system_clock::now().time_since_epoch())
            .count();
    };
    constexpr std::int64_t kHour = 3'600'000'000'000;
    for (const std::int64_t offset : {kHour, -kHour, std::int64_t{0}}) {
        failpoint::set_wall_clock_offset_ns(offset);
        const std::int64_t before = system_ns();
        const std::int64_t moved = wall_clock_ns();
        const std::int64_t after = system_ns();
        EXPECT_GE(moved, before + offset) << offset;
        EXPECT_LE(moved, after + offset) << offset;
    }
}

TEST_F(Failpoint, ClearAllDropsTheWallClocksFloor) {
    constexpr std::int64_t kHour = 3'600'000'000'000;
    const std::int64_t ahead = wall_clock_reading_ns() + kHour;
    hold_wall_clock_from(ahead);
    EXPECT_GE(wall_clock_ns(), ahead);
    failpoint::clear_all();
    EXPECT_EQ(wall_clock_floor(), 0);
    EXPECT_LT(wall_clock_ns(), ahead);
}

TEST_F(Failpoint, AClockSetBackReadsTheFloorUntilItPassesIt) {
    constexpr std::int64_t kHour = 3'600'000'000'000;
    const std::int64_t stamp = wall_clock_reading_ns();
    failpoint::set_wall_clock_offset_ns(-kHour);
    hold_wall_clock_from(stamp);
    EXPECT_EQ(wall_clock_ns(), stamp);
    EXPECT_EQ(wall_clock_ns(), stamp) << "it stands while the clock is behind";
    EXPECT_LT(wall_clock_reading_ns(), stamp - kHour / 2);
    failpoint::set_wall_clock_offset_ns(kHour);
    EXPECT_GT(wall_clock_ns(), stamp + kHour / 2);
}

#else

TEST(Failpoint, NeedsABuildWithFailpoints) {
    GTEST_SKIP() << "OEME_FAILPOINTS is off in this build";
}

#endif

class WallClockFloor : public ::testing::Test {
protected:
    void SetUp() override { clear_wall_clock_floor(); }
    void TearDown() override { clear_wall_clock_floor(); }
};

TEST_F(WallClockFloor, NoFloorIsTheClocksReading) {
    EXPECT_EQ(wall_clock_floor(), 0);
    const std::int64_t before = wall_clock_reading_ns();
    const std::int64_t read = wall_clock_ns();
    const std::int64_t after = wall_clock_reading_ns();
    EXPECT_GE(read, before);
    EXPECT_LE(read, after);
}

TEST_F(WallClockFloor, TheFloorOnlyRisesAndTheClockReadsNoEarlier) {
    constexpr std::int64_t kHour = 3'600'000'000'000;
    const std::int64_t ahead = wall_clock_reading_ns() + kHour;
    hold_wall_clock_from(ahead);
    EXPECT_EQ(wall_clock_floor(), ahead);
    EXPECT_EQ(wall_clock_ns(), ahead) << "a clock behind the floor reads the floor";
    EXPECT_LT(wall_clock_reading_ns(), ahead) << "the reading itself is not moved";
    hold_wall_clock_from(ahead - kHour);
    hold_wall_clock_from(0);
    EXPECT_EQ(wall_clock_floor(), ahead);
    EXPECT_EQ(wall_clock_ns(), ahead);
    hold_wall_clock_from(ahead + 1);
    EXPECT_EQ(wall_clock_floor(), ahead + 1);
}

TEST_F(WallClockFloor, AFloorInThePastChangesNothing) {
    const std::int64_t past = wall_clock_reading_ns() - 1'000'000'000;
    hold_wall_clock_from(past);
    EXPECT_GT(wall_clock_ns(), past);
    clear_wall_clock_floor();
    EXPECT_EQ(wall_clock_floor(), 0);
}

} // namespace
} // namespace oeme::core
