// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/disruptor/ring_buffer.hpp"
#include "oeme/core/disruptor/sequence.hpp"
#include "oeme/core/disruptor/sequence_barrier.hpp"
#include "oeme/core/disruptor/sequencer.hpp"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <limits>
#include <thread>
#include <vector>

namespace oeme::core {
namespace {

using namespace std::chrono_literals;

constexpr WaitSpec busy(int spin_limit = 4) {
    return WaitSpec{.strategy = CoreWaitStrategy::BUSY_SPIN, .spin_limit = spin_limit};
}

TEST(WaitSpecTable, OnlyYieldingYieldsAndOnlyBlockingBlocks) {
    EXPECT_EQ(
        (WaitSpec{.strategy = CoreWaitStrategy::BUSY_SPIN, .spin_limit = 1'000}.yield_limit()), 0);
    EXPECT_EQ((WaitSpec{.strategy = CoreWaitStrategy::YIELDING, .spin_limit = 1'000}.yield_limit()),
              500)
        << "after half the spin budget";
    EXPECT_EQ((WaitSpec{.strategy = CoreWaitStrategy::BLOCKING, .spin_limit = 1'000}.yield_limit()),
              0);

    EXPECT_FALSE((WaitSpec{.strategy = CoreWaitStrategy::BUSY_SPIN}.blocks()));
    EXPECT_FALSE((WaitSpec{.strategy = CoreWaitStrategy::YIELDING}.blocks()));
    EXPECT_TRUE((WaitSpec{.strategy = CoreWaitStrategy::BLOCKING}.blocks()));
    EXPECT_FALSE((WaitSpec{.strategy = CoreWaitStrategy::SECOND_STEP_NO_WAIT}.blocks()));
}

TEST(WaitSpecTable, SpinBudgetsAreTheOnesTheSpecificationNames) {
    EXPECT_EQ(WaitSpec::grouping(CoreWaitStrategy::BLOCKING).spin_limit, 1'000);
    EXPECT_EQ(WaitSpec::risk_master(CoreWaitStrategy::BLOCKING).spin_limit, 5'000);
    EXPECT_EQ(WaitSpec::slave().spin_limit, 0);
    EXPECT_EQ(WaitSpec::slave().strategy, CoreWaitStrategy::SECOND_STEP_NO_WAIT);
}

TEST(Barrier, WithNoDependentsItWatchesTheProducers) {
    MultiProducerSequencer sequencer{16};
    SequenceBarrier barrier{sequencer, {}, busy()};

    EXPECT_EQ(barrier.cursor(), Sequence::kInitial);
    static_cast<void>(sequencer.next(3));
    EXPECT_EQ(barrier.cursor(), 2);
}

TEST(Barrier, WithDependentsItWatchesTheSlowestOfThem) {
    MultiProducerSequencer sequencer{16};
    Sequence fast;
    Sequence slow;
    SequenceBarrier barrier{sequencer, {&fast, &slow}, busy()};

    static_cast<void>(sequencer.next(10));
    sequencer.publish(0, 9);

    fast.set(9);
    EXPECT_EQ(barrier.cursor(), Sequence::kInitial) << "the slow one has finished nothing";
    slow.set(4);
    EXPECT_EQ(barrier.cursor(), 4);
    slow.set(9);
    EXPECT_EQ(barrier.cursor(), 9);
}

TEST(Barrier, AnswersWithWhatIsPublished) {
    MultiProducerSequencer sequencer{16};
    SequenceBarrier barrier{sequencer, {}, busy()};

    static_cast<void>(sequencer.next(5));
    sequencer.publish(0, 4);
    EXPECT_EQ(barrier.wait_for(0), 4) << "the whole batch, not just the one asked for";
}

TEST(Barrier, StopsAtAHoleEvenWhenTheCursorIsPastIt) {
    MultiProducerSequencer sequencer{16};
    SequenceBarrier barrier{sequencer, {}, busy()};

    static_cast<void>(sequencer.next(5));
    sequencer.publish(0);
    sequencer.publish(1);
    sequencer.publish(3);
    sequencer.publish(4);

    EXPECT_EQ(barrier.wait_for(0), 1) << "a claimed cursor is not a published slot";
}

TEST(Barrier, ReturnsLessThanRequestedRatherThanWaitingForever) {
    MultiProducerSequencer sequencer{16};
    SequenceBarrier barrier{sequencer, {}, busy()};

    static_cast<void>(sequencer.next(2));
    sequencer.publish(0, 1);

    EXPECT_EQ(barrier.wait_for(5), 1);
}

TEST(Barrier, ReturnsTheInitialSequenceWhenNothingHasBeenPublishedAtAll) {
    MultiProducerSequencer sequencer{16};
    SequenceBarrier barrier{sequencer, {}, busy()};
    EXPECT_EQ(barrier.wait_for(0), Sequence::kInitial);
}

TEST(Barrier, TheSlaveNeverWaits) {
    MultiProducerSequencer sequencer{16};
    SequenceBarrier barrier{sequencer, {}, WaitSpec::slave()};

    const auto started = std::chrono::steady_clock::now();
    EXPECT_EQ(barrier.wait_for(100), Sequence::kInitial);
    const auto elapsed = std::chrono::steady_clock::now() - started;

    // Loose bound: a loaded host may take the thread away for a while.
    EXPECT_LT(elapsed, 1s);
}

TEST(Barrier, AnAlertedBarrierAnswersNothingAndSaysSo) {
    MultiProducerSequencer sequencer{16};
    SequenceBarrier barrier{sequencer, {}, busy()};

    static_cast<void>(sequencer.next());
    sequencer.publish(0);
    ASSERT_EQ(barrier.wait_for(0), 0);

    barrier.alert();
    EXPECT_TRUE(barrier.alerted());
    EXPECT_EQ(barrier.wait_for(0), SequenceBarrier::kAlerted)
        << "even though the sequence is there to be had";

    barrier.clear_alert();
    EXPECT_FALSE(barrier.alerted());
    EXPECT_EQ(barrier.wait_for(0), 0);
}

TEST(Barrier, AnAlertReachesAStageAlreadyParked) {
    MultiProducerSequencer sequencer{16};

    SequenceBarrier barrier{sequencer,
                            {},
                            WaitSpec{.strategy = CoreWaitStrategy::BLOCKING,
                                     .spin_limit = 1,
                                     .park_timeout = std::chrono::seconds{5}}};

    std::atomic<std::int64_t> answer{0};
    std::thread stage{[&] { answer.store(barrier.wait_for(0), std::memory_order_release); }};

    // Long enough that the thread is parked rather than still spinning up.
    std::this_thread::sleep_for(20ms);
    barrier.alert();
    stage.join();

    EXPECT_EQ(answer.load(std::memory_order_acquire), SequenceBarrier::kAlerted);
}

TEST(Barrier, APublicationWakesAParkedStage) {
    MultiProducerSequencer sequencer{16};

    SequenceBarrier barrier{sequencer,
                            {},
                            WaitSpec{.strategy = CoreWaitStrategy::BLOCKING,
                                     .spin_limit = 1,
                                     .park_timeout = std::chrono::seconds{30}}};

    std::atomic<std::int64_t> answer{-99};
    std::thread stage{[&] {
        std::int64_t got = Sequence::kInitial;
        while (got < 0) {
            got = barrier.wait_for(0);
        }
        answer.store(got, std::memory_order_release);
    }};

    std::this_thread::sleep_for(20ms);
    const auto published_at = std::chrono::steady_clock::now();
    sequencer.publish(sequencer.next());
    stage.join();
    const auto woke_after = std::chrono::steady_clock::now() - published_at;

    EXPECT_EQ(answer.load(std::memory_order_acquire), 0);

    // The park is 30 s: a much earlier return means the publication woke it.
    EXPECT_LT(woke_after, 10s) << "it was not woken; it timed out and looked again";
}

TEST(Barrier, AParkedStageComesBackOnItsOwnWithoutAPublication) {
    MultiProducerSequencer sequencer{16};
    SequenceBarrier barrier{sequencer,
                            {},
                            WaitSpec{.strategy = CoreWaitStrategy::BLOCKING,
                                     .spin_limit = 3,
                                     .park_timeout = std::chrono::milliseconds{1}}};

    const auto started = std::chrono::steady_clock::now();
    const std::int64_t answer = barrier.wait_for(0);
    const auto elapsed = std::chrono::steady_clock::now() - started;

    EXPECT_EQ(answer, Sequence::kInitial) << "nothing was published, and it said so";
    EXPECT_LT(elapsed, 2s) << "it came back rather than parking for good";
}

TEST(Barrier, ABlockingWaitParksOnceAndThenAnswers) {
    MultiProducerSequencer sequencer{16};
    SequenceBarrier barrier{sequencer,
                            {},
                            WaitSpec{.strategy = CoreWaitStrategy::BLOCKING,
                                     .spin_limit = 1'000,
                                     .park_timeout = std::chrono::milliseconds{5}}};

    const auto started = std::chrono::steady_clock::now();
    const std::int64_t answer = barrier.wait_for(0);
    const auto elapsed = std::chrono::steady_clock::now() - started;

    EXPECT_EQ(answer, Sequence::kInitial);
    EXPECT_EQ(barrier.last_spin(), 1) << "an idle stage parks without spinning";
    // Half of what a thousand five-millisecond parks would take: room for a loaded host.
    EXPECT_LT(elapsed, 2500ms) << "a thousand five-millisecond parks would be five seconds";
}

TEST(Barrier, ABlockingStageThatHasBeenBusySpinsBeforeItParks) {
    MultiProducerSequencer sequencer{16};
    Sequence upstream;
    SequenceBarrier barrier{sequencer,
                            {&upstream},
                            WaitSpec{.strategy = CoreWaitStrategy::BLOCKING,
                                     .spin_limit = std::numeric_limits<int>::max(),
                                     .park_timeout = std::chrono::seconds{30}}};

    sequencer.publish(sequencer.next());
    sequencer.publish(sequencer.next());

    upstream.set(0);
    ASSERT_EQ(barrier.wait_for(0), 0);
    ASSERT_FALSE(barrier.idle()) << "it has just had something to answer with";

    std::atomic<std::int64_t> answer{-99};
    std::thread stage{[&] { answer.store(barrier.wait_for(1), std::memory_order_release); }};

    std::this_thread::sleep_for(20ms);
    const auto moved_at = std::chrono::steady_clock::now();
    upstream.set(1);
    stage.join();
    const auto seen_after = std::chrono::steady_clock::now() - moved_at;

    EXPECT_EQ(answer.load(std::memory_order_acquire), 1);
    // A park would last 30 s; the bound leaves a loaded host room.
    EXPECT_LT(seen_after, 10s) << "it parked at once instead of spinning";
}

TEST(Barrier, AnIdleBlockingStageParksWithoutSpinning) {
    MultiProducerSequencer sequencer{16};
    SequenceBarrier barrier{sequencer,
                            {},
                            WaitSpec{.strategy = CoreWaitStrategy::BLOCKING,
                                     .spin_limit = std::numeric_limits<int>::max(),
                                     .park_timeout = std::chrono::milliseconds{1}}};
    ASSERT_TRUE(barrier.idle());

    const auto started = std::chrono::steady_clock::now();
    EXPECT_EQ(barrier.wait_for(0), Sequence::kInitial);
    EXPECT_EQ(barrier.last_spin(), 1) << "it was let spin before parking";
    // Spinning the whole budget takes seconds; one park, a millisecond and what the host adds.
    EXPECT_LT(std::chrono::steady_clock::now() - started, 3s) << "it spun before parking";
    EXPECT_TRUE(barrier.idle());
}

TEST(Barrier, AParkThatRunsOutWithNothingMakesTheStageIdle) {
    MultiProducerSequencer sequencer{16};
    SequenceBarrier barrier{sequencer,
                            {},
                            WaitSpec{.strategy = CoreWaitStrategy::BLOCKING,
                                     .spin_limit = 1'000,
                                     .park_timeout = std::chrono::milliseconds{1}}};

    sequencer.publish(sequencer.next());
    ASSERT_EQ(barrier.wait_for(0), 0);
    ASSERT_FALSE(barrier.idle());

    EXPECT_EQ(barrier.wait_for(1), 0) << "nothing more was published";
    EXPECT_TRUE(barrier.idle()) << "so its next wait parks at once";
}

TEST(Barrier, AStageBehindAnotherTrustsItRatherThanRescanning) {
    MultiProducerSequencer sequencer{16};
    for (int i = 0; i < 6; ++i) {
        static_cast<void>(sequencer.next());
    }
    for (std::int64_t s : {0, 1, 2, 4, 5}) {
        sequencer.publish(s);
    }
    Sequence upstream;
    upstream.set(5);
    SequenceBarrier behind{sequencer, {&upstream}, busy()};
    EXPECT_EQ(behind.wait_for(0), 5);

    SequenceBarrier first{sequencer, {}, busy()};
    EXPECT_EQ(first.wait_for(0), 2)
        << "the stage that watches the producers still stops at the hole";
}

TEST(Barrier, TracksAnUpstreamStageRatherThanTheProducers) {
    RingBuffer<std::int64_t> ring{64};
    MultiProducerSequencer& sequencer = ring.sequencer();

    Sequence upstream;
    SequenceBarrier barrier{sequencer, {&upstream}, busy()};

    for (int i = 0; i < 20; ++i) {
        const std::int64_t sequence = sequencer.next();
        ring[sequence] = sequence * 2;
        sequencer.publish(sequence);
    }

    EXPECT_EQ(barrier.wait_for(0), Sequence::kInitial)
        << "published, but the stage before this one has not passed it";

    upstream.set(7);
    EXPECT_EQ(barrier.wait_for(0), 7);
    EXPECT_EQ(ring[7], 14);

    upstream.set(19);
    EXPECT_EQ(barrier.wait_for(8), 19);
}

constexpr int kLongBudget = 100'000'000;

WaitSpec blocking(int spin_limit, std::chrono::nanoseconds park) {
    return WaitSpec{
        .strategy = CoreWaitStrategy::BLOCKING, .spin_limit = spin_limit, .park_timeout = park};
}

std::int64_t answered_while_spinning(SequenceBarrier& barrier,
                                     Sequence& upstream,
                                     std::int64_t wanted) {
    std::atomic<std::int64_t> answer{-99};
    std::atomic<bool> waiting{false};
    std::thread stage{[&] {
        waiting.store(true, std::memory_order_release);
        answer.store(barrier.wait_for(wanted), std::memory_order_release);
    }};
    while (!waiting.load(std::memory_order_acquire)) {
        std::this_thread::yield();
    }
    std::this_thread::sleep_for(1ms);
    upstream.set(wanted);
    stage.join();
    return answer.load(std::memory_order_acquire);
}

TEST(Barrier, TheSpinDoublesUpToSixteenTimesTheStagesBudget) {
    EXPECT_EQ(SequenceBarrier::adapted(1'000, 1'000), 2'000);
    EXPECT_EQ(SequenceBarrier::adapted(4'000, 1'000), 8'000);
    EXPECT_EQ(SequenceBarrier::adapted(12'000, 1'000), 16'000) << "never past sixteen times it";
    EXPECT_EQ(SequenceBarrier::adapted(16'000, 1'000), 16'000);
    static_assert(SequenceBarrier::adapted(5'000, 5'000) == 10'000, "usable where a constant is");
}

TEST(Barrier, AWaitAnsweredWhileSpinningDoublesTheNextSpin) {
    MultiProducerSequencer sequencer{64};
    Sequence upstream;
    SequenceBarrier barrier{sequencer, {&upstream}, blocking(kLongBudget, 5s)};
    for (int i = 0; i < 8; ++i) {
        sequencer.publish(sequencer.next());
    }
    EXPECT_EQ(barrier.spin_budget(), kLongBudget) << "it starts at the stage's own budget";

    upstream.set(0);
    ASSERT_EQ(barrier.wait_for(0), 0);
    EXPECT_EQ(barrier.spin_budget(), kLongBudget)
        << "a wait answered before any spin is no evidence either way";

    ASSERT_EQ(answered_while_spinning(barrier, upstream, 1), 1);
    EXPECT_EQ(barrier.spin_budget(), 2 * std::int64_t{kLongBudget});

    ASSERT_EQ(answered_while_spinning(barrier, upstream, 2), 2);
    EXPECT_EQ(barrier.last_spin(), 2 * std::int64_t{kLongBudget});
}

TEST(Barrier, TheSpinGrowsNoFurtherThanSixteenTimesItsBudget) {
    MultiProducerSequencer sequencer{64};
    Sequence upstream;
    SequenceBarrier barrier{sequencer, {&upstream}, blocking(kLongBudget, 5s)};
    for (int i = 0; i < 16; ++i) {
        sequencer.publish(sequencer.next());
    }
    upstream.set(0);
    ASSERT_EQ(barrier.wait_for(0), 0);

    for (std::int64_t wanted = 1; wanted <= 6; ++wanted) {
        ASSERT_EQ(answered_while_spinning(barrier, upstream, wanted), wanted);
    }
    EXPECT_EQ(barrier.spin_budget(), SequenceBarrier::kAdaptiveCeiling * kLongBudget);
}

TEST(Barrier, AParkThatRunsOutWithNothingPutsTheSpinBackToItsBudget) {
    MultiProducerSequencer sequencer{64};
    Sequence upstream;
    SequenceBarrier barrier{sequencer, {&upstream}, blocking(kLongBudget, 1ms)};
    for (int i = 0; i < 8; ++i) {
        sequencer.publish(sequencer.next());
    }
    upstream.set(0);
    ASSERT_EQ(barrier.wait_for(0), 0);
    ASSERT_EQ(answered_while_spinning(barrier, upstream, 1), 1);
    ASSERT_EQ(barrier.spin_budget(), 2 * std::int64_t{kLongBudget});

    EXPECT_EQ(barrier.wait_for(2), 1);
    EXPECT_TRUE(barrier.idle());
    EXPECT_EQ(barrier.spin_budget(), kLongBudget) << "the traffic has thinned";

    EXPECT_EQ(barrier.wait_for(2), 1);
    EXPECT_EQ(barrier.last_spin(), 1);
}

TEST(Barrier, AWaitAPublicationWokeFromItsParkLeavesTheSpinAlone) {
    MultiProducerSequencer sequencer{64};
    SequenceBarrier barrier{sequencer, {}, blocking(kLongBudget, 5s)};
    std::thread producer{[&sequencer] {
        std::this_thread::sleep_for(50ms);
        sequencer.publish(sequencer.next());
    }};
    EXPECT_EQ(barrier.wait_for(0), 0)
        << "an idle stage parks at once, and the publication wakes it";
    producer.join();
    EXPECT_EQ(barrier.last_spin(), 1);
    EXPECT_EQ(barrier.spin_budget(), kLongBudget);
}

TEST(Barrier, OnlyABlockingStageAdaptsItsSpin) {
    MultiProducerSequencer sequencer{64};
    Sequence upstream;
    SequenceBarrier barrier{
        sequencer,
        {&upstream},
        WaitSpec{.strategy = CoreWaitStrategy::BUSY_SPIN, .spin_limit = kLongBudget}};
    for (int i = 0; i < 8; ++i) {
        sequencer.publish(sequencer.next());
    }
    upstream.set(0);
    ASSERT_EQ(barrier.wait_for(0), 0);
    ASSERT_EQ(answered_while_spinning(barrier, upstream, 1), 1);
    EXPECT_EQ(barrier.spin_budget(), kLongBudget)
        << "a spinning or yielding stage spins its budget as it is";
}

} // namespace
} // namespace oeme::core
