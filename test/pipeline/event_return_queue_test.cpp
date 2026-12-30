// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/pipeline/event_return_queue.hpp"

#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <thread>
#include <vector>

namespace oeme::core {
namespace {

TEST(EventReturnQueue, RefusesACapacityThatIsNotAPowerOfTwo) {
    EXPECT_THROW(EventReturnQueue{0}, std::invalid_argument);
    EXPECT_THROW(EventReturnQueue{1}, std::invalid_argument);
    EXPECT_THROW(EventReturnQueue{6}, std::invalid_argument);
    EXPECT_NO_THROW(EventReturnQueue{2});
    EXPECT_NO_THROW(EventReturnQueue{1024});
}

TEST(EventReturnQueue, HandsBackInTheOrderItWasGiven) {
    EventReturnQueue queue{8};
    EventRef out = kNoEvent;

    EXPECT_FALSE(queue.pop(out)) << "empty";
    for (EventRef ref = 0; ref < 5; ++ref) {
        EXPECT_TRUE(queue.push(ref));
    }
    EXPECT_EQ(queue.size(), 5U);

    for (EventRef ref = 0; ref < 5; ++ref) {
        ASSERT_TRUE(queue.pop(out));
        EXPECT_EQ(out, ref);
    }
    EXPECT_FALSE(queue.pop(out));
    EXPECT_EQ(queue.size(), 0U);
}

TEST(EventReturnQueue, RefusesToOverflowRatherThanOverwrite) {
    EventReturnQueue queue{4};
    for (EventRef ref = 0; ref < 4; ++ref) {
        ASSERT_TRUE(queue.push(ref));
    }
    EXPECT_FALSE(queue.push(99)) << "a chain must never be dropped on the floor";

    EventRef out = kNoEvent;
    ASSERT_TRUE(queue.pop(out));
    EXPECT_EQ(out, 0U);
    EXPECT_TRUE(queue.push(99)) << "and room comes back as soon as one is taken";
}

TEST(EventReturnQueue, WrapsWithoutLosingAnything) {
    EventReturnQueue queue{4};
    EventRef out = kNoEvent;
    for (EventRef ref = 0; ref < 100; ++ref) {
        ASSERT_TRUE(queue.push(ref));
        ASSERT_TRUE(queue.pop(out));
        ASSERT_EQ(out, ref);
    }
}

TEST(EventReturnQueue, DeliversEveryChainExactlyOnceAcrossThreads) {
    constexpr EventRef kCount = 200'000;
    EventReturnQueue queue{64};

    std::vector<EventRef> received;
    received.reserve(kCount);

    std::thread producer{[&] {
        for (EventRef ref = 0; ref < kCount; ++ref) {
            while (!queue.push(ref)) {
                std::this_thread::yield();
            }
        }
    }};

    EventRef out = kNoEvent;
    while (received.size() < kCount) {
        if (queue.pop(out)) {
            received.push_back(out);
        } else {
            std::this_thread::yield();
        }
    }
    producer.join();

    ASSERT_EQ(received.size(), kCount);
    for (EventRef ref = 0; ref < kCount; ++ref) {
        ASSERT_EQ(received[ref], ref) << "at " << ref;
    }
}

TEST(EventReturnQueue, TakesSeveralAtOnceOldestFirstAndNoMoreThanItHasRoomFor) {
    EventReturnQueue queue{8};
    std::array<EventRef, 3> into{};

    EXPECT_EQ(queue.pop_some(into), 0U) << "empty";

    for (EventRef ref = 10; ref < 15; ++ref) {
        ASSERT_TRUE(queue.push(ref));
    }
    ASSERT_EQ(queue.pop_some(into), 3U) << "five waiting, room for three";
    EXPECT_EQ(into, (std::array<EventRef, 3>{10, 11, 12}));
    EXPECT_EQ(queue.size(), 2U) << "the three are taken, the two are not";

    into = {};
    ASSERT_EQ(queue.pop_some(into), 2U);
    EXPECT_EQ(into[0], 13U);
    EXPECT_EQ(into[1], 14U);
    EXPECT_EQ(queue.size(), 0U);
    EXPECT_EQ(queue.pop_some(into), 0U);
}

TEST(EventReturnQueue, TakesSeveralAcrossTheWrap) {
    EventReturnQueue queue{4};
    std::array<EventRef, 4> into{};
    for (EventRef ref = 0; ref < 3; ++ref) {
        ASSERT_TRUE(queue.push(ref));
    }
    ASSERT_EQ(queue.pop_some(into), 3U);

    // The next four occupy slots 3, 0, 1, 2.
    for (EventRef ref = 100; ref < 104; ++ref) {
        ASSERT_TRUE(queue.push(ref));
    }
    ASSERT_EQ(queue.pop_some(into), 4U);
    EXPECT_EQ(into, (std::array<EventRef, 4>{100, 101, 102, 103}));
}

TEST(EventReturnQueue, SeesWhatWasPushedAfterItLastLooked) {
    EventReturnQueue queue{8};
    EventRef out = kNoEvent;
    ASSERT_TRUE(queue.push(1));
    ASSERT_TRUE(queue.pop(out));
    EXPECT_FALSE(queue.pop(out));

    ASSERT_TRUE(queue.push(2));
    ASSERT_TRUE(queue.push(3));
    ASSERT_TRUE(queue.pop(out));
    EXPECT_EQ(out, 2U);
    ASSERT_TRUE(queue.pop(out));
    EXPECT_EQ(out, 3U);
}

TEST(EventReturnQueue, FindsTheRoomTakenAfterItLastLooked) {
    EventReturnQueue queue{4};
    for (EventRef ref = 0; ref < 4; ++ref) {
        ASSERT_TRUE(queue.push(ref));
    }
    EXPECT_FALSE(queue.push(4)) << "full";

    std::array<EventRef, 2> into{};
    ASSERT_EQ(queue.pop_some(into), 2U);
    EXPECT_TRUE(queue.push(4));
    EXPECT_TRUE(queue.push(5));
    EXPECT_FALSE(queue.push(6)) << "two taken, two pushed, full again";
}

TEST(EventReturnQueue, TakingSeveralDeliversEveryChainExactlyOnceAcrossThreads) {
    constexpr EventRef kCount = 200'000;
    EventReturnQueue queue{64};

    std::vector<EventRef> received;
    received.reserve(kCount);

    std::thread producer{[&] {
        for (EventRef ref = 0; ref < kCount; ++ref) {
            while (!queue.push(ref)) {
                std::this_thread::yield();
            }
        }
    }};

    std::array<EventRef, 7> into{};
    while (received.size() < kCount) {
        const std::size_t count = queue.pop_some(into);
        if (count == 0) {
            std::this_thread::yield();
        }
        received.insert(received.end(), into.begin(),
                        into.begin() + static_cast<std::ptrdiff_t>(count));
    }
    producer.join();

    ASSERT_EQ(received.size(), kCount);
    for (EventRef ref = 0; ref < kCount; ++ref) {
        ASSERT_EQ(received[ref], ref) << "at " << ref;
    }
}

} // namespace
} // namespace oeme::core
