// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/disruptor/ring_buffer.hpp"
#include "oeme/core/disruptor/sequence.hpp"
#include "oeme/core/disruptor/sequencer.hpp"

#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <thread>
#include <vector>

namespace oeme::core {
namespace {

TEST(SequenceCounter, StartsBeforeTheFirstSlot) {
    const Sequence sequence;
    EXPECT_EQ(sequence.get(), -1);
    EXPECT_EQ(Sequence::kInitial, -1);
}

TEST(SequenceCounter, AddReturnsTheValueAfterTheAddition) {
    Sequence sequence{0};
    EXPECT_EQ(sequence.add_and_get(5), 5);
    EXPECT_EQ(sequence.increment_and_get(), 6);
    EXPECT_EQ(sequence.get(), 6);
}

TEST(SequenceCounter, CompareAndSetOnlyOnAMatch) {
    Sequence sequence{7};
    EXPECT_FALSE(sequence.compare_and_set(6, 99));
    EXPECT_EQ(sequence.get(), 7);
    EXPECT_TRUE(sequence.compare_and_set(7, 99));
    EXPECT_EQ(sequence.get(), 99);
}

TEST(SequenceCounter, OccupiesAWholeIsolationUnit) {
    std::vector<Sequence> sequences(4);
    const auto* first = reinterpret_cast<const char*>(&sequences[0]);
    const auto* second = reinterpret_cast<const char*>(&sequences[1]);
    EXPECT_EQ(second - first, static_cast<std::ptrdiff_t>(kCounterIsolation));
}

TEST(Sequencer, RefusesACapacityThatIsNotAPowerOfTwo) {
    EXPECT_THROW(MultiProducerSequencer{0}, std::invalid_argument);
    EXPECT_THROW(MultiProducerSequencer{1}, std::invalid_argument);
    EXPECT_THROW(MultiProducerSequencer{3}, std::invalid_argument);
    EXPECT_THROW(MultiProducerSequencer{6}, std::invalid_argument);
    EXPECT_THROW(MultiProducerSequencer{1000}, std::invalid_argument);

    EXPECT_NO_THROW(MultiProducerSequencer{2});
    EXPECT_NO_THROW(MultiProducerSequencer{1024});
}

TEST(Sequencer, ClaimsFromZeroUpwards) {
    MultiProducerSequencer sequencer{8};
    EXPECT_EQ(sequencer.cursor(), Sequence::kInitial);
    EXPECT_EQ(sequencer.next(), 0);
    EXPECT_EQ(sequencer.next(), 1);
    EXPECT_EQ(sequencer.next(3), 4) << "a run of n returns the highest of them";
    EXPECT_EQ(sequencer.cursor(), 4);
}

TEST(Sequencer, AClaimedSequenceIsNotYetAvailable) {
    MultiProducerSequencer sequencer{8};
    const std::int64_t claimed = sequencer.next();
    EXPECT_FALSE(sequencer.is_available(claimed))
        << "the cursor moving is not the same as the slot being filled in";
    sequencer.publish(claimed);
    EXPECT_TRUE(sequencer.is_available(claimed));
}

TEST(Sequencer, ScanStopsAtTheFirstHole) {
    MultiProducerSequencer sequencer{16};
    for (int i = 0; i < 6; ++i) {
        static_cast<void>(sequencer.next());
    }
    sequencer.publish(0);
    sequencer.publish(1);
    sequencer.publish(2);
    sequencer.publish(4);
    sequencer.publish(5);

    EXPECT_EQ(sequencer.highest_published(0, 5), 2)
        << "4 and 5 are published but unreachable until 3 is";

    sequencer.publish(3);
    EXPECT_EQ(sequencer.highest_published(0, 5), 5);
}

TEST(Sequencer, ScanReportsNothingWhenTheFirstSequenceIsMissing) {
    MultiProducerSequencer sequencer{16};
    static_cast<void>(sequencer.next(3));
    sequencer.publish(1);
    sequencer.publish(2);
    EXPECT_EQ(sequencer.highest_published(0, 2), -1);
}

TEST(Sequencer, PublishingARunMarksEverySequenceInIt) {
    MultiProducerSequencer sequencer{16};
    static_cast<void>(sequencer.next(5));
    sequencer.publish(0, 4);
    EXPECT_EQ(sequencer.highest_published(0, 4), 4);
}

TEST(Sequencer, ASlotFromThePreviousLapIsNotAvailable) {
    // Slot 0 holds sequences 0 and 8: publishing 0 must not make 8 look ready.
    MultiProducerSequencer sequencer{8};
    Sequence consumer;
    sequencer.add_gating_sequence(consumer);

    static_cast<void>(sequencer.next(8));
    sequencer.publish(0, 7);
    EXPECT_TRUE(sequencer.is_available(0));

    consumer.set(7);
    const std::int64_t claimed = sequencer.next();
    ASSERT_EQ(claimed, 8);
    EXPECT_FALSE(sequencer.is_available(8)) << "same slot, new lap, not yet written";

    sequencer.publish(8);
    EXPECT_TRUE(sequencer.is_available(8));
    EXPECT_FALSE(sequencer.is_available(0)) << "and the old sequence is now stale";
}

TEST(Sequencer, LapsWrapAt32BitsAndTheirCheckHasNoSignedOverflow) {
    // The lap is compared modulo 2^32, so the lap before INT32_MIN is INT32_MAX.
    MultiProducerSequencer sequencer{2};
    constexpr std::int64_t kWrap = std::int64_t{1} << 32; // lap 2^31, INT32_MIN cut to 32 bits
    ASSERT_EQ(sequencer.next(kWrap - 1), kWrap - 2);
    EXPECT_FALSE(sequencer.validate_internal_state())
        << "slots that carry no lap of the cursor's, nor the one before";

    sequencer.publish(kWrap - 3, kWrap - 2); // laps 2^31 - 2 and INT32_MAX
    EXPECT_TRUE(sequencer.validate_internal_state());

    ASSERT_EQ(sequencer.next(2), kWrap);
    sequencer.publish(kWrap - 1);
    EXPECT_FALSE(sequencer.is_available(kWrap));
    EXPECT_TRUE(sequencer.validate_internal_state())
        << "kWrap's slot still carries INT32_MAX, the lap before INT32_MIN";

    sequencer.publish(kWrap);
    EXPECT_TRUE(sequencer.is_available(kWrap));
    EXPECT_FALSE(sequencer.is_available(kWrap - 2)) << "same slot, the lap before";
    EXPECT_TRUE(sequencer.validate_internal_state());
}

TEST(Sequencer, RefusesToOvertakeTheSlowestConsumerByALap) {
    MultiProducerSequencer sequencer{4};
    Sequence consumer;
    sequencer.add_gating_sequence(consumer);

    std::int64_t claimed = 0;
    for (int i = 0; i < 4; ++i) {
        ASSERT_TRUE(sequencer.try_next(1, claimed)) << "at " << i;
    }
    EXPECT_EQ(sequencer.remaining_capacity(), 0);
    EXPECT_FALSE(sequencer.try_next(1, claimed))
        << "slot 0 still holds data the consumer has not read";

    consumer.set(0);
    EXPECT_EQ(sequencer.remaining_capacity(), 1);
    EXPECT_TRUE(sequencer.try_next(1, claimed));
    EXPECT_EQ(claimed, 4);
}

TEST(Sequencer, TheSlowestOfSeveralConsumersIsWhatGates) {
    MultiProducerSequencer sequencer{4};
    Sequence fast;
    Sequence slow;
    sequencer.add_gating_sequence(fast);
    sequencer.add_gating_sequence(slow);

    std::int64_t claimed = 0;
    for (int i = 0; i < 4; ++i) {
        ASSERT_TRUE(sequencer.try_next(1, claimed));
    }
    fast.set(3);
    EXPECT_FALSE(sequencer.try_next(1, claimed)) << "the slow one has read nothing";
    slow.set(0);
    EXPECT_TRUE(sequencer.try_next(1, claimed));
}

TEST(Sequencer, ABlockingClaimWaitsForTheConsumerRatherThanFailing) {
    MultiProducerSequencer sequencer{4};
    Sequence consumer;
    sequencer.add_gating_sequence(consumer);

    static_cast<void>(sequencer.next(4));

    std::atomic<bool> claimed{false};
    std::thread producer{[&] {
        static_cast<void>(sequencer.next());
        claimed.store(true, std::memory_order_release);
    }};

    while (sequencer.cursor() < 4) {
        std::this_thread::yield();
    }
    EXPECT_FALSE(claimed.load(std::memory_order_acquire));

    consumer.set(0);
    producer.join();
    EXPECT_TRUE(claimed.load(std::memory_order_acquire));
}

TEST(RingBufferSlots, ASlotIsReusedExactlyOncePerLap) {
    RingBuffer<std::int64_t> ring{8};
    EXPECT_EQ(&ring[0], &ring[8]);
    EXPECT_EQ(&ring[3], &ring[11]);
    EXPECT_NE(&ring[0], &ring[1]);
}

TEST(RingBufferSlots, PublishEventClaimsFillsAndPublishes) {
    RingBuffer<std::int64_t> ring{8};
    const std::int64_t sequence =
        ring.publish_event([](std::int64_t& slot, std::int64_t s) { slot = s * 10; });
    EXPECT_EQ(sequence, 0);
    EXPECT_TRUE(ring.sequencer().is_available(0));
    EXPECT_EQ(ring[0], 0);

    EXPECT_EQ(ring.publish_event([](std::int64_t& slot, std::int64_t s) { slot = s * 10; }), 1);
    EXPECT_EQ(ring[1], 10);
}

struct Message {
    std::int32_t producer = -1;
    std::int32_t counter = -1;
};

TEST(RingBufferConcurrency, DeliversEveryMessageExactlyOnce) {
    constexpr std::int32_t kProducers = 4;
    constexpr std::int32_t kPerProducer = 25'000;
    constexpr std::int64_t kTotal = kProducers * kPerProducer;

    // Small, so the ring fills and the back-pressure path runs.
    RingBuffer<Message> ring{256};
    MultiProducerSequencer& sequencer = ring.sequencer();

    Sequence consumed;
    sequencer.add_gating_sequence(consumed);

    std::vector<std::thread> producers;
    producers.reserve(static_cast<std::size_t>(kProducers));
    for (std::int32_t p = 0; p < kProducers; ++p) {
        producers.emplace_back([&, p] {
            for (std::int32_t i = 0; i < kPerProducer; ++i) {
                const std::int64_t sequence = sequencer.next();
                ring[sequence] = Message{.producer = p, .counter = i};
                if ((i & 0x3F) == 0) {
                    std::this_thread::yield();
                }
                sequencer.publish(sequence);
            }
        });
    }

    std::vector<std::vector<std::int32_t>> received(static_cast<std::size_t>(kProducers));
    for (auto& per_producer : received) {
        per_producer.reserve(static_cast<std::size_t>(kPerProducer));
    }

    std::int64_t next = 0;
    while (next < kTotal) {
        const std::int64_t cursor = sequencer.cursor();
        if (cursor < next) {
            std::this_thread::yield();
            continue;
        }
        const std::int64_t highest = sequencer.highest_published(next, cursor);
        if (highest < next) {
            std::this_thread::yield();
            continue;
        }
        for (std::int64_t sequence = next; sequence <= highest; ++sequence) {
            const Message& message = ring[sequence];
            ASSERT_GE(message.producer, 0) << "read a slot nobody filled in, at " << sequence;
            ASSERT_LT(message.producer, kProducers) << "at " << sequence;
            received[static_cast<std::size_t>(message.producer)].push_back(message.counter);
        }
        next = highest + 1;
        consumed.set(highest);
    }

    for (std::thread& producer : producers) {
        producer.join();
    }

    for (std::int32_t p = 0; p < kProducers; ++p) {
        std::vector<std::int32_t>& counters = received[static_cast<std::size_t>(p)];
        ASSERT_EQ(counters.size(), static_cast<std::size_t>(kPerProducer)) << "producer " << p;
        for (std::int32_t i = 0; i < kPerProducer; ++i) {
            ASSERT_EQ(counters[static_cast<std::size_t>(i)], i) << "producer " << p << ", at " << i;
        }
    }

    EXPECT_TRUE(sequencer.validate_internal_state());
}

} // namespace
} // namespace oeme::core
