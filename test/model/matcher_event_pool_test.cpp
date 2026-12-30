// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/model/matcher_event_pool.hpp"

#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <set>
#include <vector>

namespace oeme::core {
namespace {

TEST(MatcherEventPool, StartsFullyFree) {
    const MatcherEventPool pool{8};
    EXPECT_GE(pool.capacity(), 8U);
    EXPECT_EQ(pool.in_use(), 0U);
    EXPECT_TRUE(pool.validate_internal_state());
}

TEST(MatcherEventPool, AcquireHandsOutDistinctNodes) {
    MatcherEventPool pool{8};
    std::set<EventRef> seen;
    for (int i = 0; i < 8; ++i) {
        EXPECT_TRUE(seen.insert(pool.acquire()).second);
    }
    EXPECT_EQ(pool.in_use(), 8U);
    EXPECT_TRUE(pool.validate_internal_state());
}

TEST(MatcherEventPool, AcquiredNodesAreReset) {
    MatcherEventPool pool{2};

    const EventRef first = pool.acquire();
    MatcherTradeEvent& used = pool[first];
    used.price = 101;
    used.size = 7;
    used.bidder_hold_price = 12'345;
    used.matched_order_id = 55;
    used.matched_order_uid = 9'999;
    used.section = 3;
    used.event_type = MatcherEventType::REDUCE;
    used.active_order_completed = true;
    used.matched_order_completed = true;
    used.reason = RejectReason::SELF_TRADE;
    used.trade_id = 41;
    pool.release_chain(first);

    const EventRef reused = pool.acquire();
    ASSERT_EQ(reused, first) << "the test needs the same slot back to be meaningful";

    const MatcherTradeEvent& node = pool[reused];
    EXPECT_EQ(node.price, 0);
    EXPECT_EQ(node.size, 0);
    EXPECT_EQ(node.bidder_hold_price, 0);
    EXPECT_EQ(node.matched_order_id, 0);
    EXPECT_EQ(node.matched_order_uid, 0);
    EXPECT_EQ(node.section, 0);
    EXPECT_EQ(node.event_type, MatcherEventType::TRADE);
    EXPECT_FALSE(node.active_order_completed);
    EXPECT_FALSE(node.matched_order_completed);
    EXPECT_EQ(node.reason, RejectReason::NONE);
    EXPECT_EQ(node.trade_id, 0);
    EXPECT_EQ(node.next, kNoEvent);
}

TEST(MatcherEventPool, GrowsWhenDry) {
    MatcherEventPool pool{2};
    std::vector<EventRef> refs;
    for (int i = 0; i < 10; ++i) {
        refs.push_back(pool.acquire());
    }

    EXPECT_GE(pool.capacity(), 10U);
    EXPECT_EQ(pool.in_use(), 10U);
    EXPECT_TRUE(pool.validate_internal_state());

    for (std::size_t i = 0; i < refs.size(); ++i) {
        pool[refs[i]].size = static_cast<std::int64_t>(i);
    }
    for (std::size_t i = 0; i < refs.size(); ++i) {
        EXPECT_EQ(pool[refs[i]].size, static_cast<std::int64_t>(i));
    }
}

TEST(MatcherEventPool, ReleasingAChainReturnsEveryNode) {
    MatcherEventPool pool{16};

    EventChain chain;
    for (int i = 0; i < 5; ++i) {
        chain.append(pool, pool.acquire());
    }
    ASSERT_EQ(pool.in_use(), 5U);
    ASSERT_EQ(chain_length(pool, chain.head()), 5U);

    pool.release_chain(chain.head());
    EXPECT_EQ(pool.in_use(), 0U);
    EXPECT_TRUE(pool.validate_internal_state());
}

TEST(MatcherEventPool, ReleasingNothingIsSafe) {
    MatcherEventPool pool{4};
    pool.release_chain(kNoEvent);
    EXPECT_EQ(pool.in_use(), 0U);
    EXPECT_TRUE(pool.validate_internal_state());
}

TEST(MatcherEventPool, SurvivesManyAcquireReleaseCycles) {
    MatcherEventPool pool{32};
    const std::size_t initial_capacity = pool.capacity();

    for (int cycle = 0; cycle < 100; ++cycle) {
        EventChain chain;
        for (int i = 0; i < 20; ++i) {
            chain.append(pool, pool.acquire());
        }
        pool.release_chain(chain.head());
    }

    EXPECT_EQ(pool.in_use(), 0U);
    EXPECT_EQ(pool.capacity(), initial_capacity) << "steady-state reuse must not grow the pool";
    EXPECT_TRUE(pool.validate_internal_state());
}

TEST(EventChain, StartsEmpty) {
    const EventChain chain;
    EXPECT_TRUE(chain.empty());
    EXPECT_EQ(chain.head(), kNoEvent);
}

TEST(EventChain, AppendPreservesMatchingOrder) {
    MatcherEventPool pool{8};
    EventChain chain;

    for (std::int64_t i = 1; i <= 3; ++i) {
        const EventRef node = pool.acquire();
        pool[node].event_type = MatcherEventType::TRADE;
        pool[node].trade_id = 1;
        pool[node].size = i;
        chain.append(pool, node);
    }

    std::vector<std::int64_t> order;
    for (EventRef ref = chain.head(); ref != kNoEvent; ref = pool[ref].next) {
        order.push_back(pool[ref].size);
    }
    EXPECT_EQ(order, (std::vector<std::int64_t>{1, 2, 3}));
}

TEST(EventChain, PrependPutsRejectFirst) {
    MatcherEventPool pool{8};
    EventChain chain;

    for (std::int64_t i = 1; i <= 2; ++i) {
        const EventRef trade = pool.acquire();
        pool[trade].event_type = MatcherEventType::TRADE;
        pool[trade].trade_id = 1;
        pool[trade].size = i;
        chain.append(pool, trade);
    }

    const EventRef reject = pool.acquire();
    pool[reject].event_type = MatcherEventType::REJECT;
    pool[reject].reason = RejectReason::UNFILLED;
    pool[reject].active_order_completed = true;
    pool[reject].size = 7;
    chain.prepend(pool, reject);

    ASSERT_EQ(chain_length(pool, chain.head()), 3U);
    EXPECT_EQ(pool[chain.head()].event_type, MatcherEventType::REJECT);
    EXPECT_EQ(pool[chain.head()].size, 7);
    EXPECT_EQ(pool[pool[chain.head()].next].size, 1) << "the trades keep their order behind it";
}

TEST(EventChain, PrependIntoAnEmptyChainSetsBothEnds) {
    MatcherEventPool pool{8};
    EventChain chain;

    const EventRef reject = pool.acquire();
    pool[reject].event_type = MatcherEventType::REJECT;
    pool[reject].reason = RejectReason::UNFILLED;
    pool[reject].active_order_completed = true;
    chain.prepend(pool, reject);

    const EventRef later = pool.acquire();
    pool[later].event_type = MatcherEventType::TRADE;
    pool[later].trade_id = 1;
    chain.append(pool, later);

    EXPECT_EQ(chain_length(pool, chain.head()), 2U);
    EXPECT_EQ(pool[chain.head()].event_type, MatcherEventType::REJECT);
}

TEST(EventChainHash, FollowsOrder) {
    MatcherEventPool pool{8};

    EventChain forward;
    EventChain reverse;
    const EventRef a1 = pool.acquire();
    pool[a1].size = 1;
    const EventRef a2 = pool.acquire();
    pool[a2].size = 2;
    forward.append(pool, a1);
    forward.append(pool, a2);

    const EventRef b1 = pool.acquire();
    pool[b1].size = 2;
    const EventRef b2 = pool.acquire();
    pool[b2].size = 1;
    reverse.append(pool, b1);
    reverse.append(pool, b2);

    EXPECT_NE(hash_chain(pool, forward.head()), hash_chain(pool, reverse.head()));
}

TEST(EventChainHash, DistinguishesLengthFromAnEmptyChain) {
    MatcherEventPool pool{8};
    EventChain one;
    one.append(pool, pool.acquire());

    EXPECT_NE(hash_chain(pool, one.head()), hash_chain(pool, kNoEvent));
}

TEST(EventChainValidation, AcceptsRejectFollowedByTrades) {
    MatcherEventPool pool{8};
    EventChain chain;

    const EventRef trade = pool.acquire();
    pool[trade].event_type = MatcherEventType::TRADE;
    pool[trade].trade_id = 1;
    pool[trade].size = 3;
    chain.append(pool, trade);

    const EventRef reject = pool.acquire();
    pool[reject].event_type = MatcherEventType::REJECT;
    pool[reject].reason = RejectReason::UNFILLED;
    pool[reject].active_order_completed = true;
    pool[reject].size = 2;
    chain.prepend(pool, reject);

    EXPECT_TRUE(validate_chain(pool, chain.head()));
}

TEST(EventChainValidation, RejectsARejectionThatIsNotFirst) {
    MatcherEventPool pool{8};
    EventChain chain;

    const EventRef trade = pool.acquire();
    pool[trade].event_type = MatcherEventType::TRADE;
    pool[trade].trade_id = 1;
    chain.append(pool, trade);

    const EventRef reject = pool.acquire();
    pool[reject].event_type = MatcherEventType::REJECT;
    pool[reject].reason = RejectReason::UNFILLED;
    pool[reject].active_order_completed = true;
    chain.append(pool, reject);

    EXPECT_FALSE(validate_chain(pool, chain.head()));
}

TEST(EventChainValidation, RejectsAReduceWithCompany) {
    MatcherEventPool pool{8};
    EventChain chain;

    const EventRef reduce = pool.acquire();
    pool[reduce].event_type = MatcherEventType::REDUCE;
    pool[reduce].size = 4;
    chain.append(pool, reduce);
    EXPECT_TRUE(validate_chain(pool, chain.head()));

    const EventRef trade = pool.acquire();
    pool[trade].event_type = MatcherEventType::TRADE;
    pool[trade].trade_id = 1;
    chain.append(pool, trade);
    EXPECT_FALSE(validate_chain(pool, chain.head()));
}

TEST(EventChainValidation, PropagatesTheNodesOwnInvariants) {
    MatcherEventPool pool{8};
    EventChain chain;

    const EventRef reject = pool.acquire();
    pool[reject].event_type = MatcherEventType::REJECT;
    pool[reject].reason = RejectReason::UNFILLED;
    pool[reject].active_order_completed = false;
    chain.append(pool, reject);

    EXPECT_FALSE(validate_chain(pool, chain.head()));
}

TEST(EventChainValidation, AnEmptyChainIsValid) {
    const MatcherEventPool pool{4};
    EXPECT_TRUE(validate_chain(pool, kNoEvent));
}

TEST(MatcherEventPoolRing, TakesTheRegionInOrderAndNeverHandsItBack) {
    MatcherEventPool pool{64};
    pool.enter_ring(0, 8);
    ASSERT_TRUE(pool.validate_internal_state());
    std::vector<EventRef> taken;
    for (std::int64_t sequence = 0; sequence < 4; ++sequence) {
        pool.begin_command(sequence);
        taken.push_back(pool.acquire());
        taken.push_back(pool.acquire());
    }
    for (std::size_t i = 1; i < taken.size(); ++i) {
        EXPECT_EQ(taken[i], taken[i - 1] + 1) << "in order, " << i;
    }
    pool.release_chain(taken[0]);
    EXPECT_TRUE(pool.validate_internal_state());
    EXPECT_EQ(pool.in_use(), 0U) << "the region is not the free list's";
}

TEST(MatcherEventPoolRing, ANodeIsReusedOnlyOnceItsCommandIsALapBehind) {
    // A lap of 4, a region of 4096: a third command of 2048 nodes needs the first one's.
    MatcherEventPool pool{64};
    pool.enter_ring(0, 4);
    std::set<EventRef> first;
    pool.begin_command(0);
    for (int i = 0; i < 2'048; ++i) {
        first.insert(pool.acquire());
    }
    pool.begin_command(1);
    for (int i = 0; i < 2'048; ++i) {
        EXPECT_FALSE(first.contains(pool.acquire()));
    }
    pool.begin_command(2);
    for (int i = 0; i < 10; ++i) {
        const EventRef ref = pool.acquire();
        EXPECT_FALSE(first.contains(ref)) << "a node of a command still in flight";
        EXPECT_GE(MatcherEventPool::pool_of(ref), 0U);
    }
    EXPECT_EQ(pool.in_use(), 10U) << "spilled into the free list";
    pool.begin_command(3);
    EXPECT_FALSE(first.contains(pool.acquire())) << "a command three behind is not done";
    EXPECT_EQ(pool.in_use(), 11U);
    pool.begin_command(4);
    EXPECT_TRUE(first.contains(pool.acquire()));
    EXPECT_EQ(pool.in_use(), 11U);
    pool.begin_command(6);
    EXPECT_EQ(pool.in_use(), 1U);
    pool.begin_command(7);
    EXPECT_EQ(pool.in_use(), 0U);
    EXPECT_TRUE(pool.validate_internal_state());
}

TEST(MatcherEventPoolRing, OneCommandBiggerThanTheRegionSpillsAndKeepsItsChainWhole) {
    MatcherEventPool pool{64};
    pool.enter_ring(0, 16);
    pool.begin_command(100);
    EventChain chain;
    std::set<EventRef> seen;
    for (int i = 0; i < 5'000; ++i) {
        const EventRef ref = pool.acquire();
        EXPECT_TRUE(seen.insert(ref).second) << "a node handed out twice, at " << i;
        pool[ref].size = i;
        chain.append(pool, ref);
    }
    EXPECT_EQ(pool.in_use(), 5'000U - 4'096U);
    std::int64_t expected = 0;
    for (EventRef ref = chain.head(); ref != kNoEvent; ref = pool[ref].next) {
        EXPECT_EQ(pool[ref].size, expected++);
    }
    EXPECT_EQ(expected, 5'000);
    pool.begin_command(116);
    EXPECT_EQ(pool.in_use(), 0U) << "the spill goes back once the command is a lap behind";
}

TEST(MatcherEventPoolRing, LeavingFreesTheSpillAndRestoresTheFreeList) {
    MatcherEventPool pool{64};
    pool.enter_ring(0, 16);
    pool.begin_command(0);
    for (int i = 0; i < 4'100; ++i) {
        static_cast<void>(pool.acquire());
    }
    EXPECT_EQ(pool.in_use(), 4U);
    pool.leave_ring();
    EXPECT_FALSE(pool.in_ring());
    EXPECT_EQ(pool.in_use(), 0U);
    EXPECT_TRUE(pool.validate_internal_state());

    const EventRef a = pool.acquire();
    EXPECT_EQ(pool.in_use(), 1U);
    pool.release_chain(a);
    EXPECT_EQ(pool.in_use(), 0U);

    const std::size_t capacity = pool.capacity();
    pool.enter_ring(0, 16);
    EXPECT_EQ(pool.capacity(), capacity);
    pool.begin_command(50);
    static_cast<void>(pool.acquire());
    EXPECT_EQ(pool.in_use(), 0U);
}

TEST(MatcherEventPoolRing, TheRegionIsAPowerOfTwoOfAtLeastAChunk) {
    MatcherEventPool small{64};
    const std::size_t before = small.capacity();
    small.enter_ring(10, 4);
    EXPECT_EQ(small.capacity(), before + 4'096U);
    MatcherEventPool large{64};
    const std::size_t base = large.capacity();
    large.enter_ring(5'000, 4);
    EXPECT_EQ(large.capacity(), base + 8'192U);
}

} // namespace
} // namespace oeme::core
