// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/book/orders_bucket_naive.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <vector>

namespace oeme::core {
namespace {

constexpr std::int64_t kPrice = 81'600;

Order ask(std::int64_t id, std::int64_t uid, std::int64_t size, std::int64_t filled = 0) {
    Order order{};
    order.order_id = id;
    order.uid = uid;
    order.price = kPrice;
    order.size = size;
    order.filled = filled;
    order.action = OrderAction::ASK;
    return order;
}

Order taker_bid(std::int64_t reserve = 82'000) {
    Order order{};
    order.order_id = 999;
    order.uid = 500;
    order.price = kPrice;
    order.action = OrderAction::BID;
    order.reserve_bid_price = reserve;
    return order;
}

struct Harness {
    MatcherEventPool pool{64};
    EventChain chain;
    std::vector<std::int64_t> removed;

    std::int64_t match(OrdersBucketNaive& bucket, std::int64_t volume, const Order& taker) {
        bool cancelled_incoming = false;
        return bucket.match(volume, taker, pool, chain, removed, SelfTradePrevention::OFF,
                            cancelled_incoming);
    }

    [[nodiscard]] std::vector<MatcherTradeEvent> events() const {
        std::vector<MatcherTradeEvent> out;
        for (EventRef ref = chain.head(); ref != kNoEvent; ref = pool[ref].next) {
            out.push_back(pool[ref]);
        }
        return out;
    }
};

TEST(OrdersBucket, TracksVolumeAcrossPuts) {
    OrdersBucketNaive bucket{kPrice};
    EXPECT_EQ(bucket.total_volume(), 0);
    EXPECT_TRUE(bucket.empty());

    bucket.put(ask(1, 412, 100));
    bucket.put(ask(2, 412, 50));
    EXPECT_EQ(bucket.total_volume(), 150);
    EXPECT_EQ(bucket.num_orders(), 2U);
    EXPECT_TRUE(bucket.validate_internal_state());
}

TEST(OrdersBucket, PutCountsOnlyTheRemainingSize) {
    OrdersBucketNaive bucket{kPrice};
    bucket.put(ask(1, 412, 100, /*filled=*/40));
    EXPECT_EQ(bucket.total_volume(), 60);
    EXPECT_TRUE(bucket.validate_internal_state());
}

TEST(OrdersBucket, KeepsInsertionOrder) {
    OrdersBucketNaive bucket{kPrice};
    bucket.put(ask(1, 412, 10));
    bucket.put(ask(2, 412, 20));
    bucket.put(ask(3, 412, 30));

    ASSERT_EQ(bucket.orders().size(), 3U);
    EXPECT_EQ(bucket.orders()[0].order_id, 1);
    EXPECT_EQ(bucket.orders()[1].order_id, 2);
    EXPECT_EQ(bucket.orders()[2].order_id, 3);
}

TEST(OrdersBucket, RemoveReturnsTheOrderAndDropsItsVolume) {
    OrdersBucketNaive bucket{kPrice};
    bucket.put(ask(1, 412, 100));
    bucket.put(ask(2, 412, 50));

    const auto removed = bucket.remove(1, 412);
    ASSERT_TRUE(removed.has_value());
    EXPECT_EQ(removed.value().order_id, 1);
    EXPECT_EQ(bucket.total_volume(), 50);
    EXPECT_EQ(bucket.num_orders(), 1U);
    EXPECT_TRUE(bucket.validate_internal_state());
}

TEST(OrdersBucket, RemoveRefusesAForeignOrder) {
    OrdersBucketNaive bucket{kPrice};
    bucket.put(ask(1, 412, 100));

    EXPECT_FALSE(bucket.remove(1, /*uid=*/999).has_value());
    EXPECT_EQ(bucket.num_orders(), 1U) << "a refused removal must not change the level";
    EXPECT_EQ(bucket.total_volume(), 100);
}

TEST(OrdersBucket, RemoveOfAnAbsentIdIsEmpty) {
    OrdersBucketNaive bucket{kPrice};
    bucket.put(ask(1, 412, 100));
    EXPECT_FALSE(bucket.remove(42, 412).has_value());
}

TEST(OrdersBucket, RemoveAccountsForAPartialFill) {
    OrdersBucketNaive bucket{kPrice};
    bucket.put(ask(1, 412, 100, /*filled=*/30));
    ASSERT_EQ(bucket.total_volume(), 70);

    ASSERT_TRUE(bucket.remove(1, 412).has_value());
    EXPECT_EQ(bucket.total_volume(), 0);
}

TEST(OrdersBucketMatch, FillsTheOldestOrderFirst) {
    OrdersBucketNaive bucket{kPrice};
    bucket.put(ask(1, 412, 10));
    bucket.put(ask(2, 412, 20));

    Harness h;
    EXPECT_EQ(h.match(bucket, 15, taker_bid()), 15);

    ASSERT_EQ(bucket.num_orders(), 1U);
    EXPECT_EQ(bucket.orders()[0].order_id, 2);
    EXPECT_EQ(bucket.orders()[0].filled, 5);
    EXPECT_EQ(bucket.total_volume(), 15);
    EXPECT_EQ(h.removed, (std::vector<std::int64_t>{1}));
    EXPECT_TRUE(bucket.validate_internal_state());
}

TEST(OrdersBucketMatch, StopsWhenTheTakerIsSatisfied) {
    OrdersBucketNaive bucket{kPrice};
    bucket.put(ask(1, 412, 10));
    bucket.put(ask(2, 412, 20));

    Harness h;
    EXPECT_EQ(h.match(bucket, 10, taker_bid()), 10);

    EXPECT_EQ(bucket.num_orders(), 1U) << "the second order must not be touched";
    EXPECT_EQ(bucket.orders()[0].filled, 0);
    EXPECT_EQ(h.events().size(), 1U);
}

TEST(OrdersBucketMatch, TakesEverythingWhenTheTakerIsLarger) {
    OrdersBucketNaive bucket{kPrice};
    bucket.put(ask(1, 412, 10));
    bucket.put(ask(2, 412, 20));

    Harness h;
    EXPECT_EQ(h.match(bucket, 100, taker_bid()), 30) << "matches what is there, not what was asked";
    EXPECT_TRUE(bucket.empty());
    EXPECT_EQ(bucket.total_volume(), 0);
    EXPECT_EQ(h.removed, (std::vector<std::int64_t>{1, 2}));
    EXPECT_TRUE(bucket.validate_internal_state());
}

TEST(OrdersBucketMatch, MatchingNothingChangesNothing) {
    OrdersBucketNaive bucket{kPrice};
    bucket.put(ask(1, 412, 10));

    Harness h;
    EXPECT_EQ(h.match(bucket, 0, taker_bid()), 0);
    EXPECT_EQ(bucket.num_orders(), 1U);
    EXPECT_TRUE(h.chain.empty());
}

TEST(OrdersBucketMatch, EmitsOneTradePerFillInOrder) {
    OrdersBucketNaive bucket{kPrice};
    bucket.put(ask(1, 412, 10));
    bucket.put(ask(2, 413, 20));

    Harness h;
    h.match(bucket, 25, taker_bid());

    const auto events = h.events();
    ASSERT_EQ(events.size(), 2U);

    EXPECT_EQ(events[0].event_type, MatcherEventType::TRADE);
    EXPECT_EQ(events[0].matched_order_id, 1);
    EXPECT_EQ(events[0].matched_order_uid, 412);
    EXPECT_EQ(events[0].size, 10);
    EXPECT_EQ(events[0].price, kPrice);
    EXPECT_TRUE(events[0].matched_order_completed);
    EXPECT_FALSE(events[0].active_order_completed) << "the taker still wants 15";

    EXPECT_EQ(events[1].matched_order_id, 2);
    EXPECT_EQ(events[1].matched_order_uid, 413);
    EXPECT_EQ(events[1].size, 15);
    EXPECT_FALSE(events[1].matched_order_completed) << "5 of order 2 survives";
    EXPECT_TRUE(events[1].active_order_completed);
}

TEST(OrdersBucketMatch, MarksTheTakerCompleteOnlyOnTheLastFill) {
    OrdersBucketNaive bucket{kPrice};
    bucket.put(ask(1, 412, 10));
    bucket.put(ask(2, 412, 10));
    bucket.put(ask(3, 412, 10));

    Harness h;
    h.match(bucket, 30, taker_bid());

    const auto events = h.events();
    ASSERT_EQ(events.size(), 3U);
    EXPECT_FALSE(events[0].active_order_completed);
    EXPECT_FALSE(events[1].active_order_completed);
    EXPECT_TRUE(events[2].active_order_completed);
}

TEST(OrdersBucketMatch, LeavesTheTakerIncompleteWhenTheLevelRunsOut) {
    OrdersBucketNaive bucket{kPrice};
    bucket.put(ask(1, 412, 10));

    Harness h;
    h.match(bucket, 25, taker_bid());

    const auto events = h.events();
    ASSERT_EQ(events.size(), 1U);
    EXPECT_TRUE(events[0].matched_order_completed);
    EXPECT_FALSE(events[0].active_order_completed);
}

TEST(OrdersBucketMatch, HoldPriceComesFromTheTakerWhenTheMakerSells) {
    OrdersBucketNaive bucket{kPrice};
    bucket.put(ask(1, 412, 10));

    Harness h;
    h.match(bucket, 10, taker_bid(/*reserve=*/82'000));

    ASSERT_EQ(h.events().size(), 1U);
    EXPECT_EQ(h.events()[0].bidder_hold_price, 82'000);
}

TEST(OrdersBucketMatch, HoldPriceComesFromTheMakerWhenTheMakerBuys) {
    OrdersBucketNaive bucket{kPrice};
    Order resting_bid{};
    resting_bid.order_id = 1;
    resting_bid.uid = 412;
    resting_bid.price = kPrice;
    resting_bid.size = 10;
    resting_bid.action = OrderAction::BID;
    resting_bid.reserve_bid_price = 83'000;
    bucket.put(resting_bid);

    Order taker_ask{};
    taker_ask.order_id = 999;
    taker_ask.uid = 500;
    taker_ask.action = OrderAction::ASK;
    taker_ask.reserve_bid_price = 0;

    Harness h;
    h.match(bucket, 10, taker_ask);

    ASSERT_EQ(h.events().size(), 1U);
    EXPECT_EQ(h.events()[0].bidder_hold_price, 83'000);
}

TEST(OrdersBucket, ReduceVolumeShrinksTheLevel) {
    OrdersBucketNaive bucket{kPrice};
    bucket.put(ask(1, 412, 100));

    Order* order = bucket.find(1);
    ASSERT_NE(order, nullptr);
    // -Wnull-dereference cannot see that ASSERT_NE returns, so the check is repeated.
    if (order == nullptr) {
        return;
    }

    order->size -= 30;
    bucket.reduce_volume(30);

    EXPECT_EQ(bucket.total_volume(), 70);
    EXPECT_TRUE(bucket.validate_internal_state());
}

TEST(OrdersBucketValidation, CatchesVolumeDrift) {
    OrdersBucketNaive bucket{kPrice};
    bucket.put(ask(1, 412, 100));
    bucket.reduce_volume(10);

    EXPECT_FALSE(bucket.validate_internal_state());
}

TEST(OrdersBucketValidation, CatchesAnOrderAtTheWrongPrice) {
    OrdersBucketNaive bucket{kPrice};
    Order stray = ask(1, 412, 10);
    stray.price = kPrice + 1;
    bucket.put(stray);

    EXPECT_FALSE(bucket.validate_internal_state());
}

TEST(OrdersBucketValidation, CatchesACompletedOrderLeftBehind) {
    OrdersBucketNaive bucket{kPrice};
    bucket.put(ask(1, 412, 10));
    Order* order = bucket.find(1);
    ASSERT_NE(order, nullptr);
    if (order == nullptr) {
        return;
    }

    order->filled = order->size;

    EXPECT_FALSE(bucket.validate_internal_state());
}

TEST(OrdersBucketValidation, AnEmptyLevelIsValid) {
    const OrdersBucketNaive bucket{kPrice};
    EXPECT_TRUE(bucket.validate_internal_state());
}

} // namespace
} // namespace oeme::core
