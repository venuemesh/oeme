// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/model/order.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <set>
#include <string>
#include <string_view>
#include <utility>

namespace oeme::core {
namespace {

constexpr Order resting_bid() noexcept {
    return Order{
        .price = 15'400,
        .size = 12,
        .filled = 5,
        .reserve_bid_price = 15'800,
        .order_id = 7'001,
        .uid = 1'001,
        .timestamp = 1'700'000'000'000,
        .action = OrderAction::BID,
    };
}

TEST(OrderLayout, IsOneCacheLine) {
    EXPECT_EQ(sizeof(Order), 64U);
    EXPECT_EQ(alignof(Order), 8U);
}

TEST(Order, RemainingIsSizeMinusFilled) {
    EXPECT_EQ(resting_bid().remaining(), 7);

    Order untouched = resting_bid();
    untouched.filled = 0;
    EXPECT_EQ(untouched.remaining(), untouched.size);
}

TEST(Order, CompletionIsFilledReachingSize) {
    Order order = resting_bid();
    EXPECT_FALSE(order.is_complete());

    order.filled = order.size;
    EXPECT_TRUE(order.is_complete());
    EXPECT_EQ(order.remaining(), 0);
}

TEST(OrderHash, ExcludesTimestamp) {
    Order early = resting_bid();
    Order late = resting_bid();
    late.timestamp = early.timestamp + 86'400'000;

    EXPECT_EQ(early.state_hash(), late.state_hash());
}

TEST(Order, EqualityExcludesTimestampToo) {
    Order early = resting_bid();
    Order late = resting_bid();
    late.timestamp = early.timestamp + 1;

    EXPECT_EQ(early, late);
}

struct FieldMutation {
    std::string_view name;
    void (*apply)(Order&);
};

constexpr FieldMutation kMutations[] = {
    {"price", [](Order& o) { o.price += 1; }},
    {"size", [](Order& o) { o.size += 1; }},
    {"filled", [](Order& o) { o.filled += 1; }},
    {"reserve_bid_price", [](Order& o) { o.reserve_bid_price += 1; }},
    {"order_id", [](Order& o) { o.order_id += 1; }},
    {"uid", [](Order& o) { o.uid += 1; }},
    {"action", [](Order& o) { o.action = opposite(o.action); }},
    {"post_only", [](Order& o) { o.post_only = !o.post_only; }},
    {"stp", [](Order& o) { o.stp = SelfTradePrevention::CANCEL_RESTING; }},
};

TEST(OrderHash, EveryFieldExceptTimestampReachesTheHash) {
    const StateHash baseline = resting_bid().state_hash();

    for (const auto& mutation : kMutations) {
        SCOPED_TRACE(std::string{mutation.name});
        Order mutated = resting_bid();
        mutation.apply(mutated);
        EXPECT_NE(mutated.state_hash(), baseline);
    }
}

TEST(OrderHash, DistinctFieldsProduceDistinctHashes) {
    std::set<StateHash> hashes{resting_bid().state_hash()};

    for (const auto& mutation : kMutations) {
        Order mutated = resting_bid();
        mutation.apply(mutated);
        EXPECT_TRUE(hashes.insert(mutated.state_hash()).second)
            << "mutating " << mutation.name << " collided with another mutation";
    }
    EXPECT_EQ(hashes.size(), std::size(kMutations) + 1);
}

TEST(OrderHash, MutationTableCoversEveryHashedField) {
    // Nine hashed fields; timestamp is the tenth and is deliberately absent.
    EXPECT_EQ(std::size(kMutations), 9U);
}

TEST(Order, EqualityFollowsEveryHashedField) {
    for (const auto& mutation : kMutations) {
        SCOPED_TRACE(std::string{mutation.name});
        Order mutated = resting_bid();
        mutation.apply(mutated);
        EXPECT_NE(mutated, resting_bid());
    }
}

TEST(OrderHash, DistinguishesTwoOrdersAtTheSamePrice) {
    Order first = resting_bid();
    Order second = resting_bid();
    second.order_id = first.order_id + 1;

    EXPECT_NE(first.state_hash(), second.state_hash());
}

TEST(OrderHash, DistinguishesAPartialFillFromASmallerOrder) {
    Order partially_filled = resting_bid();
    Order smaller = resting_bid();
    smaller.size = partially_filled.remaining();
    smaller.filled = 0;

    ASSERT_EQ(partially_filled.remaining(), smaller.remaining());
    EXPECT_NE(partially_filled.state_hash(), smaller.state_hash());
}

TEST(OrderHash, DistinguishesSides) {
    Order bid = resting_bid();
    Order ask = resting_bid();
    ask.action = OrderAction::ASK;

    EXPECT_NE(bid.state_hash(), ask.state_hash());
}

TEST(OrderHash, AStopsOwnStpReachesItsHashAndWhatItRestsAs) {
    StopOrder stop{.order_id = 5, .uid = 9, .stop_price = 100, .price = 101, .size = 3};
    StopOrder own = stop;
    own.stp = SelfTradePrevention::CANCEL_INCOMING;
    EXPECT_NE(stop.state_hash(), own.state_hash());
    EXPECT_FALSE(stop == own);
    EXPECT_EQ(own.as_order().stp, SelfTradePrevention::CANCEL_INCOMING);
}

TEST(StopOrder, EqualityFollowsEveryFieldButTheTimestamp) {
    const StopOrder base{.order_id = 5,
                         .uid = 9,
                         .stop_price = 100,
                         .price = 101,
                         .size = 3,
                         .reserve_bid_price = 102,
                         .timestamp = 7};
    StopOrder later = base;
    later.timestamp += 1;
    EXPECT_TRUE(base == later);

    const std::pair<std::string_view, void (*)(StopOrder&)> fields[] = {
        {"order_id", [](StopOrder& s) { s.order_id += 1; }},
        {"uid", [](StopOrder& s) { s.uid += 1; }},
        {"stop_price", [](StopOrder& s) { s.stop_price += 1; }},
        {"price", [](StopOrder& s) { s.price += 1; }},
        {"size", [](StopOrder& s) { s.size += 1; }},
        {"reserve_bid_price", [](StopOrder& s) { s.reserve_bid_price += 1; }},
        {"action", [](StopOrder& s) { s.action = opposite(s.action); }},
        {"type", [](StopOrder& s) { s.type = OrderType::STOP_MARKET; }},
        {"stp", [](StopOrder& s) { s.stp = SelfTradePrevention::CANCEL_RESTING; }},
    };
    for (const auto& [name, apply] : fields) {
        SCOPED_TRACE(std::string{name});
        StopOrder changed = base;
        apply(changed);
        EXPECT_FALSE(base == changed);
    }
}

TEST(OrderHash, IsAvailableAtCompileTime) {
    static_assert(resting_bid().remaining() == 7);
    static_assert(!resting_bid().is_complete());
    static_assert(resting_bid().state_hash() != 0);
    SUCCEED();
}

} // namespace
} // namespace oeme::core
