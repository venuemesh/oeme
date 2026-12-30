// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/model/state_hash.hpp"

#include <gtest/gtest.h>

#include <array>
#include <bit>
#include <cstdint>
#include <unordered_set>
#include <vector>

namespace oeme::core {
namespace {

TEST(Mix, HasNoZeroFixedPoint) {
    EXPECT_NE(mix(0), 0U);
}

TEST(Mix, AvalanchesOnEverySingleBit) {
    constexpr std::array<StateHash, 6> seeds{
        0U, 1U, 0xFFFF'FFFF'FFFF'FFFFULL, 0x0123'4567'89AB'CDEFULL, 12345U, 1ULL << 40U};

    for (const StateHash seed : seeds) {
        const StateHash base = mix(seed);
        for (unsigned bit = 0; bit < 64; ++bit) {
            const StateHash flipped = mix(seed ^ (1ULL << bit));
            const int changed = std::popcount(base ^ flipped);
            EXPECT_GE(changed, 16) << "seed " << seed << " bit " << bit;
            EXPECT_LE(changed, 48) << "seed " << seed << " bit " << bit;
        }
    }
}

TEST(Mix, IsInjectiveOverASweep) {
    std::unordered_set<StateHash> seen;
    for (std::uint64_t i = 0; i < 200'000; ++i) {
        EXPECT_TRUE(seen.insert(mix(i)).second) << "collision at " << i;
    }
}

TEST(HashWord, SignExtendsBeforeReinterpreting) {
    EXPECT_EQ(hash_word(std::int8_t{-1}), hash_word(std::int64_t{-1}));
    EXPECT_EQ(hash_word(std::int32_t{-4001}), hash_word(std::int64_t{-4001}));
    EXPECT_EQ(hash_word(std::int64_t{-1}), 0xFFFF'FFFF'FFFF'FFFFULL);
    EXPECT_EQ(hash_word(std::int64_t{0}), 0U);
}

TEST(HashWord, AcceptsEnumerations) {
    EXPECT_EQ(hash_word(OrderAction::BID), hash_word(std::int8_t{1}));
    EXPECT_EQ(hash_word(CommandResultCode::RISK_NSF), hash_word(std::int32_t{-2001}));
    EXPECT_NE(hash_word(CommandResultCode::RISK_NSF), hash_word(std::int32_t{2001}));
}

TEST(OrderedHash, IsOrderDependent) {
    EXPECT_NE(hash_fields(1, 2, 3), hash_fields(3, 2, 1));
    EXPECT_NE(hash_fields(1, 2), hash_fields(2, 1));
}

TEST(OrderedHash, DistinguishesAdjacentFieldValues) {
    EXPECT_NE(hash_fields(100, 200, 300), hash_fields(100, 200, 301));
    EXPECT_NE(hash_fields(100, 200, 300), hash_fields(101, 200, 300));
}

TEST(OrderedHash, DistinguishesLengthFromPadding) {
    EXPECT_NE(hash_fields(1, 2), hash_fields(1, 2, 0));
    EXPECT_NE(hash_fields(0), hash_fields(0, 0));
    EXPECT_NE(OrderedHash{}.finish(), hash_fields(0));
}

TEST(OrderedHash, HasNoCollisionsOverAnOrderLikeSweep) {
    std::unordered_set<StateHash> seen;
    std::size_t count = 0;

    for (std::int64_t order_id = 1; order_id <= 60; ++order_id) {
        for (std::int64_t price = 15'000; price < 15'060; ++price) {
            for (std::int64_t size = 1; size <= 30; ++size) {
                const StateHash h =
                    hash_fields(order_id, OrderAction::BID, price, size, std::int64_t{0},
                                std::int64_t{0}, std::int64_t{1001});
                EXPECT_TRUE(seen.insert(h).second)
                    << "collision at order " << order_id << " price " << price << " size " << size;
                ++count;
            }
        }
    }
    EXPECT_EQ(seen.size(), count);
}

TEST(UnorderedHash, IsOrderIndependent) {
    UnorderedHash forward;
    forward.entry(1, 111U).entry(2, 222U).entry(3, 333U);

    UnorderedHash reverse;
    reverse.entry(3, 333U).entry(2, 222U).entry(1, 111U);

    UnorderedHash shuffled;
    shuffled.entry(2, 222U).entry(1, 111U).entry(3, 333U);

    EXPECT_EQ(forward.finish(), reverse.finish());
    EXPECT_EQ(forward.finish(), shuffled.finish());
}

TEST(UnorderedHash, DistinguishesEmptyFromAZeroEntry) {
    const StateHash empty = UnorderedHash{}.finish();
    const StateHash one_zero = UnorderedHash{}.add(0U).finish();
    const StateHash two_zeros = UnorderedHash{}.add(0U).add(0U).finish();

    EXPECT_NE(empty, one_zero);
    EXPECT_NE(one_zero, two_zeros);
}

TEST(UnorderedHash, DistinguishesKeyFromValue) {
    UnorderedHash a;
    a.entry(1, 2U);
    UnorderedHash b;
    b.entry(2, 1U);
    EXPECT_NE(a.finish(), b.finish());
}

TEST(UnorderedHash, DetectsASingleChangedEntry) {
    UnorderedHash before;
    UnorderedHash after;
    for (std::int32_t currency = 1; currency <= 40; ++currency) {
        before.entry(currency, static_cast<StateHash>(currency) * 1000U);
        after.entry(currency,
                    static_cast<StateHash>(currency) * 1000U + (currency == 17 ? 1U : 0U));
    }
    EXPECT_NE(before.finish(), after.finish());
}

struct FakeOrder {
    std::int64_t id;
    [[nodiscard]] StateHash state_hash() const noexcept { return hash_fields(id); }
};

static_assert(StateHashable<FakeOrder>);
static_assert(!StateHashable<int>);

TEST(HashStream, FollowsMatchingOrder) {
    const std::vector<FakeOrder> ascending{{1}, {2}, {3}};
    const std::vector<FakeOrder> descending{{3}, {2}, {1}};

    EXPECT_NE(hash_stream(ascending), hash_stream(descending));
    EXPECT_EQ(hash_stream(ascending), hash_stream(std::vector<FakeOrder>{{1}, {2}, {3}}));
}

TEST(HashStream, EmptySideIsNotTheSameAsAZeroOrder) {
    const std::vector<FakeOrder> empty{};
    const std::vector<FakeOrder> single{{0}};
    EXPECT_NE(hash_stream(empty), hash_stream(single));
}

TEST(HashStream, AgreesWithTheRawHashOverload) {
    const std::vector<FakeOrder> orders{{7}, {8}};
    const std::vector<StateHash> hashes{hash_fields(std::int64_t{7}), hash_fields(std::int64_t{8})};
    EXPECT_EQ(hash_stream(orders), hash_stream_of(hashes));
}

TEST(StateHashConstexpr, EverythingIsUsableAtCompileTime) {
    static_assert(mix(0) != 0);
    static_assert(hash_fields(1, 2) != hash_fields(2, 1));
    static_assert(hash_word(OrderAction::ASK) == 0);
    static_assert(OrderedHash{}.field(1).finish() == hash_fields(1));
    SUCCEED();
}

} // namespace
} // namespace oeme::core
