// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/book/bucket_id_index.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <map>
#include <unordered_map>
#include <vector>

namespace oeme::core {
namespace {

std::vector<std::int64_t> ids_sharing_a_home(const BucketIdIndex& index, std::size_t count) {
    std::vector<std::int64_t> ids{1};
    for (std::int64_t id = 2; ids.size() < count; ++id) {
        if (index.home_line(id) == index.home_line(ids.front())) {
            ids.push_back(id);
        }
    }
    return ids;
}

TEST(BucketIdIndex, FindsEveryIdOfAFullBucketAndOfItsOverflow) {
    BucketIdIndex index{4096};
    const std::vector<std::int64_t> ids = ids_sharing_a_home(index, 12);
    const auto id_of = [&ids](std::uint32_t ref) { return ids[ref]; };
    for (std::size_t i = 0; i < ids.size(); ++i) {
        ASSERT_EQ(index.find(ids[i], id_of).ref, BucketIdIndex::kAbsent)
            << "before it is placed: " << i;
        index.insert(ids[i], static_cast<std::uint32_t>(i));
        for (std::size_t j = 0; j <= i; ++j) {
            ASSERT_EQ(index.find(ids[j], id_of).ref, j) << "after " << i << " placed, id " << j;
        }
    }
    ASSERT_TRUE(index.validate_internal_state());

    for (const std::size_t gone : {3U, 6U, 0U, 9U}) {
        const BucketIdIndex::Where where = index.find(ids[gone], id_of);
        ASSERT_EQ(where.ref, gone);
        index.erase(where);
        EXPECT_EQ(index.find(ids[gone], id_of).ref, BucketIdIndex::kAbsent) << gone;
        ASSERT_TRUE(index.validate_internal_state()) << gone;
    }
    for (std::size_t i = 0; i < ids.size(); ++i) {
        const bool erased = i == 3 || i == 6 || i == 0 || i == 9;
        EXPECT_EQ(index.find(ids[i], id_of).ref, erased ? BucketIdIndex::kAbsent : i) << i;
    }
}

TEST(BucketIdIndex, AGuessNamesTheRecordOfAnIdInAFullBucket) {
    BucketIdIndex index{4096};
    const std::vector<std::int64_t> ids = ids_sharing_a_home(index, 7);
    for (std::size_t i = 0; i < ids.size(); ++i) {
        index.insert(ids[i], static_cast<std::uint32_t>(i));
    }
    for (std::size_t i = 0; i < ids.size(); ++i) {
        EXPECT_EQ(index.guess(ids[i]), i) << i;
    }
}

TEST(BucketIdIndex, ALookupEndsWhenEveryBucketIsCountedAsPassed) {
    BucketIdIndex index{0};
    std::vector<std::int64_t> home_a;
    std::vector<std::int64_t> home_b;
    for (std::int64_t id = 1; home_a.size() < 8 || home_b.size() < 8; ++id) {
        auto& ids = index.home_line(id) == index.home_line(1) ? home_a : home_b;
        if (ids.size() < 8) {
            ids.push_back(id);
        }
    }
    std::vector<std::int64_t> by_ref;
    const auto id_of = [&by_ref](std::uint32_t ref) { return by_ref[ref]; };
    const auto place = [&](std::int64_t id) {
        by_ref.push_back(id);
        index.insert(id, static_cast<std::uint32_t>(by_ref.size() - 1));
    };
    const auto cancel = [&](std::int64_t id) {
        const BucketIdIndex::Where where = index.find(id, id_of);
        ASSERT_NE(where.ref, BucketIdIndex::kAbsent) << id;
        index.erase(where);
    };

    for (std::size_t i = 0; i < 7; ++i) {
        place(home_a[i]);
    }
    place(home_a[7]);
    for (std::size_t i = 0; i < 7; ++i) {
        cancel(home_a[i]);
    }
    for (std::size_t i = 0; i < 6; ++i) {
        place(home_b[i]);
    }
    place(home_b[7]);
    for (std::size_t i = 0; i < 6; ++i) {
        cancel(home_b[i]);
    }
    ASSERT_EQ(index.size(), 2U);
    ASSERT_TRUE(index.validate_internal_state());

    EXPECT_NE(index.find(home_a[7], id_of).ref, BucketIdIndex::kAbsent);
    EXPECT_NE(index.find(home_b[7], id_of).ref, BucketIdIndex::kAbsent);
    EXPECT_EQ(index.find(home_a[0], id_of).ref, BucketIdIndex::kAbsent);
    EXPECT_EQ(index.find(home_b[0], id_of).ref, BucketIdIndex::kAbsent);
}

// The unkeyed multiplier is invertible, so ids can be picked to share one home at every size.
TEST(BucketIdIndex, IdsPickedForTheUnkeyedHashAreScatteredByAKey) {
    constexpr std::uint64_t golden = BucketIdIndex::multiplier_for(0);
    std::uint64_t inverse = golden; // Newton's iteration: each step doubles the bits that are right
    for (int i = 0; i < 6; ++i) {
        inverse *= 2 - golden * inverse;
    }
    ASSERT_EQ(golden * inverse, 1U);
    std::vector<std::int64_t> ids;
    for (std::uint64_t h = 1; h <= 2'000; ++h) {
        ids.push_back(static_cast<std::int64_t>(h * inverse));
    }
    const auto most_on_one_home = [&ids](const BucketIdIndex& index) {
        std::map<const void*, int> homes;
        int most = 0;
        for (const std::int64_t id : ids) {
            most = std::max(most, ++homes[index.home_line(id)]);
        }
        return most;
    };

    const BucketIdIndex unkeyed{8'192};
    ASSERT_EQ(most_on_one_home(unkeyed), 2'000)
        << "the construction no longer works, and the test proves nothing";

    BucketIdIndex keyed{8'192, 0x5EED'0F1D'C0FF'EEULL};
    EXPECT_LE(most_on_one_home(keyed), 7) << "more than a bucket holds on one home";
    const auto id_of = [&ids](std::uint32_t ref) { return ids[ref]; };
    for (std::size_t i = 0; i < ids.size(); ++i) {
        keyed.insert(ids[i], static_cast<std::uint32_t>(i));
    }
    ASSERT_TRUE(keyed.validate_internal_state());
    for (std::size_t i = 0; i < ids.size(); ++i) {
        ASSERT_EQ(keyed.find(ids[i], id_of).ref, i) << i;
    }

    const BucketIdIndex moved{std::move(keyed)};
    EXPECT_EQ(moved.multiplier(), BucketIdIndex::multiplier_for(0x5EED'0F1D'C0FF'EEULL));
    for (std::size_t i = 0; i < ids.size(); ++i) {
        ASSERT_EQ(moved.find(ids[i], id_of).ref, i) << i;
    }
}

TEST(BucketIdIndex, AKeyGivesAnOddMultiplierOfItsOwn) {
    // Odd, or the bottom bit of every id is lost; its own, or the key does nothing.
    EXPECT_EQ(BucketIdIndex::multiplier_for(0), 0x9E37'79B9'7F4A'7C15ULL);
    std::vector<std::uint64_t> seen{BucketIdIndex::multiplier_for(0)};
    for (std::uint64_t key = 1; key <= 1'000; ++key) {
        const std::uint64_t multiplier = BucketIdIndex::multiplier_for(key);
        EXPECT_EQ(multiplier & 1U, 1U) << key;
        seen.push_back(multiplier);
    }
    std::ranges::sort(seen);
    EXPECT_EQ(std::ranges::adjacent_find(seen), seen.end()) << "two keys gave one multiplier";
    EXPECT_EQ((BucketIdIndex{0, 77}.multiplier()), (BucketIdIndex{4'096, 77}.multiplier()));
}

TEST(KeyedIdHash, MultiplesOfAMapsBucketCountDoNotShareABucket) {
    std::unordered_map<std::int64_t, int, KeyedIdHash> map{
        0, KeyedIdHash{BucketIdIndex::multiplier_for(77)}};
    map.reserve(2'000);
    const auto buckets = static_cast<std::int64_t>(map.bucket_count());
    for (std::int64_t k = 1; k <= 1'000; ++k) {
        map.emplace(k * buckets, 0);
    }
    ASSERT_EQ(map.bucket_count(), static_cast<std::size_t>(buckets))
        << "it grew, and the multiples are no longer";
    std::size_t longest = 0;
    for (std::size_t b = 0; b < map.bucket_count(); ++b) {
        longest = std::max(longest, map.bucket_size(b));
    }
    EXPECT_LE(longest, 8U);
}

} // namespace
} // namespace oeme::core
