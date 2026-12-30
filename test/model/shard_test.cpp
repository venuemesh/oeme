// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/model/shard.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <set>
#include <vector>

namespace oeme::core {
namespace {

TEST(Shard, ASingleShardOwnsEverything) {
    const ShardSpec only = ShardSpec::of(0, 1);
    EXPECT_EQ(only.count(), 1);
    EXPECT_EQ(only.shard_mask, 0);
    EXPECT_TRUE(only.is_leader());

    for (const std::int64_t key : {std::int64_t{0}, std::int64_t{1}, std::int64_t{-7},
                                   std::int64_t{1'000'003}, std::int64_t{1} << 40}) {
        EXPECT_TRUE(only.owns(key)) << "key " << key;
    }
}

TEST(Shard, EveryKeyBelongsToExactlyOneShard) {
    for (const std::int32_t count : {1, 2, 4, 8, 16}) {
        std::vector<ShardSpec> shards;
        for (std::int32_t id = 0; id < count; ++id) {
            shards.push_back(ShardSpec::of(id, count));
        }

        for (std::int64_t key = -1'000; key <= 1'000; ++key) {
            int owners = 0;
            for (const ShardSpec& shard : shards) {
                owners += shard.owns(key) ? 1 : 0;
            }
            ASSERT_EQ(owners, 1) << "count " << count << ", key " << key;
        }
    }
}

TEST(Shard, OwnershipIsTheLowBitsOfTheKey) {
    const ShardSpec third_of_four = ShardSpec::of(3, 4);
    EXPECT_EQ(third_of_four.shard_mask, 3);
    EXPECT_FALSE(third_of_four.is_leader());

    EXPECT_TRUE(third_of_four.owns(3));
    EXPECT_TRUE(third_of_four.owns(7));
    EXPECT_TRUE(third_of_four.owns(1'000'003));
    EXPECT_FALSE(third_of_four.owns(0));
    EXPECT_FALSE(third_of_four.owns(2));
}

TEST(Shard, ExactlyOneShardLeads) {
    for (const std::int32_t count : {1, 2, 4, 8}) {
        int leaders = 0;
        for (std::int32_t id = 0; id < count; ++id) {
            leaders += ShardSpec::of(id, count).is_leader() ? 1 : 0;
        }
        EXPECT_EQ(leaders, 1) << "count " << count;
    }
}

TEST(Shard, ACountThatIsNotAPowerOfTwoIsRefused) {
    EXPECT_THROW(static_cast<void>(ShardSpec::of(0, 0)), std::invalid_argument);
    EXPECT_THROW(static_cast<void>(ShardSpec::of(0, 3)), std::invalid_argument);
    EXPECT_THROW(static_cast<void>(ShardSpec::of(0, 6)), std::invalid_argument);
    EXPECT_THROW(static_cast<void>(ShardSpec::of(0, -2)), std::invalid_argument);

    EXPECT_NO_THROW(static_cast<void>(ShardSpec::of(0, 1)));
    EXPECT_NO_THROW(static_cast<void>(ShardSpec::of(1, 2)));
    EXPECT_NO_THROW(static_cast<void>(ShardSpec::of(7, 8)));
}

TEST(Shard, AnIdOutsideTheCountIsRefused) {
    EXPECT_THROW(static_cast<void>(ShardSpec::of(2, 2)), std::invalid_argument);
    EXPECT_THROW(static_cast<void>(ShardSpec::of(-1, 2)), std::invalid_argument);
}

TEST(Shard, TheKeysAreSpreadEvenly) {
    constexpr std::int32_t kCount = 4;
    constexpr std::int64_t kKeys = 4'000;

    for (std::int32_t id = 0; id < kCount; ++id) {
        const ShardSpec shard = ShardSpec::of(id, kCount);
        std::int64_t owned = 0;
        for (std::int64_t key = 0; key < kKeys; ++key) {
            owned += shard.owns(key) ? 1 : 0;
        }
        EXPECT_EQ(owned, kKeys / kCount) << "shard " << id;
    }
}

} // namespace
} // namespace oeme::core
