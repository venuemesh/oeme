// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/risk/user_profile_store.hpp"

#include <gtest/gtest.h>

#include <bit>
#include <cstdint>
#include <limits>
#include <random>
#include <unordered_map>
#include <vector>

namespace oeme::core {
namespace {

TEST(UserProfileStore, FindsWhatItCreatedAndNothingElse) {
    UserProfileStore store;
    EXPECT_EQ(store.find(7), nullptr);

    const auto [profile, created] = store.try_emplace(7);
    ASSERT_NE(profile, nullptr);
    EXPECT_TRUE(created);
    EXPECT_EQ(profile->uid(), 7);
    EXPECT_EQ(profile->status(), UserStatus::ACTIVE);
    EXPECT_EQ(store.find(7), profile);
    EXPECT_EQ(store.find(8), nullptr);
    EXPECT_EQ(store.size(), 1U);
}

TEST(UserProfileStore, ASecondCreationReturnsTheFirstProfile) {
    UserProfileStore store;
    UserProfile* first = store.try_emplace(7).first;
    first->set_balance(15, 100);

    const auto [again, created] = store.try_emplace(7);
    EXPECT_FALSE(created);
    EXPECT_EQ(again, first);
    EXPECT_EQ(again->balance(15), 100);
    EXPECT_EQ(store.size(), 1U);
}

TEST(UserProfileStore, AProfileNeverMovesWhileOthersAreCreated) {
    UserProfileStore store;
    UserProfile* first = store.try_emplace(1).first;
    first->set_balance(15, 42);

    std::vector<UserProfile*> held{first};
    for (std::int64_t uid = 2; uid <= 50'000; ++uid) {
        UserProfile* profile = store.try_emplace(uid).first;
        if (uid % 997 == 0) {
            held.push_back(profile);
        }
    }

    EXPECT_EQ(store.find(1), first);
    EXPECT_EQ(first->uid(), 1);
    EXPECT_EQ(first->balance(15), 42);
    for (UserProfile* profile : held) {
        EXPECT_EQ(store.find(profile->uid()), profile);
    }
    EXPECT_GT(store.size(), 3 * UserProfileStore::kBlockSize);
}

TEST(UserProfileStore, TheIndexStaysUnderItsLoadFactor) {
    UserProfileStore store;
    for (std::int64_t uid = 1; uid <= 10'000; ++uid) {
        static_cast<void>(store.try_emplace(uid * 31));
        ASSERT_TRUE(std::has_single_bit(store.index_capacity())) << uid;
        ASSERT_LE(store.size() * 10, store.index_capacity() * 7) << uid;
    }
}

TEST(UserProfileStore, IteratesInTheOrderOfCreation) {
    UserProfileStore store;
    const std::vector<std::int64_t> uids{900, 3, 77, -5, 1'000'000'007, 0, 41};
    for (const std::int64_t uid : uids) {
        static_cast<void>(store.try_emplace(uid));
    }

    std::vector<std::int64_t> seen;
    store.for_each([&seen](std::int64_t uid, const UserProfile& profile) {
        EXPECT_EQ(profile.uid(), uid);
        seen.push_back(uid);
    });
    EXPECT_EQ(seen, uids);
}

TEST(UserProfileStore, TheUidThatMarksAnEmptySlotIsStillAUser) {
    constexpr std::int64_t kLowest = std::numeric_limits<std::int64_t>::min();
    UserProfileStore store;
    EXPECT_EQ(store.find(kLowest), nullptr);

    const auto [profile, created] = store.try_emplace(kLowest);
    ASSERT_NE(profile, nullptr);
    EXPECT_TRUE(created);
    EXPECT_EQ(profile->uid(), kLowest);
    EXPECT_EQ(store.find(kLowest), profile);
    EXPECT_FALSE(store.try_emplace(kLowest).second);

    // Kept beside the table: eleven uids fill sixteen slots to 0.69, and a twelfth would grow it.
    for (std::int64_t uid = 1; uid <= 11; ++uid) {
        static_cast<void>(store.try_emplace(uid));
    }
    EXPECT_EQ(store.size(), 12U);
    EXPECT_EQ(store.index_capacity(), 16U);
    EXPECT_EQ(store.find(kLowest), profile);

    std::size_t visited = 0;
    store.for_each([&visited](std::int64_t, const UserProfile&) { ++visited; });
    EXPECT_EQ(visited, 12U);
}

TEST(UserProfileStore, PrefetchAsksForNothingWhenThereIsNothing) {
    constexpr std::int64_t kLowest = std::numeric_limits<std::int64_t>::min();
    UserProfileStore store;
    EXPECT_EQ(store.prefetch_slot(7), nullptr);
    EXPECT_EQ(store.prefetch_profile(7), nullptr);

    static_cast<void>(store.try_emplace(kLowest));
    static_cast<void>(store.try_emplace(7));
    EXPECT_EQ(store.prefetch_slot(kLowest), nullptr);
    EXPECT_EQ(store.prefetch_profile(kLowest), nullptr);
}

TEST(UserProfileStore, PrefetchAsksForTheSlotAProbeStartsAtAndTheProfileItNames) {
    // Random, not arithmetic: Fibonacci hashing spreads a run so evenly that nothing collides.
    std::mt19937_64 random{7};
    std::vector<std::int64_t> uids;
    UserProfileStore store;
    while (uids.size() < 5'000) {
        const auto uid = static_cast<std::int64_t>(random() & ~std::uint64_t{1});
        if (store.try_emplace(uid).second) {
            uids.push_back(uid);
        }
    }

    std::size_t at_start = 0;
    std::size_t displaced = 0;
    for (const std::int64_t uid : uids) {
        const void* slot = store.prefetch_slot(uid);
        ASSERT_NE(slot, nullptr) << uid;
        const UserProfile* profile = store.prefetch_profile(uid);
        if (profile == nullptr) {
            ++displaced;
            continue;
        }
        ++at_start;
        EXPECT_EQ(profile, store.find(uid)) << uid;
        EXPECT_EQ(*static_cast<const std::int64_t*>(slot), uid);
    }
    EXPECT_GT(at_start, displaced);
    EXPECT_GT(displaced, 0U);

    for (const std::int64_t uid : uids) {
        EXPECT_EQ(store.prefetch_profile(uid | 1), nullptr) << (uid | 1);
    }
}

TEST(UserProfileStore, ClearForgetsEveryProfile) {
    UserProfileStore store;
    for (std::int64_t uid = 1; uid <= 3'000; ++uid) {
        static_cast<void>(store.try_emplace(uid));
    }
    static_cast<void>(store.try_emplace(std::numeric_limits<std::int64_t>::min()));
    store.clear();

    EXPECT_EQ(store.size(), 0U);
    EXPECT_EQ(store.find(1), nullptr);
    EXPECT_EQ(store.find(std::numeric_limits<std::int64_t>::min()), nullptr);
    std::size_t visited = 0;
    store.for_each([&visited](std::int64_t, const UserProfile&) { ++visited; });
    EXPECT_EQ(visited, 0U);

    const auto [profile, created] = store.try_emplace(2);
    EXPECT_TRUE(created);
    EXPECT_EQ(profile->balance(15), 0);
    EXPECT_EQ(store.size(), 1U);
}

TEST(UserProfileStore, AgreesWithAStandardMapOverRandomUids) {
    std::mt19937_64 random{20'261'114};
    std::uniform_int_distribution<std::int64_t> wide{std::numeric_limits<std::int64_t>::min() + 1,
                                                     std::numeric_limits<std::int64_t>::max()};
    std::uniform_int_distribution<std::int64_t> narrow{-2'000, 2'000};

    UserProfileStore store;
    std::unordered_map<std::int64_t, const UserProfile*> expected;
    for (int step = 0; step < 40'000; ++step) {
        const std::int64_t uid = step % 3 == 0 ? wide(random) : narrow(random);
        if (step % 2 == 0) {
            const auto [profile, created] = store.try_emplace(uid);
            const auto [where, inserted] = expected.try_emplace(uid, profile);
            ASSERT_EQ(created, inserted) << uid;
            ASSERT_EQ(profile, where->second) << uid;
        } else {
            const auto where = expected.find(uid);
            ASSERT_EQ(store.find(uid), where == expected.end() ? nullptr : where->second) << uid;
        }
    }
    EXPECT_EQ(store.size(), expected.size());

    const UserProfileStore& read_only = store;
    for (const auto& [uid, profile] : expected) {
        ASSERT_EQ(read_only.find(uid), profile) << uid;
    }
}

} // namespace
} // namespace oeme::core
