// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/common/flat_map.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <limits>
#include <map>
#include <random>
#include <string>
#include <unordered_map>
#include <vector>

namespace oeme::core {
namespace {

using Map = FlatMap<std::int64_t, std::int64_t>;

std::map<std::int64_t, std::int64_t> contents(const Map& map) {
    std::map<std::int64_t, std::int64_t> out;
    map.for_each([&out](std::int64_t key, std::int64_t value) { out[key] = value; });
    return out;
}

TEST(FlatMap, StartsEmpty) {
    const Map map;
    EXPECT_EQ(map.size(), 0U);
    EXPECT_TRUE(map.empty());
    EXPECT_EQ(map.find(1), nullptr);
    EXPECT_FALSE(map.contains(1));
}

TEST(FlatMap, KeepsWhatItIsGiven) {
    Map map;
    map.insert_or_assign(10, 100);
    map.insert_or_assign(20, 200);

    ASSERT_NE(map.find(10), nullptr);
    EXPECT_EQ(*map.find(10), 100);
    EXPECT_EQ(*map.find(20), 200);
    EXPECT_EQ(map.size(), 2U);
    EXPECT_EQ(map.find(30), nullptr);
}

TEST(FlatMap, AssigningOverAKeyReplacesTheValue) {
    Map map;
    map.insert_or_assign(10, 100);
    map.insert_or_assign(10, 999);

    EXPECT_EQ(*map.find(10), 999);
    EXPECT_EQ(map.size(), 1U) << "a replacement was counted as an insertion";
}

TEST(FlatMap, SubscriptDefaultConstructsWhatIsMissing) {
    Map map;
    EXPECT_EQ(map[7], 0);
    map[7] = 42;
    EXPECT_EQ(*map.find(7), 42);
    EXPECT_EQ(map.size(), 1U);
}

TEST(FlatMap, ErasingWhatIsNotThereChangesNothing) {
    Map map;
    map.insert_or_assign(10, 100);
    EXPECT_FALSE(map.erase(20));
    EXPECT_EQ(map.size(), 1U);
    EXPECT_TRUE(map.contains(10));
}

TEST(FlatMap, NegativeAndExtremeKeys) {
    // The sentinel is the most negative key, so the value just above it and zero must work.
    Map map;
    const std::vector<std::int64_t> keys = {-1, 0, 1, std::numeric_limits<std::int64_t>::min() + 1,
                                            std::numeric_limits<std::int64_t>::max()};

    for (std::size_t i = 0; i < keys.size(); ++i) {
        map.insert_or_assign(keys[i], static_cast<std::int64_t>(i));
    }
    EXPECT_EQ(map.size(), keys.size());
    for (std::size_t i = 0; i < keys.size(); ++i) {
        ASSERT_NE(map.find(keys[i]), nullptr) << keys[i];
        EXPECT_EQ(*map.find(keys[i]), static_cast<std::int64_t>(i)) << keys[i];
    }
}

TEST(FlatMap, ClearKeepsTheMemory) {
    Map map;
    for (std::int64_t key = 1; key <= 100; ++key) {
        map.insert_or_assign(key, key);
    }
    const std::size_t grown = map.capacity();

    map.clear();
    EXPECT_EQ(map.size(), 0U);
    EXPECT_FALSE(map.contains(50));
    EXPECT_EQ(map.capacity(), grown) << "clearing gave the table back";

    map.insert_or_assign(1, 1);
    EXPECT_EQ(*map.find(1), 1);
}

TEST(FlatMap, ErasingLeavesNoTombstonesBehind) {
    Map map;
    map.reserve(128);
    const std::size_t reserved = map.capacity();

    for (std::int64_t round = 0; round < 100'000; ++round) {
        map.insert_or_assign(round, round);
        if (round >= 64) {
            EXPECT_TRUE(map.erase(round - 64));
        }
    }

    EXPECT_LE(map.size(), 65U);
    EXPECT_EQ(map.capacity(), reserved)
        << "the table grew while holding sixty-four entries: deletion is leaving something behind";
}

TEST(FlatMap, ProbeRunsSurviveHavingTheirMiddleRemoved) {
    Map map;
    map.reserve(8);

    std::vector<std::int64_t> kept;
    for (std::int64_t key = 1; key <= 6; ++key) {
        map.insert_or_assign(key, key * 10);
    }
    for (std::int64_t key = 1; key <= 6; ++key) {
        if (key % 2 == 0) {
            EXPECT_TRUE(map.erase(key)) << key;
        } else {
            kept.push_back(key);
        }
    }

    for (const std::int64_t key : kept) {
        ASSERT_NE(map.find(key), nullptr) << key << " was lost when its neighbours were erased";
        EXPECT_EQ(*map.find(key), key * 10);
    }
    for (const std::int64_t key : {2, 4, 6}) {
        EXPECT_EQ(map.find(key), nullptr) << key;
    }
}

TEST(FlatMap, TheTableWraps) {
    for (int attempt = 0; attempt < 32; ++attempt) {
        Map map;
        map.reserve(16);
        const std::size_t capacity = map.capacity();

        std::vector<std::int64_t> keys;
        for (std::int64_t i = 0; i < 11; ++i) {
            const std::int64_t key = 1 + i * 977 + attempt * 13;
            keys.push_back(key);
            map.insert_or_assign(key, key);
        }
        ASSERT_EQ(map.capacity(), capacity) << "the table grew; the load factor is off";

        for (const std::int64_t key : keys) {
            ASSERT_NE(map.find(key), nullptr) << "attempt " << attempt << ", key " << key;
        }
    }
}

TEST(FlatMap, GrowingKeepsEverything) {
    Map map;
    for (std::int64_t key = 1; key <= 10'000; ++key) {
        map.insert_or_assign(key, key * 3);
    }
    ASSERT_EQ(map.size(), 10'000U);
    for (std::int64_t key = 1; key <= 10'000; ++key) {
        ASSERT_NE(map.find(key), nullptr) << key;
        EXPECT_EQ(*map.find(key), key * 3) << key;
    }
}

TEST(FlatMap, ReservingUpFrontAvoidsGrowingAtAll) {
    Map map;
    map.reserve(1'000);
    const std::size_t reserved = map.capacity();

    for (std::int64_t key = 1; key <= 1'000; ++key) {
        map.insert_or_assign(key, key);
    }
    EXPECT_EQ(map.capacity(), reserved)
        << "a map reserved for a thousand entries rehashed while taking a thousand entries";
    EXPECT_LE(map.size() * 10, map.capacity() * 7) << "the load factor went past its limit of 0.7";
}

TEST(FlatMap, ForEachSeesEveryEntryOnce) {
    Map map;
    for (std::int64_t key = 1; key <= 500; ++key) {
        map.insert_or_assign(key, key * 2);
    }
    for (std::int64_t key = 1; key <= 500; key += 3) {
        map.erase(key);
    }

    std::size_t seen = 0;
    map.for_each([&seen](std::int64_t key, std::int64_t value) {
        EXPECT_EQ(value, key * 2);
        ++seen;
    });
    EXPECT_EQ(seen, map.size());
}

TEST(FlatMap, ForEachCanChangeWhatItSees) {
    Map map;
    for (std::int64_t key = 1; key <= 10; ++key) {
        map.insert_or_assign(key, key);
    }
    map.for_each([](std::int64_t, std::int64_t& value) { value *= 100; });

    for (std::int64_t key = 1; key <= 10; ++key) {
        EXPECT_EQ(*map.find(key), key * 100) << key;
    }
}

enum class KeyShape { Sequential, Sparse, Clustered, Adversarial };

class FlatMapDifferential : public ::testing::TestWithParam<KeyShape> {
protected:
    std::int64_t key_for(std::mt19937_64& rng, std::int64_t counter) const {
        switch (GetParam()) {
        case KeyShape::Sequential:
            return counter + 1;
        case KeyShape::Sparse:
            return static_cast<std::int64_t>(rng() >> 1) + 1;
        case KeyShape::Clustered:
            return 1'000'000 + static_cast<std::int64_t>(rng() % 512);
        case KeyShape::Adversarial:
            return 1 + static_cast<std::int64_t>(rng() % 4'096) * 65'536;
        }
        return counter + 1;
    }
};

TEST_P(FlatMapDifferential, MatchesAnOrdinaryMapUnderRandomOperations) {
    std::mt19937_64 rng{0xF1A7};
    Map flat;
    std::unordered_map<std::int64_t, std::int64_t> reference;
    std::vector<std::int64_t> live;

    for (std::int64_t step = 0; step < 40'000; ++step) {
        const std::uint64_t roll = rng() % 100;

        if (live.empty() || roll < 55) {
            const std::int64_t key = key_for(rng, step);
            const auto value = static_cast<std::int64_t>(rng() % 1'000'000);
            flat.insert_or_assign(key, value);
            const bool was_new = reference.insert_or_assign(key, value).second;
            if (was_new) {
                live.push_back(key);
            }
        } else if (roll < 80) {
            const std::int64_t key = live[rng() % live.size()];
            const std::int64_t* found = flat.find(key);
            const auto expected = reference.find(key);
            ASSERT_NE(found, nullptr) << "step " << step << ", key " << key;
            ASSERT_NE(expected, reference.end());
            ASSERT_EQ(*found, expected->second) << "step " << step << ", key " << key;
        } else {
            const std::size_t index = rng() % live.size();
            const std::int64_t key = live[index];
            live.erase(live.begin() + static_cast<std::ptrdiff_t>(index));

            EXPECT_EQ(flat.erase(key), reference.erase(key) == 1)
                << "step " << step << ", key " << key;
        }

        ASSERT_EQ(flat.size(), reference.size()) << "step " << step;
    }

    const std::map<std::int64_t, std::int64_t> got = contents(flat);
    const std::map<std::int64_t, std::int64_t> want{reference.begin(), reference.end()};
    EXPECT_EQ(got, want);
}

INSTANTIATE_TEST_SUITE_P(Shapes,
                         FlatMapDifferential,
                         ::testing::Values(KeyShape::Sequential,
                                           KeyShape::Sparse,
                                           KeyShape::Clustered,
                                           KeyShape::Adversarial),
                         [](const auto& shape) {
                             switch (shape.param) {
                             case KeyShape::Sequential:
                                 return "Sequential";
                             case KeyShape::Sparse:
                                 return "Sparse";
                             case KeyShape::Clustered:
                                 return "Clustered";
                             case KeyShape::Adversarial:
                                 return "Adversarial";
                             }
                             return "Unknown";
                         });

using RememberingMap =
    FlatMap<std::int64_t, std::int64_t, std::numeric_limits<std::int64_t>::min(), true>;

TEST(FlatMap, AClearedMapForgetsItsLastLookup) {
    RememberingMap map;
    map.insert_or_assign(10, 100);
    ASSERT_NE(map.find(10), nullptr);
    map.clear();
    EXPECT_EQ(map.find(10), nullptr) << "the remembered slot was answered after the clear";
    EXPECT_FALSE(map.contains(10));
}

TEST(FlatMap, AReservedMapForgetsWhereItsLastLookupWas) {
    RememberingMap map;
    for (std::int64_t key = 1; key <= 5; ++key) {
        map.insert_or_assign(key * 7919, key);
    }
    for (std::int64_t key = 1; key <= 5; ++key) {
        ASSERT_NE(map.find(key * 7919), nullptr);
        map.reserve(map.capacity() * 4);
        ASSERT_NE(map.find(key * 7919), nullptr) << key;
        EXPECT_EQ(*map.find(key * 7919), key)
            << "the remembered slot was answered after the slots moved";
    }
}

TEST_P(FlatMapDifferential, RemembersRightlyUnderRandomOperations) {
    std::mt19937_64 rng{0x5EED};
    RememberingMap flat;
    std::unordered_map<std::int64_t, std::int64_t> reference;
    std::vector<std::int64_t> live;

    for (std::int64_t step = 0; step < 40'000; ++step) {
        const std::uint64_t roll = rng() % 1'000;
        if (live.empty() || roll < 500) {
            const std::int64_t key = key_for(rng, step);
            const auto value = static_cast<std::int64_t>(rng() % 1'000'000);
            flat.insert_or_assign(key, value);
            if (reference.insert_or_assign(key, value).second) {
                live.push_back(key);
            }
        } else if (roll < 780) {
            const std::int64_t key = live[rng() % live.size()];
            for (int again = 0; again < 2; ++again) {
                const std::int64_t* found = flat.find(key);
                ASSERT_NE(found, nullptr) << "step " << step << ", key " << key;
                ASSERT_EQ(*found, reference.at(key)) << "step " << step << ", key " << key;
            }
        } else if (roll < 990) {
            const std::size_t index = rng() % live.size();
            const std::int64_t key = live[index];
            live.erase(live.begin() + static_cast<std::ptrdiff_t>(index));
            ASSERT_NE(flat.find(key), nullptr);
            EXPECT_EQ(flat.erase(key), reference.erase(key) == 1)
                << "step " << step << ", key " << key;
            EXPECT_EQ(flat.find(key), nullptr) << "step " << step << ", key " << key;
        } else if (roll < 997) {
            flat.reserve(flat.size() * 3 + 8);
        } else {
            flat.clear();
            reference.clear();
            live.clear();
        }
        ASSERT_EQ(flat.size(), reference.size()) << "step " << step;
    }
    std::map<std::int64_t, std::int64_t> got;
    flat.for_each([&got](std::int64_t key, std::int64_t value) { got[key] = value; });
    const std::map<std::int64_t, std::int64_t> want{reference.begin(), reference.end()};
    EXPECT_EQ(got, want);
}

struct Position {
    std::int64_t open = 0;
    std::int64_t closed = 0;
    friend bool operator==(const Position&, const Position&) = default;
};

TEST(FlatMap, AKeyAndItsValueShareACacheLine) {
    Map map;
    map.reserve(1'000);
    for (std::int64_t key = 1; key <= 600; ++key) {
        map.insert_or_assign(key * 7919, key);
    }
    std::size_t checked = 0;
    for (std::int64_t key = 1; key <= 600; ++key) {
        const std::int64_t* slot = map.prefetch(key * 7919);
        if (*slot != key * 7919) {
            continue;
        }
        const auto key_line = reinterpret_cast<std::uintptr_t>(slot) / 64;
        const auto value_line = reinterpret_cast<std::uintptr_t>(map.find(key * 7919)) / 64;
        EXPECT_EQ(key_line, value_line) << key;
        ++checked;
    }
    EXPECT_GT(checked, 300U);
}

TEST(FlatMap, HoldsASmallerKey) {
    FlatMap<std::int32_t, std::int64_t> map;
    map.insert_or_assign(11, 5'000);
    map.insert_or_assign(15, 7'000);

    EXPECT_EQ(*map.find(11), 5'000);
    EXPECT_EQ(*map.find(15), 7'000);
    EXPECT_EQ(map.find(12), nullptr);
}

TEST(FlatMap, HoldsAValueThatIsNotANumber) {
    FlatMap<std::int32_t, Position> map;
    map.insert_or_assign(241, Position{.open = 5, .closed = 2});
    ASSERT_NE(map.find(241), nullptr);
    EXPECT_EQ(*map.find(241), (Position{.open = 5, .closed = 2}));

    map.find(241)->open = 9;
    EXPECT_EQ(map.find(241)->open, 9);
}

} // namespace
} // namespace oeme::core
