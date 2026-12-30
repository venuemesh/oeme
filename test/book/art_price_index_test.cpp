// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/book/art_price_index.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <iterator>
#include <limits>
#include <map>
#include <random>
#include <vector>

namespace oeme::core {
namespace {

constexpr std::uint32_t kNone = ArtPriceIndex::kNoValue;

struct Snapshot {
    std::vector<std::pair<std::int64_t, std::uint32_t>> ascending;
    std::vector<std::pair<std::int64_t, std::uint32_t>> descending;

    friend bool operator==(const Snapshot&, const Snapshot&) = default;
};

Snapshot snapshot_of(const ArtPriceIndex& index) {
    Snapshot out;
    index.for_each([&out](std::int64_t k, std::uint32_t v) { out.ascending.emplace_back(k, v); },
                   std::numeric_limits<std::size_t>::max());
    index.for_each_desc(
        [&out](std::int64_t k, std::uint32_t v) { out.descending.emplace_back(k, v); },
        std::numeric_limits<std::size_t>::max());
    return out;
}

Snapshot snapshot_of(const std::map<std::int64_t, std::uint32_t>& model) {
    Snapshot out;
    for (const auto& [k, v] : model) {
        out.ascending.emplace_back(k, v);
    }
    out.descending.assign(out.ascending.rbegin(), out.ascending.rend());
    return out;
}

std::uint32_t model_lower(const std::map<std::int64_t, std::uint32_t>& model, std::int64_t key) {
    const auto it = model.lower_bound(key);
    if (it == model.begin()) {
        return kNone;
    }
    return std::prev(it)->second;
}

std::uint32_t model_higher(const std::map<std::int64_t, std::uint32_t>& model, std::int64_t key) {
    const auto it = model.upper_bound(key);
    return it == model.end() ? kNone : it->second;
}

void expect_agrees(const ArtPriceIndex& index,
                   const std::map<std::int64_t, std::uint32_t>& model,
                   const std::vector<std::int64_t>& probes) {
    ASSERT_TRUE(index.validate_internal_state());
    ASSERT_EQ(index.size(), model.size());
    ASSERT_EQ(index.empty(), model.empty());
    ASSERT_EQ(snapshot_of(index), snapshot_of(model));

    for (const auto& [key, value] : model) {
        ASSERT_EQ(index.get(key), value) << "get(" << key << ")";
    }
    for (const std::int64_t probe : probes) {
        const auto it = model.find(probe);
        ASSERT_EQ(index.get(probe), it == model.end() ? kNone : it->second)
            << "get(" << probe << ")";
        ASSERT_EQ(index.lower_value(probe), model_lower(model, probe)) << "lower(" << probe << ")";
        ASSERT_EQ(index.higher_value(probe), model_higher(model, probe))
            << "higher(" << probe << ")";

        for (const bool lower : {true, false}) {
            const ArtPriceIndex::Probe near = index.nearest(probe, lower);
            const auto beyond = lower ? model.lower_bound(probe) : model.upper_bound(probe);
            if (lower ? beyond == model.begin() : beyond == model.end()) {
                ASSERT_EQ(near.neighbour, kNone) << "nearest(" << probe << ", " << lower << ")";
            } else {
                const auto& [key, value] = lower ? *std::prev(beyond) : *beyond;
                ASSERT_EQ(near.neighbour, value) << "nearest(" << probe << ", " << lower << ")";
                ASSERT_EQ(near.neighbour_key, key) << "nearest(" << probe << ", " << lower << ")";
            }
        }

        for (const bool lower : {true, false}) {
            const ArtPriceIndex::Probe answer = index.probe(probe, lower);
            if (it != model.end()) {
                ASSERT_EQ(answer.value, it->second) << "probe(" << probe << ")";
                ASSERT_EQ(answer.neighbour, kNone) << "probe(" << probe << ")";
            } else {
                ASSERT_EQ(answer.value, kNone) << "probe(" << probe << ")";
                ASSERT_EQ(answer.neighbour,
                          lower ? model_lower(model, probe) : model_higher(model, probe))
                    << "probe(" << probe << ", " << lower << ")";
            }
        }
    }
}

TEST(Art, StartsEmpty) {
    const ArtPriceIndex index;
    EXPECT_TRUE(index.empty());
    EXPECT_EQ(index.size(), 0U);
    EXPECT_EQ(index.get(42), kNone);
    EXPECT_EQ(index.lower_value(42), kNone);
    EXPECT_EQ(index.higher_value(42), kNone);
    EXPECT_TRUE(index.validate_internal_state());
}

TEST(Art, PutGetRemoveOne) {
    ArtPriceIndex index;
    index.put(81'600, 7);

    EXPECT_EQ(index.get(81'600), 7U);
    EXPECT_EQ(index.size(), 1U);
    EXPECT_TRUE(index.validate_internal_state());

    EXPECT_FALSE(index.remove(81'601)) << "removing an absent key changes nothing";
    EXPECT_EQ(index.size(), 1U);

    EXPECT_TRUE(index.remove(81'600));
    EXPECT_TRUE(index.empty());
    EXPECT_EQ(index.get(81'600), kNone);
    EXPECT_TRUE(index.validate_internal_state());
}

TEST(Art, PutReplacesRatherThanDuplicating) {
    ArtPriceIndex index;
    index.put(100, 1);
    index.put(100, 2);

    EXPECT_EQ(index.size(), 1U);
    EXPECT_EQ(index.get(100), 2U);
    EXPECT_TRUE(index.validate_internal_state());
}

TEST(Art, OrdersNegativeKeysBelowPositiveOnes) {
    ArtPriceIndex index;
    const std::vector<std::int64_t> keys = {
        std::numeric_limits<std::int64_t>::min(), -1'000'000, -1, 0, 1, 1'000'000,
        std::numeric_limits<std::int64_t>::max()};
    for (std::size_t i = 0; i < keys.size(); ++i) {
        index.put(keys[i], static_cast<std::uint32_t>(i));
    }

    std::vector<std::int64_t> seen;
    index.for_each([&seen](std::int64_t k, std::uint32_t) { seen.push_back(k); }, 100);
    EXPECT_EQ(seen, keys) << "ascending order must follow the signed values";

    EXPECT_EQ(index.lower_value(0), 2U) << "the key below zero is -1";
    EXPECT_EQ(index.higher_value(0), 4U) << "and the one above is 1";
    EXPECT_EQ(index.lower_value(std::numeric_limits<std::int64_t>::min()), kNone);
    EXPECT_EQ(index.higher_value(std::numeric_limits<std::int64_t>::max()), kNone);
    EXPECT_TRUE(index.validate_internal_state());
}

TEST(Art, NeighboursAreStrict) {
    ArtPriceIndex index;
    index.put(100, 1);
    index.put(200, 2);
    index.put(300, 3);

    EXPECT_EQ(index.lower_value(200), 1U) << "not 2";
    EXPECT_EQ(index.higher_value(200), 3U) << "not 2";
    EXPECT_EQ(index.lower_value(100), kNone);
    EXPECT_EQ(index.higher_value(300), kNone);
}

TEST(Art, NeighboursOfAnAbsentKey) {
    ArtPriceIndex index;
    index.put(100, 1);
    index.put(300, 3);

    EXPECT_EQ(index.lower_value(200), 1U);
    EXPECT_EQ(index.higher_value(200), 3U);
    EXPECT_EQ(index.lower_value(50), kNone);
    EXPECT_EQ(index.higher_value(500), kNone);
}

TEST(Art, AProbeFindsTheKeyOrTheNeighbourANewKeyWillHave) {
    ArtPriceIndex index;
    index.put(100, 1);
    index.put(200, 2);
    index.put(300, 3);

    const ArtPriceIndex::Probe present = index.probe(200, true);
    EXPECT_EQ(present.value, 2U);
    EXPECT_EQ(present.neighbour, kNone) << "a present key has no neighbour to report";

    const ArtPriceIndex::Probe below = index.probe(250, true);
    EXPECT_EQ(below.value, kNone);
    EXPECT_EQ(below.neighbour, 2U);
    const ArtPriceIndex::Probe above = index.probe(250, false);
    EXPECT_EQ(above.neighbour, 3U);

    index.put(250, 4);
    EXPECT_EQ(index.lower_value(250), below.neighbour) << "what the probe promised";
    EXPECT_EQ(index.higher_value(250), above.neighbour);

    EXPECT_EQ(index.probe(50, true).neighbour, kNone) << "nothing below the smallest";
    EXPECT_EQ(index.probe(50, false).neighbour, 1U);
}

TEST(Art, NeighboursAcrossADeepPrefix) {
    ArtPriceIndex index;
    for (std::int64_t i = 0; i < 200; ++i) {
        index.put(1'000'000 + i, static_cast<std::uint32_t>(i));
    }

    EXPECT_EQ(index.lower_value(1'000'100), 99U);
    EXPECT_EQ(index.higher_value(1'000'100), 101U);
    EXPECT_EQ(index.lower_value(1'000'000), kNone);
    EXPECT_EQ(index.higher_value(1'000'199), kNone);
    EXPECT_TRUE(index.validate_internal_state());
}

TEST(Art, NeighbourWhenTheKeyDivergesAboveOrBelowASubtree) {
    ArtPriceIndex index;
    for (std::int64_t i = 0; i < 40; ++i) {
        index.put(0x0100'0000'0000'0000LL + i, static_cast<std::uint32_t>(i));
    }

    EXPECT_EQ(index.lower_value(0), kNone);
    EXPECT_EQ(index.higher_value(0), 0U) << "the smallest key in the subtree";

    EXPECT_EQ(index.higher_value(0x0200'0000'0000'0000LL), kNone);
    EXPECT_EQ(index.lower_value(0x0200'0000'0000'0000LL), 39U) << "the largest";
}

std::int64_t key_with_byte(std::size_t depth, std::uint8_t byte) {
    const std::uint64_t encoded = static_cast<std::uint64_t>(byte) << (56 - 8 * depth);
    return static_cast<std::int64_t>(encoded ^ 0x8000'0000'0000'0000ULL);
}

TEST(Art, GrowsThroughEveryNodeTypeAndBack) {
    ArtPriceIndex index;
    std::map<std::int64_t, std::uint32_t> model;

    // 256 children under one node force NODE4 -> 16 -> 48 -> 256.
    for (int b = 0; b < 256; ++b) {
        const std::int64_t key = key_with_byte(7, static_cast<std::uint8_t>(b));
        index.put(key, static_cast<std::uint32_t>(b));
        model[key] = static_cast<std::uint32_t>(b);
        ASSERT_TRUE(index.validate_internal_state()) << "after inserting byte " << b;
        ASSERT_EQ(index.size(), model.size());
    }
    ASSERT_EQ(snapshot_of(index), snapshot_of(model));

    for (int b = 0; b < 256; ++b) {
        const std::int64_t key = key_with_byte(7, static_cast<std::uint8_t>(b));
        ASSERT_TRUE(index.remove(key)) << "removing byte " << b;
        model.erase(key);
        ASSERT_TRUE(index.validate_internal_state()) << "after removing byte " << b;
        ASSERT_EQ(snapshot_of(index), snapshot_of(model)) << "after removing byte " << b;
    }
    EXPECT_TRUE(index.empty());
}

TEST(Art, ShrinkingDoesNotDependOnRemovalOrder) {
    for (const bool descending : {false, true}) {
        ArtPriceIndex index;
        std::map<std::int64_t, std::uint32_t> model;
        for (int b = 0; b < 60; ++b) {
            const std::int64_t key = key_with_byte(7, static_cast<std::uint8_t>(b));
            index.put(key, static_cast<std::uint32_t>(b));
            model[key] = static_cast<std::uint32_t>(b);
        }

        for (int i = 0; i < 55; ++i) {
            const int b = descending ? 59 - i : i;
            const std::int64_t key = key_with_byte(7, static_cast<std::uint8_t>(b));
            ASSERT_TRUE(index.remove(key));
            model.erase(key);
            ASSERT_TRUE(index.validate_internal_state())
                << (descending ? "descending" : "ascending") << " removal at " << b;
            ASSERT_EQ(snapshot_of(index), snapshot_of(model));
        }
    }
}

TEST(Art, SplitsAPrefixAtEveryBytePosition) {
    for (std::size_t depth = 0; depth < 8; ++depth) {
        ArtPriceIndex index;
        std::map<std::int64_t, std::uint32_t> model;

        const std::int64_t base = 0x0102'0304'0506'0700LL;
        index.put(base, 1);
        index.put(base + 1, 2);
        model[base] = 1;
        model[base + 1] = 2;

        const std::int64_t diverging =
            base ^ (std::int64_t{0x40} << (56 - 8 * static_cast<int>(depth)));
        index.put(diverging, 3);
        model[diverging] = 3;

        ASSERT_TRUE(index.validate_internal_state()) << "split at depth " << depth;
        ASSERT_EQ(snapshot_of(index), snapshot_of(model)) << "split at depth " << depth;
        ASSERT_EQ(index.get(base), 1U);
        ASSERT_EQ(index.get(base + 1), 2U);
        ASSERT_EQ(index.get(diverging), 3U);
    }
}

TEST(Art, CollapsesWhenABranchLosesItsSecondChild) {
    ArtPriceIndex index;
    index.put(0x0100'0000'0000'0000LL, 1);
    index.put(0x0200'0000'0000'0000LL, 2);
    index.put(0x0200'0000'0000'0001LL, 3);
    ASSERT_TRUE(index.validate_internal_state());

    ASSERT_TRUE(index.remove(0x0200'0000'0000'0001LL));
    EXPECT_TRUE(index.validate_internal_state()) << "the inner branch must have collapsed";
    EXPECT_EQ(index.get(0x0200'0000'0000'0000LL), 2U);
    EXPECT_EQ(index.get(0x0100'0000'0000'0000LL), 1U);

    ASSERT_TRUE(index.remove(0x0100'0000'0000'0000LL));
    EXPECT_TRUE(index.validate_internal_state());
    EXPECT_EQ(index.size(), 1U);
}

TEST(Art, IterationRespectsItsLimit) {
    ArtPriceIndex index;
    for (std::int64_t i = 0; i < 50; ++i) {
        index.put(i * 7, static_cast<std::uint32_t>(i));
    }

    std::vector<std::int64_t> ascending;
    index.for_each([&](std::int64_t k, std::uint32_t) { ascending.push_back(k); }, 5);
    EXPECT_EQ(ascending, (std::vector<std::int64_t>{0, 7, 14, 21, 28}));

    std::vector<std::int64_t> descending;
    index.for_each_desc([&](std::int64_t k, std::uint32_t) { descending.push_back(k); }, 3);
    EXPECT_EQ(descending, (std::vector<std::int64_t>{343, 336, 329}));

    EXPECT_EQ(index.size(10), 10U) << "size is capped the same way";
    EXPECT_EQ(index.size(1'000), 50U);
}

TEST(Art, IterationOfAnEmptyTreeVisitsNothing) {
    const ArtPriceIndex index;
    int calls = 0;
    index.for_each([&calls](std::int64_t, std::uint32_t) { ++calls; }, 100);
    index.for_each_desc([&calls](std::int64_t, std::uint32_t) { ++calls; }, 100);
    EXPECT_EQ(calls, 0);
}

TEST(Art, ReusesFreedNodes) {
    ArtPriceIndex index;
    for (int cycle = 0; cycle < 20; ++cycle) {
        for (std::int64_t i = 0; i < 300; ++i) {
            index.put(i, static_cast<std::uint32_t>(i));
        }
        ASSERT_TRUE(index.validate_internal_state()) << "cycle " << cycle;
        for (std::int64_t i = 0; i < 300; ++i) {
            ASSERT_TRUE(index.remove(i));
        }
        ASSERT_TRUE(index.empty());
        ASSERT_TRUE(index.validate_internal_state()) << "cycle " << cycle;
    }
}

TEST(Art, ClearLeavesAUsableTree) {
    ArtPriceIndex index;
    for (std::int64_t i = 0; i < 100; ++i) {
        index.put(i, static_cast<std::uint32_t>(i));
    }
    index.clear();

    EXPECT_TRUE(index.empty());
    EXPECT_EQ(index.get(50), kNone);
    EXPECT_TRUE(index.validate_internal_state());

    index.put(50, 5);
    EXPECT_EQ(index.get(50), 5U);
    EXPECT_TRUE(index.validate_internal_state());
}

TEST(Art, StateHashFollowsTheContentNotTheShape) {
    ArtPriceIndex ascending;
    ArtPriceIndex descending;
    for (std::int64_t i = 0; i < 100; ++i) {
        ascending.put(i * 13, static_cast<std::uint32_t>(i));
    }
    for (std::int64_t i = 99; i >= 0; --i) {
        descending.put(i * 13, static_cast<std::uint32_t>(i));
    }
    EXPECT_EQ(ascending.state_hash(), descending.state_hash());

    descending.put(7, 1);
    EXPECT_NE(ascending.state_hash(), descending.state_hash());
}

enum class Distribution { Dense, Sparse, Clustered, Sequential };

std::int64_t draw_key(Distribution distribution, std::mt19937_64& rng) {
    switch (distribution) {
    case Distribution::Dense:
        return 1'000'000 + static_cast<std::int64_t>(rng() % 300);
    case Distribution::Sparse:
        return static_cast<std::int64_t>(rng());
    case Distribution::Clustered: {
        const std::int64_t band = static_cast<std::int64_t>(rng() % 5) << 48;
        return band + static_cast<std::int64_t>(rng() % 500);
    }
    case Distribution::Sequential:
        return static_cast<std::int64_t>(rng() % 4'000) * 8;
    }
    return 0;
}

class ArtDifferential : public ::testing::TestWithParam<Distribution> {};

TEST_P(ArtDifferential, MatchesStdMapUnderRandomOperations) {
    for (std::uint64_t seed = 1; seed <= 8; ++seed) {
        std::mt19937_64 rng{seed * 7919 + static_cast<std::uint64_t>(GetParam())};

        ArtPriceIndex index;
        std::map<std::int64_t, std::uint32_t> model;
        std::vector<std::int64_t> live;

        for (int step = 0; step < 1'200; ++step) {
            const bool prefer_remove = !live.empty() && (rng() % 100) < 40;

            if (prefer_remove) {
                const std::size_t at = rng() % live.size();
                const std::int64_t key = live[at];
                live[at] = live.back();
                live.pop_back();

                ASSERT_EQ(index.remove(key), model.erase(key) != 0)
                    << "seed " << seed << " step " << step << " remove " << key;
            } else {
                const std::int64_t key = draw_key(GetParam(), rng);
                const auto value = static_cast<std::uint32_t>(rng() % 1'000'000);
                if (!model.contains(key)) {
                    live.push_back(key);
                }
                index.put(key, value);
                model[key] = value;
            }

            std::vector<std::int64_t> probes;
            probes.reserve(8);
            if (!live.empty()) {
                probes.push_back(live[rng() % live.size()]);
                probes.push_back(live[rng() % live.size()] + 1);
                probes.push_back(live[rng() % live.size()] - 1);
            }
            probes.push_back(draw_key(GetParam(), rng));
            probes.push_back(std::numeric_limits<std::int64_t>::min());
            probes.push_back(std::numeric_limits<std::int64_t>::max());
            probes.push_back(0);

            ASSERT_NO_FATAL_FAILURE(expect_agrees(index, model, probes))
                << "seed " << seed << " step " << step;
        }
    }
}

INSTANTIATE_TEST_SUITE_P(Distributions,
                         ArtDifferential,
                         ::testing::Values(Distribution::Dense,
                                           Distribution::Sparse,
                                           Distribution::Clustered,
                                           Distribution::Sequential),
                         [](const ::testing::TestParamInfo<Distribution>& param) {
                             switch (param.param) {
                             case Distribution::Dense:
                                 return "Dense";
                             case Distribution::Sparse:
                                 return "Sparse";
                             case Distribution::Clustered:
                                 return "Clustered";
                             case Distribution::Sequential:
                                 return "Sequential";
                             }
                             return "Unknown";
                         });

TEST(ArtDifferentialLarge, HoldsUpOverManyKeys) {
    std::mt19937_64 rng{20260903};
    ArtPriceIndex index;
    std::map<std::int64_t, std::uint32_t> model;
    std::vector<std::int64_t> live;

    for (int step = 0; step < 60'000; ++step) {
        if (!live.empty() && (rng() % 100) < 45) {
            const std::size_t at = rng() % live.size();
            const std::int64_t key = live[at];
            live[at] = live.back();
            live.pop_back();
            ASSERT_EQ(index.remove(key), model.erase(key) != 0);
        } else {
            const std::int64_t key = 500'000 + static_cast<std::int64_t>(rng() % 20'000);
            const auto value = static_cast<std::uint32_t>(rng() % 1'000'000);
            if (!model.contains(key)) {
                live.push_back(key);
            }
            index.put(key, value);
            model[key] = value;
        }

        if (step % 2'000 == 0) {
            ASSERT_TRUE(index.validate_internal_state()) << "step " << step;
            ASSERT_EQ(snapshot_of(index), snapshot_of(model)) << "step " << step;
        }
    }

    EXPECT_TRUE(index.validate_internal_state());
    EXPECT_EQ(snapshot_of(index), snapshot_of(model));
    EXPECT_EQ(index.size(), model.size());
}

} // namespace
} // namespace oeme::core
