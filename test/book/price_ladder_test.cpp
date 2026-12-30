// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/book/price_ladder.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <iterator>
#include <limits>
#include <map>
#include <random>
#include <utility>
#include <vector>

namespace oeme::core {
namespace {

constexpr std::uint32_t kNone = PriceLadder::kNoValue;
constexpr std::int64_t kMin = std::numeric_limits<std::int64_t>::min();
constexpr std::int64_t kMax = std::numeric_limits<std::int64_t>::max();

using Model = std::map<std::int64_t, std::uint32_t>;
using Entries = std::vector<std::pair<std::int64_t, std::uint32_t>>;

Entries ascending(const PriceLadder& ladder,
                  std::size_t limit = std::numeric_limits<std::size_t>::max()) {
    Entries out;
    ladder.for_each([&](std::int64_t k, std::uint32_t v) { out.emplace_back(k, v); }, limit);
    return out;
}

Entries descending(const PriceLadder& ladder,
                   std::size_t limit = std::numeric_limits<std::size_t>::max()) {
    Entries out;
    ladder.for_each_desc([&](std::int64_t k, std::uint32_t v) { out.emplace_back(k, v); }, limit);
    return out;
}

std::pair<std::uint32_t, std::int64_t> model_nearest(const Model& model,
                                                     std::int64_t key,
                                                     bool lower) {
    if (lower) {
        const auto it = model.lower_bound(key);
        if (it == model.begin()) {
            return {kNone, 0};
        }
        return {std::prev(it)->second, std::prev(it)->first};
    }
    const auto it = model.upper_bound(key);
    return it == model.end() ? std::pair{kNone, std::int64_t{0}} : std::pair{it->second, it->first};
}

void expect_agrees(const PriceLadder& ladder,
                   const Model& model,
                   const std::vector<std::int64_t>& probes) {
    ASSERT_TRUE(ladder.validate_internal_state());
    ASSERT_EQ(ladder.size(), model.size());
    ASSERT_EQ(ladder.empty(), model.empty());

    const Entries up(model.begin(), model.end());
    ASSERT_EQ(ascending(ladder), up);
    ASSERT_EQ(descending(ladder), Entries(up.rbegin(), up.rend()));

    for (const auto& [key, value] : model) {
        ASSERT_EQ(ladder.get(key), value) << "get(" << key << ")";
    }
    for (const std::int64_t probe : probes) {
        const auto it = model.find(probe);
        ASSERT_EQ(ladder.get(probe), it == model.end() ? kNone : it->second)
            << "get(" << probe << ")";
        for (const bool lower : {true, false}) {
            const auto [value, key] = model_nearest(model, probe, lower);
            const PriceLadder::Probe near = ladder.nearest(probe, lower);
            ASSERT_EQ(near.neighbour, value) << "nearest(" << probe << ", " << lower << ")";
            if (value != kNone) {
                ASSERT_EQ(near.neighbour_key, key) << "nearest(" << probe << ", " << lower << ")";
            }
            ASSERT_EQ(lower ? ladder.lower_value(probe) : ladder.higher_value(probe), value);

            const PriceLadder::Probe answer = ladder.probe(probe, lower);
            if (it != model.end()) {
                ASSERT_EQ(answer.value, it->second) << "probe(" << probe << ")";
                ASSERT_EQ(answer.neighbour, kNone) << "probe(" << probe << ")";
            } else {
                ASSERT_EQ(answer.value, kNone) << "probe(" << probe << ")";
                ASSERT_EQ(answer.neighbour, value) << "probe(" << probe << ", " << lower << ")";
            }
        }
    }
}

TEST(Ladder, StartsEmptyWithNoWindow) {
    const PriceLadder ladder;
    EXPECT_TRUE(ladder.empty());
    EXPECT_EQ(ladder.get(42), kNone);
    EXPECT_EQ(ladder.lower_value(42), kNone);
    EXPECT_EQ(ladder.higher_value(42), kNone);
    EXPECT_TRUE(ladder.validate_internal_state());
}

TEST(Ladder, TheFirstPutCentresTheWindowOnIt) {
    PriceLadder ladder;
    ladder.put(10'000, 1);
    EXPECT_EQ(ladder.window_start(), 10'000 - PriceLadder::kSlots / 2);
    EXPECT_EQ(ladder.outside_window(), 0U);
}

TEST(Ladder, ALookAheadIsGivenTheWindowsSlotForAKeyAndNothingOutsideIt) {
    PriceLadder ladder;
    EXPECT_EQ(ladder.window_slot(10'000), nullptr) << "no window yet";
    ladder.put(10'000, 1);
    const std::int64_t start = ladder.window_start();
    ladder.put(start - 1, 2);

    ASSERT_NE(ladder.window_slot(10'000), nullptr);
    EXPECT_EQ(PriceLadder::value_of(ladder.window_slot(10'000)), 1U);
    ASSERT_NE(ladder.window_slot(10'001), nullptr);
    EXPECT_EQ(PriceLadder::value_of(ladder.window_slot(10'001)), kNone)
        << "an empty slot is still the slot";
    EXPECT_EQ(ladder.window_slot(start + 1), ladder.window_slot(start) + 1);
    EXPECT_NE(ladder.window_slot(start + PriceLadder::kSlots - 1), nullptr);
    EXPECT_EQ(ladder.window_slot(start - 1), nullptr) << "in the tree";
    EXPECT_EQ(ladder.window_slot(start + PriceLadder::kSlots), nullptr);
}

TEST(Ladder, ALookAheadWithoutABranchIsGivenTheSameSlotOrOneThatHoldsNothing) {
    PriceLadder ladder;
    const std::uint32_t* none = ladder.slot_or_empty(10'000);
    EXPECT_FALSE(PriceLadder::in_window_slot(none)) << "no window yet";
    EXPECT_EQ(PriceLadder::value_of(none), kNone);
    ladder.put(10'000, 1);
    const std::int64_t start = ladder.window_start();
    ladder.put(start - 1, 2);

    for (const std::int64_t key : {start, start + 1, std::int64_t{10'000}, std::int64_t{10'001},
                                   start + PriceLadder::kSlots - 1}) {
        EXPECT_EQ(ladder.slot_or_empty(key), ladder.window_slot(key)) << key;
        EXPECT_TRUE(PriceLadder::in_window_slot(ladder.slot_or_empty(key))) << key;
    }
    EXPECT_EQ(PriceLadder::value_of(ladder.slot_or_empty(10'000)), 1U);
    for (const std::int64_t key :
         {start - 1, start + PriceLadder::kSlots, start - 1000,
          std::numeric_limits<std::int64_t>::min(), std::numeric_limits<std::int64_t>::max()}) {
        EXPECT_FALSE(PriceLadder::in_window_slot(ladder.slot_or_empty(key))) << key;
        EXPECT_EQ(PriceLadder::value_of(ladder.slot_or_empty(key)), kNone)
            << key << ": not the tree's value";
    }
}

TEST(Ladder, KeysAcrossTheWindowsEdgesGoToTheTree) {
    PriceLadder ladder;
    ladder.put(10'000, 1);
    const std::int64_t start = ladder.window_start();
    ladder.put(start, 2);
    ladder.put(start + PriceLadder::kSlots - 1, 3);
    EXPECT_EQ(ladder.outside_window(), 0U) << "both ends are in the window";
    ladder.put(start - 1, 4);
    ladder.put(start + PriceLadder::kSlots, 5);
    EXPECT_EQ(ladder.outside_window(), 2U) << "one past each end is not";
    EXPECT_EQ(ladder.window_start(), start) << "two misses do not move it";
    EXPECT_EQ(ascending(ladder), (Entries{{start - 1, 4},
                                          {start, 2},
                                          {10'000, 1},
                                          {start + PriceLadder::kSlots - 1, 3},
                                          {start + PriceLadder::kSlots, 5}}));
    EXPECT_TRUE(ladder.validate_internal_state());
}

TEST(Ladder, NeighboursAreFoundAcrossTheWindowInBothDirections) {
    PriceLadder ladder;
    ladder.put(10'000, 1);
    const std::int64_t start = ladder.window_start();
    const std::int64_t end = start + PriceLadder::kSlots;
    ladder.put(start - 500, 2);
    ladder.put(end + 500, 3);

    EXPECT_EQ(ladder.lower_value(10'000), 2U);
    EXPECT_EQ(ladder.higher_value(10'000), 3U);
    EXPECT_EQ(ladder.higher_value(start - 500), 1U);
    EXPECT_EQ(ladder.lower_value(end + 500), 1U);
    EXPECT_EQ(ladder.probe(start - 10, false).neighbour, 1U);
    EXPECT_EQ(ladder.probe(end + 10, true).neighbour, 1U);
    EXPECT_EQ(ladder.higher_value(start - 900), 2U);
    EXPECT_EQ(ladder.lower_value(end + 900), 3U);

    ASSERT_TRUE(ladder.remove(10'000));
    EXPECT_EQ(ladder.higher_value(start - 500), 3U) << "an empty window is passed over";
    EXPECT_EQ(ladder.lower_value(end + 500), 2U);
}

TEST(Ladder, PutsThatKeepMissingMoveTheWindow) {
    PriceLadder ladder;
    ladder.put(10'000, 1);
    const std::int64_t first = ladder.window_start();
    const std::int64_t far = 10'000 + 3 * PriceLadder::kSlots;
    for (std::uint32_t i = 0; i + 1 < PriceLadder::kMissesBeforeMove; ++i) {
        ladder.put(far + i, 100 + i);
    }
    EXPECT_EQ(ladder.window_start(), first) << "one short";
    ladder.put(far - 1, 99);
    const std::int64_t moved = ladder.window_start();
    EXPECT_EQ(moved, far - 1 - PriceLadder::kSlots / 2);
    EXPECT_EQ(ladder.outside_window(), 1U) << "only the old level is left behind";
    EXPECT_EQ(ladder.get(10'000), 1U);
    EXPECT_TRUE(ladder.validate_internal_state());
}

TEST(Ladder, AHitInTheWindowStartsTheCountAgain) {
    PriceLadder ladder;
    ladder.put(10'000, 1);
    const std::int64_t first = ladder.window_start();
    const std::int64_t far = 10'000 + 3 * PriceLadder::kSlots;
    for (std::uint32_t i = 0; i + 1 < PriceLadder::kMissesBeforeMove; ++i) {
        ladder.put(far + i, 100 + i);
    }
    ladder.put(10'001, 2);
    ladder.put(far - 1, 99);
    EXPECT_EQ(ladder.window_start(), first);
}

TEST(Ladder, AnEmptyWindowMovesAtTheFirstMissAndTakesTheTreesLevelsInIt) {
    PriceLadder ladder;
    ladder.put(10'000, 1);
    const std::int64_t far = 10'000 + 3 * PriceLadder::kSlots;
    ladder.put(far, 2);
    ladder.put(far + 10, 3);
    ASSERT_EQ(ladder.outside_window(), 2U);
    ASSERT_TRUE(ladder.remove(10'000));

    ladder.put(far + 5, 4);
    EXPECT_EQ(ladder.window_start(), far + 5 - PriceLadder::kSlots / 2);
    EXPECT_EQ(ladder.outside_window(), 0U) << "the tree's levels moved into the window";
    EXPECT_EQ(ascending(ladder), (Entries{{far, 2}, {far + 5, 4}, {far + 10, 3}}));
    EXPECT_TRUE(ladder.validate_internal_state());
}

TEST(Ladder, TheWindowStopsShortOfTheEndsOfTheRange) {
    PriceLadder low;
    low.put(kMin + 3, 1);
    EXPECT_EQ(low.window_start(), kMin);
    low.put(kMin, 2);
    EXPECT_EQ(low.outside_window(), 0U);
    EXPECT_EQ(low.higher_value(kMin), 1U);
    EXPECT_EQ(low.lower_value(kMin + 3), 2U);

    PriceLadder high;
    high.put(kMax - 3, 1);
    EXPECT_EQ(high.window_start(), kMax - PriceLadder::kSlots + 1);
    high.put(kMax, 2);
    EXPECT_EQ(high.outside_window(), 0U);
    EXPECT_EQ(high.lower_value(kMax), 1U);
    EXPECT_EQ(high.higher_value(kMax - 3), 2U);
    high.put(kMin, 3);
    EXPECT_EQ(high.lower_value(kMax - 3), 3U) << "the bottom of the range is below the top";
    EXPECT_TRUE(high.validate_internal_state());
}

TEST(Ladder, IterationMergesTheWindowWithTheTreeAndRespectsItsLimit) {
    PriceLadder ladder;
    ladder.put(10'000, 1);
    const std::int64_t start = ladder.window_start();
    const std::int64_t end = start + PriceLadder::kSlots;
    ladder.put(start - 1, 2);
    ladder.put(end, 3);
    ladder.put(10'001, 4);

    EXPECT_EQ(ascending(ladder, 3), (Entries{{start - 1, 2}, {10'000, 1}, {10'001, 4}}));
    EXPECT_EQ(descending(ladder, 3), (Entries{{end, 3}, {10'001, 4}, {10'000, 1}}));
    EXPECT_EQ(ascending(ladder, 1), (Entries{{start - 1, 2}}));
    EXPECT_EQ(descending(ladder, 0), Entries{});
    EXPECT_EQ(ladder.size(2), 2U);
}

TEST(Ladder, ClearLeavesAUsableLadder) {
    PriceLadder ladder;
    ladder.put(10'000, 1);
    ladder.put(10'000 + 3 * PriceLadder::kSlots, 2);
    ladder.clear();
    EXPECT_TRUE(ladder.empty());
    EXPECT_EQ(ladder.get(10'000), kNone);
    EXPECT_TRUE(ladder.validate_internal_state());
    ladder.put(1'000, 3);
    EXPECT_EQ(ladder.window_start(), 1'000 - PriceLadder::kSlots / 2);
    EXPECT_EQ(ladder.get(1'000), 3U);
    EXPECT_EQ(ladder.get(10'000), kNone);
}

TEST(Ladder, NeighboursAreFoundAcrossEmptyWordsAndEmptyGroups) {
    PriceLadder ladder;
    ladder.put(1'000'000, 7);
    const std::int64_t start = ladder.window_start();
    const std::int64_t last = start + PriceLadder::kSlots - 1;
    ASSERT_TRUE(ladder.remove(1'000'000));
    ladder.put(start, 1);
    ladder.put(last, 2);
    ASSERT_EQ(ladder.window_start(), start) << "both ends are in the window";
    EXPECT_EQ(ladder.higher_value(start), 2U);
    EXPECT_EQ(ladder.lower_value(last), 1U);
    for (const std::int64_t between :
         {start + 1, start + 63, start + 64, start + 4'095, start + 4'096,
          start + PriceLadder::kSlots / 2, last - 64, last - 1}) {
        EXPECT_EQ(ladder.lower_value(between), 1U) << between - start;
        EXPECT_EQ(ladder.higher_value(between), 2U) << between - start;
    }
    ladder.put(start + 5 * 4'096 + 17, 3);
    EXPECT_EQ(ladder.higher_value(start), 3U);
    EXPECT_EQ(ladder.lower_value(last), 3U);
    EXPECT_TRUE(ladder.validate_internal_state());
    ASSERT_TRUE(ladder.remove(start + 5 * 4'096 + 17));
    EXPECT_EQ(ladder.higher_value(start), 2U);
    EXPECT_EQ(ladder.lower_value(last), 1U);
    EXPECT_TRUE(ladder.validate_internal_state());
    EXPECT_EQ(ascending(ladder), (Entries{{start, 1}, {last, 2}}));
    EXPECT_EQ(descending(ladder), (Entries{{last, 2}, {start, 1}}));
}

TEST(Ladder, APriceNeverPutReadsAsNoLevelAcrossTheWholeWindow) {
    PriceLadder ladder;
    ladder.put(1'000'000, 7);
    const std::int64_t start = ladder.window_start();
    for (std::int64_t key = start; key < start + PriceLadder::kSlots; key += 997) {
        if (key != 1'000'000) {
            EXPECT_EQ(ladder.get(key), kNone) << key - start;
            EXPECT_EQ(PriceLadder::value_of(ladder.window_slot(key)), kNone) << key - start;
        }
    }
    EXPECT_EQ(ladder.get(1'000'000), 7U);
}

TEST(Ladder, AMovedLadderTakesItsLevelsAndLeavesAnEmptyOne) {
    PriceLadder from;
    from.put(1'000'000, 1);
    from.put(1'000'000 + 3 * PriceLadder::kSlots, 2);
    PriceLadder to{std::move(from)};
    EXPECT_EQ(ascending(to), (Entries{{1'000'000, 1}, {1'000'000 + 3 * PriceLadder::kSlots, 2}}));
    EXPECT_TRUE(to.validate_internal_state());
    EXPECT_TRUE(from.empty()); // NOLINT(bugprone-use-after-move): what is left is specified
    EXPECT_TRUE(from.validate_internal_state());
    from.put(5, 3);
    EXPECT_EQ(from.get(5), 3U) << "and usable";

    PriceLadder again;
    again.put(42, 4);
    again = std::move(to);
    EXPECT_EQ(again.get(1'000'000), 1U);
    EXPECT_EQ(again.get(42), kNone);
    EXPECT_TRUE(again.validate_internal_state());
}

enum class Distribution { InWindow, BothSides, Drifting, Extremes, Bands, Spread };

std::int64_t draw_key(Distribution distribution, std::mt19937_64& rng, int step) {
    switch (distribution) {
    case Distribution::InWindow:
        return 1'000 + static_cast<std::int64_t>(rng() % 750);
    case Distribution::BothSides:
        return 50'000 + static_cast<std::int64_t>(rng() % (3 * PriceLadder::kSlots));
    case Distribution::Drifting: {
        const std::int64_t centre =
            100'000 + static_cast<std::int64_t>(step) * (PriceLadder::kSlots / 256);
        return centre + static_cast<std::int64_t>(rng() % 600) - 300;
    }
    case Distribution::Extremes: {
        const std::int64_t offset = static_cast<std::int64_t>(rng() % 6'000);
        return (rng() % 2) != 0 ? kMin + offset : kMax - offset;
    }
    case Distribution::Bands: {
        const std::int64_t band = static_cast<std::int64_t>(rng() % 4) * 1'000'000 - 1'500'000;
        return band + static_cast<std::int64_t>(rng() % 400);
    }
    case Distribution::Spread:
        return 5'000'000 + static_cast<std::int64_t>(rng() % (PriceLadder::kSlots - 2'000))
               - PriceLadder::kSlots / 2 + 1'000;
    }
    return 0;
}

class LadderDifferential : public ::testing::TestWithParam<Distribution> {};

TEST_P(LadderDifferential, MatchesStdMapUnderRandomOperations) {
    for (std::uint64_t seed = 1; seed <= 6; ++seed) {
        std::mt19937_64 rng{seed * 104'729 + static_cast<std::uint64_t>(GetParam())};

        PriceLadder ladder;
        Model model;
        std::vector<std::int64_t> live;

        for (int step = 0; step < 1'500; ++step) {
            const bool prefer_remove = !live.empty() && (rng() % 100) < 42;
            if (prefer_remove) {
                const std::size_t at = rng() % live.size();
                const std::int64_t key = live[at];
                live[at] = live.back();
                live.pop_back();
                ASSERT_EQ(ladder.remove(key), model.erase(key) != 0)
                    << "seed " << seed << " step " << step << " remove " << key;
            } else {
                const std::int64_t key = draw_key(GetParam(), rng, step);
                const auto value = static_cast<std::uint32_t>(rng() % 1'000'000);
                if (!model.contains(key)) {
                    live.push_back(key);
                }
                ladder.put(key, value);
                model[key] = value;
            }

            std::vector<std::int64_t> probes;
            if (!live.empty()) {
                probes.push_back(live[rng() % live.size()]);
                const std::int64_t up = live[rng() % live.size()];
                const std::int64_t down = live[rng() % live.size()];
                probes.push_back(up == kMax ? up : up + 1);
                probes.push_back(down == kMin ? down : down - 1);
            }
            probes.push_back(draw_key(GetParam(), rng, step));
            if (!model.empty()) {
                const std::int64_t start = ladder.window_start();
                probes.push_back(start);
                probes.push_back(start - (start == kMin ? 0 : 1));
                probes.push_back(start + (PriceLadder::kSlots - 1));
                probes.push_back(start + (PriceLadder::kSlots - 1)
                                 + (start > kMax - PriceLadder::kSlots ? 0 : 1));
            }
            probes.push_back(kMin);
            probes.push_back(kMax);
            probes.push_back(0);

            ASSERT_NO_FATAL_FAILURE(expect_agrees(ladder, model, probes))
                << "seed " << seed << " step " << step;
        }
    }
}

INSTANTIATE_TEST_SUITE_P(Distributions,
                         LadderDifferential,
                         ::testing::Values(Distribution::InWindow,
                                           Distribution::BothSides,
                                           Distribution::Drifting,
                                           Distribution::Extremes,
                                           Distribution::Bands,
                                           Distribution::Spread),
                         [](const ::testing::TestParamInfo<Distribution>& param) {
                             switch (param.param) {
                             case Distribution::InWindow:
                                 return "InWindow";
                             case Distribution::BothSides:
                                 return "BothSides";
                             case Distribution::Drifting:
                                 return "Drifting";
                             case Distribution::Extremes:
                                 return "Extremes";
                             case Distribution::Bands:
                                 return "Bands";
                             case Distribution::Spread:
                                 return "Spread";
                             }
                             return "Unknown";
                         });

} // namespace
} // namespace oeme::core
