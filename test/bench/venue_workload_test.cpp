// SPDX-License-Identifier: Apache-2.0

#include "workload.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <cmath>
#include <functional>
#include <cstdint>
#include <numeric>
#include <vector>

namespace oeme::bench {
namespace {

WorkloadConfig venue_config() {
    WorkloadConfig config;
    config.venue = true;
    config.symbol_count = 100;
    config.users = 10'000;
    return config;
}

/// `fingerprint(VenueStream{venue_config(), 7, 1}.next(80'000))` with every knob at its default.
constexpr std::uint64_t kDefaultVenueFingerprint = 0x0aa02a52e7f69ae5ULL;

std::uint64_t fingerprint(const std::vector<OrderCommand>& stream) {
    std::uint64_t hash = 0xcbf29ce484222325ULL;
    const auto mix = [&hash](std::int64_t value) {
        auto bits = static_cast<std::uint64_t>(value);
        for (int i = 0; i < 8; ++i) {
            hash ^= bits & 0xffU;
            hash *= 0x100000001b3ULL;
            bits >>= 8U;
        }
    };
    for (const OrderCommand& cmd : stream) {
        mix(static_cast<std::int64_t>(cmd.command));
        mix(cmd.order_id);
        mix(cmd.uid);
        mix(cmd.symbol);
        mix(cmd.price);
        mix(cmd.size);
        mix(cmd.reserve_bid_price);
        mix(static_cast<std::int64_t>(cmd.action));
        mix(static_cast<std::int64_t>(cmd.order_type));
    }
    return hash;
}

TEST(VenueWorkload, TheTradingProfileStreamKeepsItsFingerprint) {
    const WorkloadConfig config;
    EXPECT_EQ(fingerprint(trading(config, 0xBEE, 5'000, 1)), 0x62205fde3e5392e9ULL);

    StreamSource source{config};
    EXPECT_EQ(fingerprint(source.take(0xBEE, 5'000, 1)),
              fingerprint(trading(config, 0xBEE, 5'000, 1)))
        << "the source hands the profile straight through";
    EXPECT_EQ(source.venue(), nullptr);
}

TEST(VenueWorkload, OpensEveryBookToItsDepthAndTheModelRefusesNothing) {
    VenueStream venue{venue_config(), 1, 1};
    const std::vector<OrderCommand> stream = venue.next(300'000);
    ASSERT_EQ(stream.size(), 300'000U);

    std::uint64_t depth = 0;
    for (std::size_t s = 0; s < 100; ++s) {
        depth += venue.target(s);
    }
    EXPECT_EQ(venue.stats().fill, depth) << "one placement per order of every book's depth";
    EXPECT_EQ(venue.stats().total + venue.stats().fill, 300'000U);
    EXPECT_EQ(venue.stats().refused, 0U) << "a cancel or a move names an order that is there";

    EXPECT_EQ(venue.target(0), 4'000U);
    EXPECT_EQ(venue.target(99), 400U) << "4000 / sqrt(100)";
    const auto resting = static_cast<double>(venue.resting());
    EXPECT_NEAR(resting, static_cast<double>(depth), 0.1 * static_cast<double>(depth))
        << "the books are held near their depth";
}

TEST(VenueWorkload, ActivityFallsWithRankTheWayItIsCalibrated) {
    const WorkloadConfig config = venue_config();
    VenueStream venue{config, 2, 1};
    static_cast<void>(venue.next(600'000));
    const VenueStats& stats = venue.stats();

    // Zipf with exponent 0.8 over a hundred symbols: the busiest gets 1 / H.
    double harmonic = 0.0;
    for (int rank = 1; rank <= 100; ++rank) {
        harmonic += std::pow(static_cast<double>(rank), -config.venue_message_skew);
    }
    const double expected = 1.0 / harmonic;
    const double actual = static_cast<double>(stats.messages[0]) / static_cast<double>(stats.total);
    EXPECT_NEAR(actual, expected, 0.1 * expected);

    const auto top10 = [](const std::vector<std::uint64_t>& v) {
        const auto head = std::accumulate(v.begin(), v.begin() + 10, std::uint64_t{0});
        const auto all = std::accumulate(v.begin(), v.end(), std::uint64_t{0});
        return static_cast<double>(head) / static_cast<double>(all);
    };
    EXPECT_GT(top10(stats.trades), top10(stats.messages) + 0.1);

    const auto per_trade = [&stats](std::size_t from, std::size_t to) {
        const auto messages = std::accumulate(
            stats.messages.begin() + static_cast<std::ptrdiff_t>(from),
            stats.messages.begin() + static_cast<std::ptrdiff_t>(to), std::uint64_t{0});
        const auto trades = std::accumulate(
            stats.trades.begin() + static_cast<std::ptrdiff_t>(from),
            stats.trades.begin() + static_cast<std::ptrdiff_t>(to), std::uint64_t{0});
        return static_cast<double>(messages) / static_cast<double>(trades);
    };
    const double hot = per_trade(0, 10);
    const double tail = per_trade(50, 100);
    EXPECT_GT(hot, 15.0) << "SEC: cancel-to-trade 15-17 on the busiest names";
    EXPECT_LT(hot, 60.0);
    EXPECT_GT(tail, 1.5 * hot) << "the tail sends more messages for each trade";
}

TEST(VenueWorkload, MarketMakersAreFewAccountsAndMostMessages) {
    const WorkloadConfig config = venue_config();
    VenueStream venue{config, 3, 1};
    const std::vector<OrderCommand> stream = venue.next(300'000);

    std::vector<std::uint64_t> by_account(static_cast<std::size_t>(config.users), 0);
    const auto opening = static_cast<std::ptrdiff_t>(venue.stats().fill);
    for (auto it = stream.begin() + opening; it != stream.end(); ++it) {
        ++by_account[static_cast<std::size_t>(it->uid - config.first_uid)];
    }
    std::sort(by_account.begin(), by_account.end(), std::greater<>{});
    const std::ptrdiff_t busiest = config.users / 50;
    const auto head =
        std::accumulate(by_account.begin(), by_account.begin() + busiest, std::uint64_t{0});
    const double share = static_cast<double>(head) / static_cast<double>(venue.stats().total);
    EXPECT_GT(share, 0.65);
    EXPECT_LT(share, 0.85);
}

TEST(VenueWorkload, TheQuietestBooksAreHeldAtTheFloor) {
    WorkloadConfig config = venue_config();
    config.symbol_count = 1'000;
    const VenueStream venue{config, 5, 1};
    EXPECT_EQ(venue.target(0), 4'000U);
    EXPECT_EQ(venue.target(99), 400U);
    EXPECT_EQ(venue.target(999), 150U) << "4000 / sqrt(1000) is 126, under the floor";
}

TEST(VenueWorkload, OrdersArePlacedAtTheBestPriceOrCloseBehindIt) {
    const WorkloadConfig config = venue_config();
    VenueStream venue{config, 6, 1};
    static_cast<void>(venue.next(300'000));
    const VenueStats& stats = venue.stats();

    const double at_best = static_cast<double>(stats.at_best) / static_cast<double>(stats.passive);
    EXPECT_GT(at_best, config.venue_at_best - 0.02);
    EXPECT_LT(at_best, config.venue_at_best + config.venue_inside_spread + 0.02);

    // Behind it, P(d) ~ d^-1.6 out to 1000 ticks: a mean of a few tens of ticks, not five hundred.
    double weight = 0.0;
    double weighted = 0.0;
    for (int d = 1; d <= config.venue_max_distance; ++d) {
        const double p = std::pow(static_cast<double>(d), -config.venue_distance_exponent);
        weight += p;
        weighted += p * static_cast<double>(d);
    }
    const double expected = weighted / weight;
    const double mean = static_cast<double>(stats.behind_ticks) / static_cast<double>(stats.behind);
    EXPECT_NEAR(mean, expected, 0.1 * expected);
}

TEST(VenueWorkload, CallsContinueOneMarket) {
    VenueStream whole{venue_config(), 4, 1};
    VenueStream parts{venue_config(), 4, 1};
    const std::vector<OrderCommand> one = whole.next(60'000);
    std::vector<OrderCommand> joined = parts.next(25'000);
    const std::vector<OrderCommand> rest = parts.next(35'000);
    joined.insert(joined.end(), rest.begin(), rest.end());
    EXPECT_EQ(fingerprint(joined), fingerprint(one));

    StreamSource source{venue_config()};
    const std::vector<OrderCommand> first = source.take(4, 25'000, 1);
    const std::vector<OrderCommand> second = source.take(99, 35'000, 7'000'000);
    std::vector<OrderCommand> taken = first;
    taken.insert(taken.end(), second.begin(), second.end());
    EXPECT_EQ(fingerprint(taken), fingerprint(one))
        << "a later call's seed and first id are not a new market";
}

TEST(VenueWorkload, TheDefaultVenueStreamKeepsItsFingerprint) {
    VenueStream venue{venue_config(), 7, 1};
    EXPECT_EQ(fingerprint(venue.next(80'000)), kDefaultVenueFingerprint);
}

VenueStats run_profile(const std::function<void(WorkloadConfig&)>& knobs,
                       std::size_t count = 200'000) {
    WorkloadConfig config = venue_config();
    knobs(config);
    VenueStream venue{config, 8, 1};
    static_cast<void>(venue.next(count));
    return venue.stats();
}

TEST(VenueWorkload, NewOnlyPlacesAndTheBooksGrow) {
    WorkloadConfig config = venue_config();
    config.venue_place_share = 1.0;
    config.venue_cancel_share = 0.0;
    config.venue_aggressive_share = 0.0;
    config.venue_hold_depth = false;
    VenueStream venue{config, 8, 1};
    static_cast<void>(venue.next(200'000));
    const VenueStats& stats = venue.stats();
    EXPECT_EQ(stats.places, stats.total);
    EXPECT_EQ(stats.iocs, 0U);
    EXPECT_EQ(stats.executions, 0U) << "every order rests";
    EXPECT_EQ(venue.resting(), 200'000U) << "nothing taken away";
}

TEST(VenueWorkload, CancelHeavyHasNoMovesAndAsManyCancelsAsPlaces) {
    const VenueStats stats = run_profile([](WorkloadConfig& c) {
        c.venue_place_share = 0.5;
        c.venue_cancel_share = 0.5;
    });
    EXPECT_EQ(stats.moves, 0U);
    EXPECT_GT(stats.cancels, stats.total * 4 / 10);
}

TEST(VenueWorkload, MatchingHeavyTradesOnMostCommands) {
    const VenueStats base = run_profile([](WorkloadConfig&) {});
    const VenueStats heavy = run_profile([](WorkloadConfig& c) {
        c.venue_aggressive_share = 0.5;
        c.venue_trade_decay = 0.0;
    });
    const auto per = [](const VenueStats& s) {
        return static_cast<double>(s.executions) / static_cast<double>(s.total);
    };
    EXPECT_LT(per(base), 0.1);
    EXPECT_GT(per(heavy), 0.4);
    EXPECT_GE(heavy.events, heavy.executions);
}

TEST(VenueWorkload, ASweepTakesSeveralLevels) {
    const VenueStats single = run_profile([](WorkloadConfig& c) {
        c.venue_aggressive_share = 0.1;
        c.venue_trade_decay = 0.0;
    });
    const VenueStats sweep = run_profile([](WorkloadConfig& c) {
        c.venue_aggressive_share = 0.1;
        c.venue_trade_decay = 0.0;
        c.venue_sweep_levels = 5;
    });
    EXPECT_GT(sweep.executions, 3 * single.executions);
    EXPECT_EQ(sweep.refused, 0U);
}

TEST(VenueWorkload, AHotInstrumentTakesItsShare) {
    const VenueStats stats = run_profile([](WorkloadConfig& c) { c.venue_hot_share = 0.5; });
    const double share = static_cast<double>(stats.messages[0]) / static_cast<double>(stats.total);
    EXPECT_GT(share, 0.5) << "half sent to it, and its Zipf share of the rest";
    EXPECT_LT(share, 0.6);
}

TEST(VenueWorkload, DepthScaleAndSizeMax) {
    WorkloadConfig config = venue_config();
    config.venue_depth_scale = 3.0;
    EXPECT_EQ(venue_depth(config, 0), 12'000U);
    EXPECT_EQ(venue_depth(config, 99), 1'200U);

    config = venue_config();
    config.venue_size_max = 1;
    VenueStream venue{config, 9, 1};
    for (const OrderCommand& cmd : venue.next(20'000)) {
        if (cmd.command == oeme::core::OrderCommandType::PLACE_ORDER) {
            ASSERT_EQ(cmd.size, 1);
        }
    }
}

TEST(VenueWorkload, ANopSourceHandsOutNothingButNops) {
    WorkloadConfig config;
    config.nop = true;
    StreamSource source{config};
    const std::vector<OrderCommand> stream = source.take(1, 1'000, 1);
    ASSERT_EQ(stream.size(), 1'000U);
    for (const OrderCommand& cmd : stream) {
        ASSERT_EQ(cmd.command, oeme::core::OrderCommandType::NOP);
    }
    EXPECT_EQ(source.venue(), nullptr);
}

} // namespace
} // namespace oeme::bench
