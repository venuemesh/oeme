// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/model/l2_market_data.hpp"

#include <gtest/gtest.h>

#include <cstdint>

namespace oeme::core {
namespace {

L2MarketData sample_book() {
    L2MarketData book;
    book.add_ask({.price = 101, .volume = 5, .orders = 2});
    book.add_ask({.price = 102, .volume = 7, .orders = 1});
    book.add_bid({.price = 100, .volume = 4, .orders = 3});
    book.add_bid({.price = 99, .volume = 9, .orders = 1});
    book.timestamp = 1'700'000'000'000;
    book.reference_seq = 12'345;
    return book;
}

TEST(L2MarketData, StartsEmptyAtTheDefaultDepth) {
    const L2MarketData book;
    EXPECT_EQ(book.ask_count(), 0);
    EXPECT_EQ(book.bid_count(), 0);
    EXPECT_GE(book.reserved_depth(), static_cast<std::size_t>(L2MarketData::kDefaultDepth));
    EXPECT_EQ(L2MarketData::kDefaultDepth, 32);
}

TEST(L2MarketData, CountsAndReadsBackLevels) {
    const L2MarketData book = sample_book();
    ASSERT_EQ(book.ask_count(), 2);
    ASSERT_EQ(book.bid_count(), 2);

    EXPECT_EQ(book.asks()[0], (L2Level{.price = 101, .volume = 5, .orders = 2}));
    EXPECT_EQ(book.bids()[1], (L2Level{.price = 99, .volume = 9, .orders = 1}));
}

TEST(L2MarketData, RefillDoesNotReallocate) {
    L2MarketData book = sample_book();
    const std::size_t reserved = book.reserved_depth();

    for (int cycle = 0; cycle < 10; ++cycle) {
        book.clear();
        EXPECT_EQ(book.ask_count(), 0);
        for (std::int64_t i = 0; i < L2MarketData::kDefaultDepth; ++i) {
            book.add_ask({.price = 100 + i, .volume = 1, .orders = 1});
            book.add_bid({.price = 99 - i, .volume = 1, .orders = 1});
        }
        EXPECT_EQ(book.reserved_depth(), reserved) << "reallocated on cycle " << cycle;
    }
}

TEST(L2MarketData, ClearKeepsThePublisherFields) {
    L2MarketData book = sample_book();
    book.clear();
    EXPECT_EQ(book.timestamp, 1'700'000'000'000);
    EXPECT_EQ(book.reference_seq, 12'345);
}

TEST(L2MarketData, BestPricesComeFromTheFrontOfEachSide) {
    const L2MarketData book = sample_book();
    EXPECT_EQ(book.best_ask_price(), 101);
    EXPECT_EQ(book.best_bid_price(), 100);
}

TEST(L2MarketData, BestPriceOfAnEmptySideIsAbsent) {
    L2MarketData book;
    book.add_ask({.price = 101, .volume = 5, .orders = 1});

    EXPECT_EQ(book.best_ask_price(), 101);
    EXPECT_FALSE(book.best_bid_price().has_value());
}

TEST(L2MarketData, TotalVolumesSumTheirOwnSide) {
    const L2MarketData book = sample_book();
    EXPECT_EQ(book.total_volume_ask(), 12);
    EXPECT_EQ(book.total_volume_bid(), 13);
}

TEST(L2MarketData, TotalVolumeOfAnEmptyBookIsZero) {
    const L2MarketData book;
    EXPECT_EQ(book.total_volume_ask(), 0);
    EXPECT_EQ(book.total_volume_bid(), 0);
}

TEST(L2MarketData, EqualityIgnoresThePublisherFields) {
    L2MarketData a = sample_book();
    L2MarketData b = sample_book();
    b.timestamp = a.timestamp + 999;
    b.reference_seq = a.reference_seq + 1;

    EXPECT_EQ(a, b);
    EXPECT_EQ(a.state_hash(), b.state_hash());
}

void refill_from(L2MarketData& into, const L2MarketData& from) {
    into.clear();
    for (const L2Level& level : from.asks()) {
        into.add_ask(level);
    }
    for (const L2Level& level : from.bids()) {
        into.add_bid(level);
    }
}

TEST(L2MarketData, EqualityIgnoresWhateverIsPastTheValidLevels) {
    const L2MarketData reference = sample_book();

    L2MarketData deep = sample_book();
    deep.add_ask({.price = 103, .volume = 1, .orders = 1});

    L2MarketData shallow;
    refill_from(shallow, reference);

    EXPECT_NE(deep, shallow) << "the extra level is real and must count";

    refill_from(deep, reference);
    EXPECT_EQ(deep, shallow) << "after refilling, the stale level must not count";
    EXPECT_EQ(deep.state_hash(), shallow.state_hash());
}

TEST(L2MarketData, HashDistinguishesSides) {
    L2MarketData asks_only;
    asks_only.add_ask({.price = 100, .volume = 1, .orders = 1});

    L2MarketData bids_only;
    bids_only.add_bid({.price = 100, .volume = 1, .orders = 1});

    EXPECT_NE(asks_only.state_hash(), bids_only.state_hash());
    EXPECT_NE(asks_only, bids_only);
}

TEST(L2MarketData, HashFollowsLevelOrder) {
    L2MarketData ascending;
    ascending.add_ask({.price = 101, .volume = 1, .orders = 1});
    ascending.add_ask({.price = 102, .volume = 2, .orders = 1});

    L2MarketData swapped;
    swapped.add_ask({.price = 102, .volume = 2, .orders = 1});
    swapped.add_ask({.price = 101, .volume = 1, .orders = 1});

    EXPECT_NE(ascending.state_hash(), swapped.state_hash());
}

TEST(L2MarketData, HashDetectsAChangedField) {
    const L2MarketData reference = sample_book();

    for (int field = 0; field < 3; ++field) {
        L2MarketData changed;
        refill_from(changed, reference);

        L2Level first = reference.asks()[0];
        if (field == 0) {
            first.price += 1;
        } else if (field == 1) {
            first.volume += 1;
        } else {
            first.orders += 1;
        }

        L2MarketData mutated;
        mutated.add_ask(first);
        for (const L2Level& level : reference.asks().subspan(1)) {
            mutated.add_ask(level);
        }
        for (const L2Level& level : reference.bids()) {
            mutated.add_bid(level);
        }

        EXPECT_NE(mutated.state_hash(), reference.state_hash()) << "field " << field;
    }
}

TEST(L2MarketDataValidation, AcceptsAWellFormedBook) {
    EXPECT_TRUE(sample_book().validate_internal_state());
    EXPECT_TRUE(L2MarketData{}.validate_internal_state()) << "an empty book is well formed";
}

TEST(L2MarketDataValidation, RequiresAsksToAscend) {
    L2MarketData book;
    book.add_ask({.price = 102, .volume = 1, .orders = 1});
    book.add_ask({.price = 101, .volume = 1, .orders = 1});
    EXPECT_FALSE(book.validate_internal_state());
}

TEST(L2MarketDataValidation, RequiresBidsToDescend) {
    L2MarketData book;
    book.add_bid({.price = 99, .volume = 1, .orders = 1});
    book.add_bid({.price = 100, .volume = 1, .orders = 1});
    EXPECT_FALSE(book.validate_internal_state());
}

TEST(L2MarketDataValidation, RejectsARepeatedPrice) {
    L2MarketData book;
    book.add_ask({.price = 101, .volume = 1, .orders = 1});
    book.add_ask({.price = 101, .volume = 1, .orders = 1});
    EXPECT_FALSE(book.validate_internal_state());
}

TEST(L2MarketDataValidation, RejectsAnEmptyLevel) {
    L2MarketData no_volume;
    no_volume.add_ask({.price = 101, .volume = 0, .orders = 1});
    EXPECT_FALSE(no_volume.validate_internal_state());

    L2MarketData no_orders;
    no_orders.add_ask({.price = 101, .volume = 1, .orders = 0});
    EXPECT_FALSE(no_orders.validate_internal_state());
}

TEST(L2MarketDataValidation, RejectsACrossedBook) {
    L2MarketData crossed;
    crossed.add_ask({.price = 100, .volume = 1, .orders = 1});
    crossed.add_bid({.price = 100, .volume = 1, .orders = 1});
    EXPECT_FALSE(crossed.validate_internal_state());

    L2MarketData touching;
    touching.add_ask({.price = 101, .volume = 1, .orders = 1});
    touching.add_bid({.price = 100, .volume = 1, .orders = 1});
    EXPECT_TRUE(touching.validate_internal_state());
}

TEST(L2MarketDataValidation, AcceptsACrossedBookOnlyWhenToldItMayCross) {
    L2MarketData crossed;
    crossed.add_ask({.price = 100, .volume = 1, .orders = 1});
    crossed.add_bid({.price = 105, .volume = 2, .orders = 1});
    EXPECT_FALSE(crossed.validate_internal_state()) << "crossed outside an auction";
    EXPECT_FALSE(crossed.validate_internal_state(false));
    EXPECT_TRUE(crossed.validate_internal_state(true));

    L2MarketData unordered;
    unordered.add_ask({.price = 102, .volume = 1, .orders = 1});
    unordered.add_ask({.price = 101, .volume = 1, .orders = 1});
    EXPECT_FALSE(unordered.validate_internal_state(true));
    L2MarketData empty_level;
    empty_level.add_ask({.price = 100, .volume = 1, .orders = 1});
    empty_level.add_bid({.price = 105, .volume = 0, .orders = 1});
    EXPECT_FALSE(empty_level.validate_internal_state(true));
}

TEST(L2MarketDataValidation, AcceptsAOneSidedBook) {
    L2MarketData asks_only;
    asks_only.add_ask({.price = 101, .volume = 1, .orders = 1});
    EXPECT_TRUE(asks_only.validate_internal_state());
}

} // namespace
} // namespace oeme::core
