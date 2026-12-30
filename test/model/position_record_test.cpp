// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/model/position_record.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <limits>
#include <set>
#include <string>
#include <string_view>

namespace oeme::core {
namespace {

constexpr SymbolPositionRecord long_position() noexcept {
    return SymbolPositionRecord{
        .open_volume = 10,
        .open_price_sum = 4 * 15'400 + 6 * 15'600,
        .profit = 0,
        .pending_sell_size = 0,
        .pending_buy_size = 3,
        .uid = 1'001,
        .symbol = 241,
        .currency = 15,
        .direction = PositionDirection::LONG,
    };
}

TEST(PositionRecordLayout, IsOneCacheLine) {
    EXPECT_EQ(sizeof(SymbolPositionRecord), 64U);
    EXPECT_EQ(alignof(SymbolPositionRecord), 8U);
}

TEST(PositionRecord, AverageOpenPriceIsTheVolumeWeightedMean) {
    // (4*15400 + 6*15600) / 10 = 15520
    EXPECT_EQ(long_position().average_open_price(), 15'520);
}

TEST(PositionRecord, AverageOpenPriceOfNothingIsZeroRatherThanATrap) {
    EXPECT_EQ(SymbolPositionRecord{}.average_open_price(), 0);
}

TEST(PositionRecord, DefaultConstructedIsEmpty) {
    EXPECT_TRUE(SymbolPositionRecord{}.is_empty());
}

TEST(PositionRecord, AnOpenPositionIsNotEmpty) {
    EXPECT_FALSE(long_position().is_empty());
}

TEST(PositionRecord, PendingOrdersAloneKeepARecordAlive) {
    SymbolPositionRecord record{};
    record.pending_buy_size = 5;
    EXPECT_FALSE(record.is_empty());

    record.pending_buy_size = 0;
    record.pending_sell_size = 2;
    EXPECT_FALSE(record.is_empty());

    record.pending_sell_size = 0;
    EXPECT_TRUE(record.is_empty());
}

TEST(PositionRecordInvariants, HoldForTheOpenAndEmptyCases) {
    EXPECT_TRUE(long_position().validate_internal_state());
    EXPECT_TRUE(SymbolPositionRecord{}.validate_internal_state());
}

TEST(PositionRecordInvariants, RejectADirectionWithoutVolume) {
    SymbolPositionRecord record = long_position();
    record.open_volume = 0;
    EXPECT_FALSE(record.validate_internal_state());

    record.open_price_sum = 0;
    EXPECT_FALSE(record.validate_internal_state());
}

TEST(PositionRecordInvariants, RejectVolumeWithoutADirection) {
    SymbolPositionRecord record = long_position();
    record.direction = PositionDirection::EMPTY;
    EXPECT_FALSE(record.validate_internal_state());

    record.open_volume = 0;
    EXPECT_FALSE(record.validate_internal_state()) << "open_price_sum is still non-zero";

    record.open_price_sum = 0;
    EXPECT_TRUE(record.validate_internal_state());
}

TEST(PositionRecordInvariants, RejectNegativePendingSizes) {
    SymbolPositionRecord record = long_position();
    record.pending_buy_size = -1;
    EXPECT_FALSE(record.validate_internal_state());

    record = long_position();
    record.pending_sell_size = -1;
    EXPECT_FALSE(record.validate_internal_state());
}

TEST(PositionRecordInvariants, AcceptAShortPosition) {
    SymbolPositionRecord record = long_position();
    record.direction = PositionDirection::SHORT;
    EXPECT_TRUE(record.validate_internal_state());
}

struct FieldMutation {
    std::string_view name;
    void (*apply)(SymbolPositionRecord&);
};

constexpr FieldMutation kMutations[] = {
    {"open_volume", [](SymbolPositionRecord& r) { r.open_volume += 1; }},
    {"open_price_sum", [](SymbolPositionRecord& r) { r.open_price_sum += 1; }},
    {"profit", [](SymbolPositionRecord& r) { r.profit += 1; }},
    {"pending_sell_size", [](SymbolPositionRecord& r) { r.pending_sell_size += 1; }},
    {"pending_buy_size", [](SymbolPositionRecord& r) { r.pending_buy_size += 1; }},
    {"symbol", [](SymbolPositionRecord& r) { r.symbol += 1; }},
    {"currency", [](SymbolPositionRecord& r) { r.currency += 1; }},
    {"direction", [](SymbolPositionRecord& r) { r.direction = PositionDirection::SHORT; }},
};

TEST(PositionRecordHash, ExcludesUid) {
    SymbolPositionRecord mine = long_position();
    SymbolPositionRecord theirs = long_position();
    theirs.uid = mine.uid + 1;

    EXPECT_EQ(mine.state_hash(), theirs.state_hash());
    EXPECT_EQ(mine, theirs);
}

TEST(PositionRecordHash, EveryOtherFieldReachesTheHash) {
    const StateHash baseline = long_position().state_hash();

    for (const auto& mutation : kMutations) {
        SCOPED_TRACE(std::string{mutation.name});
        SymbolPositionRecord mutated = long_position();
        mutation.apply(mutated);
        EXPECT_NE(mutated.state_hash(), baseline);
    }
}

TEST(PositionRecordHash, DistinctFieldsProduceDistinctHashes) {
    std::set<StateHash> hashes{long_position().state_hash()};

    for (const auto& mutation : kMutations) {
        SymbolPositionRecord mutated = long_position();
        mutation.apply(mutated);
        EXPECT_TRUE(hashes.insert(mutated.state_hash()).second)
            << "mutating " << mutation.name << " collided with another mutation";
    }
    EXPECT_EQ(hashes.size(), std::size(kMutations) + 1);
}

TEST(PositionRecordHash, MutationTableCoversEveryHashedField) {
    EXPECT_EQ(std::size(kMutations), 8U);
}

TEST(PositionRecordHash, DistinguishesLongFromShort) {
    SymbolPositionRecord long_side = long_position();
    SymbolPositionRecord short_side = long_position();
    short_side.direction = PositionDirection::SHORT;

    EXPECT_NE(long_side.state_hash(), short_side.state_hash());
}

TEST(PositionRecordHash, DistinguishesPendingBuysFromPendingSells) {
    SymbolPositionRecord buying = long_position();
    buying.pending_buy_size = 4;
    buying.pending_sell_size = 0;

    SymbolPositionRecord selling = long_position();
    selling.pending_buy_size = 0;
    selling.pending_sell_size = 4;

    EXPECT_NE(buying.state_hash(), selling.state_hash());
}

TEST(PositionRecordHash, IsAvailableAtCompileTime) {
    static_assert(long_position().validate_internal_state());
    static_assert(!long_position().is_empty());
    static_assert(long_position().average_open_price() == 15'520);
    static_assert(SymbolPositionRecord{}.is_empty());
    SUCCEED();
}

constexpr std::int64_t kMost = std::numeric_limits<std::int64_t>::max();
/// A mistyped mark: 10 000 lots at it are worth 1e19, past 64 bits.
constexpr std::int64_t kHugePrice = 1'000'000'000'000'000;

constexpr SymbolPositionRecord big(PositionDirection direction) noexcept {
    return SymbolPositionRecord{.open_volume = 10'000,
                                .open_price_sum = 10'000 * 1'000,
                                .symbol = 241,
                                .currency = 15,
                                .direction = direction};
}

TEST(PositionRecordWide, AValueBeyondSixtyFourBitsSaturatesWithItsSign) {
    const LastPrice at_huge{.ask_price = kHugePrice, .bid_price = kHugePrice};
    EXPECT_EQ(big(PositionDirection::LONG).estimate_profit(MarginPerLot{}, at_huge), kMost)
        << "a long at a huge mark is very rich, not in debt";
    EXPECT_EQ(big(PositionDirection::SHORT).estimate_profit(MarginPerLot{}, at_huge), -kMost)
        << "a short at a huge mark is very poor, not rich; and never INT64_MIN";
}

TEST(PositionRecordWide, AValueAtASaturatedMarginWithoutAMarketSaturates) {
    const MarginPerLot most{.buy = kMost, .sell = kMost};
    SymbolPositionRecord record = big(PositionDirection::LONG);
    EXPECT_EQ(record.estimate_profit(most, LastPrice{}), kMost);
    record.direction = PositionDirection::SHORT;
    EXPECT_EQ(record.estimate_profit(most, LastPrice{}), kMost);
}

TEST(PositionRecordWide, RealisedProfitBeyondSixtyFourBitsSaturatesWithItsSign) {
    SymbolPositionRecord gain = big(PositionDirection::LONG);
    EXPECT_EQ(gain.close_at(OrderAction::ASK, 10'000, kHugePrice), 0);
    EXPECT_EQ(gain.profit, kMost);
    EXPECT_EQ(gain.direction, PositionDirection::EMPTY);

    SymbolPositionRecord loss = big(PositionDirection::SHORT);
    EXPECT_EQ(loss.close_at(OrderAction::BID, 10'000, kHugePrice), 0);
    EXPECT_EQ(loss.profit, -kMost);

    SymbolPositionRecord more = big(PositionDirection::LONG);
    more.profit = kMost - 1;
    static_cast<void>(more.close_at(OrderAction::ASK, 10'000, 2'000));
    EXPECT_EQ(more.profit, kMost);
}

TEST(PositionRecordWide, AnEntrySumBeyondSixtyFourBitsSaturates) {
    SymbolPositionRecord opened{};
    opened.pending_hold(OrderAction::BID, 10'000);
    EXPECT_EQ(opened.update_for_margin_trade(OrderAction::BID, 10'000, kHugePrice), 10'000);
    EXPECT_EQ(opened.open_volume, 10'000);
    EXPECT_EQ(opened.open_price_sum, kMost);
    EXPECT_EQ(opened.direction, PositionDirection::LONG);

    SymbolPositionRecord low{
        .open_volume = 20, .open_price_sum = -(kMost - 10), .direction = PositionDirection::LONG};
    EXPECT_EQ(low.close_at(OrderAction::ASK, 10, kHugePrice), 0);
    EXPECT_EQ(low.open_volume, 10);
    EXPECT_EQ(low.open_price_sum, -kMost);
}

TEST(PositionRecordWide, OrdinaryValuesAreExactlyWhatSixtyFourBitsGive) {
    const LastPrice market{.ask_price = 16'100, .bid_price = 16'000};
    EXPECT_EQ(long_position().estimate_profit(MarginPerLot{}, market), 4'800);
    SymbolPositionRecord short_record = long_position();
    short_record.direction = PositionDirection::SHORT;
    EXPECT_EQ(short_record.estimate_profit(MarginPerLot{}, market), 155'200 - 161'000);
    EXPECT_EQ(long_position().estimate_profit(MarginPerLot{.buy = 7, .sell = 9}, LastPrice{}), 70);

    SymbolPositionRecord partly = long_position();
    EXPECT_EQ(partly.close_at(OrderAction::ASK, 4, 15'000), 0);
    EXPECT_EQ(partly.open_volume, 6);
    EXPECT_EQ(partly.open_price_sum, 155'200 - 60'000);
    EXPECT_EQ(partly.profit, 0) << "nothing realised on a partial close";

    SymbolPositionRecord closed = long_position();
    EXPECT_EQ(closed.close_at(OrderAction::ASK, 12, 15'000), 2) << "two left to open";
    EXPECT_EQ(closed.profit, 150'000 - 155'200);
}

} // namespace
} // namespace oeme::core
