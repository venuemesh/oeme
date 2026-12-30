// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/model/symbol_specification.hpp"

#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <limits>
#include <set>
#include <string>
#include <string_view>
#include <vector>

namespace oeme::core {
namespace {

constexpr CoreSymbolSpecification xbt_ltc() noexcept {
    return CoreSymbolSpecification{
        .base_scale_k = 1'000'000, // 1 lot = 0.01 BTC
        .quote_scale_k = 10'000, // 1 step = 0.0001 LTC
        .taker_fee = 1'900,
        .maker_fee = 700,
        .margin_buy = 0,
        .margin_sell = 0,
        .symbol_id = 241,
        .base_currency = 11,
        .quote_currency = 15,
        .type = SymbolType::CURRENCY_EXCHANGE_PAIR,
    };
}

TEST(SymbolSpecification, LayoutIsAHotLineAndARulesLine) {
    EXPECT_EQ(sizeof(CoreSymbolSpecification), 128U);
    EXPECT_EQ(alignof(CoreSymbolSpecification), 64U);
    EXPECT_EQ(offsetof(CoreSymbolSpecification, max_order_size), 64U);
}

TEST(SymbolSpecification, AMakerMayBePaidButATakerNever) {
    CoreSymbolSpecification spec = xbt_ltc();
    spec.maker_fee = -700;
    EXPECT_TRUE(spec.is_consistent()) << "a maker's rebate";
    spec.taker_fee = -1;
    spec.maker_fee = -2;
    EXPECT_FALSE(spec.is_consistent())
        << "a negative taker fee makes a bid's hold negative, so placing it would credit";
    spec.taker_fee = 0;
    EXPECT_TRUE(spec.is_consistent());
}

TEST(SymbolSpecification, AFuturesContractCountsItsProfitInQuoteUnits) {
    CoreSymbolSpecification spec = xbt_ltc();
    spec.quote_scale_k = 10;
    EXPECT_TRUE(spec.is_consistent()) << "a spot pair's step may be any number of units";
    spec.type = SymbolType::FUTURES_CONTRACT;
    EXPECT_FALSE(spec.is_consistent());
    spec.quote_scale_k = 1;
    EXPECT_TRUE(spec.is_consistent());
}

TEST(SymbolSpecification, TradingRulesAreCheckedForSense) {
    CoreSymbolSpecification spec = xbt_ltc();
    EXPECT_TRUE(spec.is_consistent());
    EXPECT_FALSE(spec.has_rules());

    spec.min_price = 100;
    spec.max_price = 200;
    EXPECT_TRUE(spec.is_consistent());
    EXPECT_TRUE(spec.has_rules());
    spec.max_price = 99;
    EXPECT_FALSE(spec.is_consistent()) << "a band upside down";
    spec.max_price = 0;
    EXPECT_TRUE(spec.is_consistent()) << "one edge alone is a band";

    for (auto field :
         {&CoreSymbolSpecification::max_order_size, &CoreSymbolSpecification::max_order_notional,
          &CoreSymbolSpecification::min_price, &CoreSymbolSpecification::max_price}) {
        CoreSymbolSpecification negative = xbt_ltc();
        negative.*field = -1;
        EXPECT_FALSE(negative.is_consistent());
    }
    CoreSymbolSpecification band = xbt_ltc();
    band.band_bps = 10'000;
    EXPECT_TRUE(band.is_consistent());
    band.band_bps = 10'001;
    EXPECT_FALSE(band.is_consistent());
    band.band_bps = 0;
    band.max_orders = -1;
    EXPECT_FALSE(band.is_consistent());
}

TEST(SymbolSpecification, ScalesArePositiveAndMarginsAreNotNegative) {
    ASSERT_TRUE(xbt_ltc().is_consistent());
    for (const std::int64_t bad : {std::int64_t{0}, std::int64_t{-1}}) {
        CoreSymbolSpecification spec = xbt_ltc();
        spec.base_scale_k = bad;
        EXPECT_FALSE(spec.is_consistent()) << "base scale " << bad;
        spec = xbt_ltc();
        spec.quote_scale_k = bad;
        EXPECT_FALSE(spec.is_consistent()) << "quote scale " << bad;
    }
    CoreSymbolSpecification spec = xbt_ltc();
    spec.margin_buy = -1;
    EXPECT_FALSE(spec.is_consistent());
    spec = xbt_ltc();
    spec.margin_sell = -1;
    EXPECT_FALSE(spec.is_consistent());
    spec = xbt_ltc();
    spec.margin_buy = 0;
    spec.margin_sell = 0;
    EXPECT_TRUE(spec.is_consistent()) << "no margin is a spot symbol's normal state";
}

TEST(SymbolSpecification, TheLowestIdIsNotASymbol) {
    CoreSymbolSpecification spec = xbt_ltc();
    spec.symbol_id = std::numeric_limits<std::int32_t>::min();
    EXPECT_FALSE(spec.is_consistent());
    spec.symbol_id = std::numeric_limits<std::int32_t>::min() + 1;
    EXPECT_TRUE(spec.is_consistent());
}

TEST(SymbolSpecification, RulesReachTheHashOnlyWhenSet) {
    const CoreSymbolSpecification plain = xbt_ltc();
    std::set<StateHash> seen{plain.state_hash()};
    for (auto field :
         {&CoreSymbolSpecification::max_order_size, &CoreSymbolSpecification::max_order_notional,
          &CoreSymbolSpecification::min_price, &CoreSymbolSpecification::max_price}) {
        CoreSymbolSpecification with = plain;
        with.*field = 7;
        EXPECT_TRUE(seen.insert(with.state_hash()).second);
    }
    for (auto field : {&CoreSymbolSpecification::band_bps, &CoreSymbolSpecification::max_orders}) {
        CoreSymbolSpecification with = plain;
        with.*field = 7;
        EXPECT_TRUE(seen.insert(with.state_hash()).second);
    }
}

TEST(SymbolSpecification, MaintenanceIsAShareOfTheOpeningMarginOnEachSide) {
    CoreSymbolSpecification spec{};
    spec.base_scale_k = 1;
    spec.quote_scale_k = 1;
    spec.margin_buy = 100;
    spec.margin_sell = 200;
    spec.maintenance_margin_bps = 5'000;
    EXPECT_EQ(spec.maintenance_per_lot(PositionDirection::LONG), 50);
    EXPECT_EQ(spec.maintenance_per_lot(PositionDirection::SHORT), 100);
    spec.margin_buy = 3;
    EXPECT_EQ(spec.maintenance_per_lot(PositionDirection::LONG), 2) << "1.5, rounded up";

    EXPECT_TRUE(spec.margins_are_consistent());
    spec.maintenance_margin_bps = 10'000;
    EXPECT_TRUE(spec.is_consistent()) << "all of it is the most there can be";
    spec.maintenance_margin_bps = 10'001;
    EXPECT_FALSE(spec.is_consistent());
    spec.maintenance_margin_bps = -1;
    EXPECT_FALSE(spec.is_consistent());
    spec.maintenance_margin_bps = 0;
    spec.maker_fee = spec.taker_fee + 1;
    EXPECT_FALSE(spec.is_consistent()) << "the fee rule still counts";
}

TEST(SymbolSpecificationHash, TakesTheMaintenanceRateOnlyWhenSet) {
    CoreSymbolSpecification spec{};
    spec.margin_buy = 100;
    spec.margin_sell = 100;
    const StateHash unset = spec.state_hash();
    spec.maintenance_margin_bps = 5'000;
    const StateHash half = spec.state_hash();
    spec.maintenance_margin_bps = 2'500;
    EXPECT_NE(unset, half);
    EXPECT_NE(half, spec.state_hash());
}

TEST(SymbolSpecification, ClassifiesItsType) {
    auto spec = xbt_ltc();
    EXPECT_TRUE(spec.is_spot());
    EXPECT_FALSE(spec.is_futures());

    spec.type = SymbolType::FUTURES_CONTRACT;
    EXPECT_FALSE(spec.is_spot());
    EXPECT_TRUE(spec.is_futures());

    spec.type = SymbolType::OPTION;
    EXPECT_FALSE(spec.is_spot());
    EXPECT_FALSE(spec.is_futures());
}

TEST(SymbolSpecification, FeeInvariantHoldsForTheWorkedExample) {
    EXPECT_TRUE(xbt_ltc().fees_are_consistent());
}

TEST(SymbolSpecification, FeeInvariantRejectsAMakerFeeAboveTheTaker) {
    auto spec = xbt_ltc();
    spec.maker_fee = spec.taker_fee + 1;
    EXPECT_FALSE(spec.fees_are_consistent());

    spec.maker_fee = spec.taker_fee;
    EXPECT_TRUE(spec.fees_are_consistent()) << "equal fees are permitted";
}

struct FieldMutation {
    std::string_view name;
    void (*apply)(CoreSymbolSpecification&);
};

constexpr FieldMutation kMutations[] = {
    {"base_scale_k", [](CoreSymbolSpecification& s) { s.base_scale_k += 1; }},
    {"quote_scale_k", [](CoreSymbolSpecification& s) { s.quote_scale_k += 1; }},
    {"taker_fee", [](CoreSymbolSpecification& s) { s.taker_fee += 1; }},
    {"maker_fee", [](CoreSymbolSpecification& s) { s.maker_fee += 1; }},
    {"margin_buy", [](CoreSymbolSpecification& s) { s.margin_buy += 1; }},
    {"margin_sell", [](CoreSymbolSpecification& s) { s.margin_sell += 1; }},
    {"symbol_id", [](CoreSymbolSpecification& s) { s.symbol_id += 1; }},
    {"base_currency", [](CoreSymbolSpecification& s) { s.base_currency += 1; }},
    {"quote_currency", [](CoreSymbolSpecification& s) { s.quote_currency += 1; }},
    {"type", [](CoreSymbolSpecification& s) { s.type = SymbolType::FUTURES_CONTRACT; }},
};

TEST(SymbolSpecificationHash, EveryFieldReachesTheHash) {
    const StateHash baseline = xbt_ltc().state_hash();

    for (const auto& mutation : kMutations) {
        SCOPED_TRACE(std::string{mutation.name});
        auto mutated = xbt_ltc();
        mutation.apply(mutated);
        EXPECT_NE(mutated.state_hash(), baseline);
    }
}

TEST(SymbolSpecificationHash, DistinctFieldsProduceDistinctHashes) {
    std::set<StateHash> hashes{xbt_ltc().state_hash()};

    for (const auto& mutation : kMutations) {
        auto mutated = xbt_ltc();
        mutation.apply(mutated);
        EXPECT_TRUE(hashes.insert(mutated.state_hash()).second)
            << "mutating " << mutation.name << " collided with another mutation";
    }
    EXPECT_EQ(hashes.size(), std::size(kMutations) + 1);
}

TEST(SymbolSpecificationHash, CoversEveryField) {
    EXPECT_EQ(std::size(kMutations), 10U) << "a field was added without a mutation";
}

TEST(SymbolSpecificationHash, IsStableAcrossCopies) {
    const auto original = xbt_ltc();
    const auto copy = original;
    EXPECT_EQ(original.state_hash(), copy.state_hash());
    EXPECT_EQ(original, copy);
}

TEST(SymbolSpecification, EqualityFollowsEveryField) {
    for (const auto& mutation : kMutations) {
        SCOPED_TRACE(std::string{mutation.name});
        auto mutated = xbt_ltc();
        mutation.apply(mutated);
        EXPECT_NE(mutated, xbt_ltc());
    }
}

TEST(SymbolSpecificationHash, IsAvailableAtCompileTime) {
    static_assert(xbt_ltc().state_hash() != 0);
    static_assert(xbt_ltc().is_spot());
    static_assert(xbt_ltc().fees_are_consistent());
    SUCCEED();
}

} // namespace
} // namespace oeme::core
