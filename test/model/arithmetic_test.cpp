// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/model/arithmetic.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <limits>

namespace oeme::core {
namespace {

/// XBT/LTC: 1 lot = 0.01 BTC, 1 step = 0.0001 LTC.
constexpr CoreSymbolSpecification xbt_ltc() noexcept {
    return CoreSymbolSpecification{
        .base_scale_k = 1'000'000,
        .quote_scale_k = 10'000,
        .taker_fee = 1'900,
        .maker_fee = 700,
        .symbol_id = 241,
        .base_currency = 11,
        .quote_currency = 15,
        .type = SymbolType::CURRENCY_EXCHANGE_PAIR,
    };
}

TEST(Arithmetic, ReproducesTheXbtLtcWorkedExample) {
    // 12 * 15400 * 10000 = 1,848,000,000 litoshi = 18.48 LTC.
    EXPECT_EQ(amount_bid(12, 15'400, xbt_ltc()), 1'848'000'000);

    // 12 * 1,000,000 = 12,000,000 satoshi = 0.12 BTC.
    EXPECT_EQ(amount_ask(12, xbt_ltc()), 12'000'000);
}

TEST(AmountAsk, ScalesWithLotsOnly) {
    EXPECT_EQ(amount_ask(0, xbt_ltc()), 0);
    EXPECT_EQ(amount_ask(1, xbt_ltc()), 1'000'000);
    EXPECT_EQ(amount_ask(7, xbt_ltc()), 7'000'000);
}

TEST(AmountAsk, IgnoresPriceAndFees) {
    auto expensive = xbt_ltc();
    expensive.taker_fee = 999'999;
    expensive.quote_scale_k = 12'345;
    EXPECT_EQ(amount_ask(7, expensive), amount_ask(7, xbt_ltc()));
}

TEST(AmountBid, IsSizeTimesPriceTimesScale) {
    EXPECT_EQ(amount_bid(3, 100, xbt_ltc()), 3'000'000);
    EXPECT_EQ(amount_bid(0, 15'400, xbt_ltc()), 0);
    EXPECT_EQ(amount_bid(5, 0, xbt_ltc()), 0);
}

TEST(AmountBid, CarriesNoFee) {
    EXPECT_EQ(amount_bid(3, 100, xbt_ltc()) + 3 * xbt_ltc().taker_fee,
              amount_bid_taker_fee(3, 100, xbt_ltc()));
}

TEST(AmountBidTakerFee, AddsOneTakerFeePerLot) {
    EXPECT_EQ(amount_bid_taker_fee(3, 100, xbt_ltc()), 3'005'700);
}

TEST(AmountBidTakerFee, HoldsAtTheReservePriceAboveTheLimit) {
    // Reserved at 15,800, not the limit: 12 * (15800 * 10000 + 1900) = 1,896,022,800
    EXPECT_EQ(amount_bid_taker_fee(12, 15'800, xbt_ltc()), 1'896'022'800);

    EXPECT_GT(amount_bid_taker_fee(12, 15'800, xbt_ltc()),
              amount_bid_taker_fee(12, 15'400, xbt_ltc()));
}

TEST(AmountBidTakerFeeForBudget, DoesNotScaleTheBudgetBySize) {
    // 50,000 * 10,000 + 12 * 1,900 = 500,000,000 + 22,800 = 500,022,800
    EXPECT_EQ(amount_bid_taker_fee_for_budget(12, 50'000, xbt_ltc()), 500'022'800);
}

TEST(AmountBidTakerFeeForBudget, DiffersFromThePerLotForm) {
    EXPECT_NE(amount_bid_taker_fee_for_budget(12, 50'000, xbt_ltc()),
              amount_bid_taker_fee(12, 50'000, xbt_ltc()));
    EXPECT_EQ(amount_bid_taker_fee_for_budget(1, 50'000, xbt_ltc()),
              amount_bid_taker_fee(1, 50'000, xbt_ltc()));
}

TEST(AmountBidTakerFeeForBudget, ChargesFeePerLotEvenOnAZeroBudget) {
    // 0 * 10,000 + 4 * 1,900 = 7,600
    EXPECT_EQ(amount_bid_taker_fee_for_budget(4, 0, xbt_ltc()), 7'600);
}

TEST(Wrapping, RoundTripsThroughTheBitPattern) {
    EXPECT_EQ(unwrap(wrap(std::int64_t{-1})), -1);
    EXPECT_EQ(unwrap(wrap(std::numeric_limits<std::int64_t>::min())),
              std::numeric_limits<std::int64_t>::min());
    EXPECT_EQ(wrap(std::int64_t{-1}), std::numeric_limits<std::uint64_t>::max());
}

TEST(Wrapping, OverflowWrapsInsteadOfBeingUndefined) {
    auto spec = xbt_ltc();
    spec.base_scale_k = 1;

    constexpr std::int64_t huge = std::numeric_limits<std::int64_t>::max();
    // huge * 2 wraps to -2 in two's complement.
    spec.base_scale_k = 2;
    EXPECT_EQ(amount_ask(huge, spec), -2);
}

TEST(Wrapping, StaysExactWellInsideTheDocumentedBounds) {
    // Exact while price <= 2^31, size <= 2^20 and quote_scale_k is small.
    auto spec = xbt_ltc();
    spec.quote_scale_k = 1'000;

    constexpr std::int64_t size = 1 << 20;
    constexpr std::int64_t price = 1LL << 31;
    // 2^20 * 2^31 * 1000 = 2^51 * 1000, about 2.25e18, still under 2^63-1.
    const std::int64_t expected = size * price * 1'000;
    EXPECT_GT(expected, 0) << "the test case itself must not overflow";
    EXPECT_EQ(amount_bid(size, price, spec), expected);
}

TEST(Arithmetic, IsAvailableAtCompileTime) {
    static_assert(amount_ask(12, xbt_ltc()) == 12'000'000);
    static_assert(amount_bid(12, 15'400, xbt_ltc()) == 1'848'000'000);
    static_assert(amount_bid_taker_fee(3, 100, xbt_ltc()) == 3'005'700);
    static_assert(amount_bid_taker_fee_for_budget(12, 50'000, xbt_ltc()) == 500'022'800);
    SUCCEED();
}

} // namespace
} // namespace oeme::core
