// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/risk/symbol_specification_provider.hpp"

#include "oeme/core/common/bytes.hpp"

#include <gtest/gtest.h>

#include <memory>

namespace oeme::core {
namespace {

CoreSymbolSpecification symbol(std::int32_t id) {
    CoreSymbolSpecification spec{};
    spec.symbol_id = id;
    spec.base_scale_k = 100;
    spec.quote_scale_k = 10;
    spec.taker_fee = 2;
    spec.maker_fee = 1;
    spec.base_currency = 11;
    spec.quote_currency = 15;
    return spec;
}

TEST(Symbols, AddsAndFinds) {
    SymbolSpecificationProvider symbols;
    EXPECT_EQ(symbols.find(1), nullptr);

    ASSERT_EQ(symbols.add_symbol(symbol(1)), CommandResultCode::SUCCESS);
    ASSERT_NE(symbols.find(1), nullptr);
    EXPECT_EQ(symbols.find(1)->symbol_id, 1);
    EXPECT_EQ(symbols.size(), 1U);
    EXPECT_TRUE(symbols.validate_internal_state());
}

TEST(Symbols, RegistrationIsRefusedTwice) {
    SymbolSpecificationProvider symbols;
    ASSERT_EQ(symbols.add_symbol(symbol(1)), CommandResultCode::SUCCESS);

    CoreSymbolSpecification changed = symbol(1);
    changed.taker_fee = 999;
    EXPECT_EQ(symbols.add_symbol(changed), CommandResultCode::SYMBOL_MGMT_SYMBOL_ALREADY_EXISTS);
    EXPECT_EQ(symbols.find(1)->taker_fee, 2) << "and leaves the original alone";
}

TEST(Symbols, ValidationRejectsInconsistentFees) {
    SymbolSpecificationProvider symbols;
    CoreSymbolSpecification broken = symbol(1);
    broken.maker_fee = broken.taker_fee + 1;
    ASSERT_EQ(symbols.add_symbol(broken), CommandResultCode::SUCCESS);

    EXPECT_FALSE(symbols.validate_internal_state())
        << "such a symbol would refund a maker more than was ever held";
}

TEST(Symbols, StateHashDoesNotDependOnRegistrationOrder) {
    SymbolSpecificationProvider forward;
    ASSERT_EQ(forward.add_symbol(symbol(1)), CommandResultCode::SUCCESS);
    ASSERT_EQ(forward.add_symbol(symbol(2)), CommandResultCode::SUCCESS);

    SymbolSpecificationProvider backward;
    ASSERT_EQ(backward.add_symbol(symbol(2)), CommandResultCode::SUCCESS);
    ASSERT_EQ(backward.add_symbol(symbol(1)), CommandResultCode::SUCCESS);

    EXPECT_EQ(forward.state_hash(), backward.state_hash());
}

TEST(Symbols, ResetClears) {
    SymbolSpecificationProvider symbols;
    ASSERT_EQ(symbols.add_symbol(symbol(1)), CommandResultCode::SUCCESS);
    symbols.reset();
    EXPECT_EQ(symbols.size(), 0U);
    EXPECT_EQ(symbols.state_hash(), SymbolSpecificationProvider{}.state_hash());
}

// `find` answers ids below 2^20 from an array of pointers into the map; they must stay in step.

TEST(Symbols, AResetSymbolIsNotFound) {
    SymbolSpecificationProvider symbols;
    ASSERT_EQ(symbols.add_symbol(symbol(1)), CommandResultCode::SUCCESS);
    symbols.reset();
    EXPECT_EQ(symbols.find(1), nullptr) << "the array still points at the freed spec";
    EXPECT_TRUE(symbols.validate_internal_state());
}

TEST(Symbols, ACopyFindsItsOwnSpecs) {
    constexpr auto kPastTheArray =
        static_cast<std::int32_t>(SymbolSpecificationProvider::kDenseLimit);
    auto original = std::make_unique<SymbolSpecificationProvider>();
    ASSERT_EQ(original->add_symbol(symbol(1)), CommandResultCode::SUCCESS);
    ASSERT_EQ(original->add_symbol(symbol(kPastTheArray)), CommandResultCode::SUCCESS);

    SymbolSpecificationProvider copy{*original};
    EXPECT_NE(copy.find(1), original->find(1)) << "the copy's array points into the original";
    SymbolSpecificationProvider assigned;
    assigned = *original;
    EXPECT_NE(assigned.find(1), original->find(1)) << "the assigned array points into the original";

    original.reset();
    ASSERT_NE(copy.find(1), nullptr);
    EXPECT_EQ(copy.find(1)->symbol_id, 1);
    EXPECT_EQ(copy.find(kPastTheArray)->symbol_id, kPastTheArray);
    EXPECT_TRUE(copy.validate_internal_state());
    ASSERT_NE(assigned.find(1), nullptr);
    EXPECT_EQ(assigned.find(1)->symbol_id, 1);
    EXPECT_TRUE(assigned.validate_internal_state());
}

TEST(Symbols, ARestoredSymbolIsFound) {
    SymbolSpecificationProvider symbols;
    ASSERT_EQ(symbols.add_symbol(symbol(1)), CommandResultCode::SUCCESS);
    ASSERT_EQ(symbols.add_symbol(symbol(7)), CommandResultCode::SUCCESS);
    BytesWriter out;
    symbols.write_snapshot(out);

    SymbolSpecificationProvider restored;
    ASSERT_EQ(restored.add_symbol(symbol(3)), CommandResultCode::SUCCESS);
    BytesReader in{out.bytes()};
    ASSERT_TRUE(restored.read_snapshot(in));
    ASSERT_NE(restored.find(1), nullptr);
    EXPECT_EQ(restored.find(1)->symbol_id, 1);
    ASSERT_NE(restored.find(7), nullptr);
    EXPECT_EQ(restored.find(7)->symbol_id, 7);
    EXPECT_EQ(restored.find(3), nullptr);
    EXPECT_TRUE(restored.validate_internal_state());
    EXPECT_EQ(restored.state_hash(), symbols.state_hash());
}

} // namespace
} // namespace oeme::core
