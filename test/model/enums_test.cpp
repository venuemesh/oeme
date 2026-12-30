// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/model/enums.hpp"

#include <gtest/gtest.h>

#include <limits>
#include <set>
#include <string>
#include <type_traits>

namespace oeme::core {
namespace {

template <typename E>
class EnumCodeTable : public ::testing::Test {};

using AllEnums = ::testing::Types<OrderAction,
                                  OrderType,
                                  SymbolType,
                                  PositionDirection,
                                  UserStatus,
                                  BalanceAdjustmentType,
                                  MatcherEventType,
                                  RejectReason,
                                  SymbolStatus,
                                  SelfTradePrevention,
                                  OrderBookImplType,
                                  OrderCommandType,
                                  CommandResultCode>;

TYPED_TEST_SUITE(EnumCodeTable, AllEnums);

TYPED_TEST(EnumCodeTable, EveryEntryRoundTrips) {
    using E = TypeParam;
    for (const auto& entry : EnumTraits<E>::entries) {
        SCOPED_TRACE(std::string{EnumTraits<E>::enum_name} + "::" + std::string{entry.name});

        EXPECT_EQ(to_code(entry.value), entry.code);

        const auto decoded = from_code<E>(entry.code);
        ASSERT_TRUE(decoded.has_value());
        EXPECT_EQ(*decoded, entry.value);

        EXPECT_EQ(name(entry.value), entry.name);
    }
}

TYPED_TEST(EnumCodeTable, CodesAreUnique) {
    using E = TypeParam;
    std::set<std::underlying_type_t<E>> seen;
    for (const auto& entry : EnumTraits<E>::entries) {
        EXPECT_TRUE(seen.insert(entry.code).second)
            << "duplicate code " << static_cast<std::int64_t>(entry.code) << " in "
            << EnumTraits<E>::enum_name;
    }
}

TYPED_TEST(EnumCodeTable, NamesAreUniqueAndNonEmpty) {
    using E = TypeParam;
    std::set<std::string_view> seen;
    for (const auto& entry : EnumTraits<E>::entries) {
        EXPECT_FALSE(entry.name.empty());
        EXPECT_TRUE(seen.insert(entry.name).second) << "duplicate name " << entry.name;
    }
}

TYPED_TEST(EnumCodeTable, UnclaimedCodesDecodeToNullopt) {
    using E = TypeParam;
    using U = std::underlying_type_t<E>;

    if constexpr (sizeof(U) == 1) {
        std::size_t decoded = 0;
        for (int raw = std::numeric_limits<std::int8_t>::min();
             raw <= std::numeric_limits<std::int8_t>::max(); ++raw) {
            if (from_code<E>(static_cast<U>(raw)).has_value()) {
                ++decoded;
            }
        }
        EXPECT_EQ(decoded, EnumTraits<E>::entries.size());
    } else {
        for (const U raw : {U{2}, U{99}, U{111}, U{-1}, U{-7777}, U{-10001},
                            std::numeric_limits<U>::min(), std::numeric_limits<U>::max()}) {
            EXPECT_FALSE(from_code<E>(raw).has_value())
                << "code " << static_cast<std::int64_t>(raw) << " should not decode";
        }
    }
}

TEST(EnumWidths, MatchTheSerialisedSizes) {
    static_assert(std::is_same_v<std::underlying_type_t<OrderAction>, std::int8_t>);
    static_assert(std::is_same_v<std::underlying_type_t<OrderType>, std::int8_t>);
    static_assert(std::is_same_v<std::underlying_type_t<SymbolType>, std::int8_t>);
    static_assert(std::is_same_v<std::underlying_type_t<PositionDirection>, std::int8_t>);
    static_assert(std::is_same_v<std::underlying_type_t<UserStatus>, std::int8_t>);
    static_assert(std::is_same_v<std::underlying_type_t<BalanceAdjustmentType>, std::int8_t>);
    static_assert(std::is_same_v<std::underlying_type_t<MatcherEventType>, std::int8_t>);
    static_assert(std::is_same_v<std::underlying_type_t<RejectReason>, std::int8_t>);
    static_assert(std::is_same_v<std::underlying_type_t<SymbolStatus>, std::int8_t>);
    static_assert(std::is_same_v<std::underlying_type_t<SelfTradePrevention>, std::int8_t>);
    static_assert(std::is_same_v<std::underlying_type_t<OrderBookImplType>, std::int8_t>);
    static_assert(std::is_same_v<std::underlying_type_t<OrderCommandType>, std::int8_t>);
    static_assert(std::is_same_v<std::underlying_type_t<CommandResultCode>, std::int32_t>);
    SUCCEED();
}

TEST(EnumWidths, OrderBookImplTypeLeavesCodeOneUnused) {
    EXPECT_FALSE(from_code<OrderBookImplType>(1).has_value());
}

TEST(OrderActionRules, OppositeIsAnInvolution) {
    EXPECT_EQ(opposite(OrderAction::ASK), OrderAction::BID);
    EXPECT_EQ(opposite(OrderAction::BID), OrderAction::ASK);
    EXPECT_EQ(opposite(opposite(OrderAction::ASK)), OrderAction::ASK);
    EXPECT_EQ(opposite(opposite(OrderAction::BID)), OrderAction::BID);
}

TEST(PositionDirectionRules, FollowsTheOrderSide) {
    EXPECT_EQ(direction_of(OrderAction::BID), PositionDirection::LONG);
    EXPECT_EQ(direction_of(OrderAction::ASK), PositionDirection::SHORT);
}

TEST(PositionDirectionRules, MultiplierIsTheCodeItself) {
    EXPECT_EQ(multiplier(PositionDirection::LONG), 1);
    EXPECT_EQ(multiplier(PositionDirection::SHORT), -1);
    EXPECT_EQ(multiplier(PositionDirection::EMPTY), 0);
}

TEST(CommandTypeRules, MutatingFlagMatchesTheSpecification) {
    struct Case {
        OrderCommandType type;
        bool mutating;
    };

    constexpr Case cases[] = {
        {OrderCommandType::PLACE_ORDER, true},
        {OrderCommandType::CANCEL_ORDER, true},
        {OrderCommandType::MOVE_ORDER, true},
        {OrderCommandType::REDUCE_ORDER, true},
        {OrderCommandType::CANCEL_ALL_ORDERS, true},
        {OrderCommandType::SET_MARK_PRICE, true},
        {OrderCommandType::LIQUIDATE, true},
        {OrderCommandType::DELEVERAGE, true},
        {OrderCommandType::FUNDING, true},
        {OrderCommandType::SETTLE_SYMBOL, true},
        {OrderCommandType::WITHDRAW_HOLD, true},
        {OrderCommandType::WITHDRAW_SETTLE, true},
        {OrderCommandType::WITHDRAW_CANCEL, true},
        {OrderCommandType::TIME_TICK, true},
        {OrderCommandType::ORDER_BOOK_REQUEST, false},
        {OrderCommandType::ADD_USER, true},
        {OrderCommandType::BALANCE_ADJUSTMENT, true},
        {OrderCommandType::SUSPEND_USER, true},
        {OrderCommandType::RESUME_USER, true},
        {OrderCommandType::MOVE_SYMBOL, true},
        {OrderCommandType::SET_SYMBOL_STATUS, true},
        {OrderCommandType::UNCROSS, true},
        {OrderCommandType::SET_VOLATILITY_HALT, true},
        {OrderCommandType::END_OF_DAY, true},
        {OrderCommandType::INCREASE_ORDER, true},
        {OrderCommandType::REPLACE_ORDER, true},
        {OrderCommandType::CANCEL_ACCOUNT_ORDERS, true},
        {OrderCommandType::CANCEL_SYMBOL_ORDERS, true},
        {OrderCommandType::SET_ACCOUNT_CLASS, true},
        {OrderCommandType::SET_ACCOUNT_CLASS_RULES, true},
        {OrderCommandType::BINARY_DATA_QUERY, false},
        {OrderCommandType::BINARY_DATA_COMMAND, true},
        {OrderCommandType::PERSIST_STATE_MATCHING, true},
        {OrderCommandType::PERSIST_STATE_RISK, true},
        {OrderCommandType::GROUPING_CONTROL, false},
        {OrderCommandType::NOP, false},
        {OrderCommandType::RESET, true},
        {OrderCommandType::SHUTDOWN_SIGNAL, false},
        {OrderCommandType::RESERVED_COMPRESSED, false},
    };

    EXPECT_EQ(std::size(cases), EnumTraits<OrderCommandType>::entries.size());

    for (const auto& c : cases) {
        SCOPED_TRACE(std::string{name(c.type)});
        EXPECT_EQ(is_mutating(c.type), c.mutating);
    }
}

TEST(CommandTypeRules, EveryCommandHasTheSourceThatMaySendIt) {
    using S = CommandSource;
    struct Case {
        OrderCommandType type;
        CommandSource source;
    };

    constexpr Case cases[] = {
        {OrderCommandType::PLACE_ORDER, S::CLIENT},
        {OrderCommandType::CANCEL_ORDER, S::CLIENT},
        {OrderCommandType::MOVE_ORDER, S::CLIENT},
        {OrderCommandType::REDUCE_ORDER, S::CLIENT},
        {OrderCommandType::CANCEL_ALL_ORDERS, S::CLIENT},
        {OrderCommandType::ORDER_BOOK_REQUEST, S::CLIENT},
        {OrderCommandType::SET_MARK_PRICE, S::SERVICE},
        {OrderCommandType::LIQUIDATE, S::SERVICE},
        {OrderCommandType::DELEVERAGE, S::SERVICE},
        {OrderCommandType::FUNDING, S::SERVICE},
        {OrderCommandType::SETTLE_SYMBOL, S::SERVICE},
        {OrderCommandType::WITHDRAW_HOLD, S::SERVICE},
        {OrderCommandType::WITHDRAW_SETTLE, S::SERVICE},
        {OrderCommandType::WITHDRAW_CANCEL, S::SERVICE},
        {OrderCommandType::TIME_TICK, S::CLOCK},
        {OrderCommandType::ADD_USER, S::SERVICE},
        {OrderCommandType::BALANCE_ADJUSTMENT, S::SERVICE},
        {OrderCommandType::SUSPEND_USER, S::SERVICE},
        {OrderCommandType::RESUME_USER, S::SERVICE},
        {OrderCommandType::MOVE_SYMBOL, S::SERVICE},
        {OrderCommandType::SET_SYMBOL_STATUS, S::SERVICE},
        {OrderCommandType::UNCROSS, S::SERVICE},
        {OrderCommandType::SET_VOLATILITY_HALT, S::SERVICE},
        {OrderCommandType::END_OF_DAY, S::SERVICE},
        {OrderCommandType::INCREASE_ORDER, S::CLIENT},
        {OrderCommandType::REPLACE_ORDER, S::CLIENT},
        {OrderCommandType::CANCEL_ACCOUNT_ORDERS, S::CLIENT},
        {OrderCommandType::CANCEL_SYMBOL_ORDERS, S::SERVICE},
        {OrderCommandType::SET_ACCOUNT_CLASS, S::SERVICE},
        {OrderCommandType::SET_ACCOUNT_CLASS_RULES, S::SERVICE},
        {OrderCommandType::BINARY_DATA_QUERY, S::SERVICE},
        {OrderCommandType::BINARY_DATA_COMMAND, S::SERVICE},
        {OrderCommandType::PERSIST_STATE_MATCHING, S::CORE},
        {OrderCommandType::PERSIST_STATE_RISK, S::CORE},
        {OrderCommandType::GROUPING_CONTROL, S::SERVICE},
        {OrderCommandType::NOP, S::SERVICE},
        {OrderCommandType::RESET, S::SERVICE},
        {OrderCommandType::SHUTDOWN_SIGNAL, S::CORE},
        {OrderCommandType::RESERVED_COMPRESSED, S::CORE},
    };

    EXPECT_EQ(std::size(cases), EnumTraits<OrderCommandType>::entries.size());

    for (const auto& c : cases) {
        SCOPED_TRACE(std::string{name(c.type)});
        EXPECT_EQ(command_source(c.type), c.source);
        EXPECT_EQ(client_may_send(c.type), c.source == S::CLIENT);
        EXPECT_EQ(service_may_send(c.type), c.source == S::CLIENT || c.source == S::SERVICE);
    }
}

TEST(CommandTypeRules, ACodeOutsideTheEnumerationComesInThroughNoEntry) {
    const auto stray = static_cast<OrderCommandType>(50);
    EXPECT_EQ(command_source(stray), CommandSource::CORE);
    EXPECT_FALSE(client_may_send(stray));
    EXPECT_FALSE(service_may_send(stray));
}

TEST(CommandTypeRules, TheFundsMovementsAreTheDepositAndTheWithdrawals) {
    for (const auto& entry : EnumTraits<OrderCommandType>::entries) {
        SCOPED_TRACE(std::string{entry.name});
        const bool expected = entry.value == OrderCommandType::BALANCE_ADJUSTMENT
                              || entry.value == OrderCommandType::WITHDRAW_HOLD
                              || entry.value == OrderCommandType::WITHDRAW_SETTLE
                              || entry.value == OrderCommandType::WITHDRAW_CANCEL;
        EXPECT_EQ(is_funds_movement(entry.value), expected);
    }
    EXPECT_EQ(to_code(OrderCommandType::WITHDRAW_HOLD), 35);
    EXPECT_EQ(to_code(OrderCommandType::WITHDRAW_SETTLE), 36);
    EXPECT_EQ(to_code(OrderCommandType::WITHDRAW_CANCEL), 37);
    EXPECT_EQ(to_code(CommandResultCode::USER_MGMT_UNKNOWN_WITHDRAWAL), -4105);
    EXPECT_EQ(to_code(CommandResultCode::USER_MGMT_INVALID_AMOUNT), -4106);
}

TEST(ResultCodeRules, OnlySuccessAndAcceptedAreSuccessLike) {
    for (const auto& entry : EnumTraits<CommandResultCode>::entries) {
        SCOPED_TRACE(std::string{entry.name});
        const bool expected =
            entry.value == CommandResultCode::SUCCESS || entry.value == CommandResultCode::ACCEPTED;
        EXPECT_EQ(is_success_like(entry.value), expected);
    }

    EXPECT_FALSE(is_success_like(CommandResultCode::NEW));
    EXPECT_FALSE(is_success_like(CommandResultCode::VALID_FOR_MATCHING_ENGINE));
}

TEST(ResultCodeRules, MergeReturnsTheFirstFailure) {
    using C = CommandResultCode;

    EXPECT_EQ(merge_to_first_failed({C::SUCCESS, C::RISK_NSF}), C::RISK_NSF);
    EXPECT_EQ(merge_to_first_failed({C::RISK_NSF, C::INVALID_SYMBOL}), C::RISK_NSF);
    EXPECT_EQ(merge_to_first_failed({C::ACCEPTED, C::DROP, C::SUCCESS}), C::DROP);
}

TEST(ResultCodeRules, MergePrefersSuccessOverAccepted) {
    using C = CommandResultCode;

    EXPECT_EQ(merge_to_first_failed({C::SUCCESS, C::SUCCESS}), C::SUCCESS);
    EXPECT_EQ(merge_to_first_failed({C::ACCEPTED, C::SUCCESS}), C::SUCCESS);
    EXPECT_EQ(merge_to_first_failed({C::SUCCESS, C::ACCEPTED}), C::SUCCESS);

    EXPECT_EQ(merge_to_first_failed({C::ACCEPTED, C::ACCEPTED}), C::ACCEPTED);
}

TEST(ResultCodeRules, MergeOfNothingIsAccepted) {
    EXPECT_EQ(merge_to_first_failed({}), CommandResultCode::ACCEPTED);
}

TEST(EventTypeRules, AnUncrossFillIsATakerMarkerAndAStatusChangeEndsAStretch) {
    for (const auto& entry : EnumTraits<MatcherEventType>::entries) {
        const MatcherEventType type = entry.value;
        SCOPED_TRACE(std::string{entry.name});
        const bool uncross =
            type == MatcherEventType::UNCROSS_ASK || type == MatcherEventType::UNCROSS_BID;
        EXPECT_EQ(is_uncross_fill(type), uncross);
        EXPECT_EQ(is_taker_marker(type), uncross || is_stop_activation(type));
        EXPECT_EQ(ends_stretch(type),
                  is_taker_marker(type) || type == MatcherEventType::STATUS_CHANGED);
    }
    EXPECT_EQ(marker_side(MatcherEventType::UNCROSS_ASK), OrderAction::ASK);
    EXPECT_EQ(marker_side(MatcherEventType::UNCROSS_BID), OrderAction::BID);
    EXPECT_EQ(marker_side(MatcherEventType::STOP_ACTIVATED_ASK), OrderAction::ASK);
    EXPECT_EQ(marker_side(MatcherEventType::STOP_ACTIVATED_BID), OrderAction::BID);
}

TEST(EnumCodes, AuctionCodesAreTheDocumentedOnes) {
    static_assert(to_code(SymbolStatus::AUCTION) == 3);
    static_assert(to_code(SymbolStatus::DELISTED) == 4);
    static_assert(to_code(MatcherEventType::UNCROSS_ASK) == 11);
    static_assert(to_code(MatcherEventType::UNCROSS_BID) == 12);
    static_assert(to_code(MatcherEventType::STATUS_CHANGED) == 13);
    static_assert(to_code(RejectReason::AUCTION) == 14);
    static_assert(to_code(OrderCommandType::UNCROSS) == 30);
    static_assert(to_code(OrderCommandType::SET_VOLATILITY_HALT) == 31);
    static_assert(to_code(CommandResultCode::SYMBOL_MGMT_INVALID_RULE) == -5003);
    EXPECT_EQ(name(SymbolStatus::AUCTION), "AUCTION");
    EXPECT_EQ(name(SymbolStatus::DELISTED), "DELISTED");
    EXPECT_EQ(name(RejectReason::AUCTION), "AUCTION");
}

TEST(EnumConstexpr, EverythingIsUsableAtCompileTime) {
    static_assert(to_code(OrderAction::BID) == 1);
    static_assert(from_code<OrderType>(4) == OrderType::FOK_BUDGET);
    static_assert(from_code<OrderType>(6) == OrderType::STOP_MARKET);
    static_assert(from_code<OrderType>(7) == OrderType::MARKET);
    static_assert(!from_code<OrderType>(8).has_value());
    static_assert(from_code<MatcherEventType>(8) == MatcherEventType::STOP_ACTIVATED_BID);
    static_assert(from_code<MatcherEventType>(10) == MatcherEventType::EXPIRED_BID);
    static_assert(from_code<MatcherEventType>(13) == MatcherEventType::STATUS_CHANGED);
    static_assert(!from_code<MatcherEventType>(14).has_value());
    static_assert(name(CommandResultCode::DROP) == "DROP");
    static_assert(opposite(OrderAction::ASK) == OrderAction::BID);
    static_assert(is_mutating(OrderCommandType::PLACE_ORDER));
    static_assert(!is_mutating(OrderCommandType::NOP));
    SUCCEED();
}

} // namespace
} // namespace oeme::core
