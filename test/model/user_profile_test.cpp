// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/model/user_profile.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <set>
#include <vector>

namespace oeme::core {
namespace {

constexpr std::int32_t kXbt = 11;
constexpr std::int32_t kLtc = 15;
constexpr std::int32_t kFuturesSymbol = 301;

UserProfile funded_user() {
    UserProfile profile{1'001};
    profile.set_balance(kXbt, 500'000);
    profile.set_balance(kLtc, 1'200'000);
    profile.set_adjustments_counter(7);
    return profile;
}

TEST(UserProfile, StartsActiveAndEmpty) {
    const UserProfile profile{42};
    EXPECT_EQ(profile.uid(), 42);
    EXPECT_EQ(profile.status(), UserStatus::ACTIVE);
    EXPECT_FALSE(profile.is_suspended());
    EXPECT_EQ(profile.account_count(), 0U);
    EXPECT_FALSE(profile.has_positions());
    EXPECT_FALSE(profile.has_non_empty_accounts());
}

TEST(UserProfileAccounts, AnAbsentCurrencyReadsAsZero) {
    EXPECT_EQ(UserProfile{1}.balance(kXbt), 0);
}

TEST(UserProfileAccounts, AddCreatesAndAccumulates) {
    UserProfile profile{1};
    EXPECT_EQ(profile.add_to_balance(kXbt, 100), 100);
    EXPECT_EQ(profile.add_to_balance(kXbt, 50), 150);
    EXPECT_EQ(profile.balance(kXbt), 150);
    EXPECT_EQ(profile.account_count(), 1U);
}

TEST(UserProfileAccounts, AddAllowsAnIntermediateNegative) {
    UserProfile profile{1};
    EXPECT_EQ(profile.add_to_balance(kXbt, -25), -25);
    EXPECT_EQ(profile.add_to_balance(kXbt, 30), 5);
}

TEST(UserProfileAccounts, NonEmptyIgnoresZeroBalances) {
    UserProfile profile{1};
    profile.set_balance(kXbt, 0);
    profile.set_balance(kLtc, 0);
    EXPECT_EQ(profile.account_count(), 2U);
    EXPECT_FALSE(profile.has_non_empty_accounts());

    profile.set_balance(kLtc, 1);
    EXPECT_TRUE(profile.has_non_empty_accounts());
}

TEST(UserProfileAccounts, IterationVisitsEveryAccount) {
    std::set<std::int32_t> visited;
    std::int64_t total = 0;
    funded_user().for_each_account([&](std::int32_t currency, std::int64_t amount) {
        visited.insert(currency);
        total += amount;
    });

    EXPECT_EQ(visited, (std::set<std::int32_t>{kXbt, kLtc}));
    EXPECT_EQ(total, 1'700'000);
}

TEST(UserProfileAccounts, IterationFollowsTheOrderTheAccountsWereOpened) {
    UserProfile profile{1};
    const std::vector<std::int32_t> opened{40, 3, 17, 9, 25, 1};
    for (std::size_t i = 0; i < opened.size(); ++i) {
        profile.set_balance(opened[i], static_cast<std::int64_t>(i) * 10 + 5);
    }

    std::vector<std::int32_t> currencies;
    std::vector<std::int64_t> amounts;
    profile.for_each_account([&](std::int32_t currency, std::int64_t amount) {
        currencies.push_back(currency);
        amounts.push_back(amount);
    });
    EXPECT_EQ(currencies, opened);
    EXPECT_EQ(amounts, (std::vector<std::int64_t>{5, 15, 25, 35, 45, 55}));
}

TEST(UserProfileAccounts, AccountsPastTheInlineOnesBehaveTheSame) {
    UserProfile profile{1};
    for (std::int32_t currency = 1; currency <= 7; ++currency) {
        EXPECT_EQ(profile.add_to_balance(currency, currency * 100), currency * 100);
    }
    EXPECT_EQ(profile.account_count(), 7U);

    for (std::int32_t currency = 1; currency <= 7; ++currency) {
        EXPECT_EQ(profile.add_to_balance(currency, 1), currency * 100 + 1) << currency;
    }
    profile.set_balance(6, 66);
    EXPECT_EQ(profile.account_count(), 7U);
    EXPECT_EQ(profile.balance(6), 66);
    EXPECT_EQ(profile.balance(7), 701);
    EXPECT_EQ(profile.balance(8), 0);
}

TEST(UserProfileAccounts, AFundedAccountPastTheInlineOnesIsNotEmpty) {
    UserProfile profile{1};
    for (std::int32_t currency = 1; currency <= 5; ++currency) {
        profile.set_balance(currency, 0);
    }
    EXPECT_FALSE(profile.has_non_empty_accounts());
    profile.set_balance(5, 3);
    EXPECT_TRUE(profile.has_non_empty_accounts());

    profile.set_balance(1, 4);
    profile.set_balance(5, 0);
    EXPECT_TRUE(profile.has_non_empty_accounts());
}

TEST(UserProfileLayout, AProfileStartsACacheLine) {
    // The uid, status and inline accounts share one line only if the profile starts one.
    EXPECT_EQ(alignof(UserProfile), 64U);
}

TEST(UserProfileLayout, AProfileIsThreeLines) {
    EXPECT_EQ(sizeof(UserProfile), 192U);
}

TEST(UserProfilePositions, AbsentPositionIsNull) {
    const UserProfile profile{1};
    EXPECT_EQ(profile.position(kFuturesSymbol), nullptr);
}

TEST(UserProfilePositions, OpenFillsInTheOwnerAndSymbol) {
    UserProfile profile{1'001};
    const SymbolPositionRecord& record = profile.open_position(kFuturesSymbol, kLtc);

    EXPECT_EQ(record.uid, 1'001);
    EXPECT_EQ(record.symbol, kFuturesSymbol);
    EXPECT_EQ(record.currency, kLtc);
    EXPECT_TRUE(record.is_empty());
    EXPECT_TRUE(profile.has_positions());
}

TEST(UserProfilePositions, OpenIsIdempotentAndKeepsState) {
    UserProfile profile{1'001};
    profile.open_position(kFuturesSymbol, kLtc).open_volume = 5;
    profile.open_position(kFuturesSymbol, kLtc).pending_buy_size = 2;

    ASSERT_NE(profile.position(kFuturesSymbol), nullptr);
    EXPECT_EQ(profile.position(kFuturesSymbol)->open_volume, 5)
        << "reopening must not reset an existing record";
    EXPECT_EQ(profile.position(kFuturesSymbol)->pending_buy_size, 2);
    EXPECT_EQ(profile.position_count(), 1U);
}

TEST(UserProfilePositions, RemoveReportsWhetherThereWasOne) {
    UserProfile profile{1};
    EXPECT_FALSE(profile.remove_position(kFuturesSymbol));

    profile.open_position(kFuturesSymbol, kLtc);
    EXPECT_TRUE(profile.remove_position(kFuturesSymbol));
    EXPECT_FALSE(profile.has_positions());
    EXPECT_EQ(profile.position(kFuturesSymbol), nullptr);
    EXPECT_FALSE(profile.remove_position(kFuturesSymbol));
}

TEST(UserProfilePositions, PositionsPastTheFirstBehaveTheSame) {
    UserProfile profile{1'001};
    for (std::int32_t symbol = 301; symbol <= 304; ++symbol) {
        profile.open_position(symbol, kLtc).pending_buy_size = symbol;
    }
    EXPECT_EQ(profile.position_count(), 4U);
    for (std::int32_t symbol = 301; symbol <= 304; ++symbol) {
        const SymbolPositionRecord* record = profile.position(symbol);
        ASSERT_NE(record, nullptr) << symbol;
        EXPECT_EQ(record->pending_buy_size, symbol);
        EXPECT_EQ(record->symbol, symbol);
        EXPECT_EQ(record->uid, 1'001);
    }

    std::set<std::int32_t> visited;
    profile.for_each_position([&](std::int32_t symbol, const SymbolPositionRecord& record) {
        EXPECT_EQ(record.symbol, symbol);
        visited.insert(symbol);
    });
    EXPECT_EQ(visited, (std::set<std::int32_t>{301, 302, 303, 304}));
    EXPECT_TRUE(profile.validate_internal_state());
}

TEST(UserProfilePositions, NoPositionMovesWhenAnotherIsOpenedOrRemoved) {
    UserProfile profile{1};
    SymbolPositionRecord& first = profile.open_position(301, kLtc);
    SymbolPositionRecord& second = profile.open_position(302, kLtc);
    SymbolPositionRecord& third = profile.open_position(303, kLtc);
    first.pending_buy_size = 1;
    first.open_price_sum = 7;
    second.open_volume = 2;
    third.open_volume = 3;

    EXPECT_TRUE(profile.remove_position(301));
    EXPECT_EQ(profile.position(302), &second);
    EXPECT_EQ(profile.position(303), &third);
    EXPECT_EQ(second.open_volume, 2);
    EXPECT_EQ(profile.position_count(), 2U);
    EXPECT_TRUE(profile.has_positions());

    SymbolPositionRecord& fourth = profile.open_position(304, kLtc);
    EXPECT_TRUE(fourth.is_empty()) << "a reused place starts from nothing";
    EXPECT_EQ(fourth.pending_buy_size, 0);
    EXPECT_EQ(fourth.open_price_sum, 0);
    EXPECT_EQ(fourth.symbol, 304);
    EXPECT_EQ(profile.position(302), &second);
    EXPECT_EQ(profile.position(304), &fourth);

    EXPECT_TRUE(profile.remove_position(302));
    EXPECT_TRUE(profile.remove_position(303));
    EXPECT_EQ(profile.position(304), &fourth);
    EXPECT_EQ(profile.position_count(), 1U);
    EXPECT_TRUE(profile.remove_position(304));
    EXPECT_FALSE(profile.has_positions());
}

TEST(UserProfilePositions, ACopyHasPositionsOfItsOwn) {
    UserProfile original{1};
    original.open_position(301, kLtc).open_volume = 1;
    original.open_position(302, kLtc).open_volume = 2;

    UserProfile copy = original;
    copy.position(301)->open_volume = 10;
    copy.position(302)->open_volume = 20;
    EXPECT_EQ(original.position(301)->open_volume, 1);
    EXPECT_EQ(original.position(302)->open_volume, 2);

    UserProfile assigned{9};
    assigned = original;
    assigned.position(302)->open_volume = 30;
    EXPECT_EQ(original.position(302)->open_volume, 2);
    EXPECT_EQ(assigned.uid(), 1);
    EXPECT_EQ(assigned.position_count(), 2U);
}

TEST(UserProfileValidation, HoldsForAFreshProfile) {
    UserProfile profile = funded_user();
    profile.open_position(kFuturesSymbol, kLtc);
    EXPECT_TRUE(profile.validate_internal_state());
}

TEST(UserProfileValidation, CatchesARecordFiledUnderTheWrongSymbol) {
    UserProfile profile{1'001};
    profile.open_position(kFuturesSymbol, kLtc).symbol = kFuturesSymbol + 1;
    EXPECT_FALSE(profile.validate_internal_state());
}

TEST(UserProfileValidation, CatchesARecordFiledUnderTheWrongSymbolPastTheFirst) {
    UserProfile profile{1'001};
    profile.open_position(kFuturesSymbol, kLtc);
    profile.open_position(kFuturesSymbol + 1, kLtc).symbol = kFuturesSymbol + 2;
    EXPECT_FALSE(profile.validate_internal_state());
}

TEST(UserProfileValidation, CatchesARecordOwnedBySomeoneElse) {
    UserProfile profile{1'001};
    profile.open_position(kFuturesSymbol, kLtc).uid = 2'002;
    EXPECT_FALSE(profile.validate_internal_state());
}

TEST(UserProfileValidation, PropagatesTheRecordsOwnInvariants) {
    UserProfile profile{1'001};
    SymbolPositionRecord& record = profile.open_position(kFuturesSymbol, kLtc);
    record.direction = PositionDirection::LONG;
    EXPECT_FALSE(profile.validate_internal_state());
}

TEST(UserProfileHash, DoesNotDependOnInsertionOrder) {
    UserProfile forward{1'001};
    forward.set_balance(kXbt, 100);
    forward.set_balance(kLtc, 200);
    forward.set_balance(99, 300);

    UserProfile backward{1'001};
    backward.set_balance(99, 300);
    backward.set_balance(kLtc, 200);
    backward.set_balance(kXbt, 100);

    EXPECT_EQ(forward.state_hash(), backward.state_hash());
}

TEST(UserProfileHash, PositionInsertionOrderDoesNotMatterEither) {
    UserProfile forward{1'001};
    forward.open_position(301, kLtc).open_volume = 1;
    forward.open_position(302, kLtc).open_volume = 2;

    UserProfile backward{1'001};
    backward.open_position(302, kLtc).open_volume = 2;
    backward.open_position(301, kLtc).open_volume = 1;

    EXPECT_EQ(forward.state_hash(), backward.state_hash());
}

TEST(UserProfileHash, DistinguishesAZeroBalanceFromNoAccount) {
    UserProfile without{1'001};
    UserProfile with_zero{1'001};
    with_zero.set_balance(kXbt, 0);

    EXPECT_NE(without.state_hash(), with_zero.state_hash());
}

TEST(UserProfileHash, DistinguishesWhichCurrencyHoldsTheBalance) {
    UserProfile in_xbt{1'001};
    in_xbt.set_balance(kXbt, 100);

    UserProfile in_ltc{1'001};
    in_ltc.set_balance(kLtc, 100);

    EXPECT_NE(in_xbt.state_hash(), in_ltc.state_hash());
}

TEST(UserProfileHash, EveryScalarFieldReaches) {
    const StateHash baseline = funded_user().state_hash();
    std::set<StateHash> hashes{baseline};

    {
        UserProfile other = funded_user();
        other.set_adjustments_counter(other.adjustments_counter() + 1);
        EXPECT_TRUE(hashes.insert(other.state_hash()).second) << "adjustments_counter";
    }
    {
        UserProfile other = funded_user();
        other.set_status(UserStatus::SUSPENDED);
        EXPECT_TRUE(hashes.insert(other.state_hash()).second) << "status";
    }
    {
        UserProfile other{funded_user().uid() + 1};
        other.set_balance(kXbt, 500'000);
        other.set_balance(kLtc, 1'200'000);
        other.set_adjustments_counter(7);
        EXPECT_TRUE(hashes.insert(other.state_hash()).second) << "uid";
    }
    {
        UserProfile other = funded_user();
        other.add_to_balance(kXbt, 1);
        EXPECT_TRUE(hashes.insert(other.state_hash()).second) << "a balance";
    }
    {
        UserProfile other = funded_user();
        other.open_position(kFuturesSymbol, kLtc);
        EXPECT_TRUE(hashes.insert(other.state_hash()).second) << "a position";
    }

    EXPECT_EQ(hashes.size(), 6U);
}

TEST(UserProfileHash, DetectsAChangeInsideAPosition) {
    UserProfile before{1'001};
    before.open_position(kFuturesSymbol, kLtc).open_volume = 10;

    UserProfile after{1'001};
    after.open_position(kFuturesSymbol, kLtc).open_volume = 11;

    EXPECT_NE(before.state_hash(), after.state_hash());
}

TEST(UserProfileHash, IsStableAcrossCopies) {
    const UserProfile original = funded_user();
    const UserProfile copy = original;
    EXPECT_EQ(original.state_hash(), copy.state_hash());
}

} // namespace
} // namespace oeme::core
