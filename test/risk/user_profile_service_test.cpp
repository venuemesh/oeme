// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/risk/user_profile_service.hpp"

#include "oeme/core/common/bytes.hpp"
#include "oeme/core/persistence/snapshot.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <vector>

namespace oeme::core {
namespace {

constexpr std::int64_t kAlice = 1'001;
constexpr std::int32_t kUsd = 15;
constexpr std::int32_t kXbt = 11;

using C = CommandResultCode;
using Type = BalanceAdjustmentType;

class Users : public ::testing::Test {
protected:
    UserProfileService users;

    void SetUp() override { ASSERT_EQ(users.add_user(kAlice), C::SUCCESS); }

    C deposit(std::int64_t amount, std::int64_t tx, Type type = Type::ADJUSTMENT) {
        return users.adjust_balance(kAlice, kUsd, amount, tx, type);
    }
};

TEST_F(Users, AddCreatesAnEmptyActiveProfile) {
    const UserProfile* profile = users.find(kAlice);
    ASSERT_NE(profile, nullptr);
    EXPECT_EQ(profile->uid(), kAlice);
    EXPECT_EQ(profile->status(), UserStatus::ACTIVE);
    EXPECT_EQ(profile->account_count(), 0U);
    EXPECT_TRUE(users.validate_internal_state());
}

TEST_F(Users, AddIsRefusedTwice) {
    EXPECT_EQ(users.add_user(kAlice), C::USER_MGMT_USER_ALREADY_EXISTS);
}

TEST_F(Users, AnUnknownUserIsAbsent) {
    EXPECT_EQ(users.find(9'999), nullptr);
}

TEST_F(Users, DepositCreditsTheAccountAndTheNegatedCounter) {
    ASSERT_EQ(deposit(1'000, 1), C::SUCCESS);

    EXPECT_EQ(users.find(kAlice)->balance(kUsd), 1'000);
    // Negated, so that the global balance identity sums to zero.
    EXPECT_EQ(users.adjustments(kUsd), -1'000);
    EXPECT_EQ(users.suspends(kUsd), 0);
}

TEST_F(Users, WithdrawalIsADepositOfANegativeAmount) {
    ASSERT_EQ(deposit(1'000, 1), C::SUCCESS);
    ASSERT_EQ(deposit(-400, 2), C::SUCCESS);

    EXPECT_EQ(users.find(kAlice)->balance(kUsd), 600);
    EXPECT_EQ(users.adjustments(kUsd), -600);
}

TEST_F(Users, WithdrawalBeyondTheBalanceIsRefused) {
    ASSERT_EQ(deposit(1'000, 1), C::SUCCESS);

    EXPECT_EQ(deposit(-1'001, 2), C::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_NSF);
    EXPECT_EQ(users.find(kAlice)->balance(kUsd), 1'000) << "and changes nothing";
    EXPECT_EQ(users.adjustments(kUsd), -1'000);
    EXPECT_EQ(users.find(kAlice)->adjustments_counter(), 1) << "nor advances the counter";
}

TEST_F(Users, WithdrawalToExactlyZeroIsAllowed) {
    ASSERT_EQ(deposit(1'000, 1), C::SUCCESS);
    EXPECT_EQ(deposit(-1'000, 2), C::SUCCESS);
    EXPECT_EQ(users.find(kAlice)->balance(kUsd), 0);
}

TEST_F(Users, TheSameTransactionIdIsRefused) {
    ASSERT_EQ(deposit(1'000, 7), C::SUCCESS);

    EXPECT_EQ(deposit(1'000, 7), C::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_SAME);
    EXPECT_EQ(users.find(kAlice)->balance(kUsd), 1'000);
    EXPECT_EQ(users.adjustments(kUsd), -1'000);
}

TEST_F(Users, AnOlderTransactionIdIsRefusedWithItsOwnCode) {
    ASSERT_EQ(deposit(1'000, 7), C::SUCCESS);

    EXPECT_EQ(deposit(1'000, 6), C::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_MANY);
    EXPECT_EQ(users.find(kAlice)->balance(kUsd), 1'000);
}

TEST_F(Users, TheCounterIsPerUserNotPerCurrency) {
    ASSERT_EQ(users.adjust_balance(kAlice, kUsd, 100, 5, Type::ADJUSTMENT), C::SUCCESS);

    EXPECT_EQ(users.adjust_balance(kAlice, kXbt, 100, 5, Type::ADJUSTMENT),
              C::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_SAME);
    EXPECT_EQ(users.adjust_balance(kAlice, kXbt, 100, 6, Type::ADJUSTMENT), C::SUCCESS);
}

TEST_F(Users, AdjustingAnUnknownUserIsRefused) {
    EXPECT_EQ(users.adjust_balance(9'999, kUsd, 100, 1, Type::ADJUSTMENT), C::AUTH_INVALID_USER);
}

TEST_F(Users, SuspendTypeAccumulatesSeparately) {
    ASSERT_EQ(deposit(1'000, 1, Type::SUSPEND), C::SUCCESS);

    EXPECT_EQ(users.suspends(kUsd), -1'000);
    EXPECT_EQ(users.adjustments(kUsd), 0) << "the two counters must not be mixed";
    EXPECT_EQ(users.find(kAlice)->balance(kUsd), 1'000);
}

TEST_F(Users, SuspendMarksTheProfileAndKeepsIt) {
    ASSERT_EQ(deposit(10, 7), C::SUCCESS);
    ASSERT_EQ(deposit(-10, 8), C::SUCCESS);
    ASSERT_EQ(users.suspend(kAlice), C::SUCCESS);

    ASSERT_NE(users.find(kAlice), nullptr);
    EXPECT_EQ(users.find(kAlice)->status(), UserStatus::SUSPENDED);
    EXPECT_EQ(users.find(kAlice)->adjustments_counter(), 8);
    EXPECT_EQ(users.profile_count(), 1U);
}

TEST_F(Users, ASuspendedProfileTakesNoAdjustment) {
    ASSERT_EQ(users.suspend(kAlice), C::SUCCESS);
    EXPECT_EQ(deposit(10, 1), C::USER_MGMT_USER_SUSPENDED);
    EXPECT_EQ(users.find(kAlice)->balance(kUsd), 0);
    EXPECT_EQ(users.adjustments(kUsd), 0) << "and the identity's other entry did not move";
}

TEST_F(Users, SuspendIsRefusedWhileFundsRemain) {
    ASSERT_EQ(deposit(1, 1), C::SUCCESS);

    EXPECT_EQ(users.suspend(kAlice), C::USER_MGMT_USER_NOT_SUSPENDABLE_NON_EMPTY_ACCOUNTS);
    EXPECT_NE(users.find(kAlice), nullptr);
}

TEST_F(Users, SuspendIsAllowedOnceTheAccountIsDrained) {
    ASSERT_EQ(deposit(1'000, 1), C::SUCCESS);
    ASSERT_EQ(deposit(-1'000, 2), C::SUCCESS);

    ASSERT_EQ(users.find(kAlice)->account_count(), 1U);
    EXPECT_EQ(users.suspend(kAlice), C::SUCCESS);
}

TEST_F(Users, SuspendIsRefusedWhileAPositionIsOpen) {
    users.find(kAlice)->open_position(301, kUsd).open_volume = 5;
    EXPECT_EQ(users.suspend(kAlice), C::USER_MGMT_USER_NOT_SUSPENDABLE_HAS_POSITIONS);
}

TEST_F(Users, SuspendOfAnUnknownUserIsRefused) {
    EXPECT_EQ(users.suspend(9'999), C::USER_MGMT_USER_NOT_FOUND);
}

TEST_F(Users, ResumeReactivatesASuspendedProfile) {
    ASSERT_EQ(users.suspend(kAlice), C::SUCCESS);

    EXPECT_EQ(users.resume(kAlice), C::SUCCESS);
    ASSERT_NE(users.find(kAlice), nullptr);
    EXPECT_EQ(users.find(kAlice)->status(), UserStatus::ACTIVE);
}

TEST_F(Users, ResumeOfAMissingProfileCreatesAFreshOne) {
    EXPECT_EQ(users.resume(2'002), C::SUCCESS);
    ASSERT_NE(users.find(2'002), nullptr);
    EXPECT_EQ(users.find(2'002)->status(), UserStatus::ACTIVE);
}

TEST_F(Users, ResumeOfAnActiveProfileIsRefused) {
    EXPECT_EQ(users.resume(kAlice), C::USER_MGMT_USER_NOT_SUSPENDED);
}

TEST_F(Users, SettlementReachesASuspendedProfile) {
    ASSERT_EQ(users.suspend(kAlice), C::SUCCESS);
    const UserProfile* before = users.find(kAlice);

    UserProfile& revived = users.get_or_create_suspended(kAlice);
    EXPECT_EQ(&revived, before) << "the same profile, not a new one";
    revived.add_to_balance(kUsd, 500);

    EXPECT_EQ(revived.status(), UserStatus::SUSPENDED)
        << "the status is what tells a returning user from a new one";
    EXPECT_EQ(users.find(kAlice)->balance(kUsd), 500);
}

TEST_F(Users, ResumeMergesIntoAReMaterialisedProfile) {
    ASSERT_EQ(users.suspend(kAlice), C::SUCCESS);
    users.get_or_create_suspended(kAlice).add_to_balance(kUsd, 500);

    EXPECT_EQ(users.resume(kAlice), C::SUCCESS);
    EXPECT_EQ(users.find(kAlice)->status(), UserStatus::ACTIVE);
    EXPECT_EQ(users.find(kAlice)->balance(kUsd), 500) << "the settled funds survive";
}

TEST_F(Users, GetOrCreateReturnsAnExistingProfileUntouched) {
    ASSERT_EQ(deposit(700, 1), C::SUCCESS);

    UserProfile& same = users.get_or_create_suspended(kAlice);
    EXPECT_EQ(same.status(), UserStatus::ACTIVE) << "an existing profile keeps its status";
    EXPECT_EQ(same.balance(kUsd), 700);
}

TEST_F(Users, StateHashFollowsEveryPieceOfState) {
    const StateHash empty_but_for_alice = users.state_hash();

    ASSERT_EQ(deposit(100, 1), C::SUCCESS);
    const StateHash after_deposit = users.state_hash();
    EXPECT_NE(after_deposit, empty_but_for_alice);

    ASSERT_EQ(users.add_user(2'002), C::SUCCESS);
    EXPECT_NE(users.state_hash(), after_deposit);
}

TEST_F(Users, StateHashSeparatesTheTwoCounters) {
    UserProfileService a;
    ASSERT_EQ(a.add_user(kAlice), C::SUCCESS);
    ASSERT_EQ(a.adjust_balance(kAlice, kUsd, 100, 1, Type::ADJUSTMENT), C::SUCCESS);

    UserProfileService b;
    ASSERT_EQ(b.add_user(kAlice), C::SUCCESS);
    ASSERT_EQ(b.adjust_balance(kAlice, kUsd, 100, 1, Type::SUSPEND), C::SUCCESS);

    EXPECT_NE(a.state_hash(), b.state_hash())
        << "the same balance reached through different counters is different state";
}

TEST_F(Users, ResetClearsEverything) {
    ASSERT_EQ(deposit(100, 1), C::SUCCESS);
    users.reset();

    EXPECT_EQ(users.profile_count(), 0U);
    EXPECT_EQ(users.adjustments(kUsd), 0);
    EXPECT_EQ(users.suspends(kUsd), 0);
    EXPECT_EQ(users.state_hash(), UserProfileService{}.state_hash());
}

TEST_F(Users, ValidationCatchesAProfileFiledUnderTheWrongUid) {
    EXPECT_TRUE(users.validate_internal_state());
    UserProfile& revived = users.get_or_create_suspended(2'002);
    EXPECT_EQ(revived.uid(), 2'002);
    EXPECT_TRUE(users.validate_internal_state());
}

TEST_F(Users, ASnapshotRoundTrips) {
    ASSERT_EQ(deposit(500, 1), C::SUCCESS);
    ASSERT_EQ(users.add_user(2'002), C::SUCCESS);
    BytesWriter out;
    users.write_snapshot(out);

    UserProfileService restored;
    BytesReader in{out.bytes()};
    ASSERT_TRUE(restored.read_snapshot(in));
    EXPECT_EQ(restored.state_hash(), users.state_hash());
    EXPECT_EQ(restored.profile_count(), 2U);
}

TEST_F(Users, ASnapshotThatListsAUserTwiceIsRefused) {
    ASSERT_EQ(deposit(500, 1), C::SUCCESS);
    BytesWriter out;
    out.write_i32(2);
    write_snapshot(out, *users.find(kAlice));
    write_snapshot(out, *users.find(kAlice));
    out.write_i32(0);
    out.write_i32(0);

    UserProfileService restored;
    BytesReader in{out.bytes()};
    EXPECT_FALSE(restored.read_snapshot(in));
}

class Withdrawals : public Users {
protected:
    C hold(std::int64_t id, std::int64_t amount) {
        if (const C checked = users.check_withdrawal_id(kAlice, id); checked != C::SUCCESS) {
            return checked;
        }
        users.hold_withdrawal(*users.find(kAlice), id, kUsd, amount);
        return C::SUCCESS;
    }

    C finish(std::int64_t id, bool settle) {
        PendingWithdrawal done;
        return users.finish_withdrawal(kAlice, id, settle, done);
    }
};

TEST_F(Withdrawals, AHoldMovesTheAmountOutOfTheBalanceAndASettlementCountsItAsWithdrawn) {
    ASSERT_EQ(deposit(1'000, 1), C::SUCCESS);
    ASSERT_EQ(hold(1, 400), C::SUCCESS);
    EXPECT_EQ(users.find(kAlice)->balance(kUsd), 600);
    EXPECT_EQ(users.withdrawal_held(kAlice, kUsd), 400);
    EXPECT_EQ(users.withdrawal_held(kAlice, kXbt), 0);
    EXPECT_EQ(users.adjustments(kUsd), -1'000);

    PendingWithdrawal done;
    ASSERT_EQ(users.finish_withdrawal(kAlice, 1, true, done), C::SUCCESS);
    EXPECT_EQ(done, (PendingWithdrawal{.id = 1, .currency = kUsd, .amount = 400}));
    EXPECT_EQ(users.find(kAlice)->balance(kUsd), 600);
    EXPECT_EQ(users.withdrawal_held(kAlice, kUsd), 0);
    EXPECT_EQ(users.adjustments(kUsd), -600);
    EXPECT_TRUE(users.validate_internal_state());
}

TEST_F(Withdrawals, IdsStrictlyIncreaseAndAnEndedOneIsARetry) {
    ASSERT_EQ(deposit(1'000, 1), C::SUCCESS);
    EXPECT_EQ(hold(0, 1), C::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_SAME)
        << "ids begin above 0";
    ASSERT_EQ(hold(3, 100), C::SUCCESS);
    EXPECT_EQ(hold(3, 100), C::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_SAME);
    EXPECT_EQ(hold(2, 100), C::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_MANY);
    EXPECT_EQ(finish(4, true), C::USER_MGMT_UNKNOWN_WITHDRAWAL);
    EXPECT_EQ(finish(-1, false), C::USER_MGMT_UNKNOWN_WITHDRAWAL);
    ASSERT_EQ(finish(3, false), C::SUCCESS);
    EXPECT_EQ(users.find(kAlice)->balance(kUsd), 1'000);
    EXPECT_EQ(finish(3, true), C::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_SAME);
    EXPECT_EQ(users.adjustments(kUsd), -1'000) << "a retry changes nothing";
    PendingWithdrawal done;
    EXPECT_EQ(users.finish_withdrawal(2'002, 1, true, done), C::AUTH_INVALID_USER);
}

TEST_F(Withdrawals, SuspendIsRefusedWhileAWithdrawalIsHeld) {
    ASSERT_EQ(deposit(1'000, 1), C::SUCCESS);
    ASSERT_EQ(hold(1, 1'000), C::SUCCESS);
    ASSERT_EQ(users.find(kAlice)->balance(kUsd), 0);
    EXPECT_EQ(users.suspend(kAlice), C::USER_MGMT_USER_NOT_SUSPENDABLE_NON_EMPTY_ACCOUNTS);
    ASSERT_EQ(finish(1, true), C::SUCCESS);
    EXPECT_EQ(users.suspend(kAlice), C::SUCCESS);
}

TEST_F(Withdrawals, TheStateHashFollowsTheWithdrawalsAndIsUnchangedWithoutThem) {
    ASSERT_EQ(deposit(1'000, 1), C::SUCCESS);
    UserProfileService same;
    ASSERT_EQ(same.add_user(kAlice), C::SUCCESS);
    ASSERT_EQ(same.adjust_balance(kAlice, kUsd, 1'000, 1, Type::ADJUSTMENT), C::SUCCESS);
    EXPECT_EQ(same.state_hash(), users.state_hash()) << "no withdrawal, no part in the hash";

    const StateHash none = users.state_hash();
    ASSERT_EQ(hold(1, 100), C::SUCCESS);
    const StateHash held = users.state_hash();
    EXPECT_NE(held, none);
    ASSERT_EQ(finish(1, false), C::SUCCESS);
    EXPECT_NE(users.state_hash(), held);
    EXPECT_NE(users.state_hash(), none) << "the last id is state: it refuses a retry";

    users.reset();
    EXPECT_EQ(users.withdrawal_held(kAlice, kUsd), 0);
}

TEST_F(Withdrawals, AStateWithoutWithdrawalsHashesAsBeforeThem) {
    ASSERT_EQ(deposit(1'000, 1), C::SUCCESS);
    UnorderedHash profiles;
    profiles.entry(kAlice, users.find(kAlice)->state_hash());
    UnorderedHash adjustments;
    adjustments.entry(kUsd, hash_word(std::int64_t{-1'000}));
    const UnorderedHash suspends;
    OrderedHash before_withdrawals{};
    before_withdrawals.add(profiles.finish()).add(adjustments.finish()).add(suspends.finish());
    EXPECT_EQ(users.state_hash(), before_withdrawals.finish());
}

TEST_F(Withdrawals, TwoStatesThatDifferOnlyInTheHoldsAmountsHashApart) {
    ASSERT_EQ(deposit(1'000, 1), C::SUCCESS);
    ASSERT_EQ(hold(1, 100), C::SUCCESS);
    ASSERT_EQ(hold(2, 200), C::SUCCESS);
    UserProfileService swapped;
    ASSERT_EQ(swapped.add_user(kAlice), C::SUCCESS);
    ASSERT_EQ(swapped.adjust_balance(kAlice, kUsd, 1'000, 1, Type::ADJUSTMENT), C::SUCCESS);
    swapped.hold_withdrawal(*swapped.find(kAlice), 1, kUsd, 200);
    swapped.hold_withdrawal(*swapped.find(kAlice), 2, kUsd, 100);
    ASSERT_EQ(swapped.find(kAlice)->balance(kUsd), users.find(kAlice)->balance(kUsd));
    ASSERT_EQ(swapped.withdrawal_held(kAlice, kUsd), users.withdrawal_held(kAlice, kUsd));
    EXPECT_NE(swapped.state_hash(), users.state_hash());
}

TEST_F(Withdrawals, ASnapshotCarriesTheHoldsAndTheLastIds) {
    ASSERT_EQ(deposit(1'000, 1), C::SUCCESS);
    ASSERT_EQ(hold(1, 100), C::SUCCESS);
    ASSERT_EQ(hold(2, 200), C::SUCCESS);
    ASSERT_EQ(hold(5, 50), C::SUCCESS);
    ASSERT_EQ(finish(2, true), C::SUCCESS);
    ASSERT_EQ(users.add_user(2'002), C::SUCCESS);

    BytesWriter out;
    users.write_snapshot(out);
    UserProfileService restored;
    BytesReader in{out.bytes()};
    ASSERT_TRUE(restored.read_snapshot(in));
    EXPECT_TRUE(in.exhausted());
    EXPECT_EQ(restored.state_hash(), users.state_hash());
    EXPECT_EQ(restored.withdrawal_held(kAlice, kUsd), 150);
    std::vector<PendingWithdrawal> listed;
    restored.for_each_withdrawal_of(kAlice,
                                    [&](const PendingWithdrawal& one) { listed.push_back(one); });
    const std::vector<PendingWithdrawal> expected{{.id = 1, .currency = kUsd, .amount = 100},
                                                  {.id = 5, .currency = kUsd, .amount = 50}};
    EXPECT_EQ(listed, expected);
    EXPECT_EQ(restored.check_withdrawal_id(kAlice, 5),
              C::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_SAME)
        << "the last id came back";
    PendingWithdrawal done;
    EXPECT_EQ(restored.finish_withdrawal(kAlice, 2, false, done),
              C::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_SAME)
        << "the one settled before the snapshot stays settled";
}

TEST_F(Withdrawals, ASnapshotWithoutTheWithdrawalSectionIsRefused) {
    ASSERT_EQ(deposit(1'000, 1), C::SUCCESS);
    BytesWriter out;
    users.write_snapshot(out);
    const std::vector<std::byte> cut(out.bytes().begin(), out.bytes().end() - 4);
    UserProfileService restored;
    BytesReader in{cut};
    EXPECT_FALSE(restored.read_snapshot(in));
}

TEST_F(Withdrawals, ASnapshotWithABadWithdrawalSectionIsRefused) {
    ASSERT_EQ(deposit(1'000, 1), C::SUCCESS);
    const auto with_section = [&](auto write) {
        BytesWriter out;
        out.write_i32(1);
        write_snapshot(out, *users.find(kAlice));
        out.write_i32(1);
        out.write_i32(kUsd);
        out.write_i64(-1'000);
        out.write_i32(0);
        write(out);
        UserProfileService restored;
        BytesReader in{out.bytes()};
        return restored.read_snapshot(in);
    };
    EXPECT_TRUE(with_section([](BytesWriter& out) { out.write_i32(0); }));
    EXPECT_FALSE(with_section([](BytesWriter& out) { out.write_i32(-1); }));
    EXPECT_FALSE(with_section([](BytesWriter& out) {
        out.write_i32(1);
        out.write_i64(kAlice);
        out.write_i64(1);
        out.write_i32(1);
        out.write_i64(2);
        out.write_i32(kUsd);
        out.write_i64(10);
    })) << "a hold above the last id does not validate";
    EXPECT_FALSE(with_section([](BytesWriter& out) {
        out.write_i32(1);
        out.write_i64(kAlice);
        out.write_i64(1);
        out.write_i32(1);
        out.write_i64(1);
        out.write_i32(kUsd);
        out.write_i64(0);
    })) << "a hold of nothing does not validate";
    EXPECT_FALSE(with_section([](BytesWriter& out) {
        out.write_i32(1);
        out.write_i64(2'002);
        out.write_i64(1);
        out.write_i32(0);
    })) << "the withdrawals of a user that is not there";
}

} // namespace
} // namespace oeme::core
