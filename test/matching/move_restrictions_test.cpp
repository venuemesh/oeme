// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/matching/move_restrictions.hpp"

#include <gtest/gtest.h>

#include <cstdint>

namespace oeme::core {
namespace {

using C = CommandResultCode;

CoreCommand answered(OrderCommandType type, std::int64_t uid, C code = C::SUCCESS) {
    CoreCommand cmd{};
    cmd.command = type;
    cmd.uid = uid;
    cmd.result_code = code;
    return cmd;
}

CoreCommand class_of(std::int64_t uid, std::int64_t account_class, C code = C::SUCCESS) {
    CoreCommand cmd = answered(OrderCommandType::SET_ACCOUNT_CLASS, uid, code);
    cmd.size = account_class;
    return cmd;
}

CoreCommand rules(std::int32_t account_class, AccountMode mode) {
    CoreCommand cmd = answered(OrderCommandType::SET_ACCOUNT_CLASS_RULES, 0);
    cmd.symbol = account_class;
    cmd.reserve_bid_price = to_code(mode);
    return cmd;
}

TEST(MoveRestrictions, NobodyIsRestrictedAtFirst) {
    const MoveRestrictions table;
    EXPECT_EQ(table.refusal(1), C::SUCCESS);
    EXPECT_TRUE(table.refused().empty());
}

TEST(MoveRestrictions, ASuspendedUserUntilResumed) {
    MoveRestrictions table;
    table.apply(answered(OrderCommandType::SUSPEND_USER, 7));
    EXPECT_EQ(table.refusal(7), C::USER_MGMT_USER_SUSPENDED);
    EXPECT_EQ(table.refusal(8), C::SUCCESS);
    table.apply(answered(OrderCommandType::RESUME_USER, 7));
    EXPECT_EQ(table.refusal(7), C::SUCCESS);
    EXPECT_TRUE(table.refused().empty());
}

TEST(MoveRestrictions, OnlyWhatR1LetThroughCounts) {
    MoveRestrictions table;
    table.apply(answered(OrderCommandType::SUSPEND_USER, 7,
                         C::USER_MGMT_USER_NOT_SUSPENDABLE_NON_EMPTY_ACCOUNTS));
    EXPECT_EQ(table.refusal(7), C::SUCCESS);
    table.apply(rules(2, AccountMode::CANCEL_ONLY));
    table.apply(class_of(7, 2, C::RISK_INVALID_ACCOUNT_CLASS));
    EXPECT_EQ(table.refusal(7), C::SUCCESS);
}

TEST(MoveRestrictions, AClassMadeCancelOnlyAfterItsUsersJoinedIt) {
    MoveRestrictions table;
    table.apply(class_of(7, 2));
    table.apply(class_of(8, 3));
    EXPECT_EQ(table.refusal(7), C::SUCCESS) << "class 2 trades";
    table.apply(rules(2, AccountMode::CANCEL_ONLY));
    EXPECT_EQ(table.refusal(7), C::RISK_ACCOUNT_CANCEL_ONLY);
    EXPECT_EQ(table.refusal(8), C::SUCCESS);
    table.apply(rules(2, AccountMode::CLOSE_ONLY));
    EXPECT_EQ(table.refusal(7), C::SUCCESS) << "close only may move";
}

TEST(MoveRestrictions, AUserLeavesACancelOnlyClass) {
    MoveRestrictions table;
    table.apply(rules(2, AccountMode::CANCEL_ONLY));
    table.apply(class_of(7, 2));
    EXPECT_EQ(table.refusal(7), C::RISK_ACCOUNT_CANCEL_ONLY);
    table.apply(class_of(7, 0));
    EXPECT_EQ(table.refusal(7), C::SUCCESS);
    EXPECT_TRUE(table.refused().empty());
}

TEST(MoveRestrictions, SuspensionIsAskedFirstAndOutlastsTheClass) {
    MoveRestrictions table;
    table.apply(rules(2, AccountMode::CANCEL_ONLY));
    table.apply(class_of(7, 2));
    table.apply(answered(OrderCommandType::SUSPEND_USER, 7));
    EXPECT_EQ(table.refusal(7), C::USER_MGMT_USER_SUSPENDED);
    table.apply(rules(2, AccountMode::TRADE));
    EXPECT_EQ(table.refusal(7), C::USER_MGMT_USER_SUSPENDED);
    table.apply(answered(OrderCommandType::RESUME_USER, 7));
    EXPECT_EQ(table.refusal(7), C::SUCCESS);
}

TEST(MoveRestrictions, WithoutRiskProcessingNoClassRuleIsAsked) {
    MoveRestrictions table{false};
    table.apply(rules(2, AccountMode::CANCEL_ONLY));
    table.apply(class_of(7, 2));
    EXPECT_EQ(table.refusal(7), C::SUCCESS);
    table.apply(answered(OrderCommandType::SUSPEND_USER, 7));
    EXPECT_EQ(table.refusal(7), C::USER_MGMT_USER_SUSPENDED) << "suspension is not a risk rule";
}

TEST(MoveRestrictions, ManyRestrictedUsersAndTheirNeighbours) {
    MoveRestrictions table;
    for (std::int64_t uid = 1; uid <= 10'000; uid += 2) {
        table.apply(answered(OrderCommandType::SUSPEND_USER, uid));
    }
    for (std::int64_t uid = 1; uid <= 10'000; ++uid) {
        ASSERT_EQ(table.refusal(uid), uid % 2 == 1 ? C::USER_MGMT_USER_SUSPENDED : C::SUCCESS)
            << uid;
    }
    for (std::int64_t uid = 1; uid <= 10'000; uid += 4) {
        table.apply(answered(OrderCommandType::RESUME_USER, uid));
    }
    for (std::int64_t uid = 1; uid <= 10'000; ++uid) {
        ASSERT_EQ(table.refusal(uid), uid % 4 == 3 ? C::USER_MGMT_USER_SUSPENDED : C::SUCCESS)
            << uid;
    }
}

TEST(MoveRestrictions, ARebuildFromFactsIsTheSameTable) {
    MoveRestrictions applied;
    applied.apply(rules(2, AccountMode::CANCEL_ONLY));
    applied.apply(class_of(7, 2));
    applied.apply(class_of(8, 3));
    applied.apply(answered(OrderCommandType::SUSPEND_USER, 9));
    MoveRestrictions rebuilt;
    rebuilt.set_user(7, false, 2);
    rebuilt.set_user(8, false, 3);
    rebuilt.set_user(9, true, 0);
    rebuilt.set_class_mode(2, true);
    EXPECT_EQ(rebuilt.refused(), applied.refused());
    rebuilt.clear();
    EXPECT_TRUE(rebuilt.refused().empty());
    EXPECT_EQ(rebuilt.refusal(9), C::SUCCESS);
}

} // namespace
} // namespace oeme::core
