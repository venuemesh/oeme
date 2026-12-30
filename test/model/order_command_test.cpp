// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/model/order_command.hpp"

#include "oeme/core/model/l2_market_data.hpp"

#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>

namespace oeme::core {
namespace {

OrderCommand place_order() {
    OrderCommand cmd{};
    cmd.command = OrderCommandType::PLACE_ORDER;
    cmd.order_id = 7'001;
    cmd.symbol = 241;
    cmd.uid = 1'001;
    cmd.price = 15'400;
    cmd.size = 12;
    cmd.reserve_bid_price = 15'800;
    cmd.action = OrderAction::BID;
    cmd.order_type = OrderType::GTC;
    cmd.user_cookie = 42;
    cmd.timestamp = 1'700'000'000'000;
    return cmd;
}

TEST(OrderCommandLayout, HotFieldsShareTheFirstCacheLine) {
    // Risk and matching touch one cache line per command.
    EXPECT_LT(offsetof(OrderCommand, price), 64U);
    EXPECT_LT(offsetof(OrderCommand, size), 64U);
    EXPECT_LT(offsetof(OrderCommand, reserve_bid_price), 64U);
    EXPECT_LT(offsetof(OrderCommand, order_id), 64U);
    EXPECT_LT(offsetof(OrderCommand, uid), 64U);
    EXPECT_LT(offsetof(OrderCommand, timestamp), 64U);
    EXPECT_LT(offsetof(OrderCommand, symbol), 64U);
    EXPECT_LT(offsetof(OrderCommand, result_code), 64U);
    EXPECT_LT(offsetof(OrderCommand, matcher_event), 64U);
    EXPECT_LT(offsetof(OrderCommand, command), 64U);
    EXPECT_LT(offsetof(OrderCommand, action), 64U);
    EXPECT_LT(offsetof(OrderCommand, order_type), 64U);
}

TEST(OrderCommandLayout, ColdFieldsFollowInTheSecond) {
    EXPECT_GE(offsetof(OrderCommand, events_group), 64U);
    EXPECT_GE(offsetof(OrderCommand, market_data), 64U);
    EXPECT_GE(offsetof(OrderCommand, user_cookie), 64U);
    EXPECT_GE(offsetof(OrderCommand, service_flags), 64U);
    EXPECT_GE(offsetof(OrderCommand, display_size), 64U);
    EXPECT_GE(offsetof(OrderCommand, stop_price), 64U);
    EXPECT_GE(offsetof(OrderCommand, l2_buffer), 64U);
    EXPECT_GE(offsetof(OrderCommand, expire_time), 64U);
    EXPECT_EQ(sizeof(OrderCommand), 144U);
}

TEST(OrderCommandLayout, AShardSequenceKeepsFortyEightBits) {
    OrderCommand cmd{};
    EXPECT_EQ(cmd.matching_shard, -1);
    EXPECT_EQ(cmd.shard_sequence(), 0);
    for (const std::int64_t value : {std::int64_t{1}, std::int64_t{0xFFFF'FFFF},
                                     std::int64_t{0x1'0000'0000}, std::int64_t{0xFFFF'FFFF'FFFF}}) {
        cmd.set_shard_sequence(value);
        EXPECT_EQ(cmd.shard_sequence(), value) << value;
    }
}

TEST(OrderCommand, StartsAsNewAndUnlinked) {
    const OrderCommand cmd{};
    EXPECT_EQ(cmd.result_code, CommandResultCode::NEW);
    EXPECT_FALSE(is_success_like(cmd.result_code));
    EXPECT_EQ(cmd.matcher_event, kNoEvent);
    EXPECT_EQ(cmd.market_data, nullptr);
}

TEST(OrderCommand, ClearingDropsBothCarriedReferences) {
    L2MarketData stale_snapshot;
    stale_snapshot.add_ask({.price = 101, .volume = 1, .orders = 1});

    OrderCommand cmd = place_order();
    cmd.matcher_event = 17;
    cmd.market_data = &stale_snapshot;

    cmd.clear_carried_references();

    EXPECT_EQ(cmd.matcher_event, kNoEvent);
    EXPECT_EQ(cmd.market_data, nullptr);
}

TEST(OrderCommand, ClearingKeepsTheSlotsOwnSnapshotBuffer) {
    L2MarketData own;
    OrderCommand cmd = place_order();
    cmd.l2_buffer = &own;
    cmd.market_data = &own;

    cmd.clear_carried_references();

    EXPECT_EQ(cmd.market_data, nullptr);
    EXPECT_EQ(cmd.l2_buffer, &own);
}

TEST(OrderCommand, ClearingLeavesTheCommandItselfAlone) {
    OrderCommand cmd = place_order();
    cmd.matcher_event = 17;
    cmd.clear_carried_references();

    EXPECT_EQ(cmd.command, OrderCommandType::PLACE_ORDER);
    EXPECT_EQ(cmd.order_id, 7'001);
    EXPECT_EQ(cmd.price, 15'400);
    EXPECT_EQ(cmd.size, 12);
    EXPECT_EQ(cmd.uid, 1'001);
    EXPECT_EQ(cmd.result_code, CommandResultCode::NEW);
}

TEST(OrderCommand, MutatingFollowsTheCommandType) {
    OrderCommand cmd{};

    cmd.command = OrderCommandType::PLACE_ORDER;
    EXPECT_TRUE(cmd.is_mutating());

    cmd.command = OrderCommandType::ORDER_BOOK_REQUEST;
    EXPECT_FALSE(cmd.is_mutating());

    cmd.command = OrderCommandType::NOP;
    EXPECT_FALSE(cmd.is_mutating());

    cmd.command = OrderCommandType::BINARY_DATA_COMMAND;
    EXPECT_TRUE(cmd.is_mutating());

    cmd.command = OrderCommandType::BINARY_DATA_QUERY;
    EXPECT_FALSE(cmd.is_mutating());
}

TEST(OrderCommand, BalanceAdjustmentOverloadsSymbolAndOrderType) {
    OrderCommand cmd{};
    cmd.command = OrderCommandType::BALANCE_ADJUSTMENT;
    cmd.order_id = 900;
    cmd.symbol = 15;
    cmd.uid = 1'001;
    cmd.price = -5'000;
    cmd.size = 0;
    cmd.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::ADJUSTMENT));

    EXPECT_TRUE(cmd.is_mutating());
    EXPECT_EQ(from_code<BalanceAdjustmentType>(to_code(cmd.order_type)),
              BalanceAdjustmentType::ADJUSTMENT);
    EXPECT_LT(cmd.price, 0) << "a negative amount is a withdrawal, not an error";
}

TEST(OrderCommand, CancelCarriesNoActionOnInput) {
    OrderCommand cmd{};
    cmd.command = OrderCommandType::CANCEL_ORDER;
    cmd.order_id = 7'001;
    cmd.symbol = 241;
    cmd.uid = 1'001;

    const OrderAction filled_in_by_matching_engine = OrderAction::BID;
    cmd.action = filled_in_by_matching_engine;
    EXPECT_EQ(cmd.action, OrderAction::BID);
}

TEST(OrderCommand, IsAvailableAtCompileTime) {
    static_assert(OrderCommand{}.matcher_event == kNoEvent);
    static_assert(OrderCommand{}.result_code == CommandResultCode::NEW);
    SUCCEED();
}

} // namespace
} // namespace oeme::core
