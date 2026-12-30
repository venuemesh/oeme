// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/model/core_command.hpp"

#include "oeme/core/model/l2_market_data.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <memory>
#include <thread>

namespace oeme::core {
namespace {

OrderCommand full_command() {
    OrderCommand cmd{};
    cmd.command = OrderCommandType::PLACE_ORDER;
    cmd.price = 15'400;
    cmd.size = 12;
    cmd.reserve_bid_price = 15'800;
    cmd.order_id = 7'001;
    cmd.uid = 1'001;
    cmd.timestamp = 1'700'000'000'000;
    cmd.symbol = 241;
    cmd.result_code = CommandResultCode::VALID_FOR_MATCHING_ENGINE;
    cmd.matcher_event = 9;
    cmd.action = OrderAction::BID;
    cmd.order_type = OrderType::GTC;
    cmd.events_group = 5;
    cmd.display_size = 3;
    cmd.stop_price = 0;
    cmd.expire_time = 1'700'000'100'000;
    cmd.user_cookie = 42;
    cmd.service_flags = 1;
    return cmd;
}

TEST(CoreCommand, IsOneCacheLine) {
    EXPECT_EQ(sizeof(CoreCommand), 64U);
    EXPECT_EQ(alignof(CoreCommand), 64U);
}

TEST(CoreCommand, GoesInAndComesBackWhole) {
    CommandArena arena{4};
    CoreCommand& core = arena[2];
    L2MarketData data;
    OrderCommand in = full_command();
    in.market_data = &data;

    load_command(core, in);
    EXPECT_EQ(core.display_size(), 3);
    EXPECT_EQ(core.expire_time(), 1'700'000'100'000);
    EXPECT_EQ(core.user_cookie(), 42);
    EXPECT_EQ(core.service_flags(), 1);
    EXPECT_EQ(core.market_data(), &data);

    OrderCommand out{};
    store_command(core, out, in.events_group);
    EXPECT_EQ(out.price, in.price);
    EXPECT_EQ(out.size, in.size);
    EXPECT_EQ(out.reserve_bid_price, in.reserve_bid_price);
    EXPECT_EQ(out.order_id, in.order_id);
    EXPECT_EQ(out.uid, in.uid);
    EXPECT_EQ(out.timestamp, in.timestamp);
    EXPECT_EQ(out.symbol, in.symbol);
    EXPECT_EQ(out.result_code, in.result_code);
    EXPECT_EQ(out.matcher_event, in.matcher_event);
    EXPECT_EQ(out.command, in.command);
    EXPECT_EQ(out.action, in.action);
    EXPECT_EQ(out.order_type, in.order_type);
    EXPECT_EQ(out.events_group, in.events_group);
    EXPECT_EQ(out.market_data, in.market_data);
    EXPECT_EQ(out.display_size, in.display_size);
    EXPECT_EQ(out.stop_price, in.stop_price);
    EXPECT_EQ(out.expire_time, in.expire_time);
    EXPECT_EQ(out.user_cookie, in.user_cookie);
    EXPECT_EQ(out.service_flags, in.service_flags);
}

TEST(CoreCommand, AClientIdentityGoesInAndComesBack) {
    CommandArena arena{2};
    OrderCommand in{};
    in.command = OrderCommandType::CANCEL_ORDER;
    in.session_id = 17;
    in.client_seq = 123'456'789'012;
    load_command(arena[1], in);
    EXPECT_NE(arena[1].flags & CoreCommand::kHasCookie, 0);
    EXPECT_EQ(arena[1].session_id(), 17);
    EXPECT_EQ(arena[1].client_seq(), 123'456'789'012);
    EXPECT_EQ(arena[1].user_cookie(), 0);

    OrderCommand out{};
    store_command(arena[1], out, 0);
    EXPECT_EQ(out.session_id, 17);
    EXPECT_EQ(out.client_seq, 123'456'789'012);

    arena.extras(0).session_id = 99;
    arena.extras(0).client_seq = 99;
    arena[0].set_flags(0);
    arena[0].set_user_cookie(5);
    EXPECT_EQ(arena[0].user_cookie(), 5);
    EXPECT_EQ(arena[0].session_id(), 0);
    EXPECT_EQ(arena[0].client_seq(), 0);

    arena.extras(0).user_cookie = 77;
    arena[0].set_flags(0);
    arena[0].set_client_identity(3, 4);
    EXPECT_EQ(arena[0].user_cookie(), 0);
    EXPECT_EQ(arena[0].session_id(), 3);
    EXPECT_EQ(arena[0].client_seq(), 4);
    arena[0].set_client_identity(0, 0);
    EXPECT_EQ(arena[0].flags & CoreCommand::kHasCookie, 0);
}

TEST(CoreCommand, AnOrdinaryCommandSetsNoFlagAndLeavesTheExtrasAlone) {
    CommandArena arena{1};
    OrderCommand in{};
    in.command = OrderCommandType::CANCEL_ORDER;
    in.order_id = 3;
    load_command(arena[0], in);
    EXPECT_EQ(arena[0].flags, 0);
    EXPECT_EQ(arena[0].display_size(), 0);
    EXPECT_EQ(arena[0].user_cookie(), 0);
    EXPECT_EQ(arena[0].market_data(), nullptr);

    arena.extras(0).display_size = 77;
    arena.extras(0).user_cookie = 88;
    EXPECT_EQ(arena[0].display_size(), 0);
    EXPECT_EQ(arena[0].user_cookie(), 0);
}

TEST(CoreCommand, EachFieldHasItsOwnFlag) {
    CommandArena arena{1};
    CoreCommand& core = arena[0];
    for (int which = 0; which < 5; ++which) {
        OrderCommand in{};
        in.display_size = which == 0 ? 2 : 0;
        in.stop_price = which == 1 ? 100 : 0;
        in.expire_time = which == 2 ? 50 : 0;
        in.user_cookie = which == 3 ? 9 : 0;
        in.stp = which == 4 ? SelfTradePrevention::OFF : SelfTradePrevention::VENUE;
        load_command(core, in);
        EXPECT_EQ(core.flags, which == 3   ? CoreCommand::kHasCookie
                              : which == 4 ? CoreCommand::stp_flags(SelfTradePrevention::OFF)
                                           : CoreCommand::kHasOrderExtras)
            << which;
        EXPECT_EQ(core.display_size(), in.display_size) << which;
        EXPECT_EQ(core.stop_price(), in.stop_price) << which;
        EXPECT_EQ(core.expire_time(), in.expire_time) << which;
        EXPECT_EQ(core.user_cookie(), in.user_cookie) << which;
        EXPECT_EQ(core.stp(), in.stp) << which;
    }
}

TEST(CoreCommand, AnOrdersOwnStpIsInTheFirstLineAndComesBack) {
    CommandArena arena{1};
    for (const auto& entry : EnumTraits<SelfTradePrevention>::entries) {
        OrderCommand in{};
        in.command = OrderCommandType::PLACE_ORDER;
        in.stp = entry.value;
        in.user_cookie = 3;
        load_command(arena[0], in);
        EXPECT_EQ(arena[0].stp(), entry.value) << entry.name;
        EXPECT_EQ(arena[0].flags & CoreCommand::kHasOrderExtras, 0) << entry.name;
        EXPECT_EQ(arena[0].user_cookie(), 3) << entry.name;
        OrderCommand out{};
        store_command(arena[0], out, 0);
        EXPECT_EQ(out.stp, entry.value) << entry.name;
    }
    for (const std::int8_t nothing : {std::int8_t{5}, std::int8_t{-1}, std::int8_t{100}}) {
        OrderCommand in{};
        in.stp = static_cast<SelfTradePrevention>(nothing);
        load_command(arena[0], in);
        EXPECT_FALSE(from_code<SelfTradePrevention>(to_code(arena[0].stp())).has_value())
            << int{nothing};
    }
}

TEST(CoreCommand, MarketDataIsSetAndCleared) {
    CommandArena arena{1};
    CoreCommand& core = arena[0];
    L2MarketData data;
    core.set_market_data(&data);
    EXPECT_EQ(core.market_data(), &data);
    core.clear_carried_references();
    EXPECT_EQ(core.market_data(), nullptr);
    core.set_market_data(&data);
    core.set_market_data(nullptr);
    EXPECT_EQ(core.market_data(), nullptr);
}

TEST(CoreCommand, AGroupIsReadWhereItStarts) {
    CommandArena arena{2};
    arena[1].start_group(12);
    EXPECT_FALSE(arena[0].group_starts());
    EXPECT_TRUE(arena[1].group_starts());
    EXPECT_EQ(arena[1].events_group(), 12);

    OrderCommand out{};
    store_command(arena[0], out, 11);
    EXPECT_EQ(out.events_group, 11) << "no start: the group of the command before";
    store_command(arena[1], out, 11);
    EXPECT_EQ(out.events_group, 12);
}

TEST(CoreCommand, TheSlotsBufferIsFoundOnlyInAnArenaThatGaveIt) {
    CommandArena arena{2};
    L2MarketData buffer;
    arena.extras(1).l2_buffer = &buffer;
    EXPECT_EQ(arena[0].l2_buffer(), nullptr);
    EXPECT_EQ(arena[1].l2_buffer(), &buffer);

    const CoreCommand loose{};
    EXPECT_EQ(loose.l2_buffer(), nullptr) << "a command outside every arena has no buffer";
}

TEST(CommandArena, FindsTheArenaThatHoldsACommand) {
    CommandArena first{8};
    CommandArena second{8};
    EXPECT_EQ(CommandArena::find(first[3]), &first);
    EXPECT_EQ(CommandArena::find(second[7]), &second);
    const CoreCommand loose{};
    EXPECT_EQ(CommandArena::find(loose), nullptr);

    auto slots = std::make_unique<CoreCommand[]>(4);
    CommandArena over{slots.get(), 4};
    EXPECT_EQ(CommandArena::find(slots[0]), &over);
    EXPECT_TRUE(over.holds(slots[3]));
    EXPECT_FALSE(over.holds(first[0]));
}

TEST(CommandArena, ANewArenaWhereAnOldOneWasIsNotMistakenForIt) {
    auto slots = std::make_unique<CoreCommand[]>(4);
    std::int32_t cookie_seen = 0;
    {
        CommandArena old{slots.get(), 4};
        slots[1].set_user_cookie(7);
        cookie_seen = slots[1].user_cookie();
    }
    EXPECT_EQ(cookie_seen, 7);

    // Allocated first, so that the new arena's extras do not reuse the old ones' memory.
    auto squatter = std::make_unique<CommandExtras[]>(4);
    squatter[1].user_cookie = 99;
    CommandArena fresh{slots.get(), 4};
    fresh.extras(1).user_cookie = 5;
    slots[1].flags = CoreCommand::kHasCookie;
    EXPECT_EQ(slots[1].user_cookie(), 5) << "the new arena's extras, not where the old one's were";
}

TEST(CommandArena, IsFoundFromAnyThread) {
    CommandArena arena{16};
    arena[9].set_user_cookie(31);
    std::int32_t seen = 0;
    std::thread other{[&] { seen = arena[9].user_cookie(); }};
    other.join();
    EXPECT_EQ(seen, 31);
}

TEST(WithCoreCommand, StoresBackWhatTheCallChanged) {
    OrderCommand cmd = full_command();
    with_core_command(cmd, [](CoreCommand& core) {
        core.result_code = CommandResultCode::SUCCESS;
        core.matcher_event = 4;
        core.action = OrderAction::ASK;
        core.set_market_data(nullptr);
    });
    EXPECT_EQ(cmd.result_code, CommandResultCode::SUCCESS);
    EXPECT_EQ(cmd.matcher_event, 4U);
    EXPECT_EQ(cmd.action, OrderAction::ASK);
    EXPECT_EQ(cmd.market_data, nullptr);
    EXPECT_EQ(cmd.events_group, 5) << "the group is the command's own";
    EXPECT_EQ(cmd.user_cookie, 42);
}

TEST(WithCoreCommand, Nests) {
    OrderCommand outer = full_command();
    OrderCommand inner = full_command();
    inner.order_id = 8'002;
    with_core_command(outer, [&](CoreCommand& a) {
        with_core_command(inner, [&](CoreCommand& b) {
            EXPECT_NE(&a, &b);
            b.size = 1;
        });
        a.size = 2;
    });
    EXPECT_EQ(outer.size, 2);
    EXPECT_EQ(inner.size, 1);
}

TEST(WithCoreCommand, AReadOnlyCallChangesNothing) {
    const OrderCommand cmd = full_command();
    const std::int64_t price =
        with_core_command(cmd, [](const CoreCommand& core) { return core.price; });
    EXPECT_EQ(price, 15'400);
}

} // namespace
} // namespace oeme::core
