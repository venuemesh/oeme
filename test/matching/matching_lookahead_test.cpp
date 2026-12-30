// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/common/bytes.hpp"
#include "oeme/core/common/flat_map.hpp"
#include "oeme/core/matching/matching_engine_router.hpp"
#include "oeme/core/book/bucket_id_index.hpp"
#include "oeme/core/book/order_book.hpp"
#include "oeme/core/book/price_ladder.hpp"

#include "support/book_fixture.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <limits>
#include <random>
#include <unordered_set>
#include <vector>

namespace oeme::core {
namespace {

using testing::spot_symbol;

CoreSymbolSpecification symbol(std::int32_t id) {
    CoreSymbolSpecification spec = spot_symbol();
    spec.symbol_id = id;
    return spec;
}

OrderCommand command(OrderCommandType type,
                     std::int32_t symbol_id,
                     std::int64_t order_id = 1,
                     OrderAction action = OrderAction::BID) {
    OrderCommand cmd{};
    cmd.command = type;
    cmd.symbol = symbol_id;
    cmd.order_id = order_id;
    cmd.uid = 7;
    cmd.action = action;
    cmd.order_type = OrderType::GTC;
    cmd.price = 100;
    cmd.size = 1;
    cmd.result_code = CommandResultCode::VALID_FOR_MATCHING_ENGINE;
    return cmd;
}

TEST(BookIndex, AnAccountsCancelWalksNoBookWhenRiskFoundNothingOpen) {
    MatcherEventPool pool{4096};
    MatchingEngineRouter router{pool};
    router.add_symbol(symbol(5));
    router.add_symbol(symbol(6));
    OrderCommand place = command(OrderCommandType::PLACE_ORDER, 5, 11);
    router.process(place);
    ASSERT_EQ(router.book(5)->order_count(), 1U);

    // R1's word rides in `size`.
    OrderCommand none{};
    none.command = OrderCommandType::CANCEL_ACCOUNT_ORDERS;
    none.uid = 7;
    none.size = kNothingOpenSize;
    router.process(none);
    EXPECT_EQ(none.result_code, CommandResultCode::SUCCESS);
    EXPECT_EQ(none.matcher_event, kNoEvent);
    EXPECT_EQ(router.book(5)->order_count(), 1U) << "the books were walked all the same";

    OrderCommand answered{};
    answered.command = OrderCommandType::CANCEL_ACCOUNT_ORDERS;
    answered.uid = 7;
    answered.size = kNothingOpenSize;
    answered.result_code = CommandResultCode::SUCCESS;
    router.process(answered);
    EXPECT_EQ(answered.matcher_event, kNoEvent);
    EXPECT_EQ(router.book(5)->order_count(), 1U) << "a late shard walked its books";

    OrderCommand coded{};
    coded.command = OrderCommandType::CANCEL_ACCOUNT_ORDERS;
    coded.uid = 7;
    coded.result_code = kNothingOpen;
    router.process(coded);
    EXPECT_EQ(coded.result_code, CommandResultCode::SUCCESS);
    EXPECT_NE(coded.matcher_event, kNoEvent);
    EXPECT_EQ(router.book(5)->order_count(), 0U);
    pool.release_chain(coded.matcher_event);

    OrderCommand again = command(OrderCommandType::PLACE_ORDER, 5, 12);
    router.process(again);
    ASSERT_EQ(router.book(5)->order_count(), 1U);
    OrderCommand some{};
    some.command = OrderCommandType::CANCEL_ACCOUNT_ORDERS;
    some.uid = 7;
    router.process(some);
    EXPECT_EQ(some.result_code, CommandResultCode::SUCCESS);
    EXPECT_NE(some.matcher_event, kNoEvent);
    EXPECT_EQ(router.book(5)->order_count(), 0U);
}

TEST(BookIndex, FindsEveryBookItBuildsAndNoOther) {
    MatcherEventPool pool{4096};
    MatchingEngineRouter router{pool};
    std::vector<std::int32_t> ids;
    for (std::int32_t i = 0; i < 300; ++i) {
        ids.push_back(1'000 + i * 37);
        router.add_symbol(symbol(ids.back()));
    }

    std::unordered_set<const OrderBook*> distinct;
    for (const std::int32_t id : ids) {
        const OrderBook* book = router.book(id);
        ASSERT_NE(book, nullptr) << id;
        EXPECT_EQ(book->symbol_spec().symbol_id, id);
        distinct.insert(book);
    }
    EXPECT_EQ(distinct.size(), ids.size());
    EXPECT_EQ(router.book(1'001), nullptr);

    OrderCommand stray = command(OrderCommandType::CANCEL_ORDER, 1'001);
    router.process(stray);
    EXPECT_EQ(stray.result_code, CommandResultCode::MATCHING_INVALID_ORDER_BOOK_ID);
}

TEST(BookIndex, TheSymbolIdThatMarksAnEmptySlotStillHasABook) {
    constexpr std::int32_t kLowest = std::numeric_limits<std::int32_t>::min();
    MatcherEventPool pool{4096};
    MatchingEngineRouter router{pool};
    router.add_symbol(symbol(5));
    router.add_symbol(symbol(kLowest));

    const OrderBook* book = router.book(kLowest);
    ASSERT_NE(book, nullptr);
    EXPECT_EQ(book->symbol_spec().symbol_id, kLowest);
    EXPECT_NE(router.book(5), book);

    OrderCommand place = command(OrderCommandType::PLACE_ORDER, kLowest);
    router.process(place);
    EXPECT_EQ(place.result_code, CommandResultCode::SUCCESS);
}

TEST(BookIndex, ResetForgetsEveryBook) {
    MatcherEventPool pool{4096};
    MatchingEngineRouter router{pool};
    router.add_symbol(symbol(5));
    router.add_symbol(symbol(6));

    OrderCommand reset{};
    reset.command = OrderCommandType::RESET;
    router.process(reset);
    EXPECT_EQ(router.book(5), nullptr);
    EXPECT_EQ(router.book(6), nullptr);

    router.add_symbol(symbol(6));
    EXPECT_NE(router.book(6), nullptr);
    EXPECT_EQ(router.book(5), nullptr);
}

TEST(BookIndex, ARestoredRouterFindsTheBooksItRead) {
    MatcherEventPool pool{4096};
    MatchingEngineRouter router{pool};
    for (std::int32_t id = 10; id < 20; ++id) {
        router.add_symbol(symbol(id));
    }
    OrderCommand place = command(OrderCommandType::PLACE_ORDER, 14, 77);
    router.process(place);
    ASSERT_EQ(place.result_code, CommandResultCode::SUCCESS);

    BytesWriter out;
    router.write_snapshot(out);

    MatcherEventPool other_pool{4096};
    MatchingEngineRouter restored{other_pool};
    restored.add_symbol(symbol(99));
    BytesReader in{out.bytes()};
    ASSERT_TRUE(restored.read_snapshot(in));

    EXPECT_EQ(restored.book(99), nullptr);
    for (std::int32_t id = 10; id < 20; ++id) {
        ASSERT_NE(restored.book(id), nullptr) << id;
        EXPECT_EQ(restored.book(id)->symbol_spec().symbol_id, id);
    }
    OrderCommand cancel = command(OrderCommandType::CANCEL_ORDER, 14, 77);
    restored.process(cancel);
    EXPECT_EQ(cancel.result_code, CommandResultCode::SUCCESS);
}

std::size_t sized_for(std::size_t expected) {
    MatcherEventPool pool{16};
    return OrderBook{symbol(1), pool, expected}.index_capacity();
}

TEST(BookIndex, ABookIsSizedForTheOrdersItsSymbolIsExpectedToHold) {
    MatcherEventPool pool{4096};
    MatchingEngineConfig config;
    config.expected_resting_orders = {{11, 100}, {12, 20'000}};
    MatchingEngineRouter router{pool, config};
    for (std::int32_t id = 10; id <= 12; ++id) {
        router.add_symbol(symbol(id));
    }
    EXPECT_EQ(router.book(10)->index_capacity(), sized_for(OrderBook::kExpectedRestingOrders));
    EXPECT_EQ(router.book(11)->index_capacity(), sized_for(100));
    EXPECT_EQ(router.book(12)->index_capacity(), sized_for(20'000));
    EXPECT_GE(sized_for(100), 100U);
    EXPECT_LT(sized_for(100), sized_for(OrderBook::kExpectedRestingOrders));
    EXPECT_LT(sized_for(OrderBook::kExpectedRestingOrders), sized_for(20'000));
    EXPECT_GE(sized_for(20'000), 20'000U);
}

TEST(BookIndex, ARestoredBookIsSizedAsAnAddedOneWouldBe) {
    MatcherEventPool pool{4096};
    MatchingEngineRouter router{pool};
    router.add_symbol(symbol(14));
    OrderCommand place = command(OrderCommandType::PLACE_ORDER, 14, 77);
    router.process(place);
    ASSERT_EQ(place.result_code, CommandResultCode::SUCCESS);
    BytesWriter out;
    router.write_snapshot(out);

    MatcherEventPool other_pool{4096};
    MatchingEngineConfig config;
    config.expected_resting_orders = {{14, 100}};
    MatchingEngineRouter restored{other_pool, config};
    BytesReader in{out.bytes()};
    ASSERT_TRUE(restored.read_snapshot(in));
    ASSERT_NE(restored.book(14), nullptr);
    EXPECT_EQ(restored.book(14)->index_capacity(), sized_for(100));
    OrderCommand cancel = command(OrderCommandType::CANCEL_ORDER, 14, 77);
    restored.process(cancel);
    EXPECT_EQ(cancel.result_code, CommandResultCode::SUCCESS);
}

TEST(BookIndex, EveryBookTheRouterMakesTakesItsOrderIdKey) {
    MatcherEventPool pool{4096};
    MatchingEngineRouter unkeyed{pool};
    unkeyed.add_symbol(symbol(14));
    ASSERT_EQ(unkeyed.book(14)->id_hash_multiplier(),
              BucketIdIndex::multiplier_for(unkeyed.order_id_hash_key()));
    BytesWriter out;
    unkeyed.write_snapshot(out);

    MatcherEventPool other_pool{4096};
    MatchingEngineConfig config;
    config.order_id_hash_key = 77;
    MatchingEngineRouter keyed{other_pool, config};
    BytesReader in{out.bytes()};
    ASSERT_TRUE(keyed.read_snapshot(in));
    keyed.add_symbol(symbol(15));
    ASSERT_NE(BucketIdIndex::multiplier_for(77), unkeyed.book(14)->id_hash_multiplier());
    EXPECT_EQ(keyed.order_id_hash_key(), 77U);
    EXPECT_EQ(keyed.book(14)->id_hash_multiplier(), BucketIdIndex::multiplier_for(77)) << "read";
    EXPECT_EQ(keyed.book(15)->id_hash_multiplier(), BucketIdIndex::multiplier_for(77)) << "added";
}

TEST(BookIndex, ARouterGivenNoKeyDrawsOneOfItsOwn) {
    MatcherEventPool pool{4096};
    MatchingEngineRouter first{pool};
    MatchingEngineRouter second{pool};
    EXPECT_NE(first.order_id_hash_key(), 0U);
    EXPECT_NE(second.order_id_hash_key(), 0U);
    EXPECT_NE(first.order_id_hash_key(), second.order_id_hash_key());
    first.add_symbol(symbol(14));
    ASSERT_NE(first.book(14), nullptr);
    EXPECT_NE(first.book(14)->id_hash_multiplier(), BucketIdIndex::multiplier_for(0))
        << "a book of a router given no key hashes by the multiplier in the source";
}

TEST(BookIndex, ABookHoldsMoreOrdersThanItWasSizedFor) {
    MatcherEventPool pool{4096};
    MatchingEngineConfig config;
    config.expected_resting_orders = {{3, 8}};
    MatchingEngineRouter router{pool, config};
    router.add_symbol(symbol(3));
    ASSERT_EQ(router.book(3)->index_capacity(), sized_for(8));
    ASSERT_LT(sized_for(8), 300U);
    for (std::int64_t id = 1; id <= 300; ++id) {
        OrderCommand place = command(OrderCommandType::PLACE_ORDER, 3, id);
        place.price = 100 + id;
        place.action = OrderAction::ASK;
        router.process(place);
        ASSERT_EQ(place.result_code, CommandResultCode::SUCCESS) << id;
        pool.release_chain(place.matcher_event);
    }
    EXPECT_EQ(router.book(3)->order_count(), 300U);
    EXPECT_GT(router.book(3)->index_capacity(), 300U);
    for (std::int64_t id = 300; id >= 1; --id) {
        OrderCommand cancel = command(OrderCommandType::CANCEL_ORDER, 3, id);
        router.process(cancel);
        ASSERT_EQ(cancel.result_code, CommandResultCode::SUCCESS) << id;
        pool.release_chain(cancel.matcher_event);
    }
    EXPECT_EQ(router.book(3)->order_count(), 0U);
}

TEST(BookIndex, AMovedBookLeavesOneShardAndTradesFromTheOther) {
    MatcherEventPool pool0{4096, 0};
    MatcherEventPool pool1{4096, 1};
    BookHandover handover{2};
    MatchingEngineRouter shard0{pool0, MatchingEngineConfig{}, ShardSpec::of(0, 2)};
    MatchingEngineRouter shard1{pool1, MatchingEngineConfig{}, ShardSpec::of(1, 2)};
    shard0.set_handover(&handover);
    shard1.set_handover(&handover);
    shard0.add_symbol(symbol(4));
    shard1.add_symbol(symbol(4));
    ASSERT_NE(shard0.book(4), nullptr);
    ASSERT_EQ(shard1.book(4), nullptr);

    OrderCommand rest = command(OrderCommandType::PLACE_ORDER, 4, 77, OrderAction::ASK);
    shard0.process(1, rest);
    ASSERT_EQ(rest.result_code, CommandResultCode::SUCCESS);

    OrderCommand move{};
    move.command = OrderCommandType::MOVE_SYMBOL;
    move.symbol = 4;
    move.size = 1;
    shard0.process(2, move);
    EXPECT_EQ(move.result_code, CommandResultCode::NEW) << "the old owner does not answer";
    shard1.process(2, move);
    EXPECT_EQ(move.result_code, CommandResultCode::SUCCESS);

    EXPECT_EQ(shard0.book(4), nullptr);
    ASSERT_NE(shard1.book(4), nullptr);
    EXPECT_EQ(shard1.book(4)->order_count(), 1U);
    EXPECT_FALSE(shard0.owns_symbol(4));
    EXPECT_TRUE(shard1.owns_symbol(4));

    OrderCommand take = command(OrderCommandType::PLACE_ORDER, 4, 78, OrderAction::BID);
    shard0.process(3, take);
    EXPECT_EQ(take.result_code, CommandResultCode::VALID_FOR_MATCHING_ENGINE)
        << "no longer the old shard's";
    shard1.process(3, take);
    ASSERT_EQ(take.result_code, CommandResultCode::SUCCESS);
    ASSERT_NE(take.matcher_event, kNoEvent);
    EXPECT_EQ(MatcherEventPool::pool_of(take.matcher_event), 1U);
    EXPECT_EQ(shard1.book(4)->order_count(), 0U);
}

TEST(BookIndex, AMoveToTheShardThatHasTheBookOnlyAnswers) {
    MatcherEventPool pool0{4096, 0};
    BookHandover handover{2};
    MatchingEngineRouter shard0{pool0, MatchingEngineConfig{}, ShardSpec::of(0, 2)};
    shard0.set_handover(&handover);
    shard0.add_symbol(symbol(4));
    OrderCommand move{};
    move.command = OrderCommandType::MOVE_SYMBOL;
    move.symbol = 4;
    move.size = 0;
    shard0.process(1, move);
    EXPECT_EQ(move.result_code, CommandResultCode::SUCCESS);
    EXPECT_NE(shard0.book(4), nullptr);
    EXPECT_EQ(shard0.symbol_shards().moved_count(), 0U);

    MatcherEventPool pool1{4096, 1};
    MatchingEngineRouter shard1{pool1, MatchingEngineConfig{}, ShardSpec::of(1, 2)};
    shard1.set_handover(&handover);
    move.size = 1;
    shard0.process(2, move);
    shard1.process(2, move);
    EXPECT_EQ(shard0.symbol_shards().moved_count(), 1U);
    move.size = 0;
    shard1.process(3, move);
    shard0.process(3, move);
    EXPECT_EQ(shard0.symbol_shards().moved_count(), 0U);
    EXPECT_EQ(shard1.symbol_shards().moved_count(), 0U);
    EXPECT_NE(shard0.book(4), nullptr);
}

TEST(BookIndex, ARestoredShardFindsItsBooksWhereTheSnapshotSaysTheyAre) {
    MatcherEventPool pool0{4096, 0};
    MatcherEventPool pool1{4096, 1};
    BookHandover handover{2};
    MatchingEngineRouter shard0{pool0, MatchingEngineConfig{}, ShardSpec::of(0, 2)};
    MatchingEngineRouter shard1{pool1, MatchingEngineConfig{}, ShardSpec::of(1, 2)};
    shard0.set_handover(&handover);
    shard1.set_handover(&handover);
    shard0.add_symbol(symbol(4));
    OrderCommand move{};
    move.command = OrderCommandType::MOVE_SYMBOL;
    move.symbol = 4;
    move.size = 1;
    shard0.process(1, move);
    shard1.process(1, move);

    BytesWriter out0;
    BytesWriter out1;
    shard0.write_snapshot(out0);
    shard1.write_snapshot(out1);

    MatcherEventPool again0{4096, 0};
    MatcherEventPool again1{4096, 1};
    MatchingEngineRouter restored0{again0, MatchingEngineConfig{}, ShardSpec::of(0, 2)};
    MatchingEngineRouter restored1{again1, MatchingEngineConfig{}, ShardSpec::of(1, 2)};
    BytesReader in0{out0.bytes()};
    BytesReader in1{out1.bytes()};
    ASSERT_TRUE(restored0.read_snapshot(in0));
    ASSERT_TRUE(restored1.read_snapshot(in1));
    EXPECT_EQ(restored0.book(4), nullptr);
    EXPECT_NE(restored1.book(4), nullptr);
    EXPECT_EQ(restored0.symbol_shards().owner(4), 1);
    EXPECT_EQ(restored1.symbol_shards().owner(4), 1);
}

TEST(MatchingLookAhead, TheRouterAsksOnlyForCommandsABookHandles) {
    MatcherEventPool pool{4096};
    MatchingEngineRouter router{pool};
    router.add_symbol(symbol(5));

    using T = OrderCommandType;
    for (const T type : {T::PLACE_ORDER, T::CANCEL_ORDER, T::MOVE_ORDER, T::REDUCE_ORDER}) {
        EXPECT_TRUE(router.prefetch_far(command(type, 5))) << static_cast<int>(to_code(type));
        EXPECT_TRUE(router.prefetch_near(command(type, 5))) << static_cast<int>(to_code(type));
        EXPECT_TRUE(router.prefetch_close(command(type, 5))) << static_cast<int>(to_code(type));
        EXPECT_TRUE(router.prefetch_closest(command(type, 5))) << static_cast<int>(to_code(type));
    }
    for (const T type : {T::ORDER_BOOK_REQUEST, T::CANCEL_ALL_ORDERS, T::TIME_TICK, T::NOP,
                         T::ADD_USER, T::BALANCE_ADJUSTMENT}) {
        EXPECT_FALSE(router.prefetch_far(command(type, 5))) << static_cast<int>(to_code(type));
        EXPECT_FALSE(router.prefetch_near(command(type, 5))) << static_cast<int>(to_code(type));
        EXPECT_FALSE(router.prefetch_close(command(type, 5))) << static_cast<int>(to_code(type));
        EXPECT_FALSE(router.prefetch_closest(command(type, 5))) << static_cast<int>(to_code(type));
    }

    EXPECT_FALSE(router.prefetch_far(command(T::PLACE_ORDER, 6)));
    EXPECT_FALSE(router.prefetch_near(command(T::PLACE_ORDER, 6)));
    EXPECT_FALSE(router.prefetch_close(command(T::PLACE_ORDER, 6)));
    EXPECT_FALSE(router.prefetch_closest(command(T::PLACE_ORDER, 6)));
    MatchingEngineRouter odd{pool, MatchingEngineConfig{}, ShardSpec::of(1, 2)};
    odd.add_symbol(symbol(4));
    odd.add_symbol(symbol(5));
    EXPECT_FALSE(odd.prefetch_far(command(T::PLACE_ORDER, 4)));
    EXPECT_FALSE(odd.prefetch_near(command(T::PLACE_ORDER, 4)));
    EXPECT_FALSE(odd.prefetch_close(command(T::PLACE_ORDER, 4)));
    EXPECT_FALSE(odd.prefetch_closest(command(T::PLACE_ORDER, 4)));
    EXPECT_TRUE(odd.prefetch_far(command(T::PLACE_ORDER, 5)));
    EXPECT_TRUE(odd.prefetch_close(command(T::PLACE_ORDER, 5)));
    EXPECT_TRUE(odd.prefetch_closest(command(T::PLACE_ORDER, 5)));
}

TEST(MatchingLookAhead, OnlyTheOwnerActsOnACommandRoutedBySymbol) {
    MatcherEventPool pool{4096};
    MatchingEngineRouter other{pool, MatchingEngineConfig{}, ShardSpec::of(1, 2)};
    other.add_symbol(symbol(5));

    int routed = 0;
    for (const auto& entry : EnumTraits<OrderCommandType>::entries) {
        if (!MatchingEngineRouter::routes_by_symbol(entry.value)) {
            continue;
        }
        ++routed;
        OrderCommand cmd = command(entry.value, 4);
        other.process(9, cmd);
        EXPECT_EQ(cmd.result_code, CommandResultCode::VALID_FOR_MATCHING_ENGINE) << entry.name;
        EXPECT_EQ(cmd.matcher_event, kNoEvent) << entry.name;
        EXPECT_EQ(cmd.market_data, nullptr) << entry.name;
    }
    EXPECT_EQ(routed, 17) << "place, cancel, move, reduce, increase, replace, cancel all, "
                             "cancel a symbol, liquidate, deleverage, settle, time tick, status, "
                             "book request, mark, uncross and volatility halt";
}

TEST(MatchingLookAhead, APlacementAsksForTheIndexAndItsPricesSlot) {
    MatcherEventPool pool{4096};
    OrderBook book{symbol(5), pool};
    using T = OrderCommandType;

    EXPECT_EQ(book.prefetch_for(command(T::PLACE_ORDER, 5, 1, OrderAction::BID)), 1);
    EXPECT_EQ(book.prefetch_for(command(T::CANCEL_ORDER, 5)), 1);
    EXPECT_EQ(book.prefetch_for(command(T::MOVE_ORDER, 5)), 1);
    EXPECT_EQ(book.prefetch_for(command(T::REDUCE_ORDER, 5)), 1);
    EXPECT_EQ(book.prefetch_for(command(T::ORDER_BOOK_REQUEST, 5)), 1);
    EXPECT_EQ(book.prefetch_for(command(T::NOP, 5)), 1);

    OrderCommand ask = command(T::PLACE_ORDER, 5, 10, OrderAction::ASK);
    ask.price = 105;
    ASSERT_EQ(book.process(ask), CommandResultCode::SUCCESS);
    EXPECT_EQ(book.prefetch_for(command(T::PLACE_ORDER, 5, 11, OrderAction::ASK)), 2)
        << "index and slot";
    EXPECT_EQ(book.prefetch_for(command(T::PLACE_ORDER, 5, 11, OrderAction::BID)), 1)
        << "index alone";
    EXPECT_EQ(book.prefetch_for(command(T::CANCEL_ORDER, 5, 10)), 1);
    OrderCommand move = command(T::MOVE_ORDER, 5, 10, OrderAction::ASK);
    move.price = 107;
    EXPECT_EQ(book.prefetch_for(move), 2) << "a move: the index and its new price's slot";
    move.price = 105 + PriceLadder::kSlots;
    EXPECT_EQ(book.prefetch_for(move), 1) << "a price past the window: the empty slot";

    MatcherEventPool other_pool{4096};
    OrderBook bids{symbol(6), other_pool};
    OrderCommand bid = command(T::PLACE_ORDER, 6, 20, OrderAction::BID);
    bid.price = 95;
    ASSERT_EQ(bids.process(bid), CommandResultCode::SUCCESS);
    EXPECT_EQ(bids.prefetch_for(command(T::PLACE_ORDER, 6, 21, OrderAction::BID)), 2)
        << "index and slot";
    EXPECT_EQ(bids.prefetch_for(command(T::PLACE_ORDER, 6, 21, OrderAction::ASK)), 1)
        << "index alone";
}

TEST(MatchingLookAhead, APlacementWithAnActionOutsideTheTwoSidesReadsOneOfThem) {
    MatcherEventPool pool{4096};
    OrderBook book{symbol(5), pool};
    using T = OrderCommandType;
    OrderCommand ask = command(T::PLACE_ORDER, 5, 10, OrderAction::ASK);
    ask.price = 105;
    ASSERT_EQ(book.process(ask), CommandResultCode::SUCCESS);

    for (const std::uint8_t raw :
         {std::uint8_t{2}, std::uint8_t{3}, std::uint8_t{0xFE}, std::uint8_t{0xFF}}) {
        OrderCommand odd = command(T::PLACE_ORDER, 5, 11, static_cast<OrderAction>(raw));
        odd.price = 105;
        OrderCommand same = command(T::PLACE_ORDER, 5, 11, static_cast<OrderAction>(raw & 1U));
        same.price = 105;
        EXPECT_EQ(book.prefetch_order(odd), book.prefetch_order(same)) << int{raw};
        EXPECT_EQ(book.prefetch_links(odd), book.prefetch_links(same)) << int{raw};
    }
}

TEST(MatchingLookAhead, ACommandThatNamesAnOrderAsksForItAndThenForItsNeighbours) {
    MatcherEventPool pool{4096};
    OrderBook book{symbol(5), pool};
    using T = OrderCommandType;
    for (std::int64_t id = 10; id <= 12; ++id) {
        OrderCommand ask = command(T::PLACE_ORDER, 5, id, OrderAction::ASK);
        ask.price = 105;
        ASSERT_EQ(book.process(ask), CommandResultCode::SUCCESS);
    }

    for (const T type : {T::CANCEL_ORDER, T::MOVE_ORDER, T::REDUCE_ORDER}) {
        EXPECT_EQ(book.prefetch_order(command(type, 5, 11)), 1) << static_cast<int>(to_code(type));
        EXPECT_EQ(book.prefetch_order(command(type, 5, 99)), 0) << "no such order";
        EXPECT_EQ(book.prefetch_links(command(type, 5, 11)), 3) << static_cast<int>(to_code(type));
        EXPECT_EQ(book.prefetch_links(command(type, 5, 99)), 0) << "no such order";
    }
    EXPECT_EQ(book.prefetch_links(command(T::CANCEL_ORDER, 5, 10)), 2) << "the oldest: no next";
    EXPECT_EQ(book.prefetch_links(command(T::CANCEL_ORDER, 5, 12)), 2) << "the newest: no prev";

    for (const T type : {T::ORDER_BOOK_REQUEST, T::CANCEL_ALL_ORDERS, T::NOP}) {
        EXPECT_EQ(book.prefetch_order(command(type, 5, 11)), 0) << static_cast<int>(to_code(type));
        EXPECT_EQ(book.prefetch_links(command(type, 5, 11)), 0) << static_cast<int>(to_code(type));
    }
}

TEST(MatchingLookAhead, APlacementAsksForTheRecordItWillTakeAndTheLevelItWillJoin) {
    MatcherEventPool pool{4096};
    OrderBook book{symbol(5), pool};
    using T = OrderCommandType;
    const auto place = [](std::int64_t id, OrderAction action, std::int64_t price) {
        OrderCommand cmd = command(T::PLACE_ORDER, 5, id, action);
        cmd.price = price;
        return cmd;
    };

    EXPECT_EQ(book.prefetch_order(place(1, OrderAction::ASK, 105)), 0);
    EXPECT_EQ(book.prefetch_links(place(1, OrderAction::ASK, 105)), 0);

    OrderCommand rest = place(10, OrderAction::ASK, 105);
    ASSERT_EQ(book.process(rest), CommandResultCode::SUCCESS);
    EXPECT_EQ(book.prefetch_order(place(1, OrderAction::ASK, 105)), 1) << "the level at 105";
    EXPECT_EQ(book.prefetch_order(place(1, OrderAction::ASK, 106)), 0) << "no level at 106";
    EXPECT_EQ(book.prefetch_order(place(1, OrderAction::BID, 100)), 0);
    EXPECT_EQ(book.prefetch_links(place(1, OrderAction::ASK, 105)), 1)
        << "the order resting at 105";
    EXPECT_EQ(book.prefetch_links(place(1, OrderAction::ASK, 106)), 0) << "no level at 106";
    EXPECT_EQ(book.prefetch_links(place(1, OrderAction::BID, 105)), 0) << "the other side";

    OrderCommand cancel = command(T::CANCEL_ORDER, 5, 10, OrderAction::ASK);
    ASSERT_EQ(book.process(cancel), CommandResultCode::SUCCESS);
    EXPECT_EQ(book.prefetch_order(place(1, OrderAction::ASK, 105)), 1)
        << "the record; the level went";
    EXPECT_EQ(book.prefetch_order(place(1, OrderAction::BID, 100)), 1) << "the record alone";
    EXPECT_EQ(book.prefetch_links(place(1, OrderAction::ASK, 105)), 0) << "the level went with it";

    OrderCommand first = place(11, OrderAction::ASK, 107);
    OrderCommand second = place(12, OrderAction::ASK, 107);
    ASSERT_EQ(book.process(first), CommandResultCode::SUCCESS);
    ASSERT_EQ(book.process(second), CommandResultCode::SUCCESS);
    OrderCommand gone = command(T::CANCEL_ORDER, 5, 11, OrderAction::ASK);
    ASSERT_EQ(book.process(gone), CommandResultCode::SUCCESS);
    EXPECT_EQ(book.prefetch_order(place(1, OrderAction::ASK, 107)), 2)
        << "the freed record and the level";
    EXPECT_EQ(book.prefetch_links(place(1, OrderAction::ASK, 107)), 1)
        << "order 12, now alone there";
}

TEST(MatchingLookAhead, TheIndexIsAskedForTheSlotAProbeStartsAt) {
    FlatMap<std::int64_t, std::int64_t> map;
    EXPECT_EQ(map.prefetch(5), nullptr);

    std::mt19937_64 random{48};
    std::vector<std::int64_t> keys;
    while (keys.size() < 3'000) {
        const auto key = static_cast<std::int64_t>(random() >> 1);
        if (!map.contains(key)) {
            map.insert_or_assign(key, key + 1);
            keys.push_back(key);
        }
    }

    std::size_t at_start = 0;
    std::size_t further = 0;
    for (const std::int64_t key : keys) {
        const std::int64_t* slot = map.prefetch(key);
        ASSERT_NE(slot, nullptr);
        if (*slot == key) {
            ++at_start;
        } else {
            ++further;
            ASSERT_NE(map.find(key), nullptr);
        }
    }
    EXPECT_GT(at_start, further);
    EXPECT_GT(further, 0U);
}

} // namespace
} // namespace oeme::core
