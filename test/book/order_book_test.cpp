// SPDX-License-Identifier: Apache-2.0

#include "support/book_fixture.hpp"

#include <algorithm>
#include <cstdint>
#include <optional>
#include <vector>

namespace oeme::core {
namespace {

using testing::kSymbolId;
using testing::Level;
using testing::BookFixture;

#ifndef OEME_BOOK_UNDER_TEST
#define OEME_BOOK_UNDER_TEST OrderBookNaive
#endif

class Book : public BookFixture<OEME_BOOK_UNDER_TEST> {};

TEST_F(Book, CanonicalFixtureProducesTheExpectedL2) {
    build_canonical_fixture();

    EXPECT_EQ(asks(), (std::vector<Level>{
                          {81'599, 75, 2},
                          {81'600, 100, 1},
                          {200'954, 10, 1},
                          {201'000, 60, 2},
                      }));

    EXPECT_EQ(bids(), (std::vector<Level>{
                          {81'593, 40, 1},
                          {81'590, 21, 2},
                          {81'200, 20, 1},
                          {10'000, 13, 2},
                          {9'136, 2, 1},
                      }));
}

TEST_F(Book, CanonicalFixtureLeavesNoTraceOfTheCancelledOrder) {
    build_canonical_fixture();
    EXPECT_FALSE(order(0).has_value());
    EXPECT_EQ(book.order_count(), 13U);
}

TEST_F(Book, L2DepthTruncatesWithoutChangingTheBook) {
    build_canonical_fixture();

    EXPECT_EQ(asks(2), (std::vector<Level>{{81'599, 75, 2}, {81'600, 100, 1}}));
    EXPECT_EQ(bids(1), (std::vector<Level>{{81'593, 40, 1}}));

    EXPECT_EQ(asks(-1).size(), 4U);
    EXPECT_EQ(bids(-1).size(), 5U);
}

TEST_F(Book, StateHashIsStableAndSensitive) {
    build_canonical_fixture();
    const StateHash before = book.state_hash();

    OrderBookNaive rebuilt{spec, pool};
    EXPECT_NE(rebuilt.state_hash(), before) << "an empty book is not the fixture";

    ASSERT_EQ(place(14, 412, OrderAction::BID, 9'000, 1, OrderType::GTC, 12'000),
              CommandResultCode::SUCCESS);
    EXPECT_NE(book.state_hash(), before);

    ASSERT_EQ(cancel(14, 412), CommandResultCode::SUCCESS);
    EXPECT_EQ(book.state_hash(), before) << "undoing the change must restore the hash";
}

TEST_F(Book, PlaceIntoAnExistingLevel) {
    build_canonical_fixture();
    ASSERT_EQ(place(20, 412, OrderAction::ASK, 81'600, 5), CommandResultCode::SUCCESS);

    EXPECT_EQ(asks()[1], (Level{81'600, 105, 2}));
    EXPECT_TRUE(events.empty()) << "a resting placement trades nothing";
}

TEST_F(Book, PlaceIntoANewLevelInTheMiddle) {
    build_canonical_fixture();
    ASSERT_EQ(place(20, 412, OrderAction::ASK, 100'000, 5), CommandResultCode::SUCCESS);

    EXPECT_EQ(asks()[2], (Level{100'000, 5, 1}));
    EXPECT_EQ(asks().size(), 5U);
}

TEST_F(Book, PlaceAtANewBestPrice) {
    build_canonical_fixture();
    ASSERT_EQ(place(20, 412, OrderAction::ASK, 81'598, 5), CommandResultCode::SUCCESS);

    EXPECT_EQ(asks()[0], (Level{81'598, 5, 1}));
}

TEST_F(Book, MarketableGtcFullyMatchesAgainstOneLevel) {
    build_canonical_fixture();
    ASSERT_EQ(place(20, 500, OrderAction::BID, 81'599, 30, OrderType::GTC, 82'000),
              CommandResultCode::SUCCESS);

    EXPECT_EQ(asks()[0], (Level{81'599, 45, 2}));
    EXPECT_FALSE(order(20).has_value()) << "the taker rested nothing";

    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::TRADE);
    EXPECT_EQ(events[0].matched_order_id, 2);
    EXPECT_EQ(events[0].size, 30);
    EXPECT_EQ(events[0].price, 81'599);
    EXPECT_FALSE(events[0].matched_order_completed) << "20 of order 2 survives";
    EXPECT_TRUE(events[0].active_order_completed);
}

TEST_F(Book, MarketableGtcMatchesAcrossTwoLevels) {
    build_canonical_fixture();
    ASSERT_EQ(place(20, 500, OrderAction::BID, 81'600, 80, OrderType::GTC, 82'000),
              CommandResultCode::SUCCESS);

    EXPECT_EQ(asks()[0], (Level{81'600, 95, 1}));
    ASSERT_EQ(events.size(), 3U);
    EXPECT_EQ(events[0].price, 81'599);
    EXPECT_EQ(events[1].price, 81'599);
    EXPECT_EQ(events[2].price, 81'600) << "trades happen at the maker's price";
    EXPECT_TRUE(events[2].active_order_completed);
}

TEST_F(Book, MarketableGtcPlacesTheRemainder) {
    build_canonical_fixture();
    ASSERT_EQ(place(20, 500, OrderAction::BID, 81'599, 100, OrderType::GTC, 82'000),
              CommandResultCode::SUCCESS);

    ASSERT_TRUE(order(20).has_value());
    EXPECT_EQ(order(20)->filled, 75);
    EXPECT_EQ(order(20)->remaining(), 25);
    EXPECT_EQ(bids()[0], (Level{81'599, 25, 1})) << "the remainder becomes the best bid";
}

TEST_F(Book, MarketableGtcConsumesAllLiquidityAndRests) {
    build_canonical_fixture();
    ASSERT_EQ(place(20, 500, OrderAction::BID, 300'000, 1'000, OrderType::GTC, 300'000),
              CommandResultCode::SUCCESS);

    EXPECT_TRUE(asks().empty()) << "the whole ask side is gone";
    ASSERT_TRUE(order(20).has_value());
    EXPECT_EQ(order(20)->filled, 75 + 100 + 10 + 60);
}

TEST_F(Book, IocFillsAtTheBestPriceAndRestsNothing) {
    build_canonical_fixture();
    ASSERT_EQ(place(20, 500, OrderAction::BID, 81'599, 75, OrderType::IOC, 82'000),
              CommandResultCode::SUCCESS);

    EXPECT_FALSE(order(20).has_value());
    EXPECT_EQ(asks()[0], (Level{81'600, 100, 1}));
    EXPECT_EQ(events.size(), 2U) << "no rejection: the whole size traded";
}

TEST_F(Book, IocRejectsTheRemainderWithTheRightFields) {
    build_canonical_fixture();
    ASSERT_EQ(place(20, 500, OrderAction::BID, 81'599, 100, OrderType::IOC, 82'000),
              CommandResultCode::SUCCESS);

    ASSERT_FALSE(events.empty());
    const MatcherTradeEvent& reject = events.front();
    EXPECT_EQ(reject.event_type, MatcherEventType::REJECT) << "a rejection is prepended";
    EXPECT_EQ(reject.size, 25) << "the unmatched remainder";
    EXPECT_EQ(reject.price, 81'599) << "the taker's price, not a maker's";
    EXPECT_EQ(reject.bidder_hold_price, 82'000) << "the taker's reserve price";
    EXPECT_TRUE(reject.active_order_completed);
    EXPECT_EQ(reject.reason, RejectReason::UNFILLED);

    EXPECT_FALSE(order(20).has_value());
}

TEST_F(Book, IocThatFindsNothingIsRejectedWhole) {
    build_canonical_fixture();
    ASSERT_EQ(place(20, 500, OrderAction::BID, 81'000, 10, OrderType::IOC, 82'000),
              CommandResultCode::SUCCESS);

    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::REJECT);
    EXPECT_EQ(events[0].size, 10);
    EXPECT_EQ(events[0].reason, RejectReason::UNFILLED);
}

TEST_F(Book, DuplicateIdKeepsTheTradesAndRejectsTheRemainder) {
    build_canonical_fixture();
    ASSERT_EQ(place(4, 412, OrderAction::BID, 81'599, 100, OrderType::GTC, 82'000),
              CommandResultCode::SUCCESS);

    EXPECT_EQ(asks()[0].price, 81'600) << "the 81,599 level was consumed";

    ASSERT_FALSE(events.empty());
    EXPECT_EQ(events.front().event_type, MatcherEventType::REJECT);
    EXPECT_EQ(events.front().size, 25);
    EXPECT_EQ(events.front().reason, RejectReason::DUPLICATE_ORDER_ID);

    ASSERT_TRUE(order(4).has_value());
    EXPECT_EQ(order(4)->price, 81'593);
    EXPECT_EQ(order(4)->size, 40);
    EXPECT_EQ(order(4)->filled, 0);
}

std::size_t count_of(const std::vector<MatcherTradeEvent>& events, MatcherEventType type) {
    return static_cast<std::size_t>(std::ranges::count_if(
        events, [type](const MatcherTradeEvent& e) { return e.event_type == type; }));
}

TEST_F(Book, AnIocBudgetBidBuysBestFirstUntilTheNextLotWouldPassItsBudget) {
    build_canonical_fixture();
    // 75 at 81,599 cost 6,119,925; ten more at 81,600 bring it to 6,935,925.
    ASSERT_EQ(place(30, 500, OrderAction::BID, 6'935'925, 100, OrderType::IOC_BUDGET, 6'935'925),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(count_of(events, MatcherEventType::TRADE), 3U);
    ASSERT_EQ(count_of(events, MatcherEventType::REJECT), 1U);
    std::int64_t bought = 0;
    std::int64_t spent = 0;
    for (const MatcherTradeEvent& e : events) {
        if (e.event_type == MatcherEventType::TRADE) {
            bought += e.size;
            spent += e.size * e.price;
        } else {
            EXPECT_EQ(e.size, 15) << "the rest of the size";
            EXPECT_EQ(e.reason, RejectReason::UNFILLED);
        }
    }
    EXPECT_EQ(bought, 85);
    EXPECT_EQ(spent, 6'935'925);
    EXPECT_EQ(asks()[0], (Level{81'600, 90, 1}));
    EXPECT_FALSE(order(30).has_value()) << "nothing of it rests";
}

TEST_F(Book, AnIocBudgetOneShortOfALotStopsBeforeIt) {
    build_canonical_fixture();
    ASSERT_EQ(place(30, 500, OrderAction::BID, 6'935'924, 100, OrderType::IOC_BUDGET, 6'935'924),
              CommandResultCode::SUCCESS);
    std::int64_t bought = 0;
    for (const MatcherTradeEvent& e : events) {
        bought += e.event_type == MatcherEventType::TRADE ? e.size : 0;
    }
    EXPECT_EQ(bought, 84);
    EXPECT_EQ(asks()[0], (Level{81'600, 91, 1}));
}

TEST_F(Book, AnIocBudgetAskSellsBestFirstWithinItsBudget) {
    build_canonical_fixture();
    // 40 at 81,593 bring 3,263,720; five more at 81,590 bring it to 3,671,670.
    ASSERT_EQ(place(30, 500, OrderAction::ASK, 3'671'670, 50, OrderType::IOC_BUDGET),
              CommandResultCode::SUCCESS);
    std::int64_t sold = 0;
    std::int64_t rejected = 0;
    for (const MatcherTradeEvent& e : events) {
        sold += e.event_type == MatcherEventType::TRADE ? e.size : 0;
        rejected += e.event_type == MatcherEventType::REJECT ? e.size : 0;
    }
    EXPECT_EQ(sold, 45);
    EXPECT_EQ(rejected, 5);
    EXPECT_EQ(bids()[0], (Level{81'590, 16, 2}));
}

TEST_F(Book, AnIocBudgetSellerStopsWhereALotNoLongerCoversItsFee) {
    // A taker fee of 50 a lot at a quote scale of 1: a lot below 50 does not cover it.
    CoreSymbolSpecification fee_spec = testing::spot_symbol();
    fee_spec.quote_scale_k = 1;
    fee_spec.taker_fee = 50;
    fee_spec.maker_fee = 10;
    ASSERT_EQ(fee_spec.fee_floor(), 50);
    OEME_BOOK_UNDER_TEST floored{fee_spec, pool};
    const auto run_on = [&](OrderCommand cmd) {
        floored.process(cmd);
        events.clear();
        for (EventRef ref = cmd.matcher_event; ref != kNoEvent; ref = pool[ref].next) {
            events.push_back(pool[ref]);
        }
        EXPECT_TRUE(floored.validate_internal_state());
    };
    run_on(place_command(1, 600, OrderAction::BID, 50, 1));
    run_on(place_command(2, 600, OrderAction::BID, 49, 5));
    run_on(place_command(3, 500, OrderAction::ASK, 1'000, 10, OrderType::IOC_BUDGET));
    std::int64_t sold = 0;
    std::int64_t rejected = 0;
    for (const MatcherTradeEvent& e : events) {
        sold += e.event_type == MatcherEventType::TRADE ? e.size : 0;
        rejected += e.event_type == MatcherEventType::REJECT ? e.size : 0;
    }
    EXPECT_EQ(sold, 1) << "the lot at 50 covers its fee; those at 49 do not";
    EXPECT_EQ(rejected, 9);
    ASSERT_TRUE(floored.find_order(2).has_value());
}

TEST_F(Book, AnIocBudgetThatBuysNothingIsRejectedWhole) {
    build_canonical_fixture();
    ASSERT_EQ(place(30, 500, OrderAction::BID, 81'598, 10, OrderType::IOC_BUDGET, 81'598),
              CommandResultCode::SUCCESS)
        << "less than one lot at the best price";
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::REJECT);
    EXPECT_EQ(events[0].size, 10);
    EXPECT_EQ(events[0].reason, RejectReason::UNFILLED);
    EXPECT_EQ(asks()[0], (Level{81'599, 75, 2})) << "nothing traded";
}

TEST_F(Book, AnIocBudgetWithTheUsersOwnOrderInReachIsRejectedWhole) {
    book.set_self_trade_prevention(SelfTradePrevention::CANCEL_RESTING);
    ASSERT_EQ(place(1, 600, OrderAction::ASK, 100, 1), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(2, 500, OrderAction::ASK, 100, 10), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(3, 500, OrderAction::BID, 200, 2, OrderType::IOC_BUDGET, 200),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::REJECT);
    EXPECT_EQ(events[0].size, 2);
    EXPECT_EQ(events[0].reason, RejectReason::SELF_TRADE);
    EXPECT_EQ(asks(), (std::vector<Level>{{100, 11, 2}})) << "nothing traded";
}

TEST_F(Book, PlaceKeepsARiskEngineFailure) {
    OrderCommand cmd{};
    cmd.command = OrderCommandType::PLACE_ORDER;
    cmd.result_code = CommandResultCode::RISK_NSF;
    cmd.order_id = 40;
    cmd.uid = 500;
    cmd.action = OrderAction::BID;
    cmd.order_type = OrderType::GTC;
    cmd.price = 81'599;
    cmd.size = 10;

    EXPECT_EQ(run(cmd), CommandResultCode::RISK_NSF);
    EXPECT_FALSE(order(40).has_value()) << "nothing may be placed";
}

TEST_F(Book, AnUnroutableCommandIsRefused) {
    OrderCommand cmd{};
    cmd.command = OrderCommandType::ADD_USER;
    EXPECT_EQ(run(cmd), CommandResultCode::MATCHING_UNSUPPORTED_COMMAND);
}

TEST_F(Book, OrderBookRequestAttachesASnapshot) {
    build_canonical_fixture();

    OrderCommand cmd{};
    cmd.command = OrderCommandType::ORDER_BOOK_REQUEST;
    cmd.symbol = kSymbolId;
    cmd.size = 2;

    EXPECT_EQ(run(cmd), CommandResultCode::SUCCESS);
    ASSERT_NE(cmd.market_data, nullptr);
    EXPECT_EQ(cmd.market_data->ask_count(), 2);
    EXPECT_EQ(cmd.market_data->best_ask_price(), 81'599);
    EXPECT_TRUE(events.empty()) << "a query emits nothing";
}

TEST_F(Book, ASnapshotGoesIntoTheCommandsOwnBufferWhenItHasOne) {
    build_canonical_fixture();
    const L2MarketData& shared = book.refresh_l2_snapshot(1);
    ASSERT_EQ(shared.ask_count(), 1);

    L2MarketData own{0};
    OrderCommand cmd{};
    cmd.command = OrderCommandType::ORDER_BOOK_REQUEST;
    cmd.symbol = kSymbolId;
    cmd.size = 3;
    cmd.l2_buffer = &own;

    EXPECT_EQ(run(cmd), CommandResultCode::SUCCESS);
    EXPECT_EQ(cmd.market_data, &own);
    EXPECT_EQ(own.ask_count(), 3);
    EXPECT_EQ(own.best_ask_price(), 81'599);
    EXPECT_EQ(shared.ask_count(), 1) << "the book's own buffer was written as well";
}

class BookFlags : public BookFixture<OEME_BOOK_UNDER_TEST> {
protected:
    CommandResultCode flagged(std::int64_t id,
                              std::int64_t uid,
                              OrderAction action,
                              std::int64_t price,
                              std::int64_t size,
                              std::uint8_t flags,
                              OrderType type = OrderType::GTC,
                              std::int64_t stop_price = 0) {
        OrderCommand cmd = place_command(id, uid, action, price, size, type,
                                         action == OrderAction::BID ? price : 0);
        cmd.order_flags = flags;
        cmd.stop_price = stop_price;
        return run(cmd);
    }

    void print_at(std::int64_t price, std::int64_t id) {
        ASSERT_EQ(place(id, 900, OrderAction::ASK, price, 1), CommandResultCode::SUCCESS);
        ASSERT_EQ(place(id + 1, 901, OrderAction::BID, price, 1, OrderType::IOC, price),
                  CommandResultCode::SUCCESS);
    }

    CommandResultCode mark(std::int64_t price) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::SET_MARK_PRICE;
        cmd.result_code = CommandResultCode::SUCCESS;
        cmd.symbol = kSymbolId;
        cmd.price = price;
        return run(cmd);
    }

    CommandResultCode set_status(SymbolStatus status) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::SET_SYMBOL_STATUS;
        cmd.symbol = kSymbolId;
        cmd.size = to_code(status);
        return run(cmd);
    }

    void end_of_day() {
        EventChain chain;
        book.end_of_day(chain);
        events.clear();
        for (EventRef ref = chain.head(); ref != kNoEvent; ref = pool[ref].next) {
            events.push_back(pool[ref]);
        }
        EXPECT_TRUE(book.validate_internal_state());
    }

    [[nodiscard]] std::vector<MatcherEventType> types() const {
        std::vector<MatcherEventType> out;
        for (const MatcherTradeEvent& event : events) {
            out.push_back(event.event_type);
        }
        return out;
    }

    [[nodiscard]] std::optional<StopOrder> stop_of(std::int64_t id) const {
        for (const StopOrder& stop : book.stop_orders()) {
            if (stop.order_id == id) {
                return stop;
            }
        }
        return std::nullopt;
    }
};

using T = MatcherEventType;

TEST_F(BookFlags, AnOrderKeepsItsRestingFlags) {
    ASSERT_EQ(flagged(1, 500, OrderAction::ASK, 101, 3, order_flags::kReduceOnly),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(flagged(2, 500, OrderAction::ASK, 102, 3, order_flags::kDay),
              CommandResultCode::SUCCESS);
    ASSERT_TRUE(order(1).has_value());
    EXPECT_TRUE(order(1)->reduce_only());
    EXPECT_FALSE(order(1)->day());
    EXPECT_TRUE(order(2)->day());
    EXPECT_FALSE(order(2)->reduce_only());
}

TEST_F(BookFlags, AReduceOnlyOrderRefusesAnIncreaseButNotAReduce) {
    ASSERT_EQ(flagged(1, 500, OrderAction::ASK, 101, 5, order_flags::kReduceOnly),
              CommandResultCode::SUCCESS);
    OrderCommand increase{};
    increase.command = OrderCommandType::INCREASE_ORDER;
    increase.result_code = CommandResultCode::VALID_FOR_MATCHING_ENGINE;
    increase.order_id = 1;
    increase.uid = 500;
    increase.symbol = kSymbolId;
    increase.action = OrderAction::ASK;
    increase.size = 2;
    EXPECT_EQ(run(increase), CommandResultCode::MATCHING_SIZE_INCREASE_REFUSED);
    EXPECT_EQ(order(1)->size, 5);
    EXPECT_EQ(reduce(1, 500, 2), CommandResultCode::SUCCESS);
    EXPECT_EQ(order(1)->remaining(), 3);
}

TEST_F(BookFlags, EndOfDayRemovesTheDayOrdersAsksThenBidsBestFirstThenTheDayStops) {
    ASSERT_EQ(flagged(1, 500, OrderAction::ASK, 102, 2, order_flags::kDay),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(flagged(2, 500, OrderAction::ASK, 101, 2, order_flags::kDay),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(place(3, 500, OrderAction::ASK, 101, 4), CommandResultCode::SUCCESS);
    ASSERT_EQ(flagged(4, 501, OrderAction::BID, 98, 2, order_flags::kDay),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(flagged(5, 501, OrderAction::BID, 99, 2, order_flags::kDay),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(
        flagged(6, 502, OrderAction::BID, 120, 1, order_flags::kDay, OrderType::STOP_LIMIT, 110),
        CommandResultCode::SUCCESS);
    ASSERT_EQ(flagged(7, 502, OrderAction::BID, 120, 1, 0, OrderType::STOP_LIMIT, 111),
              CommandResultCode::SUCCESS);

    end_of_day();

    ASSERT_EQ(types(), (std::vector<T>{T::EXPIRED_ASK, T::EXPIRED_ASK, T::EXPIRED_BID,
                                       T::EXPIRED_BID, T::EXPIRED_BID}));
    const std::vector<std::int64_t> expected{2, 1, 5, 4, 6};
    for (std::size_t i = 0; i < expected.size(); ++i) {
        EXPECT_EQ(events[i].matched_order_id, expected[i]) << i;
        EXPECT_TRUE(events[i].matched_order_completed) << i;
    }
    EXPECT_EQ(events[0].size, 2);
    EXPECT_EQ(events[2].bidder_hold_price, 99) << "the hold to give back";
    EXPECT_EQ(asks(), (std::vector<Level>{{101, 4, 1}}));
    EXPECT_TRUE(bids().empty());
    ASSERT_EQ(book.stop_orders().size(), 1U);
    EXPECT_EQ(book.stop_orders()[0].order_id, 7);

    end_of_day();
    EXPECT_TRUE(events.empty()) << "a second one finds nothing";
}

TEST_F(BookFlags, AStopLimitWithDayRestsAsADayOrder) {
    ASSERT_EQ(
        flagged(10, 500, OrderAction::ASK, 95, 3, order_flags::kDay, OrderType::STOP_LIMIT, 100),
        CommandResultCode::SUCCESS);
    ASSERT_NO_FATAL_FAILURE(print_at(100, 1));
    ASSERT_TRUE(order(10).has_value()) << "released, nothing to sell into";
    EXPECT_TRUE(order(10)->day());
    end_of_day();
    EXPECT_EQ(types(), (std::vector<T>{T::EXPIRED_ASK}));
    EXPECT_FALSE(order(10).has_value());
}

TEST_F(BookFlags, ATrailingStopNeedsAPriceToFollow) {
    ASSERT_EQ(
        flagged(10, 500, OrderAction::ASK, 1, 3, order_flags::kTrailing, OrderType::STOP_MARKET, 5),
        CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, T::REJECT);
    EXPECT_EQ(events[0].reason, RejectReason::NO_REFERENCE_PRICE);
    EXPECT_TRUE(book.stop_orders().empty());
}

TEST_F(BookFlags, ATrailingSellStopFollowsTheHighestTradeAndNeverBack) {
    ASSERT_NO_FATAL_FAILURE(print_at(100, 1));
    ASSERT_EQ(
        flagged(10, 500, OrderAction::ASK, 1, 3, order_flags::kTrailing, OrderType::STOP_MARKET, 5),
        CommandResultCode::SUCCESS);
    ASSERT_TRUE(stop_of(10).has_value());
    EXPECT_EQ(stop_of(10)->stop_price, 95) << "five below the last trade";
    EXPECT_EQ(stop_of(10)->trail, 5);

    ASSERT_NO_FATAL_FAILURE(print_at(110, 3));
    EXPECT_EQ(stop_of(10)->stop_price, 105);
    ASSERT_NO_FATAL_FAILURE(print_at(106, 5));
    EXPECT_EQ(stop_of(10)->stop_price, 105) << "it does not follow down";

    ASSERT_NO_FATAL_FAILURE(print_at(105, 7));
    EXPECT_FALSE(stop_of(10).has_value());
    EXPECT_EQ(count_of(events, T::STOP_ACTIVATED_ASK), 1U);
}

TEST_F(BookFlags, ATrailingBuyStopFollowsTheLowestTrade) {
    ASSERT_NO_FATAL_FAILURE(print_at(100, 1));
    ASSERT_EQ(flagged(10, 500, OrderAction::BID, 200, 3, order_flags::kTrailing,
                      OrderType::STOP_MARKET, 5),
              CommandResultCode::SUCCESS);
    EXPECT_EQ(stop_of(10)->stop_price, 105);
    ASSERT_NO_FATAL_FAILURE(print_at(90, 3));
    EXPECT_EQ(stop_of(10)->stop_price, 95);
    ASSERT_NO_FATAL_FAILURE(print_at(94, 5));
    EXPECT_EQ(stop_of(10)->stop_price, 95);
    ASSERT_NO_FATAL_FAILURE(print_at(95, 7));
    EXPECT_FALSE(stop_of(10).has_value());
    EXPECT_EQ(count_of(events, T::STOP_ACTIVATED_BID), 1U);
}

TEST_F(BookFlags, TrailingStopsMovedTogetherAreStillReleasedOldestFirst) {
    ASSERT_NO_FATAL_FAILURE(print_at(100, 1));
    ASSERT_EQ(
        flagged(10, 500, OrderAction::ASK, 1, 1, order_flags::kTrailing, OrderType::STOP_MARKET, 5),
        CommandResultCode::SUCCESS);
    ASSERT_EQ(
        flagged(11, 500, OrderAction::ASK, 1, 1, order_flags::kTrailing, OrderType::STOP_MARKET, 2),
        CommandResultCode::SUCCESS);
    ASSERT_NO_FATAL_FAILURE(print_at(110, 3));
    EXPECT_EQ(stop_of(10)->stop_price, 105);
    EXPECT_EQ(stop_of(11)->stop_price, 108);

    ASSERT_NO_FATAL_FAILURE(print_at(104, 5));
    std::vector<std::int64_t> released;
    for (const MatcherTradeEvent& e : events) {
        if (e.event_type == T::STOP_ACTIVATED_ASK) {
            released.push_back(e.matched_order_id);
        }
    }
    EXPECT_EQ(released, (std::vector<std::int64_t>{10, 11}));
}

TEST_F(BookFlags, AMarkStopIsReleasedByTheMarkAndNotByTrades) {
    ASSERT_EQ(flagged(10, 500, OrderAction::ASK, 1, 2, order_flags::kMarkTrigger,
                      OrderType::STOP_MARKET, 95),
              CommandResultCode::SUCCESS);
    ASSERT_NO_FATAL_FAILURE(print_at(90, 1));
    EXPECT_TRUE(stop_of(10).has_value()) << "a trade does not reach it";

    ASSERT_EQ(mark(96), CommandResultCode::SUCCESS);
    EXPECT_TRUE(events.empty());
    EXPECT_EQ(book.mark_price(), 96);
    ASSERT_EQ(place(20, 600, OrderAction::BID, 94, 2, OrderType::GTC, 94),
              CommandResultCode::SUCCESS);

    ASSERT_EQ(mark(95), CommandResultCode::SUCCESS);
    EXPECT_FALSE(stop_of(10).has_value());
    ASSERT_FALSE(events.empty());
    EXPECT_EQ(events[0].event_type, T::STOP_ACTIVATED_ASK);
    EXPECT_EQ(count_of(events, T::TRADE), 1U);
    EXPECT_TRUE(bids().empty()) << "it sold into the bid";
}

TEST_F(BookFlags, AMarkStopPlacedPastTheMarkWaitsForTheNextMark) {
    ASSERT_EQ(mark(90), CommandResultCode::SUCCESS);
    ASSERT_EQ(flagged(10, 500, OrderAction::ASK, 1, 2, order_flags::kMarkTrigger,
                      OrderType::STOP_MARKET, 95),
              CommandResultCode::SUCCESS);
    EXPECT_TRUE(stop_of(10).has_value());
    ASSERT_EQ(mark(91), CommandResultCode::SUCCESS);
    EXPECT_FALSE(stop_of(10).has_value());
    EXPECT_EQ(count_of(events, T::STOP_ACTIVATED_ASK), 1U);
}

TEST_F(BookFlags, AHaltedBookReleasesNoMarkStop) {
    ASSERT_EQ(flagged(10, 500, OrderAction::ASK, 1, 2, order_flags::kMarkTrigger,
                      OrderType::STOP_MARKET, 95),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(set_status(SymbolStatus::HALTED), CommandResultCode::SUCCESS);
    ASSERT_EQ(mark(90), CommandResultCode::SUCCESS);
    EXPECT_TRUE(stop_of(10).has_value());
    EXPECT_TRUE(events.empty());
}

TEST_F(BookFlags, ATrailingStopOnTheMarkFollowsTheMark) {
    ASSERT_EQ(mark(100), CommandResultCode::SUCCESS);
    ASSERT_EQ(flagged(10, 500, OrderAction::ASK, 1, 2,
                      order_flags::kTrailing | order_flags::kMarkTrigger, OrderType::STOP_MARKET,
                      5),
              CommandResultCode::SUCCESS);
    EXPECT_EQ(stop_of(10)->stop_price, 95);
    ASSERT_NO_FATAL_FAILURE(print_at(120, 1));
    EXPECT_EQ(stop_of(10)->stop_price, 95) << "trades do not move it";
    ASSERT_EQ(mark(110), CommandResultCode::SUCCESS);
    EXPECT_EQ(stop_of(10)->stop_price, 105);
    ASSERT_EQ(mark(105), CommandResultCode::SUCCESS);
    EXPECT_FALSE(stop_of(10).has_value());
}

TEST_F(BookFlags, AnOrderPlacedInAnAuctionKeepsItsFlags) {
    const auto place_all = [this](OEME_BOOK_UNDER_TEST& into) {
        constexpr std::uint8_t both = order_flags::kReduceOnly | order_flags::kDay;
        for (OrderCommand cmd :
             {place_command(1, 500, OrderAction::ASK, 101, 3),
              place_command(2, 500, OrderAction::ASK, 102, 3),
              place_command(3, 501, OrderAction::BID, 99, 3, OrderType::GTC, 99),
              place_command(4, 501, OrderAction::BID, 98, 3, OrderType::GTC, 98)}) {
            cmd.order_flags = cmd.order_id == 1   ? order_flags::kReduceOnly
                              : cmd.order_id == 2 ? order_flags::kDay
                              : cmd.order_id == 3 ? both
                                                  : std::uint8_t{0};
            ASSERT_EQ(into.process(cmd), CommandResultCode::SUCCESS) << cmd.order_id;
            pool.release_chain(cmd.matcher_event);
        }
    };

    ASSERT_EQ(set_status(SymbolStatus::AUCTION), CommandResultCode::SUCCESS);
    ASSERT_NO_FATAL_FAILURE(place_all(book));
    ASSERT_TRUE(order(1).has_value());
    EXPECT_TRUE(order(1)->reduce_only());
    EXPECT_FALSE(order(1)->day());
    EXPECT_TRUE(order(2)->day());
    EXPECT_FALSE(order(2)->reduce_only());
    EXPECT_TRUE(order(3)->day());
    EXPECT_TRUE(order(3)->reduce_only());
    EXPECT_EQ(order(4)->flags, 0) << "an order placed without flags gains none";

    OEME_BOOK_UNDER_TEST continuous{spec, pool};
    ASSERT_NO_FATAL_FAILURE(place_all(continuous));
    OrderCommand to_auction{};
    to_auction.command = OrderCommandType::SET_SYMBOL_STATUS;
    to_auction.symbol = kSymbolId;
    to_auction.size = to_code(SymbolStatus::AUCTION);
    ASSERT_EQ(continuous.process(to_auction), CommandResultCode::SUCCESS);
    pool.release_chain(to_auction.matcher_event);
    for (const std::int64_t id : {1, 2, 3, 4}) {
        ASSERT_TRUE(continuous.find_order(id).has_value()) << id;
        EXPECT_EQ(order(id)->flags, continuous.find_order(id)->flags) << id;
    }
    EXPECT_EQ(book.state_hash(), continuous.state_hash());
}

} // namespace
} // namespace oeme::core
