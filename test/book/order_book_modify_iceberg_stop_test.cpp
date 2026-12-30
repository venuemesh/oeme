// SPDX-License-Identifier: Apache-2.0

#include "support/book_fixture.hpp"
#include "oeme/core/model/order_validation.hpp"

#include <algorithm>
#include <cstdint>
#include <limits>
#include <numeric>
#include <random>
#include <vector>

namespace oeme::core {
namespace {

using testing::Level;
using testing::BookFixture;
using Type = MatcherEventType;

#ifndef OEME_BOOK_UNDER_TEST
#define OEME_BOOK_UNDER_TEST OrderBookNaive
#endif

class BookIceberg : public BookFixture<OEME_BOOK_UNDER_TEST> {
protected:
    CommandResultCode iceberg(std::int64_t id,
                              std::int64_t uid,
                              OrderAction action,
                              std::int64_t price,
                              std::int64_t size,
                              std::int64_t display,
                              std::int64_t reserve = 0) {
        OrderCommand cmd = place_command(id, uid, action, price, size, OrderType::GTC, reserve);
        cmd.display_size = display;
        return run(cmd);
    }

    [[nodiscard]] std::vector<std::int64_t> ask_ids() const {
        std::vector<std::int64_t> ids;
        for (const Order& o : book.ask_orders()) {
            ids.push_back(o.order_id);
        }
        return ids;
    }

    CommandResultCode fok_budget_bid(std::int64_t id,
                                     std::int64_t uid,
                                     std::int64_t size,
                                     std::int64_t budget) {
        return place(id, uid, OrderAction::BID, budget, size, OrderType::FOK_BUDGET, budget);
    }
};

TEST_F(BookIceberg, ShowsOnlyItsSlice) {
    ASSERT_EQ(iceberg(1, 500, OrderAction::ASK, 100, 100, 10), CommandResultCode::SUCCESS);

    EXPECT_EQ(asks(), (std::vector<Level>{{100, 10, 1}})) << "the level shows the slice";
    ASSERT_TRUE(book.iceberg(1).has_value());
    EXPECT_EQ(*book.iceberg(1), (IcebergSlice{.display_size = 10, .visible = 10}));
    ASSERT_TRUE(order(1).has_value());
    EXPECT_EQ(order(1)->remaining(), 100) << "the owner's view is the whole order";
}

TEST_F(BookIceberg, AnEatenSliceIsRefilledBehindTheOthersAtItsPrice) {
    ASSERT_EQ(iceberg(1, 500, OrderAction::ASK, 100, 100, 10), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(2, 600, OrderAction::ASK, 100, 20), CommandResultCode::SUCCESS);

    ASSERT_EQ(place(3, 700, OrderAction::BID, 100, 15, OrderType::IOC, 100),
              CommandResultCode::SUCCESS);

    ASSERT_EQ(events.size(), 2U);
    EXPECT_EQ(events[0].matched_order_id, 1);
    EXPECT_EQ(events[0].size, 10) << "no more than the slice";
    EXPECT_FALSE(events[0].matched_order_completed) << "the iceberg lives on";
    EXPECT_EQ(events[1].matched_order_id, 2) << "the refill went behind order 2";
    EXPECT_EQ(events[1].size, 5);
    EXPECT_TRUE(events[1].active_order_completed);

    EXPECT_EQ(ask_ids(), (std::vector<std::int64_t>{2, 1}));
    EXPECT_EQ(asks(), (std::vector<Level>{{100, 25, 2}}));
    EXPECT_EQ(*book.iceberg(1), (IcebergSlice{.display_size = 10, .visible = 10}));
    EXPECT_EQ(order(1)->remaining(), 90);
}

TEST_F(BookIceberg, ATakerTakesTheHiddenPartBeforeAWorsePrice) {
    ASSERT_EQ(iceberg(1, 500, OrderAction::ASK, 100, 30, 10), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(2, 600, OrderAction::ASK, 101, 5), CommandResultCode::SUCCESS);

    ASSERT_EQ(place(3, 700, OrderAction::BID, 101, 35, OrderType::GTC, 101),
              CommandResultCode::SUCCESS);

    ASSERT_EQ(events.size(), 4U);
    for (std::size_t i = 0; i < 3; ++i) {
        EXPECT_EQ(events[i].matched_order_id, 1);
        EXPECT_EQ(events[i].size, 10);
        EXPECT_EQ(events[i].price, 100);
        EXPECT_EQ(events[i].matched_order_completed, i == 2) << i;
    }
    EXPECT_EQ(events[3].matched_order_id, 2);
    EXPECT_EQ(events[3].price, 101);
    EXPECT_TRUE(asks().empty());
    EXPECT_FALSE(book.iceberg(1).has_value());
}

TEST_F(BookIceberg, ATakerThatEndsOnTheSliceStillRefillsIt) {
    ASSERT_EQ(iceberg(1, 500, OrderAction::ASK, 100, 30, 10), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(2, 600, OrderAction::ASK, 100, 4), CommandResultCode::SUCCESS);

    ASSERT_EQ(place(3, 700, OrderAction::BID, 100, 10, OrderType::IOC, 100),
              CommandResultCode::SUCCESS);

    ASSERT_EQ(events.size(), 1U);
    EXPECT_TRUE(events[0].active_order_completed);
    EXPECT_EQ(ask_ids(), (std::vector<std::int64_t>{2, 1})) << "to the back all the same";
    EXPECT_EQ(asks(), (std::vector<Level>{{100, 14, 2}}));
}

TEST_F(BookIceberg, TheLastSliceIsWhatIsLeft) {
    ASSERT_EQ(iceberg(1, 500, OrderAction::ASK, 100, 25, 10), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(3, 700, OrderAction::BID, 100, 20, OrderType::IOC, 100),
              CommandResultCode::SUCCESS);

    EXPECT_EQ(*book.iceberg(1), (IcebergSlice{.display_size = 10, .visible = 5}));
    EXPECT_EQ(asks(), (std::vector<Level>{{100, 5, 1}}));
}

TEST_F(BookIceberg, AsATakerItTradesItsWholeSizeAndRestsWithASlice) {
    ASSERT_EQ(place(2, 600, OrderAction::BID, 100, 25, OrderType::GTC, 100),
              CommandResultCode::SUCCESS);

    ASSERT_EQ(iceberg(1, 500, OrderAction::ASK, 100, 30, 10), CommandResultCode::SUCCESS);

    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].size, 25) << "nothing is hidden from the book it takes from";
    EXPECT_EQ(*book.iceberg(1), (IcebergSlice{.display_size = 10, .visible = 5}));
    EXPECT_EQ(asks(), (std::vector<Level>{{100, 5, 1}}));
}

TEST_F(BookIceberg, ADisplayOfTheWholeSizeIsAnOrdinaryOrder) {
    ASSERT_EQ(iceberg(1, 500, OrderAction::ASK, 100, 10, 10), CommandResultCode::SUCCESS);
    ASSERT_EQ(iceberg(2, 500, OrderAction::ASK, 100, 10, 50), CommandResultCode::SUCCESS);

    EXPECT_FALSE(book.iceberg(1).has_value());
    EXPECT_FALSE(book.iceberg(2).has_value());
    EXPECT_EQ(asks(), (std::vector<Level>{{100, 20, 2}}));
}

TEST_F(BookIceberg, AReduceKeepsItsPlaceAndShrinksTheSliceOnlyWhenItMust) {
    ASSERT_EQ(iceberg(1, 500, OrderAction::ASK, 100, 30, 10), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(2, 600, OrderAction::ASK, 100, 5), CommandResultCode::SUCCESS);

    ASSERT_EQ(reduce(1, 500, 15), CommandResultCode::SUCCESS);
    EXPECT_EQ(*book.iceberg(1), (IcebergSlice{.display_size = 10, .visible = 10}));
    EXPECT_EQ(asks(), (std::vector<Level>{{100, 15, 2}}));

    ASSERT_EQ(reduce(1, 500, 10), CommandResultCode::SUCCESS);
    EXPECT_EQ(*book.iceberg(1), (IcebergSlice{.display_size = 10, .visible = 5}));
    EXPECT_EQ(asks(), (std::vector<Level>{{100, 10, 2}}));
    EXPECT_EQ(ask_ids(), (std::vector<std::int64_t>{1, 2}));
}

TEST_F(BookIceberg, ACancelTakesTheHiddenPartWithIt) {
    ASSERT_EQ(iceberg(1, 500, OrderAction::ASK, 100, 30, 10), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(2, 600, OrderAction::ASK, 100, 5), CommandResultCode::SUCCESS);

    ASSERT_EQ(cancel(1, 500), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].size, 30) << "the hold of all of it comes back";
    EXPECT_EQ(asks(), (std::vector<Level>{{100, 5, 1}}));
}

TEST_F(BookIceberg, AMovedIcebergShowsAFreshSliceAtItsNewPrice) {
    ASSERT_EQ(iceberg(1, 500, OrderAction::ASK, 105, 30, 10), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(3, 700, OrderAction::BID, 105, 4, OrderType::IOC, 105),
              CommandResultCode::SUCCESS);
    EXPECT_EQ(*book.iceberg(1), (IcebergSlice{.display_size = 10, .visible = 6}));

    ASSERT_EQ(move_to(1, 500, 100), CommandResultCode::SUCCESS);
    EXPECT_EQ(*book.iceberg(1), (IcebergSlice{.display_size = 10, .visible = 10}));
    EXPECT_EQ(asks(), (std::vector<Level>{{100, 10, 1}}));
}

TEST_F(BookIceberg, AMovedIcebergTakesWithItsWholeSize) {
    ASSERT_EQ(place(2, 600, OrderAction::BID, 100, 25, OrderType::GTC, 100),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(iceberg(1, 500, OrderAction::ASK, 105, 30, 10), CommandResultCode::SUCCESS);

    ASSERT_EQ(move_to(1, 500, 100), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].size, 25);
    EXPECT_EQ(*book.iceberg(1), (IcebergSlice{.display_size = 10, .visible = 5}));
}

TEST_F(BookIceberg, AFillOrKillBudgetIsPricedOnTheHiddenPartToo) {
    ASSERT_EQ(iceberg(1, 500, OrderAction::ASK, 100, 30, 10), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(2, 600, OrderAction::ASK, 110, 10), CommandResultCode::SUCCESS);

    ASSERT_EQ(fok_budget_bid(3, 700, 25, 2'500), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 3U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::TRADE);
    EXPECT_EQ(events[2].size, 5);
    EXPECT_EQ(events[2].price, 100);
}

TEST_F(BookIceberg, AFillOrKillBidOverBudgetIsStillRejected) {
    ASSERT_EQ(iceberg(1, 500, OrderAction::ASK, 100, 30, 10), CommandResultCode::SUCCESS);
    ASSERT_EQ(fok_budget_bid(3, 700, 25, 2'499), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::REJECT);
}

TEST_F(BookIceberg, AFillOrKillAskIsPricedOnHiddenBidsToo) {
    ASSERT_EQ(iceberg(1, 500, OrderAction::BID, 100, 30, 10, 100), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(3, 700, OrderAction::ASK, 2'500, 25, OrderType::FOK_BUDGET),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 3U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::TRADE);
}

TEST_F(BookIceberg, SelfTradeKillsAFillOrKillWhenARefillWouldBringMyOrderUp) {
    book.set_self_trade_prevention(SelfTradePrevention::CANCEL_RESTING);
    ASSERT_EQ(iceberg(2, 600, OrderAction::ASK, 100, 10, 1), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(1, 500, OrderAction::ASK, 100, 10), CommandResultCode::SUCCESS);

    ASSERT_EQ(fok_budget_bid(3, 500, 2, 200), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::REJECT);
    EXPECT_EQ(events[0].size, 2);
    EXPECT_EQ(asks(), (std::vector<Level>{{100, 11, 2}})) << "nothing traded";
}

TEST_F(BookIceberg, SelfTradeFillOrKillPassesAnIcebergLevelWithoutMyOrders) {
    book.set_self_trade_prevention(SelfTradePrevention::CANCEL_RESTING);
    ASSERT_EQ(iceberg(2, 600, OrderAction::ASK, 100, 10, 1), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(1, 500, OrderAction::ASK, 101, 10), CommandResultCode::SUCCESS);

    ASSERT_EQ(fok_budget_bid(3, 500, 10, 1'000), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 10U) << "ten one-lot slices, and my order out of reach";
    EXPECT_TRUE(events[9].matched_order_completed);
}

TEST_F(BookIceberg, SelfTradeCancelsAnIcebergOfMineWhole) {
    book.set_self_trade_prevention(SelfTradePrevention::CANCEL_RESTING);
    ASSERT_EQ(iceberg(1, 500, OrderAction::ASK, 100, 30, 10), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(2, 600, OrderAction::ASK, 100, 5), CommandResultCode::SUCCESS);

    ASSERT_EQ(place(3, 500, OrderAction::BID, 100, 5, OrderType::IOC, 100),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 2U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::SELF_TRADE_CANCEL);
    EXPECT_EQ(events[0].size, 30) << "the hidden part goes with it";
    EXPECT_TRUE(asks().empty());
}

TEST_F(BookIceberg, AMassCancelReleasesTheHiddenPartToo) {
    ASSERT_EQ(iceberg(1, 500, OrderAction::ASK, 100, 30, 10), CommandResultCode::SUCCESS);
    OrderCommand cmd{};
    cmd.command = OrderCommandType::CANCEL_ALL_ORDERS;
    cmd.uid = 500;
    cmd.symbol = testing::kSymbolId;
    ASSERT_EQ(run(cmd), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].size, 30);
    EXPECT_TRUE(asks().empty());
}

TEST_F(BookIceberg, TheSliceIsPartOfTheStateHash) {
    ASSERT_EQ(place(1, 500, OrderAction::ASK, 100, 30), CommandResultCode::SUCCESS);
    const StateHash plain = book.state_hash();
    rebuild_book();
    ASSERT_EQ(iceberg(1, 500, OrderAction::ASK, 100, 30, 10), CommandResultCode::SUCCESS);
    const StateHash ten = book.state_hash();
    rebuild_book();
    ASSERT_EQ(iceberg(1, 500, OrderAction::ASK, 100, 30, 15), CommandResultCode::SUCCESS);

    EXPECT_NE(plain, ten);
    EXPECT_NE(ten, book.state_hash());
}

TEST_F(BookIceberg, RestoringASliceShowsItWithoutMovingTheOrder) {
    ASSERT_EQ(place(1, 500, OrderAction::ASK, 100, 30), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(2, 600, OrderAction::ASK, 100, 5), CommandResultCode::SUCCESS);

    EXPECT_FALSE(book.restore_iceberg(1, IcebergSlice{.display_size = 10, .visible = 0}));
    EXPECT_FALSE(book.restore_iceberg(1, IcebergSlice{.display_size = 10, .visible = 11}));
    EXPECT_FALSE(book.restore_iceberg(1, IcebergSlice{.display_size = 40, .visible = 31}));
    EXPECT_FALSE(book.restore_iceberg(9, IcebergSlice{.display_size = 10, .visible = 10}));
    ASSERT_TRUE(book.restore_iceberg(1, IcebergSlice{.display_size = 10, .visible = 7}));
    EXPECT_FALSE(book.restore_iceberg(1, IcebergSlice{.display_size = 10, .visible = 7})) << "once";

    EXPECT_TRUE(book.validate_internal_state());
    EXPECT_EQ(*book.iceberg(1), (IcebergSlice{.display_size = 10, .visible = 7}));
    EXPECT_EQ(asks(), (std::vector<Level>{{100, 12, 2}}));
}

class BookStop : public BookFixture<OEME_BOOK_UNDER_TEST> {
protected:
    CommandResultCode stop(std::int64_t id,
                           std::int64_t uid,
                           OrderAction action,
                           std::int64_t trigger,
                           std::int64_t price,
                           std::int64_t size,
                           OrderType type = OrderType::STOP_LIMIT,
                           std::int64_t reserve = -1) {
        OrderCommand cmd = place_command(id, uid, action, price, size, type,
                                         reserve >= 0                 ? reserve
                                         : action == OrderAction::BID ? price
                                                                      : 0);
        cmd.stop_price = trigger;
        return run(cmd);
    }

    void print_at(std::int64_t price, std::int64_t id) {
        ASSERT_EQ(place(id, 900, OrderAction::ASK, price, 1), CommandResultCode::SUCCESS);
        ASSERT_EQ(place(id + 1, 901, OrderAction::BID, price, 1, OrderType::IOC, price),
                  CommandResultCode::SUCCESS);
    }

    [[nodiscard]] std::vector<MatcherEventType> types() const {
        std::vector<MatcherEventType> out;
        for (const MatcherTradeEvent& event : events) {
            out.push_back(event.event_type);
        }
        return out;
    }

    [[nodiscard]] std::vector<std::int64_t> stop_ids() const {
        std::vector<std::int64_t> out;
        for (const StopOrder& s : book.stop_orders()) {
            out.push_back(s.order_id);
        }
        return out;
    }
};

using T = MatcherEventType;

TEST_F(BookStop, AStopWaitsOutsideTheBook) {
    ASSERT_EQ(stop(10, 500, OrderAction::BID, 105, 106, 8), CommandResultCode::SUCCESS);
    EXPECT_TRUE(events.empty());
    EXPECT_TRUE(bids().empty()) << "no level counts it";
    EXPECT_EQ(book.order_count(), 0U);
    EXPECT_FALSE(order(10).has_value());
    ASSERT_EQ(book.stop_orders().size(), 1U);
    EXPECT_EQ(book.stop_orders()[0].stop_price, 105);
    EXPECT_EQ(book.stop_orders()[0].type, OrderType::STOP_LIMIT);
}

TEST_F(BookStop, NothingIsReleasedBeforeTheFirstTrade) {
    ASSERT_EQ(stop(10, 500, OrderAction::ASK, 1'000'000, 100, 8), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(1, 600, OrderAction::BID, 99, 5, OrderType::GTC, 99),
              CommandResultCode::SUCCESS);
    EXPECT_EQ(book.last_trade_price(), 0);
    EXPECT_EQ(stop_ids(), (std::vector<std::int64_t>{10}));
}

TEST_F(BookStop, ATradeAtTheTriggerReleasesABuyStopIntoTheSameChain) {
    ASSERT_EQ(place(1, 600, OrderAction::ASK, 105, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(2, 600, OrderAction::ASK, 106, 10), CommandResultCode::SUCCESS);
    ASSERT_EQ(stop(10, 500, OrderAction::BID, 105, 106, 8, OrderType::STOP_LIMIT, 108),
              CommandResultCode::SUCCESS);

    ASSERT_EQ(place(3, 700, OrderAction::BID, 105, 1, OrderType::IOC, 105),
              CommandResultCode::SUCCESS);

    ASSERT_EQ(types(), (std::vector<T>{T::TRADE, T::STOP_ACTIVATED_BID, T::TRADE, T::TRADE}));
    EXPECT_EQ(events[1].matched_order_id, 10);
    EXPECT_EQ(events[1].matched_order_uid, 500);
    EXPECT_EQ(events[1].size, 8);
    EXPECT_EQ(events[1].price, 106);
    EXPECT_EQ(events[1].bidder_hold_price, 108);
    EXPECT_EQ(events[2].matched_order_id, 1);
    EXPECT_EQ(events[2].size, 4);
    EXPECT_EQ(events[2].bidder_hold_price, 108) << "the stop's own reserve, as the taker";
    EXPECT_EQ(events[3].matched_order_id, 2);
    EXPECT_EQ(events[3].size, 4);
    EXPECT_TRUE(events[3].active_order_completed);

    EXPECT_TRUE(book.stop_orders().empty());
    EXPECT_EQ(book.last_trade_price(), 106);
    EXPECT_EQ(asks(), (std::vector<Level>{{106, 6, 1}}));
}

TEST_F(BookStop, ATradeShortOfTheTriggerReleasesNothing) {
    ASSERT_EQ(stop(10, 500, OrderAction::BID, 105, 106, 8), CommandResultCode::SUCCESS);
    ASSERT_NO_FATAL_FAILURE(print_at(104, 1));
    EXPECT_EQ(types(), (std::vector<T>{T::TRADE}));
    EXPECT_EQ(stop_ids(), (std::vector<std::int64_t>{10}));
}

TEST_F(BookStop, ASellStopIsReleasedAtOrBelowItsTrigger) {
    ASSERT_EQ(stop(10, 500, OrderAction::ASK, 100, 95, 3), CommandResultCode::SUCCESS);
    ASSERT_NO_FATAL_FAILURE(print_at(101, 1));
    EXPECT_EQ(stop_ids(), (std::vector<std::int64_t>{10}));
    ASSERT_NO_FATAL_FAILURE(print_at(100, 3));
    EXPECT_EQ(types(), (std::vector<T>{T::TRADE, T::STOP_ACTIVATED_ASK}));
    EXPECT_TRUE(book.stop_orders().empty());
    ASSERT_TRUE(order(10).has_value()) << "nothing to sell into: it rests at its limit";
    EXPECT_EQ(asks(), (std::vector<Level>{{95, 3, 1}}));
}

TEST_F(BookStop, AStopLimitRestsWhatItCouldNotFill) {
    ASSERT_EQ(place(1, 600, OrderAction::ASK, 105, 3), CommandResultCode::SUCCESS);
    ASSERT_EQ(stop(10, 500, OrderAction::BID, 105, 105, 8, OrderType::STOP_LIMIT, 107),
              CommandResultCode::SUCCESS);
    ASSERT_NO_FATAL_FAILURE(print_at(105, 2));

    ASSERT_TRUE(order(10).has_value());
    EXPECT_EQ(order(10)->remaining(), 5);
    EXPECT_EQ(order(10)->reserve_bid_price, 107);
    EXPECT_EQ(bids(), (std::vector<Level>{{105, 5, 1}}));
}

TEST_F(BookStop, AStopMarketRejectsItsRemainderInsideItsSegment) {
    ASSERT_EQ(place(1, 600, OrderAction::ASK, 105, 3), CommandResultCode::SUCCESS);
    ASSERT_EQ(stop(10, 500, OrderAction::BID, 105, 110, 8, OrderType::STOP_MARKET),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(place(3, 700, OrderAction::BID, 105, 1, OrderType::IOC, 105),
              CommandResultCode::SUCCESS);

    ASSERT_EQ(types(), (std::vector<T>{T::TRADE, T::STOP_ACTIVATED_BID, T::REJECT, T::TRADE}));
    EXPECT_EQ(events[2].size, 6);
    EXPECT_EQ(events[2].price, 110);
    EXPECT_EQ(events[2].bidder_hold_price, 110);
    EXPECT_EQ(events[2].reason, RejectReason::UNFILLED);
    EXPECT_EQ(events[3].size, 2);
    EXPECT_FALSE(order(10).has_value());
    EXPECT_TRUE(bids().empty());
}

TEST_F(BookStop, AStopAlreadyReachedIsReleasedByItsOwnPlacement) {
    ASSERT_NO_FATAL_FAILURE(print_at(100, 1));
    ASSERT_EQ(place(3, 600, OrderAction::BID, 99, 5, OrderType::GTC, 99),
              CommandResultCode::SUCCESS);

    ASSERT_EQ(stop(10, 500, OrderAction::ASK, 101, 99, 2), CommandResultCode::SUCCESS);
    ASSERT_EQ(types(), (std::vector<T>{T::STOP_ACTIVATED_ASK, T::TRADE}));
    EXPECT_EQ(events[1].matched_order_id, 3);
    EXPECT_TRUE(book.stop_orders().empty());
}

TEST_F(BookStop, OneStopsTradesReleaseTheNext) {
    ASSERT_EQ(place(1, 600, OrderAction::BID, 100, 2, OrderType::GTC, 100),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(place(2, 600, OrderAction::BID, 98, 3, OrderType::GTC, 98),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(place(3, 600, OrderAction::BID, 95, 10, OrderType::GTC, 95),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(stop(20, 500, OrderAction::ASK, 100, 90, 3), CommandResultCode::SUCCESS);
    ASSERT_EQ(stop(21, 501, OrderAction::ASK, 98, 90, 4), CommandResultCode::SUCCESS);

    ASSERT_EQ(place(4, 700, OrderAction::ASK, 100, 1, OrderType::IOC), CommandResultCode::SUCCESS);

    ASSERT_EQ(types(), (std::vector<T>{T::TRADE, T::STOP_ACTIVATED_ASK, T::TRADE, T::TRADE,
                                       T::STOP_ACTIVATED_ASK, T::TRADE, T::TRADE}));
    EXPECT_EQ(events[1].matched_order_id, 20);
    EXPECT_EQ(events[2].price, 100);
    EXPECT_EQ(events[3].price, 98);
    EXPECT_EQ(events[4].matched_order_id, 21) << "released by the stop before it";
    EXPECT_EQ(events[5].price, 98);
    EXPECT_EQ(events[6].price, 95);
    EXPECT_EQ(events[6].size, 3);
    EXPECT_EQ(book.last_trade_price(), 95);
    EXPECT_EQ(bids(), (std::vector<Level>{{95, 7, 1}}));
}

TEST_F(BookStop, TheOldestOfSeveralReleasedStopsGoesFirst) {
    ASSERT_EQ(place(1, 600, OrderAction::ASK, 110, 50), CommandResultCode::SUCCESS);
    ASSERT_EQ(stop(30, 500, OrderAction::BID, 104, 110, 1), CommandResultCode::SUCCESS);
    ASSERT_EQ(stop(31, 501, OrderAction::BID, 102, 110, 1), CommandResultCode::SUCCESS);
    ASSERT_EQ(stop(32, 502, OrderAction::ASK, 108, 90, 1), CommandResultCode::SUCCESS);
    ASSERT_EQ(stop(33, 503, OrderAction::BID, 106, 110, 1), CommandResultCode::SUCCESS);

    ASSERT_NO_FATAL_FAILURE(print_at(105, 2));

    std::vector<std::int64_t> released;
    for (const MatcherTradeEvent& event : events) {
        if (is_stop_activation(event.event_type)) {
            released.push_back(event.matched_order_id);
        }
    }
    EXPECT_EQ(released, (std::vector<std::int64_t>{30, 31, 32, 33}));
    EXPECT_TRUE(book.stop_orders().empty());
}

TEST_F(BookStop, ACancelReleasesAPendingStopWhole) {
    ASSERT_EQ(stop(10, 500, OrderAction::BID, 105, 106, 8, OrderType::STOP_LIMIT, 109),
              CommandResultCode::SUCCESS);
    EXPECT_EQ(cancel(10, 501), CommandResultCode::MATCHING_UNKNOWN_ORDER_ID);
    ASSERT_EQ(cancel(10, 500), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, T::REDUCE);
    EXPECT_EQ(events[0].size, 8);
    EXPECT_EQ(events[0].price, 106);
    EXPECT_EQ(events[0].bidder_hold_price, 109);
    EXPECT_TRUE(events[0].active_order_completed);
    EXPECT_TRUE(book.stop_orders().empty());
}

TEST_F(BookStop, AReduceShrinksAStopOrRemovesIt) {
    ASSERT_EQ(stop(10, 500, OrderAction::ASK, 95, 90, 8), CommandResultCode::SUCCESS);
    EXPECT_EQ(reduce(10, 501, 3), CommandResultCode::MATCHING_UNKNOWN_ORDER_ID);
    ASSERT_EQ(reduce(10, 500, 3), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].size, 3);
    EXPECT_FALSE(events[0].active_order_completed);
    EXPECT_EQ(book.stop_orders()[0].size, 5);

    ASSERT_EQ(reduce(10, 500, 50), CommandResultCode::SUCCESS);
    EXPECT_EQ(events[0].size, 5);
    EXPECT_TRUE(events[0].active_order_completed);
    EXPECT_TRUE(book.stop_orders().empty());
}

TEST_F(BookStop, AMoveChangesTheLimitAndNotTheTrigger) {
    ASSERT_EQ(stop(10, 500, OrderAction::BID, 105, 106, 8, OrderType::STOP_LIMIT, 108),
              CommandResultCode::SUCCESS);
    EXPECT_EQ(move_to(10, 501, 107), CommandResultCode::MATCHING_UNKNOWN_ORDER_ID);
    EXPECT_EQ(move_to(10, 500, 109), CommandResultCode::MATCHING_MOVE_FAILED_PRICE_OVER_RISK_LIMIT);
    EXPECT_EQ(move_to(10, 500, 0), CommandResultCode::INVALID_ORDER_PRICE);
    ASSERT_EQ(move_to(10, 500, 107), CommandResultCode::SUCCESS);
    EXPECT_TRUE(events.empty());
    EXPECT_EQ(book.stop_orders()[0].price, 107);
    EXPECT_EQ(book.stop_orders()[0].stop_price, 105);
    EXPECT_TRUE(bids().empty());
}

TEST_F(BookStop, AnIdInUseIsRefusedEitherWay) {
    ASSERT_EQ(place(1, 600, OrderAction::ASK, 105, 3), CommandResultCode::SUCCESS);
    ASSERT_EQ(stop(1, 500, OrderAction::BID, 105, 106, 8), CommandResultCode::SUCCESS);
    ASSERT_EQ(types(), (std::vector<T>{T::REJECT}));
    EXPECT_EQ(events[0].size, 8);
    EXPECT_EQ(events[0].reason, RejectReason::DUPLICATE_ORDER_ID);
    EXPECT_TRUE(book.stop_orders().empty());

    ASSERT_EQ(stop(10, 500, OrderAction::ASK, 90, 95, 8), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(10, 600, OrderAction::BID, 100, 4, OrderType::GTC, 100),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(types(), (std::vector<T>{T::REJECT})) << "a remainder cannot take a stop's id";
    EXPECT_EQ(events[0].reason, RejectReason::DUPLICATE_ORDER_ID);
    EXPECT_FALSE(order(10).has_value());
}

TEST_F(BookStop, AMassCancelTakesTheStopsAfterTheBook) {
    ASSERT_EQ(place(1, 500, OrderAction::ASK, 105, 3), CommandResultCode::SUCCESS);
    ASSERT_EQ(stop(10, 500, OrderAction::BID, 105, 106, 8, OrderType::STOP_LIMIT, 107),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(stop(11, 600, OrderAction::BID, 105, 106, 8), CommandResultCode::SUCCESS);
    ASSERT_EQ(stop(12, 500, OrderAction::ASK, 95, 90, 2), CommandResultCode::SUCCESS);

    OrderCommand cmd{};
    cmd.command = OrderCommandType::CANCEL_ALL_ORDERS;
    cmd.uid = 500;
    cmd.symbol = testing::kSymbolId;
    ASSERT_EQ(run(cmd), CommandResultCode::SUCCESS);

    ASSERT_EQ(types(),
              (std::vector<T>{T::MASS_CANCEL_ASK, T::MASS_CANCEL_BID, T::MASS_CANCEL_ASK}));
    EXPECT_EQ(events[1].matched_order_id, 10);
    EXPECT_EQ(events[1].size, 8);
    EXPECT_EQ(events[1].bidder_hold_price, 107);
    EXPECT_EQ(events[2].matched_order_id, 12);
    EXPECT_EQ(stop_ids(), (std::vector<std::int64_t>{11}));
}

TEST_F(BookStop, SelfTradePreventionStopsAReleasedStopAtItsOwnersOrder) {
    book.set_self_trade_prevention(SelfTradePrevention::CANCEL_INCOMING);
    ASSERT_EQ(place(1, 500, OrderAction::ASK, 106, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(stop(10, 500, OrderAction::BID, 105, 106, 8), CommandResultCode::SUCCESS);
    ASSERT_NO_FATAL_FAILURE(print_at(105, 2));

    ASSERT_EQ(types(), (std::vector<T>{T::TRADE, T::STOP_ACTIVATED_BID, T::REJECT}));
    EXPECT_EQ(events[2].size, 8);
    EXPECT_EQ(events[2].reason, RejectReason::SELF_TRADE);
    EXPECT_FALSE(order(10).has_value()) << "a GTC stopped at its owner's order does not rest";
}

TEST_F(BookStop, AReleasedStopMatchesUnderItsOwnSelfTradeMode) {
    for (const auto& [venue, own, stopped] :
         {std::tuple{SelfTradePrevention::OFF, SelfTradePrevention::CANCEL_INCOMING, true},
          std::tuple{SelfTradePrevention::CANCEL_INCOMING, SelfTradePrevention::OFF, false}}) {
        rebuild_book();
        book.set_self_trade_prevention(venue);
        ASSERT_EQ(place(1, 500, OrderAction::ASK, 106, 5), CommandResultCode::SUCCESS);
        OrderCommand cmd =
            place_command(10, 500, OrderAction::BID, 106, 8, OrderType::STOP_LIMIT, 106);
        cmd.stop_price = 105;
        cmd.stp = own;
        ASSERT_EQ(run(cmd), CommandResultCode::SUCCESS);
        ASSERT_EQ(book.stop_orders().size(), 1U);
        EXPECT_EQ(book.stop_orders()[0].stp, own);
        ASSERT_NO_FATAL_FAILURE(print_at(105, 2));

        if (stopped) {
            ASSERT_EQ(types(), (std::vector<T>{T::TRADE, T::STOP_ACTIVATED_BID, T::REJECT}));
            EXPECT_EQ(events[2].reason, RejectReason::SELF_TRADE);
            EXPECT_FALSE(order(10).has_value());
        } else {
            ASSERT_EQ(types(), (std::vector<T>{T::TRADE, T::STOP_ACTIVATED_BID, T::TRADE}));
            EXPECT_EQ(events[2].matched_order_id, 1);
            ASSERT_TRUE(order(10).has_value()) << "the three it did not fill rest";
            EXPECT_EQ(order(10)->remaining(), 3);
            EXPECT_EQ(order(10)->stp, SelfTradePrevention::OFF) << "with the stop's own mode";
        }
    }
}

TEST_F(BookStop, StopsAndTheLastPriceArePartOfTheStateHash) {
    const StateHash empty = book.state_hash();
    ASSERT_EQ(stop(10, 500, OrderAction::BID, 105, 106, 8), CommandResultCode::SUCCESS);
    const StateHash with_stop = book.state_hash();
    EXPECT_NE(empty, with_stop);
    ASSERT_EQ(move_to(10, 500, 104), CommandResultCode::SUCCESS);
    EXPECT_NE(with_stop, book.state_hash());

    rebuild_book();
    ASSERT_NO_FATAL_FAILURE(print_at(90, 1));
    const StateHash at_90 = book.state_hash();
    rebuild_book();
    ASSERT_NO_FATAL_FAILURE(print_at(91, 1));
    EXPECT_NE(at_90, book.state_hash());
}

TEST_F(BookStop, ASweepReachesASellStopOnItsWayUp) {
    ASSERT_EQ(place(1, 600, OrderAction::ASK, 99, 1), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(2, 600, OrderAction::ASK, 101, 1), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(3, 600, OrderAction::BID, 90, 5, OrderType::GTC, 90),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(stop(10, 500, OrderAction::ASK, 100, 90, 2), CommandResultCode::SUCCESS);

    ASSERT_EQ(place(4, 700, OrderAction::BID, 101, 2, OrderType::IOC, 101),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(types(), (std::vector<T>{T::TRADE, T::TRADE, T::STOP_ACTIVATED_ASK, T::TRADE}));
    EXPECT_EQ(events[3].price, 90);
    EXPECT_TRUE(book.stop_orders().empty());
}

TEST_F(BookStop, AMoveThatTradesReleasesStopsToo) {
    ASSERT_EQ(place(1, 600, OrderAction::ASK, 105, 3), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(2, 700, OrderAction::BID, 100, 1, OrderType::GTC, 105),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(stop(10, 500, OrderAction::BID, 105, 106, 2), CommandResultCode::SUCCESS);

    ASSERT_EQ(move_to(2, 700, 105), CommandResultCode::SUCCESS);
    ASSERT_EQ(types(), (std::vector<T>{T::TRADE, T::STOP_ACTIVATED_BID, T::TRADE}));
    EXPECT_TRUE(book.stop_orders().empty());
}

TEST_F(BookStop, TheNextCommandDoesNotInheritACascadesPrices) {
    ASSERT_EQ(place(1, 600, OrderAction::ASK, 99, 1), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(2, 600, OrderAction::ASK, 100, 1), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(3, 600, OrderAction::ASK, 102, 1), CommandResultCode::SUCCESS);
    ASSERT_EQ(stop(10, 500, OrderAction::BID, 99, 102, 2), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(4, 700, OrderAction::BID, 99, 1, OrderType::IOC, 99),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(book.last_trade_price(), 102);

    ASSERT_EQ(stop(11, 501, OrderAction::ASK, 101, 90, 1), CommandResultCode::SUCCESS);
    EXPECT_TRUE(events.empty());
    EXPECT_EQ(stop_ids(), (std::vector<std::int64_t>{11}));
}

TEST_F(BookStop, TradesInABookWithoutStopsLeaveNoPricesBehind) {
    ASSERT_EQ(place(1, 600, OrderAction::ASK, 100, 1), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(2, 600, OrderAction::ASK, 102, 1), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(3, 700, OrderAction::BID, 102, 2, OrderType::IOC, 102),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(book.last_trade_price(), 102);

    ASSERT_EQ(stop(11, 501, OrderAction::ASK, 101, 90, 1), CommandResultCode::SUCCESS);
    EXPECT_TRUE(events.empty());
    EXPECT_EQ(stop_ids(), (std::vector<std::int64_t>{11}));
}

TEST_F(BookStop, AStopThatFindsNothingStillOpensItsSegment) {
    ASSERT_NO_FATAL_FAILURE(print_at(100, 1));
    ASSERT_EQ(stop(10, 500, OrderAction::BID, 100, 99, 4), CommandResultCode::SUCCESS);
    ASSERT_EQ(types(), (std::vector<T>{T::STOP_ACTIVATED_BID}));
    EXPECT_EQ(bids(), (std::vector<Level>{{99, 4, 1}}));
}

TEST_F(BookStop, ALiquidationClearsTheUsersOrdersAndSweepsUncapped) {
    ASSERT_EQ(place(1, 500, OrderAction::ASK, 120, 2), CommandResultCode::SUCCESS);
    ASSERT_EQ(stop(2, 500, OrderAction::ASK, 50, 40, 1), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(3, 600, OrderAction::BID, 100, 2, OrderType::GTC, 100),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(place(4, 600, OrderAction::BID, 10, 2, OrderType::GTC, 10),
              CommandResultCode::SUCCESS);

    OrderCommand cmd{};
    cmd.command = OrderCommandType::LIQUIDATE;
    cmd.result_code = CommandResultCode::VALID_FOR_MATCHING_ENGINE;
    cmd.uid = 500;
    cmd.symbol = testing::kSymbolId;
    cmd.order_id = 99;
    cmd.action = OrderAction::ASK;
    cmd.size = 5;
    ASSERT_EQ(run(cmd), CommandResultCode::SUCCESS);

    ASSERT_EQ(types(), (std::vector<T>{T::REJECT, T::MASS_CANCEL_ASK, T::MASS_CANCEL_ASK, T::TRADE,
                                       T::TRADE}));
    EXPECT_EQ(events[0].size, 1) << "four found, one rejected";
    EXPECT_EQ(events[0].price, 0) << "a sale with no floor";
    EXPECT_EQ(events[1].matched_order_id, 1);
    EXPECT_EQ(events[2].matched_order_id, 2) << "its stop too";
    EXPECT_EQ(events[4].price, 10) << "down to the worst bid";
    EXPECT_TRUE(book.stop_orders().empty());
    EXPECT_TRUE(bids().empty());
}

TEST_F(BookStop, ALiquidationStopsAtItsWorstPrice) {
    ASSERT_EQ(place(1, 600, OrderAction::ASK, 100, 2), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(2, 600, OrderAction::ASK, 130, 2), CommandResultCode::SUCCESS);

    OrderCommand cmd{};
    cmd.command = OrderCommandType::LIQUIDATE;
    cmd.result_code = CommandResultCode::VALID_FOR_MATCHING_ENGINE;
    cmd.uid = 500;
    cmd.symbol = testing::kSymbolId;
    cmd.action = OrderAction::BID;
    cmd.size = 3;
    cmd.price = 120;
    ASSERT_EQ(run(cmd), CommandResultCode::SUCCESS);
    ASSERT_EQ(types(), (std::vector<T>{T::REJECT, T::TRADE}));
    EXPECT_EQ(events[0].size, 1);
    EXPECT_EQ(events[0].price, 120);
    EXPECT_EQ(events[0].reason, RejectReason::UNFILLED);

    cmd.result_code = CommandResultCode::VALID_FOR_MATCHING_ENGINE;
    cmd.price = 0;
    cmd.size = 3;
    ASSERT_EQ(run(cmd), CommandResultCode::SUCCESS);
    ASSERT_EQ(types(), (std::vector<T>{T::REJECT, T::TRADE}));
    EXPECT_EQ(events[1].price, 130) << "uncapped, a purchase has no ceiling";
    EXPECT_EQ(events[0].size, 1);
    EXPECT_EQ(events[0].price, std::numeric_limits<std::int64_t>::max());
}

TEST_F(BookStop, ALiquidationTheRiskEngineRefusedChangesNothing) {
    ASSERT_EQ(place(1, 500, OrderAction::ASK, 120, 2), CommandResultCode::SUCCESS);
    OrderCommand cmd{};
    cmd.command = OrderCommandType::LIQUIDATE;
    cmd.result_code = CommandResultCode::RISK_LIQUIDATION_NOT_REQUIRED;
    cmd.uid = 500;
    cmd.symbol = testing::kSymbolId;
    cmd.size = 5;
    EXPECT_EQ(run(cmd), CommandResultCode::RISK_LIQUIDATION_NOT_REQUIRED);
    EXPECT_TRUE(events.empty());
    EXPECT_EQ(book.order_count(), 1U);
}

TEST_F(BookStop, ALiquidationsTradesReleaseStops) {
    ASSERT_EQ(place(1, 600, OrderAction::BID, 100, 5, OrderType::GTC, 100),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(stop(2, 700, OrderAction::ASK, 100, 90, 1), CommandResultCode::SUCCESS);
    OrderCommand cmd{};
    cmd.command = OrderCommandType::LIQUIDATE;
    cmd.result_code = CommandResultCode::VALID_FOR_MATCHING_ENGINE;
    cmd.uid = 500;
    cmd.symbol = testing::kSymbolId;
    cmd.action = OrderAction::ASK;
    cmd.size = 2;
    ASSERT_EQ(run(cmd), CommandResultCode::SUCCESS);
    ASSERT_EQ(types(), (std::vector<T>{T::TRADE, T::STOP_ACTIVATED_ASK, T::TRADE}));
}

TEST_F(BookStop, RestoringAStopRefusesAnIdInUseAndTriggersNothing) {
    ASSERT_EQ(place(1, 600, OrderAction::ASK, 105, 3), CommandResultCode::SUCCESS);
    const StopOrder taken{.order_id = 1,
                          .uid = 500,
                          .stop_price = 105,
                          .price = 106,
                          .size = 2,
                          .action = OrderAction::BID};
    EXPECT_FALSE(book.restore_stop(taken));
    StopOrder fresh = taken;
    fresh.order_id = 2;
    EXPECT_FALSE(book.restore_stop(StopOrder{.order_id = 3, .stop_price = 1, .size = 0}));
    StopOrder plain = fresh;
    plain.type = OrderType::GTC;
    EXPECT_FALSE(book.restore_stop(plain));
    ASSERT_TRUE(book.restore_stop(fresh));
    EXPECT_FALSE(book.restore_stop(fresh)) << "once";
    EXPECT_EQ(stop_ids(), (std::vector<std::int64_t>{2}));
    EXPECT_TRUE(book.validate_internal_state());

    book.restore_last_trade_price(110);
    EXPECT_FALSE(book.validate_internal_state()) << "a stop the last trade reached cannot wait";
}

} // namespace
} // namespace oeme::core
