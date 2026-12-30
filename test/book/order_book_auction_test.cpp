// SPDX-License-Identifier: Apache-2.0

#include "support/book_fixture.hpp"

#include <algorithm>
#include <cstdint>
#include <limits>
#include <vector>

namespace oeme::core {
namespace {

using testing::BookFixture;
using testing::Level;
using Type = MatcherEventType;

#ifndef OEME_BOOK_UNDER_TEST
#define OEME_BOOK_UNDER_TEST OrderBookNaive
#endif

class BookAuction : public BookFixture<OEME_BOOK_UNDER_TEST> {
protected:
    static constexpr std::int64_t kAsker = 600;
    static constexpr std::int64_t kBidder = 500;
    static constexpr std::int64_t kReserve = 1'000'000;

    CommandResultCode put(std::int64_t id,
                          OrderAction action,
                          std::int64_t price,
                          std::int64_t size,
                          OrderType type = OrderType::GTC,
                          std::int64_t display = 0,
                          bool post_only = false) {
        const bool bid = action == OrderAction::BID;
        OrderCommand cmd = place_command(id, bid ? kBidder : kAsker, action, price, size, type,
                                         bid ? kReserve : 0);
        cmd.timestamp = id;
        cmd.display_size = display;
        cmd.post_only = post_only;
        return run(cmd);
    }
    CommandResultCode ask(std::int64_t id, std::int64_t price, std::int64_t size) {
        return put(id, OrderAction::ASK, price, size);
    }
    CommandResultCode bid(std::int64_t id, std::int64_t price, std::int64_t size) {
        return put(id, OrderAction::BID, price, size);
    }

    CommandResultCode stop_bid(std::int64_t id,
                               std::int64_t stop,
                               std::int64_t limit,
                               std::int64_t size) {
        OrderCommand cmd = place_command(id, kBidder, OrderAction::BID, limit, size,
                                         OrderType::STOP_LIMIT, kReserve);
        cmd.timestamp = id;
        cmd.stop_price = stop;
        return run(cmd);
    }

    CommandResultCode status(SymbolStatus to) { return status_code(to_code(to)); }
    CommandResultCode status_code(std::int64_t code) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::SET_SYMBOL_STATUS;
        cmd.symbol = testing::kSymbolId;
        cmd.size = code;
        return run(cmd);
    }

    CommandResultCode uncross(SymbolStatus after = SymbolStatus::TRADING) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::UNCROSS;
        cmd.symbol = testing::kSymbolId;
        cmd.size = to_code(after);
        return run(cmd);
    }

    CommandResultCode halt(std::int64_t bps, std::int64_t auction_ns, std::int64_t every_ns = 0) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::SET_VOLATILITY_HALT;
        cmd.symbol = testing::kSymbolId;
        cmd.price = bps;
        cmd.size = auction_ns;
        cmd.order_id = every_ns;
        return run(cmd);
    }

    CommandResultCode tick(std::int64_t time) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::TIME_TICK;
        cmd.symbol = testing::kSymbolId;
        cmd.timestamp = time;
        return run(cmd);
    }

    void print_at(std::int64_t price) {
        ASSERT_EQ(ask(900, price, 1), CommandResultCode::SUCCESS);
        ASSERT_EQ(bid(901, price, 1), CommandResultCode::SUCCESS);
        ASSERT_EQ(book.last_trade_price(), price);
    }

    [[nodiscard]] std::vector<MatcherTradeEvent> trades() const {
        std::vector<MatcherTradeEvent> out;
        for (const MatcherTradeEvent& e : events) {
            if (e.event_type == Type::TRADE) {
                out.push_back(e);
            }
        }
        return out;
    }

    [[nodiscard]] bool has_event(Type type) const {
        return std::ranges::any_of(
            events, [type](const MatcherTradeEvent& e) { return e.event_type == type; });
    }

    [[nodiscard]] bool is_pending_stop(std::int64_t id) const {
        return std::ranges::any_of(book.stop_orders(),
                                   [id](const StopOrder& s) { return s.order_id == id; });
    }
};

TEST_F(BookAuction, AnAuctionRestsCrossedOrdersAndMatchesNothing) {
    ASSERT_EQ(ask(1, 100, 10), CommandResultCode::SUCCESS);
    ASSERT_EQ(status(SymbolStatus::AUCTION), CommandResultCode::SUCCESS);
    EXPECT_EQ(book.status(), SymbolStatus::AUCTION);

    ASSERT_EQ(bid(2, 105, 4), CommandResultCode::SUCCESS);
    EXPECT_TRUE(events.empty()) << "nothing trades in an auction";
    EXPECT_EQ(asks(), (std::vector<Level>{{100, 10, 1}}));
    EXPECT_EQ(bids(), (std::vector<Level>{{105, 4, 1}}));

    ASSERT_EQ(put(3, OrderAction::ASK, 99, 2, OrderType::GTC, 0, /*post_only=*/true),
              CommandResultCode::SUCCESS);
    EXPECT_TRUE(events.empty());
    EXPECT_TRUE(order(3).has_value());
}

TEST_F(BookAuction, ImmediateAndMarketOrdersAreRejectedInAnAuction) {
    ASSERT_EQ(ask(1, 100, 10), CommandResultCode::SUCCESS);
    ASSERT_EQ(status(SymbolStatus::AUCTION), CommandResultCode::SUCCESS);
    std::int64_t id = 10;
    for (const OrderType type : {OrderType::IOC, OrderType::IOC_BUDGET, OrderType::FOK,
                                 OrderType::FOK_BUDGET, OrderType::MARKET}) {
        const bool budget = type == OrderType::FOK_BUDGET || type == OrderType::IOC_BUDGET;
        const std::int64_t price = budget ? 10 * 105 : type == OrderType::MARKET ? 0 : 105;
        ASSERT_EQ(put(++id, OrderAction::BID, price, 3, type), CommandResultCode::SUCCESS)
            << name(type);
        ASSERT_EQ(events.size(), 1U) << name(type);
        EXPECT_EQ(events[0].event_type, Type::REJECT) << name(type);
        EXPECT_EQ(events[0].reason, RejectReason::AUCTION) << name(type);
        EXPECT_NE(events[0].reason, RejectReason::UNSUPPORTED_ORDER_TYPE) << name(type);
        EXPECT_EQ(events[0].size, 3) << name(type);
        EXPECT_FALSE(order(id).has_value()) << name(type) << " rested";
    }
    EXPECT_EQ(asks(), (std::vector<Level>{{100, 10, 1}})) << "nothing traded";
    EXPECT_TRUE(bids().empty());
}

TEST_F(BookAuction, AStopIsAcceptedInAnAuctionAndWaits) {
    print_at(100);
    ASSERT_EQ(status(SymbolStatus::AUCTION), CommandResultCode::SUCCESS);
    ASSERT_EQ(stop_bid(5, 90, 120, 2), CommandResultCode::SUCCESS);
    EXPECT_TRUE(is_pending_stop(5)) << "reached by the last trade, yet no stop goes off";
    EXPECT_FALSE(has_event(Type::STOP_ACTIVATED_BID));
}

TEST_F(BookAuction, AMovedOrderMayCrossInAnAuction) {
    ASSERT_EQ(ask(1, 100, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(bid(2, 90, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(status(SymbolStatus::AUCTION), CommandResultCode::SUCCESS);
    ASSERT_EQ(move_to(2, kBidder, 110), CommandResultCode::SUCCESS);
    EXPECT_FALSE(has_event(Type::TRADE));
    EXPECT_EQ(order(2)->price, 110);
    EXPECT_EQ(asks(), (std::vector<Level>{{100, 5, 1}}));
}

TEST_F(BookAuction, ACrossedBookCannotBeSetTradingOnlyUncrossed) {
    ASSERT_EQ(status(SymbolStatus::AUCTION), CommandResultCode::SUCCESS);
    ASSERT_EQ(ask(1, 100, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(bid(2, 101, 5), CommandResultCode::SUCCESS);
    EXPECT_EQ(status(SymbolStatus::TRADING), CommandResultCode::SYMBOL_MGMT_INVALID_STATUS);
    EXPECT_EQ(book.status(), SymbolStatus::AUCTION);

    ASSERT_EQ(cancel(2, kBidder), CommandResultCode::SUCCESS);
    EXPECT_EQ(status(SymbolStatus::TRADING), CommandResultCode::SUCCESS)
        << "a book that does not cross may simply resume";
}

TEST_F(BookAuction, DelistedIsNeverLeftAndRefusesOrders) {
    ASSERT_EQ(ask(1, 100, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(status(SymbolStatus::DELISTED), CommandResultCode::SUCCESS);
    for (const SymbolStatus to : {SymbolStatus::TRADING, SymbolStatus::HALTED, SymbolStatus::CLOSED,
                                  SymbolStatus::AUCTION}) {
        EXPECT_EQ(status(to), CommandResultCode::SYMBOL_MGMT_INVALID_STATUS) << name(to);
        EXPECT_EQ(book.status(), SymbolStatus::DELISTED);
    }
    EXPECT_EQ(status(SymbolStatus::DELISTED), CommandResultCode::SUCCESS) << "setting it again";

    ASSERT_EQ(bid(2, 100, 3), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].reason, RejectReason::SYMBOL_HALTED);
    EXPECT_EQ(cancel(1, kAsker), CommandResultCode::SUCCESS) << "orders may still go";
    EXPECT_EQ(uncross(), CommandResultCode::SYMBOL_MGMT_INVALID_STATUS);
}

TEST_F(BookAuction, StatusCodesBeyondDelistedNameNothing) {
    for (const std::int64_t code : {5, 9, -1}) {
        EXPECT_EQ(status_code(code), CommandResultCode::SYMBOL_MGMT_INVALID_STATUS) << code;
    }
}

TEST_F(BookAuction, AnUncrossClearsAtThePriceOfMostVolumeInPriceTimeOrder) {
    ASSERT_EQ(status(SymbolStatus::AUCTION), CommandResultCode::SUCCESS);
    ASSERT_EQ(ask(1, 100, 10), CommandResultCode::SUCCESS);
    ASSERT_EQ(ask(2, 101, 10), CommandResultCode::SUCCESS);
    ASSERT_EQ(bid(3, 102, 15), CommandResultCode::SUCCESS);
    ASSERT_EQ(bid(4, 99, 5), CommandResultCode::SUCCESS);

    const ClearingPoint point = book.clearing_point();
    EXPECT_EQ(point.price, 101);
    EXPECT_EQ(point.volume, 15);
    EXPECT_EQ(point.imbalance, 5);

    ASSERT_EQ(uncross(), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 5U);
    EXPECT_EQ(events[0].event_type, Type::UNCROSS_BID);
    EXPECT_EQ(events[0].matched_order_id, 3);
    EXPECT_EQ(events[0].matched_order_uid, kBidder);
    EXPECT_EQ(events[0].size, 10);
    EXPECT_EQ(events[0].price, 102) << "the marker carries the taker's level";
    EXPECT_EQ(events[1].event_type, Type::TRADE);
    EXPECT_EQ(events[1].matched_order_id, 1);
    EXPECT_EQ(events[1].price, 101);
    EXPECT_EQ(events[1].size, 10);
    EXPECT_TRUE(events[1].matched_order_completed);
    EXPECT_FALSE(events[1].active_order_completed);
    EXPECT_EQ(events[1].bidder_hold_price, kReserve);
    EXPECT_EQ(events[2].event_type, Type::UNCROSS_BID);
    EXPECT_EQ(events[3].event_type, Type::TRADE);
    EXPECT_EQ(events[3].matched_order_id, 2);
    EXPECT_EQ(events[3].size, 5);
    EXPECT_FALSE(events[3].matched_order_completed);
    EXPECT_TRUE(events[3].active_order_completed);
    EXPECT_EQ(events[4].event_type, Type::STATUS_CHANGED);
    EXPECT_EQ(events[4].size, to_code(SymbolStatus::TRADING));

    EXPECT_EQ(book.status(), SymbolStatus::TRADING);
    EXPECT_EQ(book.last_trade_price(), 101);
    EXPECT_EQ(asks(), (std::vector<Level>{{101, 5, 1}}));
    EXPECT_EQ(bids(), (std::vector<Level>{{99, 5, 1}}));
    EXPECT_EQ(order(2)->filled, 5) << "a partly filled order keeps its place";
}

TEST_F(BookAuction, TheSmallerImbalanceBreaksAVolumeTie) {
    ASSERT_EQ(status(SymbolStatus::AUCTION), CommandResultCode::SUCCESS);
    ASSERT_EQ(ask(1, 100, 10), CommandResultCode::SUCCESS);
    ASSERT_EQ(bid(2, 101, 10), CommandResultCode::SUCCESS);
    ASSERT_EQ(bid(3, 100, 5), CommandResultCode::SUCCESS);
    EXPECT_EQ(book.clearing_point().price, 101);
    EXPECT_EQ(book.clearing_point().imbalance, 0);
    ASSERT_EQ(uncross(), CommandResultCode::SUCCESS);
    for (const MatcherTradeEvent& trade : trades()) {
        EXPECT_EQ(trade.price, 101);
    }
}

TEST_F(BookAuction, TheReferencePriceBreaksATie) {
    ASSERT_EQ(status(SymbolStatus::AUCTION), CommandResultCode::SUCCESS);
    ASSERT_EQ(ask(1, 100, 10), CommandResultCode::SUCCESS);
    ASSERT_EQ(bid(2, 104, 10), CommandResultCode::SUCCESS);
    EXPECT_EQ(book.clearing_point().price, 100);
    ASSERT_EQ(cancel(1, kAsker), CommandResultCode::SUCCESS);
    ASSERT_EQ(cancel(2, kBidder), CommandResultCode::SUCCESS);

    ASSERT_EQ(status(SymbolStatus::TRADING), CommandResultCode::SUCCESS);
    print_at(102);
    ASSERT_EQ(status(SymbolStatus::AUCTION), CommandResultCode::SUCCESS);
    ASSERT_EQ(ask(3, 100, 10), CommandResultCode::SUCCESS);
    ASSERT_EQ(bid(4, 104, 10), CommandResultCode::SUCCESS);
    EXPECT_EQ(book.clearing_point().price, 102);
    ASSERT_EQ(uncross(), CommandResultCode::SUCCESS);
    ASSERT_EQ(trades().size(), 1U);
    EXPECT_EQ(trades()[0].price, 102);
    EXPECT_EQ(book.auction().reference_price, 102) << "the clearing price becomes the reference";
}

TEST_F(BookAuction, APostOnlyOrderIsTheMakerOfAnUncrossFill) {
    ASSERT_EQ(status(SymbolStatus::AUCTION), CommandResultCode::SUCCESS);
    ASSERT_EQ(bid(1, 105, 4), CommandResultCode::SUCCESS);
    ASSERT_EQ(put(2, OrderAction::ASK, 100, 4, OrderType::GTC, 0, /*post_only=*/true),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(uncross(), CommandResultCode::SUCCESS);
    ASSERT_GE(events.size(), 2U);
    EXPECT_EQ(events[0].event_type, Type::UNCROSS_BID);
    EXPECT_EQ(events[0].matched_order_id, 1);
    EXPECT_EQ(events[1].matched_order_id, 2);
}

TEST_F(BookAuction, OnATimeTieTheAskTakes) {
    ASSERT_EQ(status(SymbolStatus::AUCTION), CommandResultCode::SUCCESS);
    OrderCommand a = place_command(1, kAsker, OrderAction::ASK, 100, 3);
    OrderCommand b = place_command(2, kBidder, OrderAction::BID, 101, 3, OrderType::GTC, kReserve);
    a.timestamp = b.timestamp = 7;
    ASSERT_EQ(run(a), CommandResultCode::SUCCESS);
    ASSERT_EQ(run(b), CommandResultCode::SUCCESS);
    ASSERT_EQ(uncross(), CommandResultCode::SUCCESS);
    EXPECT_EQ(events[0].event_type, Type::UNCROSS_ASK);
    EXPECT_EQ(events[0].matched_order_id, 1);
}

TEST_F(BookAuction, AnIcebergTradesItsHiddenLotsAndShowsAFreshSliceInPlace) {
    ASSERT_EQ(status(SymbolStatus::AUCTION), CommandResultCode::SUCCESS);
    ASSERT_EQ(put(1, OrderAction::ASK, 100, 30, OrderType::GTC, /*display=*/5),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(ask(2, 100, 4), CommandResultCode::SUCCESS);
    ASSERT_EQ(bid(3, 100, 20), CommandResultCode::SUCCESS);
    EXPECT_EQ(book.clearing_point().volume, 20) << "hidden lots count";
    ASSERT_EQ(uncross(), CommandResultCode::SUCCESS);
    ASSERT_EQ(trades().size(), 1U);
    EXPECT_EQ(trades()[0].matched_order_id, 1) << "the iceberg keeps the head of its level";
    EXPECT_EQ(trades()[0].size, 20);
    EXPECT_EQ(order(1)->filled, 20);
    EXPECT_EQ(asks(), (std::vector<Level>{{100, 9, 2}})) << "a slice of 5, then order 2's 4";
}

TEST_F(BookAuction, AnUncrossOfABookThatDoesNotCrossOnlyChangesTheStatus) {
    ASSERT_EQ(status(SymbolStatus::AUCTION), CommandResultCode::SUCCESS);
    ASSERT_EQ(ask(1, 100, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(bid(2, 99, 5), CommandResultCode::SUCCESS);
    EXPECT_EQ(book.clearing_point().volume, 0);
    ASSERT_EQ(uncross(), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, Type::STATUS_CHANGED);
    EXPECT_EQ(book.status(), SymbolStatus::TRADING);
}

TEST_F(BookAuction, AnUncrossMayLeaveTheSymbolInTheAuction) {
    ASSERT_EQ(status(SymbolStatus::AUCTION), CommandResultCode::SUCCESS);
    ASSERT_EQ(ask(1, 100, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(bid(2, 100, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(uncross(SymbolStatus::AUCTION), CommandResultCode::SUCCESS);
    EXPECT_EQ(trades().size(), 1U);
    EXPECT_FALSE(has_event(Type::STATUS_CHANGED)) << "the status did not change";
    EXPECT_EQ(book.status(), SymbolStatus::AUCTION);
    ASSERT_EQ(bid(3, 101, 1), CommandResultCode::SUCCESS);
    EXPECT_TRUE(events.empty()) << "still nothing matches";
}

TEST_F(BookAuction, AnUncrossOutsideAnAuctionOrToAnotherStatusIsRefused) {
    EXPECT_EQ(uncross(), CommandResultCode::SYMBOL_MGMT_INVALID_STATUS) << "not in an auction";
    ASSERT_EQ(status(SymbolStatus::AUCTION), CommandResultCode::SUCCESS);
    for (const SymbolStatus after :
         {SymbolStatus::HALTED, SymbolStatus::CLOSED, SymbolStatus::DELISTED}) {
        EXPECT_EQ(uncross(after), CommandResultCode::SYMBOL_MGMT_INVALID_STATUS) << name(after);
        EXPECT_EQ(book.status(), SymbolStatus::AUCTION);
    }
}

TEST_F(BookAuction, StopsTheClearingPriceReachedGoOffAfterTheUncross) {
    print_at(100);
    ASSERT_EQ(stop_bid(5, 103, 110, 2), CommandResultCode::SUCCESS);
    ASSERT_TRUE(is_pending_stop(5));
    ASSERT_EQ(status(SymbolStatus::AUCTION), CommandResultCode::SUCCESS);
    ASSERT_EQ(ask(1, 104, 6), CommandResultCode::SUCCESS);
    ASSERT_EQ(bid(2, 104, 4), CommandResultCode::SUCCESS);
    ASSERT_EQ(uncross(), CommandResultCode::SUCCESS);
    EXPECT_TRUE(has_event(Type::STOP_ACTIVATED_BID));
    EXPECT_FALSE(is_pending_stop(5));
    EXPECT_EQ(asks(), (std::vector<Level>{})) << "the stop took the two lots left";
}

TEST_F(BookAuction, TheAuctionStateIsInTheStateHash) {
    const StateHash before = book.state_hash();
    ASSERT_EQ(halt(100, 50, 10), CommandResultCode::SUCCESS);
    EXPECT_NE(book.state_hash(), before);
    EXPECT_EQ(book.auction().halt_bps, 100);
    EXPECT_EQ(book.auction().halt_auction_ns, 50);
    EXPECT_EQ(book.auction().reference_every_ns, 10);
}

class BookHalt : public BookAuction {
protected:
    void SetUp() override {
        print_at(10'000);
        ASSERT_EQ(halt(100, 50), CommandResultCode::SUCCESS);
        ASSERT_EQ(book.auction().reference_price, 10'000);
    }
};

TEST_F(BookHalt, ATradeBeyondTheFarEdgeStartsAnAuctionInstead) {
    ASSERT_EQ(ask(1, 10'050, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(ask(2, 10'200, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(bid(3, 10'300, 10), CommandResultCode::SUCCESS);
    ASSERT_EQ(trades().size(), 1U) << "what traded inside the band stands";
    EXPECT_EQ(trades()[0].price, 10'050);
    EXPECT_EQ(events.back().event_type, Type::STATUS_CHANGED);
    EXPECT_EQ(events.back().size, to_code(SymbolStatus::AUCTION));
    EXPECT_EQ(book.status(), SymbolStatus::AUCTION);
    EXPECT_EQ(book.auction().auction_end, 50);
    EXPECT_EQ(order(3)->filled, 5) << "the remainder rests, crossed";
    EXPECT_EQ(bids(), (std::vector<Level>{{10'300, 5, 1}}));
    EXPECT_EQ(asks(), (std::vector<Level>{{10'200, 5, 1}}));
}

TEST_F(BookHalt, AMakerAlreadyBeyondTheNearEdgeStartsAnAuction) {
    ASSERT_EQ(ask(1, 10'200, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(bid(2, 10'300, 5), CommandResultCode::SUCCESS);
    EXPECT_TRUE(trades().empty());
    EXPECT_EQ(book.status(), SymbolStatus::AUCTION);
    EXPECT_TRUE(order(2).has_value());
}

TEST_F(BookHalt, AnImmediateOrdersRemainderIsRejectedWhenItTrips) {
    ASSERT_EQ(ask(1, 10'050, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(ask(2, 10'200, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(put(3, OrderAction::BID, 10'300, 10, OrderType::IOC), CommandResultCode::SUCCESS);
    ASSERT_FALSE(events.empty());
    EXPECT_EQ(events[0].event_type, Type::REJECT);
    EXPECT_EQ(events[0].reason, RejectReason::UNFILLED);
    EXPECT_EQ(events[0].size, 5);
    EXPECT_EQ(book.status(), SymbolStatus::AUCTION);
    EXPECT_FALSE(order(3).has_value());
}

TEST_F(BookHalt, ATakerWhoseLimitStopsInsideTheBandDoesNotTrip) {
    ASSERT_EQ(ask(1, 10'050, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(ask(2, 10'200, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(bid(3, 10'100, 10), CommandResultCode::SUCCESS);
    EXPECT_EQ(trades().size(), 1U);
    EXPECT_EQ(book.status(), SymbolStatus::TRADING);
    EXPECT_EQ(bids(), (std::vector<Level>{{10'100, 5, 1}}));
}

TEST_F(BookHalt, ASellerIsHeldToTheLowerEdge) {
    ASSERT_EQ(bid(1, 9'950, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(bid(2, 9'800, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(ask(3, 9'700, 10), CommandResultCode::SUCCESS);
    ASSERT_EQ(trades().size(), 1U);
    EXPECT_EQ(trades()[0].price, 9'950);
    EXPECT_EQ(book.status(), SymbolStatus::AUCTION);
}

TEST_F(BookHalt, AFillOrKillCountsOnlyTheVolumeInsideTheBand) {
    ASSERT_EQ(ask(1, 10'050, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(ask(2, 10'200, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(put(3, OrderAction::BID, 10'300, 10, OrderType::FOK), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].reason, RejectReason::FILL_CONDITION);
    EXPECT_EQ(book.status(), SymbolStatus::TRADING) << "refused whole, nothing printed";

    ASSERT_EQ(put(4, OrderAction::BID, 10 * 10'300, 10, OrderType::FOK_BUDGET),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].reason, RejectReason::FILL_CONDITION);
    EXPECT_EQ(book.status(), SymbolStatus::TRADING);

    ASSERT_EQ(put(5, OrderAction::BID, 10'300, 5, OrderType::FOK), CommandResultCode::SUCCESS);
    EXPECT_EQ(trades().size(), 1U) << "what the band holds fills";
}

TEST_F(BookHalt, ATickAtTheEndUncrossesBackToTrading) {
    ASSERT_EQ(ask(1, 10'200, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(bid(2, 10'300, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(book.status(), SymbolStatus::AUCTION);

    ASSERT_EQ(tick(49), CommandResultCode::SUCCESS);
    EXPECT_EQ(book.status(), SymbolStatus::AUCTION);
    EXPECT_TRUE(trades().empty());

    ASSERT_EQ(tick(50), CommandResultCode::SUCCESS);
    EXPECT_EQ(book.status(), SymbolStatus::TRADING);
    ASSERT_EQ(trades().size(), 1U);
    EXPECT_EQ(trades()[0].price, 10'200) << "the price nearest the reference";
    EXPECT_TRUE(has_event(Type::UNCROSS_BID));
    EXPECT_EQ(events.back().event_type, Type::STATUS_CHANGED);
    EXPECT_EQ(book.auction().reference_price, 10'200);
    EXPECT_EQ(book.auction().auction_end, 0);
}

TEST_F(BookHalt, AnAuctionLongerThanBookTimeEndsAtTheLastInstantNotAtOnce) {
    // `now + M` saturates: an M past the end of book time leaves the auction to an UNCROSS.
    ASSERT_EQ(tick(1'000), CommandResultCode::SUCCESS);
    ASSERT_EQ(halt(100, std::numeric_limits<std::int64_t>::max()), CommandResultCode::SUCCESS);
    ASSERT_EQ(ask(1, 10'200, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(bid(2, 10'300, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(book.status(), SymbolStatus::AUCTION);
    EXPECT_EQ(book.auction().auction_end, std::numeric_limits<std::int64_t>::max());

    ASSERT_EQ(tick(1'001), CommandResultCode::SUCCESS);
    EXPECT_EQ(book.status(), SymbolStatus::AUCTION) << "the auction ended at once";
    EXPECT_TRUE(trades().empty());
    ASSERT_EQ(tick(std::numeric_limits<std::int64_t>::max() - 1), CommandResultCode::SUCCESS);
    EXPECT_EQ(book.status(), SymbolStatus::AUCTION);

    ASSERT_EQ(uncross(), CommandResultCode::SUCCESS);
    EXPECT_EQ(book.status(), SymbolStatus::TRADING);
    EXPECT_EQ(trades().size(), 1U);
}

TEST_F(BookHalt, AStatusSetByHandClearsTheTimedEnd) {
    ASSERT_EQ(ask(1, 10'200, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(bid(2, 10'300, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(cancel(2, kBidder), CommandResultCode::SUCCESS);
    ASSERT_EQ(status(SymbolStatus::HALTED), CommandResultCode::SUCCESS);
    EXPECT_EQ(book.auction().auction_end, 0);
    ASSERT_EQ(tick(100), CommandResultCode::SUCCESS);
    EXPECT_EQ(book.status(), SymbolStatus::HALTED);
}

TEST_F(BookHalt, AStopRunCutShortByATripKeepsTheStopsNotYetRun) {
    ASSERT_EQ(stop_bid(20, 10'030, 10'300, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(stop_bid(21, 10'030, 10'300, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(ask(1, 10'040, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(ask(2, 10'200, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(bid(3, 10'040, 5), CommandResultCode::SUCCESS);

    EXPECT_EQ(book.status(), SymbolStatus::AUCTION);
    EXPECT_NE(is_pending_stop(20), is_pending_stop(21)) << "one ran, the other waits";
    const std::int64_t ran = is_pending_stop(20) ? 21 : 20;
    const std::int64_t waits = 41 - ran;
    EXPECT_TRUE(order(ran).has_value()) << "the stop that ran rests, crossed";

    ASSERT_EQ(tick(50), CommandResultCode::SUCCESS);
    EXPECT_EQ(book.status(), SymbolStatus::TRADING);
    EXPECT_FALSE(is_pending_stop(waits));
    EXPECT_TRUE(has_event(Type::STOP_ACTIVATED_BID));
}

TEST_F(BookHalt, ABandOfZeroTurnsTheHaltOff) {
    ASSERT_EQ(halt(0, 50), CommandResultCode::SUCCESS);
    ASSERT_EQ(ask(1, 10'050, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(ask(2, 10'200, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(bid(3, 10'300, 10), CommandResultCode::SUCCESS);
    EXPECT_EQ(trades().size(), 2U);
    EXPECT_EQ(book.status(), SymbolStatus::TRADING);
}

TEST_F(BookHalt, ASettingOutOfRangeIsRefused) {
    EXPECT_EQ(halt(10'001, 50), CommandResultCode::SYMBOL_MGMT_INVALID_RULE);
    EXPECT_EQ(halt(-1, 50), CommandResultCode::SYMBOL_MGMT_INVALID_RULE);
    EXPECT_EQ(halt(100, -1), CommandResultCode::SYMBOL_MGMT_INVALID_RULE);
    EXPECT_EQ(halt(100, 50, -1), CommandResultCode::SYMBOL_MGMT_INVALID_RULE);
    EXPECT_EQ(book.auction().halt_bps, 100) << "the setting in force stays";
}

TEST_F(BookAuction, NoHaltWithoutAReferencePrice) {
    ASSERT_EQ(halt(100, 50), CommandResultCode::SUCCESS);
    EXPECT_EQ(book.auction().reference_price, 0) << "no trade yet";
    ASSERT_EQ(ask(1, 10'050, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(ask(2, 20'000, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(bid(3, 30'000, 10), CommandResultCode::SUCCESS);
    EXPECT_EQ(trades().size(), 2U);
    EXPECT_EQ(book.status(), SymbolStatus::TRADING);
}

TEST_F(BookAuction, ATickTakesTheReferenceFromTheLastTradeEachInterval) {
    ASSERT_EQ(halt(100, 50, /*every_ns=*/10), CommandResultCode::SUCCESS);
    print_at(10'000);
    ASSERT_EQ(tick(1), CommandResultCode::SUCCESS);
    EXPECT_EQ(book.auction().reference_price, 10'000) << "none yet: taken at once";
    ASSERT_EQ(ask(1, 10'050, 1), CommandResultCode::SUCCESS);
    ASSERT_EQ(bid(2, 10'050, 1), CommandResultCode::SUCCESS);
    ASSERT_EQ(tick(5), CommandResultCode::SUCCESS);
    EXPECT_EQ(book.auction().reference_price, 10'000) << "not due yet";
    ASSERT_EQ(tick(11), CommandResultCode::SUCCESS);
    EXPECT_EQ(book.auction().reference_price, 10'050);
    EXPECT_EQ(book.auction().reference_time, 11);
}

class BookAuctionFlags : public BookAuction {
protected:
    CommandResultCode flagged(std::int64_t id,
                              OrderAction action,
                              std::int64_t price,
                              std::int64_t size,
                              std::uint8_t flags) {
        const bool is_bid = action == OrderAction::BID;
        OrderCommand cmd = place_command(id, is_bid ? kBidder : kAsker, action, price, size,
                                         OrderType::GTC, is_bid ? kReserve : 0);
        cmd.timestamp = id;
        cmd.order_flags = flags;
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

    CommandResultCode increase(std::int64_t id, std::int64_t uid, std::int64_t by) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::INCREASE_ORDER;
        cmd.result_code = CommandResultCode::VALID_FOR_MATCHING_ENGINE;
        cmd.order_id = id;
        cmd.uid = uid;
        cmd.symbol = testing::kSymbolId;
        cmd.action = OrderAction::ASK;
        cmd.size = by;
        return run(cmd);
    }

    [[nodiscard]] std::vector<std::int64_t> expired_ids() const {
        std::vector<std::int64_t> out;
        for (const MatcherTradeEvent& e : events) {
            if (e.event_type == Type::EXPIRED_ASK || e.event_type == Type::EXPIRED_BID) {
                out.push_back(e.matched_order_id);
            }
        }
        return out;
    }
};

TEST_F(BookAuctionFlags, ADayOrderPlacedInAnAuctionIsRemovedAtTheEndOfDay) {
    ASSERT_EQ(status(SymbolStatus::AUCTION), CommandResultCode::SUCCESS);
    ASSERT_EQ(flagged(1, OrderAction::ASK, 101, 4, order_flags::kDay), CommandResultCode::SUCCESS);
    ASSERT_EQ(ask(2, 102, 3), CommandResultCode::SUCCESS);
    ASSERT_EQ(flagged(3, OrderAction::BID, 95, 2, order_flags::kDay), CommandResultCode::SUCCESS);
    ASSERT_TRUE(events.empty()) << "nothing trades in an auction";

    end_of_day();

    EXPECT_EQ(expired_ids(), (std::vector<std::int64_t>{1, 3})) << "the DAY orders, asks first";
    ASSERT_EQ(events.size(), 2U);
    EXPECT_EQ(events[0].event_type, Type::EXPIRED_ASK);
    EXPECT_EQ(events[0].size, 4);
    EXPECT_EQ(events[1].event_type, Type::EXPIRED_BID);
    EXPECT_EQ(events[1].bidder_hold_price, kReserve) << "the hold to give back";
    EXPECT_FALSE(order(1).has_value());
    EXPECT_FALSE(order(3).has_value());
    EXPECT_TRUE(order(2).has_value()) << "a plain order placed beside them stays";
    EXPECT_EQ(asks(), (std::vector<Level>{{102, 3, 1}}));
    EXPECT_TRUE(bids().empty());
    EXPECT_EQ(book.status(), SymbolStatus::AUCTION);
}

TEST_F(BookAuctionFlags, ADayOrderLeftAfterAnUncrossIsStillADayOrder) {
    ASSERT_EQ(status(SymbolStatus::AUCTION), CommandResultCode::SUCCESS);
    ASSERT_EQ(flagged(1, OrderAction::ASK, 100, 10, order_flags::kDay), CommandResultCode::SUCCESS);
    ASSERT_EQ(bid(2, 100, 4), CommandResultCode::SUCCESS);
    ASSERT_EQ(uncross(), CommandResultCode::SUCCESS);
    ASSERT_EQ(trades().size(), 1U);
    EXPECT_EQ(trades()[0].matched_order_id, 1) << "the DAY ask is the maker";
    ASSERT_TRUE(order(1).has_value());
    EXPECT_EQ(order(1)->filled, 4);
    EXPECT_TRUE(order(1)->day()) << "the uncross filled it in place, flags and all";
    EXPECT_EQ(book.status(), SymbolStatus::TRADING);

    end_of_day();
    EXPECT_EQ(expired_ids(), (std::vector<std::int64_t>{1}));
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].size, 6) << "what was left of it";
    EXPECT_FALSE(order(1).has_value());
    EXPECT_TRUE(asks().empty());
}

TEST_F(BookAuctionFlags, AReduceOnlyOrderPlacedInAnAuctionRefusesAnIncrease) {
    ASSERT_EQ(status(SymbolStatus::AUCTION), CommandResultCode::SUCCESS);
    ASSERT_EQ(flagged(1, OrderAction::ASK, 101, 5, order_flags::kReduceOnly),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(ask(2, 101, 5), CommandResultCode::SUCCESS);
    ASSERT_TRUE(order(1).has_value());
    EXPECT_TRUE(order(1)->reduce_only());

    EXPECT_EQ(increase(1, kAsker, 2), CommandResultCode::MATCHING_SIZE_INCREASE_REFUSED)
        << "more lots could open a position";
    EXPECT_EQ(order(1)->size, 5) << "a refused increase changes nothing";
    EXPECT_TRUE(order(1)->reduce_only());

    EXPECT_EQ(increase(2, kAsker, 2), CommandResultCode::SUCCESS)
        << "a plain order may grow in an auction";
    EXPECT_EQ(order(2)->size, 7);

    EXPECT_EQ(reduce(1, kAsker, 2), CommandResultCode::SUCCESS) << "a reduce still works";
    EXPECT_EQ(order(1)->remaining(), 3);
    EXPECT_TRUE(order(1)->reduce_only());
}

class ContractExpiry : public BookAuction {
protected:
    static constexpr std::int64_t kExpiry = 1'000;

    void SetUp() override {
        spec = testing::futures_symbol();
        spec.expiry_time = kExpiry;
        rebuild_book();
    }

    CommandResultCode ask_until(std::int64_t id,
                                std::int64_t price,
                                std::int64_t size,
                                std::int64_t expire_time) {
        OrderCommand cmd = place_command(id, kAsker, OrderAction::ASK, price, size);
        cmd.timestamp = id;
        cmd.expire_time = expire_time;
        return run(cmd);
    }

    [[nodiscard]] std::size_t count(Type type) const {
        return static_cast<std::size_t>(std::ranges::count_if(
            events, [type](const MatcherTradeEvent& e) { return e.event_type == type; }));
    }

    void expect_halt_event() const {
        ASSERT_FALSE(events.empty());
        EXPECT_EQ(events.back().event_type, Type::STATUS_CHANGED);
        EXPECT_EQ(events.back().size, to_code(SymbolStatus::HALTED));
        EXPECT_EQ(count(Type::STATUS_CHANGED), 1U);
    }
};

TEST_F(ContractExpiry, ATickAtTheExpiryHaltsATradingBookWithOneStatusEventAfterItsExpiries) {
    ASSERT_EQ(ask_until(1, 100, 5, kExpiry), CommandResultCode::SUCCESS);
    ASSERT_EQ(ask(2, 101, 5), CommandResultCode::SUCCESS);
    const StateHash trading = book.state_hash();

    ASSERT_EQ(tick(kExpiry), CommandResultCode::SUCCESS);
    EXPECT_EQ(book.status(), SymbolStatus::HALTED);
    ASSERT_EQ(events.size(), 2U);
    EXPECT_EQ(events[0].event_type, Type::EXPIRED_ASK) << "the order due at the same tick first";
    EXPECT_EQ(events[0].matched_order_id, 1);
    ASSERT_NO_FATAL_FAILURE(expect_halt_event());
    EXPECT_NE(book.state_hash(), trading);

    ASSERT_EQ(bid(3, 101, 1), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].reason, RejectReason::SYMBOL_HALTED) << "nothing matches after expiry";
    EXPECT_EQ(asks(), (std::vector<Level>{{101, 5, 1}})) << "the resting order waits";
}

TEST_F(ContractExpiry, ATickJustBeforeTheExpiryChangesNothing) {
    ASSERT_EQ(ask(1, 100, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(tick(kExpiry - 1), CommandResultCode::SUCCESS);
    EXPECT_TRUE(events.empty());
    EXPECT_EQ(book.status(), SymbolStatus::TRADING);
    EXPECT_EQ(status(SymbolStatus::AUCTION), CommandResultCode::SUCCESS)
        << "before its expiry a contract may still go to an auction";
    EXPECT_EQ(status(SymbolStatus::TRADING), CommandResultCode::SUCCESS) << "and back";
}

TEST_F(ContractExpiry, AnOpeningAuctionAtTheExpiryIsHaltedAndNotUncrossed) {
    ASSERT_EQ(status(SymbolStatus::AUCTION), CommandResultCode::SUCCESS);
    ASSERT_EQ(ask(1, 100, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(bid(2, 105, 5), CommandResultCode::SUCCESS);

    ASSERT_EQ(tick(kExpiry), CommandResultCode::SUCCESS);
    EXPECT_EQ(book.status(), SymbolStatus::HALTED);
    ASSERT_NO_FATAL_FAILURE(expect_halt_event());
    EXPECT_TRUE(trades().empty());

    EXPECT_EQ(uncross(), CommandResultCode::SYMBOL_MGMT_INVALID_STATUS)
        << "an operator's uncross does not open trading after expiry";
    EXPECT_TRUE(trades().empty());
    EXPECT_EQ(asks(), (std::vector<Level>{{100, 5, 1}})) << "the book stays crossed, untouched";
    EXPECT_EQ(bids(), (std::vector<Level>{{105, 5, 1}}));
}

TEST_F(ContractExpiry, ADueVolatilityAuctionIsHaltedAtTheExpiryInsteadOfUncrossing) {
    print_at(10'000);
    ASSERT_EQ(halt(100, 50), CommandResultCode::SUCCESS);
    ASSERT_EQ(stop_bid(20, 10'150, 10'400, 1), CommandResultCode::SUCCESS);
    ASSERT_EQ(ask(1, 10'200, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(bid(2, 10'300, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(book.status(), SymbolStatus::AUCTION) << "beyond the band: an auction until 50";
    ASSERT_EQ(book.auction().auction_end, 50);

    ASSERT_EQ(tick(kExpiry), CommandResultCode::SUCCESS);
    EXPECT_EQ(book.status(), SymbolStatus::HALTED);
    ASSERT_NO_FATAL_FAILURE(expect_halt_event());
    EXPECT_FALSE(has_event(Type::UNCROSS_BID));
    EXPECT_FALSE(has_event(Type::UNCROSS_ASK));
    EXPECT_TRUE(trades().empty()) << "no trade after expiry";
    EXPECT_FALSE(has_event(Type::STOP_ACTIVATED_BID));
    EXPECT_TRUE(is_pending_stop(20)) << "the clearing price would have reached it";
    EXPECT_EQ(book.auction().auction_end, 0) << "the timed end goes with the auction";
    EXPECT_EQ(book.last_trade_price(), 10'000);

    ASSERT_EQ(tick(kExpiry + 100), CommandResultCode::SUCCESS);
    EXPECT_TRUE(events.empty()) << "a later tick neither uncrosses nor says it again";
    EXPECT_EQ(book.status(), SymbolStatus::HALTED);
}

TEST_F(ContractExpiry, AnExpiredContractIsNeitherReopenedNorPutInAnAuction) {
    ASSERT_EQ(tick(kExpiry), CommandResultCode::SUCCESS);
    ASSERT_EQ(book.status(), SymbolStatus::HALTED);
    for (const SymbolStatus to : {SymbolStatus::TRADING, SymbolStatus::AUCTION}) {
        EXPECT_EQ(status(to), CommandResultCode::SYMBOL_MGMT_INVALID_STATUS) << name(to);
        EXPECT_EQ(book.status(), SymbolStatus::HALTED) << name(to);
    }
    for (const SymbolStatus to :
         {SymbolStatus::CLOSED, SymbolStatus::HALTED, SymbolStatus::DELISTED}) {
        EXPECT_EQ(status(to), CommandResultCode::SUCCESS) << name(to);
        EXPECT_EQ(book.status(), to);
    }
}

TEST_F(ContractExpiry, AClosedHaltedOrDelistedBookIsLeftAsItIsWithoutAnEvent) {
    for (const SymbolStatus held :
         {SymbolStatus::CLOSED, SymbolStatus::HALTED, SymbolStatus::DELISTED}) {
        rebuild_book();
        ASSERT_EQ(status(held), CommandResultCode::SUCCESS) << name(held);
        ASSERT_EQ(tick(kExpiry), CommandResultCode::SUCCESS) << name(held);
        EXPECT_TRUE(events.empty()) << name(held);
        EXPECT_EQ(book.status(), held);
    }
}

TEST_F(ContractExpiry, ASecondTickSaysNothingMore) {
    ASSERT_EQ(tick(kExpiry + 5), CommandResultCode::SUCCESS);
    ASSERT_NO_FATAL_FAILURE(expect_halt_event());
    ASSERT_EQ(tick(kExpiry + 6), CommandResultCode::SUCCESS);
    EXPECT_TRUE(events.empty());
    EXPECT_EQ(book.status(), SymbolStatus::HALTED);
}

TEST_F(ContractExpiry, APerpetualNeverHaltsByTime) {
    spec.expiry_time = 0;
    rebuild_book();
    ASSERT_EQ(ask(1, 100, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(tick(std::numeric_limits<std::int64_t>::max()), CommandResultCode::SUCCESS);
    EXPECT_TRUE(events.empty());
    EXPECT_EQ(book.status(), SymbolStatus::TRADING);
    EXPECT_EQ(status(SymbolStatus::AUCTION), CommandResultCode::SUCCESS);
}

TEST_F(ContractExpiry, AnAuctionRestoredPastItsExpiryIsNotUncrossedAndHaltsAtItsNextTick) {
    ASSERT_EQ(status(SymbolStatus::AUCTION), CommandResultCode::SUCCESS);
    ASSERT_EQ(ask(1, 100, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(bid(2, 105, 5), CommandResultCode::SUCCESS);
    book.restore_now(kExpiry);

    EXPECT_EQ(uncross(), CommandResultCode::SYMBOL_MGMT_INVALID_STATUS);
    EXPECT_EQ(uncross(SymbolStatus::AUCTION), CommandResultCode::SYMBOL_MGMT_INVALID_STATUS);
    EXPECT_TRUE(trades().empty());
    EXPECT_EQ(book.status(), SymbolStatus::AUCTION);

    ASSERT_EQ(tick(kExpiry), CommandResultCode::SUCCESS);
    EXPECT_EQ(book.status(), SymbolStatus::HALTED);
    ASSERT_NO_FATAL_FAILURE(expect_halt_event());
}

} // namespace
} // namespace oeme::core
