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

class BookExpiry : public BookFixture<OEME_BOOK_UNDER_TEST> {
protected:
    CommandResultCode gtd(std::int64_t id,
                          std::int64_t uid,
                          OrderAction action,
                          std::int64_t price,
                          std::int64_t size,
                          std::int64_t expire_time,
                          OrderType type = OrderType::GTC) {
        OrderCommand cmd = place_command(id, uid, action, price, size, type,
                                         action == OrderAction::BID ? price : 0);
        cmd.expire_time = expire_time;
        return run(cmd);
    }

    CommandResultCode tick(std::int64_t time) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::TIME_TICK;
        cmd.symbol = testing::kSymbolId;
        cmd.timestamp = time;
        return run(cmd);
    }

    [[nodiscard]] std::vector<std::int64_t> event_ids() const {
        std::vector<std::int64_t> out;
        for (const MatcherTradeEvent& event : events) {
            out.push_back(event.matched_order_id);
        }
        return out;
    }

    [[nodiscard]] std::vector<std::int64_t> expiring_ids() const {
        std::vector<std::int64_t> out;
        for (const OrderExpiry& expiry : book.expiries()) {
            out.push_back(expiry.order_id);
        }
        return out;
    }
};

TEST_F(BookExpiry, ATickRemovesWhatIsDueEarliestFirstAndByIdAmongEquals) {
    ASSERT_EQ(gtd(7, 500, OrderAction::ASK, 101, 10, 300), CommandResultCode::SUCCESS);
    ASSERT_EQ(gtd(5, 600, OrderAction::BID, 99, 20, 200), CommandResultCode::SUCCESS);
    ASSERT_EQ(gtd(3, 700, OrderAction::ASK, 102, 30, 300), CommandResultCode::SUCCESS);
    ASSERT_EQ(gtd(9, 800, OrderAction::BID, 98, 40, 400), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(1, 900, OrderAction::ASK, 103, 50), CommandResultCode::SUCCESS);

    ASSERT_EQ(tick(300), CommandResultCode::SUCCESS);

    EXPECT_EQ(event_ids(), (std::vector<std::int64_t>{5, 3, 7}));
    EXPECT_EQ(events[0].event_type, Type::EXPIRED_BID);
    EXPECT_EQ(events[0].matched_order_uid, 600) << "each event names its own owner";
    EXPECT_EQ(events[0].bidder_hold_price, 99);
    EXPECT_EQ(events[0].size, 20);
    EXPECT_EQ(events[1].event_type, Type::EXPIRED_ASK);
    EXPECT_EQ(events[1].matched_order_uid, 700);
    EXPECT_EQ(events[1].price, 102);
    EXPECT_EQ(events[2].matched_order_uid, 500);

    EXPECT_EQ(asks(), (std::vector<Level>{{103, 50, 1}}));
    EXPECT_EQ(bids(), (std::vector<Level>{{98, 40, 1}}));
    EXPECT_EQ(expiring_ids(), (std::vector<std::int64_t>{9}));
    EXPECT_EQ(book.now(), 300);
}

TEST_F(BookExpiry, AnOrderIsDueAtItsTimeAndNotBefore) {
    ASSERT_EQ(gtd(1, 500, OrderAction::ASK, 101, 10, 300), CommandResultCode::SUCCESS);
    ASSERT_EQ(tick(299), CommandResultCode::SUCCESS);
    EXPECT_TRUE(events.empty());
    EXPECT_EQ(book.order_count(), 1U);
    ASSERT_EQ(tick(300), CommandResultCode::SUCCESS);
    EXPECT_EQ(event_ids(), (std::vector<std::int64_t>{1}));
    EXPECT_EQ(book.order_count(), 0U);
}

TEST_F(BookExpiry, TimeNeverGoesBack) {
    ASSERT_EQ(tick(500), CommandResultCode::SUCCESS);
    ASSERT_EQ(tick(400), CommandResultCode::SUCCESS) << "a late tick is not an error";
    EXPECT_EQ(book.now(), 500);

    ASSERT_EQ(gtd(1, 500, OrderAction::ASK, 101, 10, 450), CommandResultCode::SUCCESS);
    EXPECT_EQ(book.order_count(), 0U) << "450 has passed: the late tick did not undo that";
}

TEST_F(BookExpiry, AnOrderAlreadyDueIsRefusedWholeAndTradesNothing) {
    ASSERT_EQ(place(1, 600, OrderAction::ASK, 100, 10), CommandResultCode::SUCCESS);
    ASSERT_EQ(tick(1'000), CommandResultCode::SUCCESS);
    const StateHash before = book.state_hash();

    ASSERT_EQ(gtd(2, 500, OrderAction::BID, 100, 4, 1'000), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::REJECT);
    EXPECT_EQ(events[0].size, 4);
    EXPECT_EQ(events[0].bidder_hold_price, 100);
    EXPECT_EQ(events[0].reason, RejectReason::EXPIRED);
    EXPECT_EQ(book.state_hash(), before);

    OrderCommand stop = place_command(3, 500, OrderAction::BID, 100, 4, OrderType::STOP_LIMIT, 100);
    stop.stop_price = 100;
    stop.expire_time = 999;
    ASSERT_EQ(run(stop), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::REJECT);
    EXPECT_EQ(events[0].reason, RejectReason::EXPIRED);
    EXPECT_TRUE(book.stop_orders().empty());

    ASSERT_EQ(gtd(4, 500, OrderAction::BID, 100, 4, 1'001), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::TRADE);
    EXPECT_TRUE(book.expiries().empty()) << "filled at once, so nothing is left to expire";
}

TEST_F(BookExpiry, ATickWithNothingDueSucceedsAndMovesOnlyTheTime) {
    ASSERT_EQ(place(1, 600, OrderAction::ASK, 100, 10), CommandResultCode::SUCCESS);
    const StateHash before = book.state_hash();
    ASSERT_EQ(tick(5), CommandResultCode::SUCCESS);
    EXPECT_TRUE(events.empty());
    EXPECT_EQ(book.order_count(), 1U);
    EXPECT_NE(book.state_hash(), before) << "the time is state: a replay must reach it too";
}

TEST_F(BookExpiry, AnOrderThatLeavesTakesItsExpiryWithIt) {
    ASSERT_EQ(gtd(1, 500, OrderAction::ASK, 100, 5, 100), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(90, 600, OrderAction::BID, 100, 5, OrderType::IOC, 100),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(gtd(2, 500, OrderAction::ASK, 110, 5, 100), CommandResultCode::SUCCESS);
    ASSERT_EQ(cancel(2, 500), CommandResultCode::SUCCESS);
    ASSERT_EQ(gtd(3, 500, OrderAction::ASK, 120, 5, 100), CommandResultCode::SUCCESS);
    ASSERT_EQ(reduce(3, 500, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(gtd(4, 500, OrderAction::ASK, 130, 5, 100), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(91, 600, OrderAction::BID, 125, 5, OrderType::GTC, 125),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(move_to(4, 500, 125), CommandResultCode::SUCCESS);
    ASSERT_EQ(gtd(5, 500, OrderAction::ASK, 140, 5, 100), CommandResultCode::SUCCESS);
    OrderCommand all{};
    all.command = OrderCommandType::CANCEL_ALL_ORDERS;
    all.uid = 500;
    all.symbol = testing::kSymbolId;
    ASSERT_EQ(run(all), CommandResultCode::SUCCESS);
    EXPECT_TRUE(book.expiries().empty());

    for (std::int64_t id = 1; id <= 5; ++id) {
        ASSERT_EQ(place(id, 700, OrderAction::ASK, 200 + id, 1), CommandResultCode::SUCCESS);
    }
    ASSERT_EQ(tick(100), CommandResultCode::SUCCESS);
    EXPECT_TRUE(events.empty());
    EXPECT_EQ(book.order_count(), 5U);
}

TEST_F(BookExpiry, ASelfTradeCancelTakesTheExpiryToo) {
    book.set_self_trade_prevention(SelfTradePrevention::CANCEL_RESTING);
    ASSERT_EQ(gtd(1, 500, OrderAction::ASK, 100, 5, 100), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(2, 500, OrderAction::BID, 100, 5, OrderType::IOC, 100),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 2U);
    EXPECT_EQ(events[1].event_type, MatcherEventType::SELF_TRADE_CANCEL);
    EXPECT_TRUE(book.expiries().empty());
}

TEST_F(BookExpiry, APartFillAReduceAndAMoveKeepTheExpiry) {
    ASSERT_EQ(gtd(1, 500, OrderAction::ASK, 100, 10, 100), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(2, 600, OrderAction::BID, 100, 3, OrderType::IOC, 100),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(reduce(1, 500, 2), CommandResultCode::SUCCESS);
    ASSERT_EQ(move_to(1, 500, 105), CommandResultCode::SUCCESS);
    EXPECT_EQ(book.expire_time(1), 100);

    ASSERT_EQ(tick(100), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].size, 5) << "what was left of it";
    EXPECT_EQ(events[0].price, 105) << "where it was moved to";
    EXPECT_EQ(book.order_count(), 0U);
}

TEST_F(BookExpiry, AnIcebergExpiresWhole) {
    OrderCommand cmd = place_command(1, 500, OrderAction::ASK, 100, 10);
    cmd.display_size = 3;
    cmd.expire_time = 50;
    ASSERT_EQ(run(cmd), CommandResultCode::SUCCESS);
    ASSERT_EQ(tick(50), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].size, 10) << "the hidden part with it";
    EXPECT_TRUE(asks().empty());
}

TEST_F(BookExpiry, AWaitingStopExpiresAsAnOrderWould) {
    OrderCommand cmd = place_command(1, 500, OrderAction::BID, 106, 8, OrderType::STOP_LIMIT, 108);
    cmd.stop_price = 105;
    cmd.expire_time = 70;
    ASSERT_EQ(run(cmd), CommandResultCode::SUCCESS);
    EXPECT_EQ(book.expire_time(1), 70);

    ASSERT_EQ(tick(70), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::EXPIRED_BID);
    EXPECT_EQ(events[0].matched_order_id, 1);
    EXPECT_EQ(events[0].matched_order_uid, 500);
    EXPECT_EQ(events[0].price, 106) << "its limit";
    EXPECT_EQ(events[0].size, 8);
    EXPECT_EQ(events[0].bidder_hold_price, 108);
    EXPECT_TRUE(book.stop_orders().empty());
}

TEST_F(BookExpiry, AReleasedStopLimitRestsWithItsExpiryAndAStopMarketLeavesIt) {
    ASSERT_EQ(place(1, 600, OrderAction::ASK, 105, 1), CommandResultCode::SUCCESS);
    OrderCommand limit =
        place_command(10, 500, OrderAction::BID, 104, 8, OrderType::STOP_LIMIT, 104);
    limit.stop_price = 105;
    limit.expire_time = 70;
    ASSERT_EQ(run(limit), CommandResultCode::SUCCESS);
    OrderCommand market =
        place_command(11, 501, OrderAction::BID, 104, 8, OrderType::STOP_MARKET, 104);
    market.stop_price = 105;
    market.expire_time = 80;
    ASSERT_EQ(run(market), CommandResultCode::SUCCESS);

    ASSERT_EQ(place(2, 700, OrderAction::BID, 105, 1, OrderType::IOC, 105),
              CommandResultCode::SUCCESS);
    EXPECT_TRUE(book.stop_orders().empty());
    ASSERT_TRUE(order(10).has_value()) << "the stop-limit rests at its limit";
    EXPECT_EQ(book.expire_time(10), 70);
    EXPECT_FALSE(book.expire_time(11).has_value()) << "the stop-market's remainder was rejected";

    ASSERT_EQ(tick(80), CommandResultCode::SUCCESS);
    EXPECT_EQ(event_ids(), (std::vector<std::int64_t>{10}));
    EXPECT_TRUE(bids().empty());
}

TEST_F(BookExpiry, TheTimeAndTheExpiriesArePartOfTheStateHashOnlyWhenThere) {
    ASSERT_EQ(place(1, 500, OrderAction::ASK, 100, 10), CommandResultCode::SUCCESS);
    const StateHash plain = book.state_hash();

    EXPECT_FALSE(book.restore_expiry(OrderExpiry{.expire_time = 9, .order_id = 2}))
        << "no such order";
    ASSERT_TRUE(book.restore_expiry(OrderExpiry{.expire_time = 9, .order_id = 1}));
    EXPECT_FALSE(book.restore_expiry(OrderExpiry{.expire_time = 10, .order_id = 1})) << "once";
    const StateHash expiring = book.state_hash();
    EXPECT_NE(expiring, plain);

    rebuild_book();
    ASSERT_EQ(place(1, 500, OrderAction::ASK, 100, 10), CommandResultCode::SUCCESS);
    EXPECT_EQ(book.state_hash(), plain) << "a book without either hashes as it always has";
    ASSERT_TRUE(book.restore_expiry(OrderExpiry{.expire_time = 9, .order_id = 1}));
    EXPECT_EQ(book.state_hash(), expiring);

    book.restore_now(8);
    EXPECT_NE(book.state_hash(), expiring);
    EXPECT_TRUE(book.validate_internal_state());
    book.restore_now(9);
    EXPECT_FALSE(book.validate_internal_state()) << "an order a tick would have removed";

    rebuild_book();
    ASSERT_EQ(place(2, 500, OrderAction::ASK, 100, 10), CommandResultCode::SUCCESS);
    book.restore_now(9);
    EXPECT_FALSE(book.restore_expiry(OrderExpiry{.expire_time = 9, .order_id = 2}))
        << "due at the restored time: a tick would already have removed it";
    EXPECT_FALSE(book.expire_time(2).has_value());
    ASSERT_TRUE(book.restore_expiry(OrderExpiry{.expire_time = 10, .order_id = 2}));
}

TEST_F(BookExpiry, AThousandOrdersExpireInOneTick) {
    for (std::int64_t i = 0; i < 1'000; ++i) {
        const OrderAction side = i % 2 == 0 ? OrderAction::ASK : OrderAction::BID;
        const std::int64_t price = side == OrderAction::ASK ? 2'000 + i % 37 : 1'000 - i % 41;
        ASSERT_EQ(gtd(i, 500 + i % 7, side, price, 1 + i % 5, 1 + i % 3),
                  CommandResultCode::SUCCESS);
    }
    ASSERT_EQ(tick(2), CommandResultCode::SUCCESS);
    const std::size_t first = events.size();
    ASSERT_EQ(tick(3), CommandResultCode::SUCCESS);
    EXPECT_EQ(first + events.size(), 1'000U);
    EXPECT_EQ(book.order_count(), 0U);
    EXPECT_TRUE(book.expiries().empty());
}

class BookRules : public BookFixture<OEME_BOOK_UNDER_TEST> {
protected:
    static constexpr std::int64_t kMaker = 600;
    static constexpr std::int64_t kTaker = 500;

    CommandResultCode set_status(std::int64_t status) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::SET_SYMBOL_STATUS;
        cmd.symbol = testing::kSymbolId;
        cmd.size = status;
        return run(cmd);
    }

    CommandResultCode bid(std::int64_t id,
                          std::int64_t price,
                          std::int64_t size,
                          OrderType type = OrderType::GTC) {
        return place(id, kTaker, OrderAction::BID, price, size, type, price);
    }

    CommandResultCode ask(std::int64_t id,
                          std::int64_t price,
                          std::int64_t size,
                          OrderType type = OrderType::GTC) {
        return place(id, kMaker, OrderAction::ASK, price, size, type);
    }

    void print_at(std::int64_t price) {
        ASSERT_EQ(ask(90, price, 1), CommandResultCode::SUCCESS);
        ASSERT_EQ(bid(91, price, 1), CommandResultCode::SUCCESS);
        ASSERT_EQ(book.last_trade_price(), price);
    }

    void with_band(std::int32_t bps) {
        spec.band_bps = bps;
        rebuild_book();
    }
};

TEST_F(BookRules, AHaltedBookRefusesNewBusinessAndLetsOrdersGo) {
    ASSERT_EQ(ask(1, 100, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(ask(2, 101, 5), CommandResultCode::SUCCESS);
    const StateHash trading = book.state_hash();

    ASSERT_EQ(set_status(to_code(SymbolStatus::HALTED)), CommandResultCode::SUCCESS);
    EXPECT_EQ(book.status(), SymbolStatus::HALTED);
    EXPECT_NE(book.state_hash(), trading) << "the status is state";

    ASSERT_EQ(bid(10, 100, 3), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::REJECT);
    EXPECT_EQ(events[0].reason, RejectReason::SYMBOL_HALTED);
    EXPECT_EQ(events[0].size, 3);
    EXPECT_EQ(events[0].bidder_hold_price, 100);
    EXPECT_FALSE(order(10).has_value());

    EXPECT_EQ(move_to(1, kMaker, 99), CommandResultCode::MATCHING_SYMBOL_HALTED);
    EXPECT_EQ(order(1)->price, 100);
    EXPECT_EQ(reduce(1, kMaker, 2), CommandResultCode::SUCCESS);
    EXPECT_EQ(cancel(2, kMaker), CommandResultCode::SUCCESS);

    ASSERT_EQ(set_status(to_code(SymbolStatus::CLOSED)), CommandResultCode::SUCCESS);
    ASSERT_EQ(bid(11, 100, 1), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].reason, RejectReason::SYMBOL_HALTED);
    ASSERT_EQ(set_status(to_code(SymbolStatus::TRADING)), CommandResultCode::SUCCESS);
    ASSERT_EQ(bid(12, 100, 1), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::TRADE);
}

TEST_F(BookRules, AStatusThatNamesNothingIsRefused) {
    for (const std::int64_t status : {-1, 5, 256}) {
        EXPECT_EQ(set_status(status), CommandResultCode::SYMBOL_MGMT_INVALID_STATUS) << status;
        EXPECT_EQ(book.status(), SymbolStatus::TRADING);
    }
}

TEST_F(BookRules, ALiquidationInAHaltedBookIsRefusedAndCancelsNothing) {
    ASSERT_EQ(ask(1, 100, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(bid(2, 90, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(set_status(to_code(SymbolStatus::HALTED)), CommandResultCode::SUCCESS);

    OrderCommand cmd{};
    cmd.command = OrderCommandType::LIQUIDATE;
    cmd.result_code = CommandResultCode::VALID_FOR_MATCHING_ENGINE;
    cmd.uid = kTaker;
    cmd.symbol = testing::kSymbolId;
    cmd.action = OrderAction::BID;
    cmd.size = 3;
    ASSERT_EQ(run(cmd), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::REJECT);
    EXPECT_EQ(events[0].reason, RejectReason::SYMBOL_HALTED);
    EXPECT_EQ(events[0].size, 3);
    EXPECT_TRUE(order(2).has_value()) << "the user's orders stay";
}

TEST_F(BookRules, NoBandBeforeTheFirstTrade) {
    with_band(1'000);
    EXPECT_EQ(bid(1, 1, 1), CommandResultCode::SUCCESS);
    EXPECT_TRUE(order(1).has_value());
    EXPECT_EQ(ask(2, 1'000'000, 1), CommandResultCode::SUCCESS);
    EXPECT_TRUE(order(2).has_value());
}

TEST_F(BookRules, ALimitOutsideTheBandIsRefusedWholeAndItsEdgesAreInside) {
    with_band(1'000);
    ASSERT_NO_FATAL_FAILURE(print_at(100));

    for (const OrderType type : {OrderType::GTC, OrderType::IOC}) {
        ASSERT_EQ(bid(10, 111, 2, type), CommandResultCode::SUCCESS);
        ASSERT_EQ(events.size(), 1U);
        EXPECT_EQ(events[0].reason, RejectReason::PRICE_OUTSIDE_BAND);
        EXPECT_EQ(events[0].size, 2);
        ASSERT_EQ(ask(11, 89, 2, type), CommandResultCode::SUCCESS);
        ASSERT_EQ(events.size(), 1U);
        EXPECT_EQ(events[0].reason, RejectReason::PRICE_OUTSIDE_BAND);
    }
    EXPECT_FALSE(order(10).has_value());
    EXPECT_FALSE(order(11).has_value());

    ASSERT_EQ(ask(14, 111, 2), CommandResultCode::SUCCESS);
    EXPECT_FALSE(order(14).has_value()) << "outside, though it would not have traded";
    ASSERT_EQ(bid(12, 110, 2), CommandResultCode::SUCCESS);
    EXPECT_TRUE(order(12).has_value()) << "the top edge is inside";
    ASSERT_EQ(ask(13, 90, 2), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U) << "the bottom edge is inside, and it trades";
    EXPECT_EQ(events[0].event_type, MatcherEventType::TRADE);
}

TEST_F(BookRules, ABudgetOrderHasNoBand) {
    with_band(1'000);
    ASSERT_NO_FATAL_FAILURE(print_at(100));
    ASSERT_EQ(ask(1, 105, 2), CommandResultCode::SUCCESS);
    ASSERT_EQ(bid(10, 1'000, 2, OrderType::FOK_BUDGET), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::TRADE);
}

TEST_F(BookRules, AMoveOutsideTheBandIsRefusedAndChangesNothing) {
    with_band(1'000);
    ASSERT_NO_FATAL_FAILURE(print_at(100));
    ASSERT_EQ(ask(1, 105, 2), CommandResultCode::SUCCESS);
    const StateHash before = book.state_hash();

    EXPECT_EQ(move_to(1, kMaker, 111), CommandResultCode::PRICE_OUTSIDE_BAND);
    EXPECT_EQ(book.state_hash(), before);
    EXPECT_EQ(move_to(1, kMaker, 110), CommandResultCode::SUCCESS);
    EXPECT_EQ(order(1)->price, 110);
}

TEST_F(BookRules, AReleasedStopIsBroughtInsideTheBand) {
    with_band(1'000);
    ASSERT_EQ(ask(31, 115, 1), CommandResultCode::SUCCESS);
    ASSERT_NO_FATAL_FAILURE(print_at(100));

    OrderCommand stop = place_command(20, kMaker, OrderAction::ASK, 50, 4, OrderType::STOP_LIMIT);
    stop.stop_price = 100;
    ASSERT_EQ(run(stop), CommandResultCode::SUCCESS);
    ASSERT_TRUE(order(20).has_value());
    EXPECT_EQ(order(20)->price, 90);

    OrderCommand market =
        place_command(21, kTaker, OrderAction::BID, 1'000, 6, OrderType::STOP_MARKET, 1'000);
    market.stop_price = 90;
    ASSERT_EQ(run(market), CommandResultCode::SUCCESS);
    const auto reject = std::ranges::find_if(events, [](const MatcherTradeEvent& e) {
        return e.event_type == MatcherEventType::REJECT;
    });
    ASSERT_NE(reject, events.end());
    EXPECT_EQ(reject->price, 110) << "capped at the band's top";
    EXPECT_EQ(reject->size, 2);
    EXPECT_EQ(reject->reason, RejectReason::UNFILLED);
    EXPECT_TRUE(order(31).has_value()) << "the ask above the band is not reached";
}

class BookTypes : public BookFixture<OEME_BOOK_UNDER_TEST> {
protected:
    static constexpr std::int64_t kMaker = 600;
    static constexpr std::int64_t kTaker = 500;

    CommandResultCode post_only(std::int64_t id,
                                std::int64_t uid,
                                OrderAction action,
                                std::int64_t price,
                                std::int64_t size) {
        OrderCommand cmd = place_command(id, uid, action, price, size, OrderType::GTC,
                                         action == OrderAction::BID ? price : 0);
        cmd.post_only = true;
        return run(cmd);
    }

    CommandResultCode market(std::int64_t id,
                             OrderAction action,
                             std::int64_t size,
                             std::int64_t reserve) {
        return place(id, kTaker, action, 0, size, OrderType::MARKET, reserve);
    }

    void with_band(std::int32_t bps) {
        spec.band_bps = bps;
        rebuild_book();
    }

    void print_at(std::int64_t price) {
        ASSERT_EQ(place(90, kMaker, OrderAction::ASK, price, 1), CommandResultCode::SUCCESS);
        ASSERT_EQ(place(91, kTaker, OrderAction::BID, price, 1, OrderType::GTC, price),
                  CommandResultCode::SUCCESS);
    }
};

TEST_F(BookTypes, APostOnlyOrderThatWouldTradeIsRejectedWholeAndTouchesNothing) {
    ASSERT_EQ(place(1, kMaker, OrderAction::ASK, 100, 5), CommandResultCode::SUCCESS);
    const StateHash before = book.state_hash();

    for (const std::int64_t price : {100, 105}) {
        ASSERT_EQ(post_only(10, kTaker, OrderAction::BID, price, 3), CommandResultCode::SUCCESS);
        ASSERT_EQ(events.size(), 1U);
        EXPECT_EQ(events[0].event_type, MatcherEventType::REJECT);
        EXPECT_EQ(events[0].reason, RejectReason::POST_ONLY_WOULD_TRADE);
        EXPECT_EQ(events[0].size, 3);
        EXPECT_EQ(book.state_hash(), before) << price;
    }
}

TEST_F(BookTypes, APostOnlyOrderThatWouldNotTradeRestsAndRemembersIt) {
    ASSERT_EQ(place(1, kMaker, OrderAction::ASK, 100, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(post_only(10, kTaker, OrderAction::BID, 99, 3), CommandResultCode::SUCCESS);
    EXPECT_TRUE(events.empty());
    ASSERT_TRUE(order(10).has_value());
    EXPECT_TRUE(order(10)->post_only);

    const StateHash flagged = book.state_hash();
    ASSERT_EQ(cancel(10, kTaker), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(10, kTaker, OrderAction::BID, 99, 3, OrderType::GTC, 99),
              CommandResultCode::SUCCESS);
    EXPECT_NE(book.state_hash(), flagged);
}

TEST_F(BookTypes, APostOnlyOrderIsCheckedAgainWhenMoved) {
    ASSERT_EQ(place(1, kMaker, OrderAction::ASK, 100, 5), CommandResultCode::SUCCESS);
    OrderCommand resting = place_command(10, kTaker, OrderAction::BID, 95, 3, OrderType::GTC, 105);
    resting.post_only = true;
    ASSERT_EQ(run(resting), CommandResultCode::SUCCESS);
    const StateHash before = book.state_hash();

    EXPECT_EQ(move_to(10, kTaker, 100), CommandResultCode::MATCHING_POST_ONLY_WOULD_TRADE);
    EXPECT_EQ(book.state_hash(), before) << "refused, and nothing changed";
    EXPECT_EQ(move_to(10, kTaker, 99), CommandResultCode::SUCCESS);
    EXPECT_EQ(order(10)->price, 99);
    EXPECT_TRUE(order(10)->post_only);

    ASSERT_EQ(place(11, kTaker, OrderAction::BID, 90, 1, OrderType::GTC, 100),
              CommandResultCode::SUCCESS);
    EXPECT_EQ(move_to(11, kTaker, 100), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::TRADE);
}

TEST_F(BookTypes, FillOrKillFillsWholeAtItsPriceOrNotAtAll) {
    ASSERT_EQ(place(1, kMaker, OrderAction::ASK, 100, 3), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(2, kMaker, OrderAction::ASK, 101, 3), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(3, kMaker, OrderAction::ASK, 102, 3), CommandResultCode::SUCCESS);
    const StateHash before = book.state_hash();

    ASSERT_EQ(place(10, kTaker, OrderAction::BID, 101, 7, OrderType::FOK, 101),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].reason, RejectReason::FILL_CONDITION);
    EXPECT_EQ(events[0].size, 7);
    EXPECT_EQ(book.state_hash(), before);

    ASSERT_EQ(place(11, kTaker, OrderAction::BID, 102, 7, OrderType::FOK, 102),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 3U);
    for (const MatcherTradeEvent& e : events) {
        EXPECT_EQ(e.event_type, MatcherEventType::TRADE);
    }
    EXPECT_EQ(events[2].price, 102);
    EXPECT_EQ(events[2].size, 1);
    EXPECT_TRUE(events[2].active_order_completed);
    EXPECT_FALSE(order(11).has_value());
}

TEST_F(BookTypes, FillOrKillCountsWhatAnIcebergHides) {
    OrderCommand iceberg = place_command(1, kMaker, OrderAction::BID, 100, 10, OrderType::GTC, 100);
    iceberg.display_size = 2;
    ASSERT_EQ(run(iceberg), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(10, kTaker, OrderAction::ASK, 100, 9, OrderType::FOK),
              CommandResultCode::SUCCESS);
    ASSERT_FALSE(events.empty());
    EXPECT_NE(events[0].event_type, MatcherEventType::REJECT);
    EXPECT_EQ(order(1)->remaining(), 1);
}

TEST_F(BookTypes, FillOrKillIsKilledWhenMyOwnOrderIsInItsWay) {
    book.set_self_trade_prevention(SelfTradePrevention::CANCEL_RESTING);
    ASSERT_EQ(place(1, kMaker, OrderAction::ASK, 100, 3), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(2, kTaker, OrderAction::ASK, 100, 3), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(10, kTaker, OrderAction::BID, 100, 5, OrderType::FOK, 100),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].reason, RejectReason::SELF_TRADE);
    EXPECT_TRUE(order(2).has_value());
}

TEST_F(BookTypes, AMarketOrderWithoutATradeToMeasureFromIsRefused) {
    with_band(1'000);
    ASSERT_EQ(place(1, kMaker, OrderAction::ASK, 100, 3), CommandResultCode::SUCCESS);
    ASSERT_EQ(market(10, OrderAction::BID, 2, 200), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].reason, RejectReason::NO_REFERENCE_PRICE);
    EXPECT_EQ(events[0].size, 2);
    EXPECT_EQ(events[0].bidder_hold_price, 200);
}

TEST_F(BookTypes, AMarketBuySweepsToTheBandsTopAndNoFurther) {
    with_band(1'000);
    ASSERT_EQ(place(1, kMaker, OrderAction::ASK, 112, 3), CommandResultCode::SUCCESS);
    ASSERT_NO_FATAL_FAILURE(print_at(100));
    ASSERT_EQ(place(2, kMaker, OrderAction::ASK, 105, 2), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(3, kMaker, OrderAction::ASK, 110, 2), CommandResultCode::SUCCESS);

    ASSERT_EQ(market(10, OrderAction::BID, 6, 1'000), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 3U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::REJECT);
    EXPECT_EQ(events[0].reason, RejectReason::UNFILLED);
    EXPECT_EQ(events[0].price, 110) << "the cap is the band's top";
    EXPECT_EQ(events[0].size, 2);
    EXPECT_EQ(events[0].bidder_hold_price, 1'000);
    EXPECT_EQ(events[1].price, 105);
    EXPECT_EQ(events[2].price, 110);
    EXPECT_TRUE(order(1).has_value()) << "112 is out of reach";
    EXPECT_FALSE(order(10).has_value()) << "a market order never rests";
}

TEST_F(BookTypes, AMarketSpotBuyStopsAtItsReservePrice) {
    with_band(1'000);
    ASSERT_NO_FATAL_FAILURE(print_at(100));
    ASSERT_EQ(place(2, kMaker, OrderAction::ASK, 103, 2), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(3, kMaker, OrderAction::ASK, 106, 2), CommandResultCode::SUCCESS);
    ASSERT_EQ(market(10, OrderAction::BID, 4, 104), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 2U);
    EXPECT_EQ(events[0].price, 104) << "no higher than the funds were held at";
    EXPECT_EQ(events[1].price, 103);
}

TEST_F(BookTypes, AMarketSellStopsAtTheBandsBottom) {
    with_band(1'000);
    ASSERT_EQ(place(1, kTaker, OrderAction::BID, 85, 3, OrderType::GTC, 85),
              CommandResultCode::SUCCESS);
    ASSERT_NO_FATAL_FAILURE(print_at(100));
    ASSERT_EQ(place(2, kTaker, OrderAction::BID, 95, 2, OrderType::GTC, 95),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(place(20, kMaker, OrderAction::ASK, 0, 5, OrderType::MARKET),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 2U);
    EXPECT_EQ(events[0].reason, RejectReason::UNFILLED);
    EXPECT_EQ(events[0].price, 90);
    EXPECT_EQ(events[0].size, 3);
    EXPECT_EQ(events[1].price, 95);
    EXPECT_TRUE(order(1).has_value());
}

TEST_F(BookTypes, AMarketSpotSellStopsWhereItsProceedsStillPayTheFee) {
    spec.taker_fee = 50;
    spec.quote_scale_k = 1;
    with_band(10'000);
    ASSERT_NO_FATAL_FAILURE(print_at(40));
    ASSERT_EQ(place(2, kTaker, OrderAction::BID, 30, 2, OrderType::GTC, 30),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(place(3, kTaker, OrderAction::BID, 60, 2, OrderType::GTC, 60),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(place(20, kMaker, OrderAction::ASK, 0, 4, OrderType::MARKET),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 2U);
    EXPECT_EQ(events[0].reason, RejectReason::UNFILLED);
    EXPECT_EQ(events[0].price, 50) << "the fee floor, not the band's bottom";
    EXPECT_EQ(events[0].size, 2);
    EXPECT_EQ(events[1].price, 60);
    EXPECT_TRUE(order(2).has_value()) << "30 would not pay the fee";
}

} // namespace
} // namespace oeme::core
