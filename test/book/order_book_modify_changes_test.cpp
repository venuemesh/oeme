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

class BookChanges : public BookFixture<OEME_BOOK_UNDER_TEST> {
protected:
    static constexpr std::int64_t kMaker = 600;
    static constexpr std::int64_t kOther = 601;
    static constexpr std::int64_t kTaker = 500;

    static OrderCommand change(OrderCommandType type,
                               std::int64_t id,
                               std::int64_t uid,
                               OrderAction action,
                               std::int64_t price,
                               std::int64_t size,
                               std::int64_t reserve = 0) {
        OrderCommand cmd{};
        cmd.command = type;
        cmd.result_code = CommandResultCode::VALID_FOR_MATCHING_ENGINE;
        cmd.order_id = id;
        cmd.uid = uid;
        cmd.symbol = testing::kSymbolId;
        cmd.action = action;
        cmd.price = price;
        cmd.size = size;
        cmd.reserve_bid_price = reserve;
        return cmd;
    }

    CommandResultCode increase(std::int64_t id,
                               std::int64_t uid,
                               OrderAction action,
                               std::int64_t size,
                               std::int64_t reserve = 0) {
        OrderCommand cmd =
            change(OrderCommandType::INCREASE_ORDER, id, uid, action, 0, size, reserve);
        return run(cmd);
    }

    CommandResultCode replace(std::int64_t id,
                              std::int64_t uid,
                              OrderAction action,
                              std::int64_t price,
                              std::int64_t size_change,
                              std::int64_t reserve = 0) {
        OrderCommand cmd =
            change(OrderCommandType::REPLACE_ORDER, id, uid, action, price, size_change, reserve);
        return run(cmd);
    }

    [[nodiscard]] std::vector<std::int64_t> ask_queue(std::int64_t price) const {
        std::vector<std::int64_t> out;
        for (const Order& order : book.ask_orders()) {
            if (order.price == price) {
                out.push_back(order.order_id);
            }
        }
        return out;
    }
};

TEST_F(BookChanges, AnIncreaseAddsTheLotsAndSendsTheOrderToTheBack) {
    ASSERT_EQ(place(1, kMaker, OrderAction::ASK, 100, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(2, kOther, OrderAction::ASK, 100, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(increase(1, kMaker, OrderAction::ASK, 3), CommandResultCode::SUCCESS);
    EXPECT_TRUE(events.empty()) << "R1 has held the lots; nothing to settle";
    EXPECT_EQ(order(1)->size, 8);
    EXPECT_EQ(ask_queue(100), (std::vector<std::int64_t>{2, 1}));
    EXPECT_EQ(asks()[0].volume, 13);
}

TEST_F(BookChanges, AChangePastSixtyFourBitsIsRefusedWithoutOverflowing) {
    ASSERT_EQ(place(1, kMaker, OrderAction::ASK, 100, 5), CommandResultCode::SUCCESS);
    const StateHash before = book.state_hash();
    const std::int64_t max = std::numeric_limits<std::int64_t>::max();
    EXPECT_NE(increase(1, kMaker, OrderAction::ASK, max), CommandResultCode::SUCCESS);
    EXPECT_NE(replace(1, kMaker, OrderAction::ASK, 100, max), CommandResultCode::SUCCESS);
    EXPECT_EQ(book.state_hash(), before);
    EXPECT_EQ(order(1)->size, 5);
    EXPECT_EQ(changed_size(5, max), std::numeric_limits<std::int64_t>::min());
    EXPECT_EQ(changed_size(5, -3), 2);
}

TEST_F(BookChanges, AnIncreaseTheBookCannotMakeGivesTheHoldBack) {
    ASSERT_EQ(place(1, kTaker, OrderAction::BID, 90, 5, OrderType::GTC, 95),
              CommandResultCode::SUCCESS);
    const StateHash before = book.state_hash();

    struct Case {
        std::int64_t id;
        std::int64_t uid;
        OrderAction action;
        std::int64_t reserve;
        CommandResultCode code;
    };
    for (const Case c :
         {Case{7, kTaker, OrderAction::BID, 95, CommandResultCode::MATCHING_UNKNOWN_ORDER_ID},
          Case{1, kOther, OrderAction::BID, 95, CommandResultCode::MATCHING_UNKNOWN_ORDER_ID},
          Case{1, kTaker, OrderAction::ASK, 95, CommandResultCode::MATCHING_ORDER_MISMATCH},
          Case{1, kTaker, OrderAction::BID, 96, CommandResultCode::MATCHING_ORDER_MISMATCH}}) {
        EXPECT_EQ(increase(c.id, c.uid, c.action, 4, c.reserve), c.code);
        ASSERT_EQ(events.size(), 1U);
        EXPECT_EQ(events[0].event_type, MatcherEventType::REJECT);
        EXPECT_EQ(events[0].reason, RejectReason::NOT_APPLIED);
        EXPECT_EQ(events[0].size, 4);
        EXPECT_EQ(events[0].bidder_hold_price, c.reserve) << "the price R1 held at";
        EXPECT_EQ(book.state_hash(), before);
    }

    book.set_size_increase(SizeIncreasePolicy::REJECT);
    EXPECT_EQ(increase(1, kTaker, OrderAction::BID, 4, 95),
              CommandResultCode::MATCHING_SIZE_INCREASE_REFUSED);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].reason, RejectReason::NOT_APPLIED);
    EXPECT_EQ(book.state_hash(), before);
}

TEST_F(BookChanges, AnIcebergIncreasedShowsAFreshSliceAtTheBack) {
    OrderCommand iceberg = place_command(1, kMaker, OrderAction::ASK, 100, 10);
    iceberg.display_size = 4;
    ASSERT_EQ(run(iceberg), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(2, kOther, OrderAction::ASK, 100, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(10, kTaker, OrderAction::BID, 100, 3, OrderType::IOC, 100),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(increase(1, kMaker, OrderAction::ASK, 6), CommandResultCode::SUCCESS);
    EXPECT_EQ(ask_queue(100), (std::vector<std::int64_t>{2, 1}));
    EXPECT_EQ(book.iceberg(1)->visible, 4);
    EXPECT_EQ(asks()[0].volume, 5 + 4);
}

TEST_F(BookChanges, APendingStopTakesTheLotsToo) {
    OrderCommand stop =
        place_command(5, kTaker, OrderAction::BID, 110, 4, OrderType::STOP_LIMIT, 110);
    stop.stop_price = 105;
    ASSERT_EQ(run(stop), CommandResultCode::SUCCESS);
    ASSERT_EQ(increase(5, kTaker, OrderAction::BID, 2, 110), CommandResultCode::SUCCESS);
    ASSERT_EQ(book.stop_orders().size(), 1U);
    EXPECT_EQ(book.stop_orders()[0].size, 6);
}

TEST_F(BookChanges, AReplaceThatOnlyReducesKeepsThePlace) {
    ASSERT_EQ(place(1, kMaker, OrderAction::ASK, 100, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(2, kOther, OrderAction::ASK, 100, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(replace(1, kMaker, OrderAction::ASK, 100, -2), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::REDUCE);
    EXPECT_EQ(events[0].size, 2);
    EXPECT_EQ(ask_queue(100), (std::vector<std::int64_t>{1, 2}));
    EXPECT_EQ(order(1)->size, 3);

    ASSERT_EQ(replace(1, kMaker, OrderAction::ASK, 100, 0), CommandResultCode::SUCCESS);
    EXPECT_TRUE(events.empty()) << "nothing to change";
}

TEST_F(BookChanges, AReplaceThatAddsAtTheSamePriceIsAnIncrease) {
    ASSERT_EQ(place(1, kMaker, OrderAction::ASK, 100, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(2, kOther, OrderAction::ASK, 100, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(replace(1, kMaker, OrderAction::ASK, 100, 2), CommandResultCode::SUCCESS);
    EXPECT_EQ(ask_queue(100), (std::vector<std::int64_t>{2, 1}));
    EXPECT_EQ(order(1)->size, 7);
}

TEST_F(BookChanges, AReplaceThatReducesAndMovesWithoutTradingIsAReduce) {
    ASSERT_EQ(place(1, kMaker, OrderAction::ASK, 100, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(replace(1, kMaker, OrderAction::ASK, 102, -2), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::REDUCE);
    EXPECT_EQ(events[0].size, 2);
    EXPECT_EQ(events[0].price, 100) << "the price the lots were held at";
    EXPECT_EQ(order(1)->price, 102);
    EXPECT_EQ(order(1)->size, 3);
}

TEST_F(BookChanges, AReplaceToANewPriceMovesTheOrderWithItsNewSize) {
    ASSERT_EQ(place(1, kMaker, OrderAction::ASK, 100, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(2, kOther, OrderAction::ASK, 101, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(replace(1, kMaker, OrderAction::ASK, 101, 3), CommandResultCode::SUCCESS);
    EXPECT_TRUE(events.empty());
    EXPECT_EQ(ask_queue(101), (std::vector<std::int64_t>{2, 1}));
    EXPECT_EQ(order(1)->size, 8);
    EXPECT_TRUE(ask_queue(100).empty());
}

TEST_F(BookChanges, AReplaceThatReducesAndTradesReleasesFirstThenTrades) {
    ASSERT_EQ(place(1, kTaker, OrderAction::BID, 99, 5, OrderType::GTC, 99),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(place(2, kMaker, OrderAction::ASK, 100, 1), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(3, kTaker, OrderAction::BID, 90, 5, OrderType::GTC, 100),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(replace(3, kTaker, OrderAction::BID, 100, -1, 100), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 2U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::REJECT) << "a REDUCE may not precede trades";
    EXPECT_EQ(events[0].reason, RejectReason::REPLACED);
    EXPECT_EQ(events[0].size, 1);
    EXPECT_EQ(events[0].bidder_hold_price, 100);
    EXPECT_EQ(events[1].event_type, MatcherEventType::TRADE);
    EXPECT_EQ(events[1].size, 1);
    EXPECT_EQ(order(3)->size, 4);
    EXPECT_EQ(order(3)->remaining(), 3);
    EXPECT_EQ(order(3)->price, 100);
}

TEST_F(BookChanges, AReplaceStoppedAtItsOwnersOrderReleasesTheReducedLotsWithTheRest) {
    book.set_self_trade_prevention(SelfTradePrevention::CANCEL_INCOMING);
    ASSERT_EQ(place(1, kTaker, OrderAction::ASK, 100, 2), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(3, kTaker, OrderAction::BID, 90, 5, OrderType::GTC, 100),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(replace(3, kTaker, OrderAction::BID, 100, -1, 100), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U) << "one release at the head: the rejection, with the reduced lot";
    EXPECT_EQ(events[0].event_type, MatcherEventType::REJECT);
    EXPECT_EQ(events[0].size, 5);
    EXPECT_EQ(events[0].bidder_hold_price, 100);
    EXPECT_FALSE(order(3).has_value());
}

TEST_F(BookChanges, AReplaceCannotTakeMoreThanIsLeft) {
    ASSERT_EQ(place(1, kMaker, OrderAction::ASK, 100, 5), CommandResultCode::SUCCESS);
    const StateHash before = book.state_hash();
    EXPECT_EQ(replace(1, kMaker, OrderAction::ASK, 101, -5),
              CommandResultCode::MATCHING_REDUCE_FAILED_WRONG_SIZE);
    EXPECT_TRUE(events.empty()) << "nothing was held for a reduction";
    EXPECT_EQ(book.state_hash(), before);
}

TEST_F(BookChanges, AReplaceOfAPostOnlyOrderIntoTheOtherSideIsRefused) {
    ASSERT_EQ(place(1, kMaker, OrderAction::ASK, 100, 5), CommandResultCode::SUCCESS);
    OrderCommand resting = place_command(10, kTaker, OrderAction::BID, 95, 3, OrderType::GTC, 105);
    resting.post_only = true;
    ASSERT_EQ(run(resting), CommandResultCode::SUCCESS);
    const StateHash before = book.state_hash();

    EXPECT_EQ(replace(10, kTaker, OrderAction::BID, 100, -1),
              CommandResultCode::MATCHING_POST_ONLY_WOULD_TRADE);
    EXPECT_TRUE(events.empty()) << "nothing was held for a reduction";
    EXPECT_EQ(book.state_hash(), before) << "refused, and nothing changed";
    EXPECT_EQ(replace(10, kTaker, OrderAction::BID, 99, -1), CommandResultCode::SUCCESS);
    EXPECT_EQ(order(10)->price, 99);
    EXPECT_EQ(order(10)->size, 2);
}

TEST_F(BookChanges, AReplaceToAPriceOutsideTheBandIsRefused) {
    spec.band_bps = 1'000;
    rebuild_book();
    ASSERT_EQ(place(90, kOther, OrderAction::ASK, 100, 1), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(91, kTaker, OrderAction::BID, 100, 1, OrderType::GTC, 100),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(book.last_trade_price(), 100);
    ASSERT_EQ(place(1, kMaker, OrderAction::ASK, 105, 5), CommandResultCode::SUCCESS);
    const StateHash before = book.state_hash();

    EXPECT_EQ(replace(1, kMaker, OrderAction::ASK, 111, -1), CommandResultCode::PRICE_OUTSIDE_BAND);
    EXPECT_EQ(book.state_hash(), before);
    EXPECT_EQ(replace(1, kMaker, OrderAction::ASK, 110, -1), CommandResultCode::SUCCESS);
    EXPECT_EQ(order(1)->price, 110);
}

TEST_F(BookChanges, AReplaceOfAPendingStopChangesItsLimitAndSize) {
    OrderCommand stop =
        place_command(5, kTaker, OrderAction::BID, 110, 4, OrderType::STOP_LIMIT, 112);
    stop.stop_price = 105;
    ASSERT_EQ(run(stop), CommandResultCode::SUCCESS);
    ASSERT_EQ(replace(5, kTaker, OrderAction::BID, 111, -1, 112), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::REDUCE);
    EXPECT_EQ(events[0].size, 1);
    ASSERT_EQ(book.stop_orders().size(), 1U);
    EXPECT_EQ(book.stop_orders()[0].size, 3);
    EXPECT_EQ(book.stop_orders()[0].price, 111);
    EXPECT_EQ(book.stop_orders()[0].stop_price, 105) << "the trigger stays";
}

TEST_F(BookChanges, AHaltedBookRefusesChangesAndGivesWhatWasHeldBack) {
    ASSERT_EQ(place(1, kMaker, OrderAction::ASK, 100, 5), CommandResultCode::SUCCESS);
    OrderCommand halt{};
    halt.command = OrderCommandType::SET_SYMBOL_STATUS;
    halt.symbol = testing::kSymbolId;
    halt.size = to_code(SymbolStatus::HALTED);
    ASSERT_EQ(run(halt), CommandResultCode::SUCCESS);

    EXPECT_EQ(increase(1, kMaker, OrderAction::ASK, 2), CommandResultCode::MATCHING_SYMBOL_HALTED);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].reason, RejectReason::NOT_APPLIED);
    EXPECT_EQ(replace(1, kMaker, OrderAction::ASK, 100, -2),
              CommandResultCode::MATCHING_SYMBOL_HALTED);
    EXPECT_TRUE(events.empty()) << "a reduction held nothing";
    EXPECT_EQ(order(1)->size, 5);
}

TEST_F(BookChanges, AUserWhoMayNotMoveChangesAnOrderOnlyWhereItStands) {
    ASSERT_EQ(place(1, kMaker, OrderAction::ASK, 100, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(2, kTaker, OrderAction::BID, 90, 5, OrderType::GTC, 95),
              CommandResultCode::SUCCESS);
    for (const CommandResultCode refused : {CommandResultCode::RISK_ACCOUNT_CANCEL_ONLY,
                                            CommandResultCode::USER_MGMT_USER_SUSPENDED}) {
        OrderCommand moving =
            change(OrderCommandType::REPLACE_ORDER, 1, kMaker, OrderAction::ASK, 90, -1);
        moving.result_code = refused;
        EXPECT_EQ(run(moving), refused) << "it would have traded";
        EXPECT_TRUE(events.empty());
        ASSERT_TRUE(order(1).has_value());
        EXPECT_EQ(order(1)->price, 100);
    }
    ASSERT_TRUE(order(1).has_value());
    EXPECT_EQ(order(1)->size, 5);
    EXPECT_EQ(order(2)->size, 5) << "nothing traded";

    OrderCommand in_place =
        change(OrderCommandType::REPLACE_ORDER, 1, kMaker, OrderAction::ASK, 100, -2);
    in_place.result_code = CommandResultCode::RISK_ACCOUNT_CANCEL_ONLY;
    EXPECT_EQ(run(in_place), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::REDUCE);
    EXPECT_EQ(order(1)->size, 3);

    OrderCommand adding =
        change(OrderCommandType::REPLACE_ORDER, 1, kMaker, OrderAction::ASK, 100, 1);
    adding.result_code = CommandResultCode::RISK_ACCOUNT_CANCEL_ONLY;
    EXPECT_EQ(run(adding), CommandResultCode::RISK_ACCOUNT_CANCEL_ONLY);
    EXPECT_EQ(order(1)->size, 3);

    OrderCommand stop =
        place_command(5, kTaker, OrderAction::BID, 110, 4, OrderType::STOP_LIMIT, 112);
    stop.stop_price = 105;
    ASSERT_EQ(run(stop), CommandResultCode::SUCCESS);
    OrderCommand new_limit =
        change(OrderCommandType::REPLACE_ORDER, 5, kTaker, OrderAction::BID, 111, -1, 112);
    new_limit.result_code = CommandResultCode::USER_MGMT_USER_SUSPENDED;
    EXPECT_EQ(run(new_limit), CommandResultCode::USER_MGMT_USER_SUSPENDED)
        << "a stop's new limit moves it";
    OrderCommand stop_in_place =
        change(OrderCommandType::REPLACE_ORDER, 5, kTaker, OrderAction::BID, 110, -1, 112);
    stop_in_place.result_code = CommandResultCode::USER_MGMT_USER_SUSPENDED;
    EXPECT_EQ(run(stop_in_place), CommandResultCode::SUCCESS);
    ASSERT_EQ(book.stop_orders().size(), 1U);
    EXPECT_EQ(book.stop_orders()[0].size, 3);
    EXPECT_EQ(book.stop_orders()[0].price, 110);
}

class BookSweeps : public BookFixture<OEME_BOOK_UNDER_TEST> {};

TEST_F(BookSweeps, ACancelOfTheSymbolTakesEveryOrderAndStopOfEveryUser) {
    ASSERT_EQ(place(1, 600, OrderAction::ASK, 100, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(2, 601, OrderAction::ASK, 101, 3), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(3, 500, OrderAction::BID, 90, 4, OrderType::GTC, 92),
              CommandResultCode::SUCCESS);
    OrderCommand stop = place_command(4, 501, OrderAction::BID, 110, 2, OrderType::STOP_LIMIT, 110);
    stop.stop_price = 108;
    ASSERT_EQ(run(stop), CommandResultCode::SUCCESS);

    OrderCommand sweep{};
    sweep.command = OrderCommandType::CANCEL_SYMBOL_ORDERS;
    sweep.symbol = testing::kSymbolId;
    ASSERT_EQ(run(sweep), CommandResultCode::SUCCESS);

    ASSERT_EQ(events.size(), 4U);
    EXPECT_EQ(events[0].matched_order_id, 1);
    EXPECT_EQ(events[0].matched_order_uid, 600);
    EXPECT_EQ(events[1].matched_order_id, 2);
    EXPECT_EQ(events[2].event_type, MatcherEventType::MASS_CANCEL_BID);
    EXPECT_EQ(events[2].bidder_hold_price, 92);
    EXPECT_EQ(events[3].matched_order_id, 4) << "the stops after the book";
    EXPECT_EQ(book.order_count(), 0U);
    EXPECT_TRUE(book.stop_orders().empty());
}

TEST_F(BookSweeps, AUsersOrdersGoOntoAChainGivenAndNobodyElses) {
    ASSERT_EQ(place(1, 600, OrderAction::ASK, 100, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(2, 601, OrderAction::ASK, 100, 3), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(3, 600, OrderAction::BID, 90, 4, OrderType::GTC, 90),
              CommandResultCode::SUCCESS);
    EventChain chain;
    book.cancel_user_orders(600, chain);
    std::vector<std::int64_t> ids;
    for (EventRef ref = chain.head(); ref != kNoEvent; ref = pool[ref].next) {
        ids.push_back(pool[ref].matched_order_id);
    }
    EXPECT_EQ(ids, (std::vector<std::int64_t>{1, 3}));
    EXPECT_TRUE(order(2).has_value());
    EXPECT_TRUE(book.validate_internal_state());
    pool.release_chain(chain.head());
}

class BookNumbers : public BookFixture<OEME_BOOK_UNDER_TEST> {};

TEST_F(BookNumbers, EveryTradeHasTheNextNumberOfItsSymbol) {
    ASSERT_EQ(place(1, 600, OrderAction::ASK, 100, 2), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(2, 601, OrderAction::ASK, 101, 2), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(10, 500, OrderAction::BID, 101, 3, OrderType::IOC, 101),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 2U);
    EXPECT_EQ(events[0].trade_id, 1);
    EXPECT_EQ(events[1].trade_id, 2);
    EXPECT_EQ(book.trade_seq(), 2);

    ASSERT_EQ(place(11, 500, OrderAction::BID, 101, 1, OrderType::IOC, 101),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].trade_id, 3) << "no gap from one command to the next";

    const StateHash before = book.state_hash();
    book.restore_trade_seq(4);
    EXPECT_NE(book.state_hash(), before) << "the number is state";
}

TEST_F(BookNumbers, AFullBookRestsNothingMoreAndTheTradesStand) {
    spec.max_orders = 2;
    rebuild_book();
    ASSERT_EQ(place(1, 600, OrderAction::ASK, 100, 2), CommandResultCode::SUCCESS);
    OrderCommand stop = place_command(2, 601, OrderAction::BID, 110, 1, OrderType::STOP_LIMIT, 110);
    stop.stop_price = 109;
    ASSERT_EQ(run(stop), CommandResultCode::SUCCESS);

    ASSERT_EQ(place(10, 500, OrderAction::BID, 90, 3, OrderType::GTC, 90),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::REJECT);
    EXPECT_EQ(events[0].reason, RejectReason::BOOK_FULL);
    EXPECT_EQ(events[0].size, 3);
    EXPECT_FALSE(order(10).has_value());
    ASSERT_EQ(place(13, 500, OrderAction::BID, 100, 1, OrderType::GTC, 100),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::TRADE);

    ASSERT_EQ(cancel(1, 600), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(11, 500, OrderAction::BID, 90, 1, OrderType::GTC, 90),
              CommandResultCode::SUCCESS);
    EXPECT_TRUE(order(11).has_value());
    OrderCommand another =
        place_command(12, 601, OrderAction::BID, 110, 1, OrderType::STOP_LIMIT, 110);
    another.stop_price = 109;
    ASSERT_EQ(run(another), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].reason, RejectReason::BOOK_FULL) << "a stop counts too";
}

} // namespace
} // namespace oeme::core
