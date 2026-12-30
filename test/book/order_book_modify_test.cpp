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

class BookModify : public BookFixture<OEME_BOOK_UNDER_TEST> {};

TEST_F(BookModify, CancelAnAskEmitsOneReduce) {
    build_canonical_fixture();

    ASSERT_EQ(cancel(1, 412), CommandResultCode::SUCCESS);

    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::REDUCE);
    EXPECT_EQ(events[0].size, 100) << "the whole remaining size is released";
    EXPECT_EQ(events[0].price, 81'600);
    EXPECT_TRUE(events[0].active_order_completed);

    EXPECT_FALSE(order(1).has_value());
}

TEST_F(BookModify, CancelABidCarriesItsReservePrice) {
    build_canonical_fixture();

    ASSERT_EQ(cancel(4, 412), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].bidder_hold_price, 82'000)
        << "the risk engine releases against what was held, not against the price";
}

TEST_F(BookModify, CancelWritesTheSideBackForTheRiskEngine) {
    build_canonical_fixture();

    OrderCommand cmd{};
    cmd.command = OrderCommandType::CANCEL_ORDER;
    cmd.order_id = 4;
    cmd.uid = 412;
    cmd.action = OrderAction::ASK;

    ASSERT_EQ(run(cmd), CommandResultCode::SUCCESS);
    EXPECT_EQ(cmd.action, OrderAction::BID) << "the matching engine fills the side in";
}

TEST_F(BookModify, CancelThatEmptiesALevelRemovesIt) {
    build_canonical_fixture();
    ASSERT_EQ(asks().size(), 4U);

    ASSERT_EQ(cancel(10, 412), CommandResultCode::SUCCESS);

    const auto remaining = asks();
    EXPECT_EQ(remaining.size(), 3U);
    EXPECT_TRUE(std::ranges::none_of(remaining,
                                     [](const Level& l) noexcept { return l.price == 200'954; }));
}

TEST_F(BookModify, CancelOfAnUnknownIdChangesNothing) {
    build_canonical_fixture();
    const StateHash before = book.state_hash();

    EXPECT_EQ(cancel(999, 412), CommandResultCode::MATCHING_UNKNOWN_ORDER_ID);
    EXPECT_EQ(book.state_hash(), before);
    EXPECT_TRUE(events.empty());
}

TEST_F(BookModify, CancelOfAnotherUsersOrderChangesNothing) {
    build_canonical_fixture();
    const StateHash before = book.state_hash();

    EXPECT_EQ(cancel(1, /*uid=*/999), CommandResultCode::MATCHING_UNKNOWN_ORDER_ID)
        << "the same code as for an unknown id, so probing reveals nothing";
    EXPECT_EQ(book.state_hash(), before);
    EXPECT_TRUE(order(1).has_value());
}

TEST_F(BookModify, ReducePartially) {
    build_canonical_fixture();

    ASSERT_EQ(reduce(1, 412, 30), CommandResultCode::SUCCESS);

    ASSERT_TRUE(order(1).has_value());
    EXPECT_EQ(order(1)->size, 70);
    EXPECT_EQ(order(1)->filled, 0) << "trap 5: a reduce never touches filled";
    EXPECT_EQ(asks()[1], (Level{81'600, 70, 1}));

    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::REDUCE);
    EXPECT_EQ(events[0].size, 30);
    EXPECT_FALSE(events[0].active_order_completed);
}

TEST_F(BookModify, ReduceToZeroIsACancel) {
    build_canonical_fixture();

    ASSERT_EQ(reduce(1, 412, 100), CommandResultCode::SUCCESS);

    EXPECT_FALSE(order(1).has_value());
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].size, 100);
    EXPECT_TRUE(events[0].active_order_completed);
}

TEST_F(BookModify, ReduceByMoreThanRemainingIsClamped) {
    build_canonical_fixture();

    ASSERT_EQ(reduce(1, 412, 100'000), CommandResultCode::SUCCESS);

    EXPECT_FALSE(order(1).has_value());
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].size, 100) << "the released amount is what was there, not what was asked";
}

TEST_F(BookModify, ReduceOfAPartiallyFilledOrderUsesTheRemainder) {
    build_canonical_fixture();
    ASSERT_EQ(place(20, 500, OrderAction::BID, 81'599, 30, OrderType::IOC, 82'000),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(order(2)->remaining(), 20);

    ASSERT_EQ(reduce(2, 412, 100), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].size, 20) << "clamped to what still works, not to the original size";
}

TEST_F(BookModify, ReduceByZeroOrNegativeIsRefused) {
    build_canonical_fixture();
    const StateHash before = book.state_hash();

    EXPECT_EQ(reduce(1, 412, 0), CommandResultCode::MATCHING_REDUCE_FAILED_WRONG_SIZE);
    EXPECT_EQ(reduce(1, 412, -5), CommandResultCode::MATCHING_REDUCE_FAILED_WRONG_SIZE);
    EXPECT_EQ(book.state_hash(), before);
}

TEST_F(BookModify, ReduceOfAnUnknownOrForeignOrderIsRefused) {
    build_canonical_fixture();
    const StateHash before = book.state_hash();

    EXPECT_EQ(reduce(999, 412, 5), CommandResultCode::MATCHING_UNKNOWN_ORDER_ID);
    EXPECT_EQ(reduce(1, /*uid=*/999, 5), CommandResultCode::MATCHING_UNKNOWN_ORDER_ID);
    EXPECT_EQ(book.state_hash(), before);
}

TEST_F(BookModify, MoveIntoAnExistingLevel) {
    build_canonical_fixture();

    ASSERT_EQ(move_to(7, 412, 81'590), CommandResultCode::SUCCESS);

    EXPECT_EQ(bids()[1], (Level{81'590, 41, 3}));
    EXPECT_TRUE(
        std::ranges::none_of(bids(), [](const Level& l) noexcept { return l.price == 81'200; }));
}

TEST_F(BookModify, MoveIntoANewLevel) {
    build_canonical_fixture();

    ASSERT_EQ(move_to(7, 412, 81'300), CommandResultCode::SUCCESS);
    EXPECT_EQ(bids()[2], (Level{81'300, 20, 1}));
}

TEST_F(BookModify, MoveLosesTimePriority) {
    build_canonical_fixture();

    const auto ids_at = [this](std::int64_t price) {
        std::vector<std::int64_t> out;
        for (const Order& order : book.bid_orders()) {
            if (order.price == price) {
                out.push_back(order.order_id);
            }
        }
        return out;
    };

    ASSERT_EQ(ids_at(81'590), (std::vector<std::int64_t>{5, 6}));

    ASSERT_EQ(move_to(5, 412, 81'580), CommandResultCode::SUCCESS);
    ASSERT_EQ(move_to(5, 412, 81'590), CommandResultCode::SUCCESS);

    EXPECT_EQ(ids_at(81'590), (std::vector<std::int64_t>{6, 5}))
        << "the moved order rejoins at the tail, behind the one that stayed";

    ASSERT_EQ(cancel(4, 412), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(30, 500, OrderAction::ASK, 81'590, 1, OrderType::IOC),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].matched_order_id, 6);
}

TEST_F(BookModify, MoveThatFullyMatchesRemovesTheOrder) {
    build_canonical_fixture();
    ASSERT_EQ(move_to(4, 412, 81'599), CommandResultCode::SUCCESS);

    EXPECT_FALSE(order(4).has_value()) << "fully filled by the move";
    EXPECT_EQ(asks()[0], (Level{81'599, 35, 2}));
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].price, 81'599) << "a move trades at the maker's price";
}

TEST_F(BookModify, MoveThatMatchesAcrossTwoLevelsAndRests) {
    build_canonical_fixture();
    ASSERT_EQ(place(30, 412, OrderAction::BID, 81'000, 200, OrderType::GTC, 82'000),
              CommandResultCode::SUCCESS);

    ASSERT_EQ(move_to(30, 412, 81'600), CommandResultCode::SUCCESS);

    EXPECT_EQ(asks()[0].price, 200'954) << "both crossing levels were consumed";
    ASSERT_TRUE(order(30).has_value());
    EXPECT_EQ(order(30)->filled, 175);
    EXPECT_EQ(order(30)->remaining(), 25);
    EXPECT_EQ(bids()[0], (Level{81'600, 25, 1}));
}

TEST_F(BookModify, MoveOfAnUnknownOrForeignOrderIsRefused) {
    build_canonical_fixture();
    const StateHash before = book.state_hash();

    EXPECT_EQ(move_to(999, 412, 81'000), CommandResultCode::MATCHING_UNKNOWN_ORDER_ID);
    EXPECT_EQ(move_to(1, /*uid=*/999, 81'000), CommandResultCode::MATCHING_UNKNOWN_ORDER_ID);
    EXPECT_EQ(book.state_hash(), before);
}

TEST_F(BookModify, MoveToANonPositivePriceIsRefused) {
    ASSERT_EQ(place(100, 412, OrderAction::ASK, 81'700, 5), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(101, 413, OrderAction::BID, 81'000, 5, OrderType::GTC, 81'500),
              CommandResultCode::SUCCESS);
    const StateHash before = book.state_hash();

    EXPECT_EQ(move_to(100, 412, 0), CommandResultCode::INVALID_ORDER_PRICE);
    EXPECT_EQ(move_to(100, 412, -1'000), CommandResultCode::INVALID_ORDER_PRICE);
    EXPECT_EQ(move_to(101, 413, 0), CommandResultCode::INVALID_ORDER_PRICE);
    EXPECT_EQ(book.state_hash(), before) << "a refused move changes nothing";
}

TEST_F(BookModify, MoveOfAnAskBelowItsFeeIsRefused) {
    spec.taker_fee = 25'000;
    rebuild_book();
    ASSERT_EQ(place(100, 412, OrderAction::ASK, 10, 1), CommandResultCode::SUCCESS);

    EXPECT_EQ(move_to(100, 412, 2), CommandResultCode::RISK_ASK_PRICE_LOWER_THAN_FEE);
    EXPECT_EQ(order(100)->price, 10);
    EXPECT_EQ(move_to(100, 412, 3), CommandResultCode::SUCCESS);
}

TEST_F(BookModify, MoveWhoseProceedsWouldOverflowIsRefused) {
    ASSERT_EQ(place(100, 412, OrderAction::ASK, 81'700, 1'000), CommandResultCode::SUCCESS);
    EXPECT_EQ(move_to(100, 412, std::numeric_limits<std::int64_t>::max() / 10'000),
              CommandResultCode::ORDER_AMOUNT_OVERFLOW);
    EXPECT_EQ(order(100)->price, 81'700);
}

TEST_F(BookModify, MoveOfASpotBidAboveItsReserveIsRefused) {
    build_canonical_fixture();
    const StateHash before = book.state_hash();

    EXPECT_EQ(move_to(4, 412, 82'001),
              CommandResultCode::MATCHING_MOVE_FAILED_PRICE_OVER_RISK_LIMIT);
    EXPECT_EQ(book.state_hash(), before) << "a refused move changes nothing";
    EXPECT_EQ(order(4)->price, 81'593);
}

TEST_F(BookModify, MoveToExactlyTheReservePriceIsAllowed) {
    build_canonical_fixture();
    EXPECT_EQ(move_to(4, 412, 82'000), CommandResultCode::SUCCESS);
}

TEST_F(BookModify, MoveOfAnAskIgnoresTheReserveCheck) {
    build_canonical_fixture();
    EXPECT_EQ(move_to(1, 412, 500'000), CommandResultCode::SUCCESS);
    EXPECT_EQ(order(1)->price, 500'000);
}

TEST_F(BookModify, AFuturesBidIsNotSubjectToTheReserveCheck) {
    spec = testing::futures_symbol();
    rebuild_book();

    ASSERT_EQ(place(1, 412, OrderAction::BID, 81'000, 10, OrderType::GTC, /*reserve=*/81'000),
              CommandResultCode::SUCCESS);
    EXPECT_EQ(move_to(1, 412, 90'000), CommandResultCode::SUCCESS);
}

TEST_F(BookModify, FokBudgetBidWithAnExactBudgetFills) {
    build_canonical_fixture();
    // 75 rest at 81,599: exactly 6,119,925.
    ASSERT_EQ(place(30, 500, OrderAction::BID, 6'119'925, 75, OrderType::FOK_BUDGET, 82'000),
              CommandResultCode::SUCCESS);

    EXPECT_EQ(asks()[0].price, 81'600) << "the level was consumed";
    EXPECT_EQ(events.size(), 2U);
    EXPECT_TRUE(std::ranges::none_of(events, [](const MatcherTradeEvent& e) noexcept {
        return e.event_type == MatcherEventType::REJECT;
    }));
}

TEST_F(BookModify, FokBudgetBidWhoseCostPassesSixtyFourBitsIsRejectedWhole) {
    // Each level's cost fits, their sum does not: two levels of 2^31 lots at 2^31 cost 2^63.
    constexpr std::int64_t kBig = std::int64_t{1} << 31;
    ASSERT_EQ(place(1, 100, OrderAction::ASK, kBig, kBig), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(2, 100, OrderAction::ASK, kBig + 1, kBig), CommandResultCode::SUCCESS);
    const StateHash before = book.state_hash();
    events.clear();

    ASSERT_EQ(place(30, 500, OrderAction::BID, std::int64_t{1} << 32, 2 * kBig,
                    OrderType::FOK_BUDGET, kBig + 1),
              CommandResultCode::SUCCESS);
    EXPECT_EQ(book.state_hash(), before) << "a budget order that cannot be covered must not trade";
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::REJECT);
}

TEST_F(BookModify, FokBudgetBidWithExtraBudgetFills) {
    build_canonical_fixture();
    ASSERT_EQ(place(30, 500, OrderAction::BID, 9'000'000, 75, OrderType::FOK_BUDGET, 82'000),
              CommandResultCode::SUCCESS);
    EXPECT_EQ(asks()[0].price, 81'600);
}

TEST_F(BookModify, FokBudgetBidOutOfBudgetIsRejectedWhole) {
    build_canonical_fixture();
    const StateHash before = book.state_hash();

    ASSERT_EQ(place(30, 500, OrderAction::BID, 6'119'924, 75, OrderType::FOK_BUDGET, 82'000),
              CommandResultCode::SUCCESS);

    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::REJECT);
    EXPECT_EQ(events[0].size, 75) << "all or nothing: the full size is refused";
    EXPECT_EQ(events[0].reason, RejectReason::FILL_CONDITION);
    EXPECT_EQ(book.state_hash(), before) << "and nothing traded";
}

TEST_F(BookModify, FokBudgetAskWithExactExpectationFills) {
    build_canonical_fixture();
    // 40 rest at 81,593: exactly 3,263,720.
    ASSERT_EQ(place(30, 500, OrderAction::ASK, 3'263'720, 40, OrderType::FOK_BUDGET),
              CommandResultCode::SUCCESS);

    EXPECT_EQ(bids()[0].price, 81'590);
    EXPECT_EQ(events.size(), 1U);
}

TEST_F(BookModify, FokBudgetAskAcceptsLessThanTheWalkedProceeds) {
    build_canonical_fixture();
    ASSERT_EQ(place(30, 500, OrderAction::ASK, 3'000'000, 40, OrderType::FOK_BUDGET),
              CommandResultCode::SUCCESS);
    EXPECT_EQ(bids()[0].price, 81'590);
}

TEST_F(BookModify, FokBudgetAskBelowExpectationIsRejectedWhole) {
    build_canonical_fixture();
    const StateHash before = book.state_hash();

    ASSERT_EQ(place(30, 500, OrderAction::ASK, 3'263'721, 40, OrderType::FOK_BUDGET),
              CommandResultCode::SUCCESS);

    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::REJECT);
    EXPECT_EQ(events[0].size, 40);
    EXPECT_EQ(book.state_hash(), before);
}

TEST_F(BookModify, FokBudgetIsRejectedWhenTheSideCannotCoverIt) {
    build_canonical_fixture();
    ASSERT_EQ(place(30, 500, OrderAction::BID, 1'000'000'000, 246, OrderType::FOK_BUDGET, 300'000),
              CommandResultCode::SUCCESS);

    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, MatcherEventType::REJECT);
    EXPECT_EQ(events[0].size, 246) << "no liquidity, no partial fill";
    EXPECT_EQ(events[0].reason, RejectReason::FILL_CONDITION);
}

TEST_F(BookModify, FokBudgetIgnoresThePriceCapWhileWalking) {
    build_canonical_fixture();
    // 85 lots costs 75 * 81,599 + 10 * 81,600 = 6,935,925.
    ASSERT_EQ(place(30, 500, OrderAction::BID, 6'935'925, 85, OrderType::FOK_BUDGET, 82'000),
              CommandResultCode::SUCCESS);

    EXPECT_EQ(asks()[0], (Level{81'600, 90, 1}));
    EXPECT_EQ(events.size(), 3U);
}

TEST_F(BookModify, ManyOrdersAddedAndRemovedInADifferentOrder) {
    constexpr std::int64_t kCount = 12'000;

    for (std::int64_t i = 0; i < kCount; ++i) {
        OrderCommand cmd = place_command(i + 1, 412, OrderAction::ASK, 100'000 + i, 10);
        ASSERT_EQ(run_unchecked(cmd), CommandResultCode::SUCCESS);
        if (i % 2'000 == 0) {
            ASSERT_TRUE(book.validate_internal_state()) << "while adding, at " << i;
        }
    }

    ASSERT_EQ(book.order_count(), static_cast<std::size_t>(kCount));
    ASSERT_EQ(book.ask_level_count(), static_cast<std::size_t>(kCount));
    ASSERT_TRUE(book.validate_internal_state());

    std::vector<std::int64_t> ids(kCount);
    std::iota(ids.begin(), ids.end(), 1);
    std::shuffle(ids.begin(), ids.end(), std::mt19937_64{20260903});

    for (std::size_t i = 0; i < ids.size(); ++i) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::CANCEL_ORDER;
        cmd.order_id = ids[i];
        cmd.uid = 412;
        ASSERT_EQ(run_unchecked(cmd), CommandResultCode::SUCCESS) << "cancelling id " << ids[i];
        if (i % 2'000 == 0) {
            ASSERT_TRUE(book.validate_internal_state()) << "while removing, at " << i;
        }
    }

    EXPECT_EQ(book.order_count(), 0U);
    EXPECT_EQ(book.ask_level_count(), 0U);
    EXPECT_EQ(book.bid_level_count(), 0U);
    EXPECT_TRUE(asks().empty());
    EXPECT_TRUE(bids().empty());
    EXPECT_TRUE(book.validate_internal_state());
}

class BookMassCancel : public BookFixture<OEME_BOOK_UNDER_TEST> {
protected:
    CommandResultCode cancel_all(std::int64_t uid) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::CANCEL_ALL_ORDERS;
        cmd.uid = uid;
        cmd.symbol = testing::kSymbolId;
        return run(cmd);
    }
};

TEST_F(BookMassCancel, AUserTheRiskEngineFoundNothingOpenForIsNotLookedFor) {
    ASSERT_EQ(place(1, 500, OrderAction::ASK, 102, 10), CommandResultCode::SUCCESS);
    OrderCommand cmd{};
    cmd.command = OrderCommandType::CANCEL_ALL_ORDERS;
    cmd.uid = 500;
    cmd.symbol = testing::kSymbolId;
    cmd.result_code = kNothingOpen;
    EXPECT_EQ(run(cmd), CommandResultCode::SUCCESS);
    EXPECT_TRUE(events.empty());
    EXPECT_EQ(book.order_count(), 1U) << "the book walked its orders all the same";
}

TEST_F(BookMassCancel, RemovesEveryOrderOfTheUserOnBothSidesAndNobodyElses) {
    ASSERT_EQ(place(1, 500, OrderAction::ASK, 102, 10), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(2, 600, OrderAction::ASK, 101, 20), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(3, 500, OrderAction::ASK, 101, 30), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(4, 500, OrderAction::BID, 99, 40, OrderType::GTC, 105),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(place(5, 600, OrderAction::BID, 99, 50, OrderType::GTC, 99),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(place(6, 500, OrderAction::BID, 98, 60, OrderType::GTC, 98),
              CommandResultCode::SUCCESS);

    ASSERT_EQ(cancel_all(500), CommandResultCode::SUCCESS);

    ASSERT_EQ(events.size(), 4U);
    const std::vector<std::int64_t> ids{events[0].matched_order_id, events[1].matched_order_id,
                                        events[2].matched_order_id, events[3].matched_order_id};
    EXPECT_EQ(ids, (std::vector<std::int64_t>{3, 1, 4, 6}));
    EXPECT_EQ(events[0].event_type, Type::MASS_CANCEL_ASK);
    EXPECT_EQ(events[1].event_type, Type::MASS_CANCEL_ASK);
    EXPECT_EQ(events[2].event_type, Type::MASS_CANCEL_BID);
    EXPECT_EQ(events[3].event_type, Type::MASS_CANCEL_BID);

    EXPECT_EQ(events[0].size, 30);
    EXPECT_EQ(events[0].price, 101);
    EXPECT_EQ(events[2].size, 40);
    EXPECT_EQ(events[2].bidder_hold_price, 105) << "the reserve the bid was held at";
    for (const MatcherTradeEvent& event : events) {
        EXPECT_EQ(event.matched_order_uid, 500);
        EXPECT_TRUE(event.validate_internal_state());
    }

    EXPECT_EQ(asks(), (std::vector<Level>{{101, 20, 1}}));
    EXPECT_EQ(bids(), (std::vector<Level>{{99, 50, 1}}));
    EXPECT_EQ(book.order_count(), 2U);
}

TEST_F(BookMassCancel, ReleasesOnlyWhatAPartlyFilledOrderHasLeft) {
    ASSERT_EQ(place(1, 500, OrderAction::ASK, 100, 10), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(2, 600, OrderAction::BID, 100, 4, OrderType::IOC, 100),
              CommandResultCode::SUCCESS);

    ASSERT_EQ(cancel_all(500), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].size, 6);
    EXPECT_EQ(book.order_count(), 0U);
}

TEST_F(BookMassCancel, AUserWithNothingRestingSucceedsAndChangesNothing) {
    ASSERT_EQ(place(1, 600, OrderAction::ASK, 100, 10), CommandResultCode::SUCCESS);
    const StateHash before = book.state_hash();

    EXPECT_EQ(cancel_all(500), CommandResultCode::SUCCESS)
        << "idempotent: a gateway may send it without knowing whether anything rests";
    EXPECT_TRUE(events.empty());
    EXPECT_EQ(book.state_hash(), before);
}

TEST_F(BookMassCancel, EmptiesAUsersBookOfAThousandOrdersInOneCommand) {
    for (std::int64_t i = 0; i < 500; ++i) {
        OrderCommand ask = place_command(i, 500, OrderAction::ASK, 2'000 + i % 37, 1 + i % 5);
        ASSERT_EQ(run_unchecked(ask), CommandResultCode::SUCCESS);
        OrderCommand bid = place_command(1'000 + i, 500, OrderAction::BID, 1'000 - i % 41,
                                         1 + i % 7, OrderType::GTC, 1'000);
        ASSERT_EQ(run_unchecked(bid), CommandResultCode::SUCCESS);
    }
    ASSERT_EQ(place(5'000, 600, OrderAction::ASK, 2'010, 9), CommandResultCode::SUCCESS);
    ASSERT_EQ(book.order_count(), 1'001U);

    ASSERT_EQ(cancel_all(500), CommandResultCode::SUCCESS);
    EXPECT_EQ(events.size(), 1'000U);
    EXPECT_EQ(book.order_count(), 1U);
    EXPECT_EQ(asks(), (std::vector<Level>{{2'010, 9, 1}}));
    EXPECT_TRUE(bids().empty());
}

constexpr std::int64_t kMe = 500;
constexpr std::int64_t kOther = 600;
using Stp = SelfTradePrevention;

class BookStp : public BookFixture<OEME_BOOK_UNDER_TEST> {
protected:
    void mine_then_theirs() {
        ASSERT_EQ(place(1, kMe, OrderAction::ASK, 100, 10), CommandResultCode::SUCCESS);
        ASSERT_EQ(place(2, kOther, OrderAction::ASK, 100, 10), CommandResultCode::SUCCESS);
    }

    void theirs_then_mine() {
        ASSERT_EQ(place(2, kOther, OrderAction::ASK, 100, 10), CommandResultCode::SUCCESS);
        ASSERT_EQ(place(1, kMe, OrderAction::ASK, 100, 10), CommandResultCode::SUCCESS);
    }

    CommandResultCode my_bid(std::int64_t id,
                             std::int64_t size,
                             OrderType type = OrderType::GTC,
                             std::int64_t price = 100) {
        return place(id, kMe, OrderAction::BID, price, size, type, price);
    }
};

TEST_F(BookStp, OffIsTheReferenceAndTradesWithItself) {
    mine_then_theirs();
    ASSERT_EQ(my_bid(10, 5), CommandResultCode::SUCCESS);

    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, Type::TRADE);
    EXPECT_EQ(events[0].matched_order_uid, kMe);
}

TEST_F(BookStp, CancelRestingRemovesMyOrderAndGoesOnMatching) {
    book.set_self_trade_prevention(Stp::CANCEL_RESTING);
    mine_then_theirs();

    ASSERT_EQ(my_bid(10, 15), CommandResultCode::SUCCESS);

    ASSERT_EQ(events.size(), 2U);
    EXPECT_EQ(events[0].event_type, Type::SELF_TRADE_CANCEL);
    EXPECT_EQ(events[0].matched_order_id, 1);
    EXPECT_EQ(events[0].matched_order_uid, kMe);
    EXPECT_EQ(events[0].size, 10) << "everything my resting order had left";
    EXPECT_EQ(events[0].price, 100);
    EXPECT_TRUE(events[0].matched_order_completed);
    EXPECT_FALSE(events[0].active_order_completed);
    EXPECT_TRUE(events[0].validate_internal_state());

    EXPECT_EQ(events[1].event_type, Type::TRADE);
    EXPECT_EQ(events[1].matched_order_id, 2);
    EXPECT_EQ(events[1].size, 10);

    EXPECT_FALSE(order(1).has_value());
    EXPECT_FALSE(order(2).has_value());
    ASSERT_TRUE(order(10).has_value()) << "the five that found nobody rest as usual";
    EXPECT_EQ(order(10)->remaining(), 5);
}

TEST_F(BookStp, CancelRestingSkipsAPartlyFilledOrderOfMineForWhatItHasLeft) {
    book.set_self_trade_prevention(Stp::CANCEL_RESTING);
    mine_then_theirs();
    ASSERT_EQ(place(3, kOther, OrderAction::BID, 100, 4, OrderType::IOC, 100),
              CommandResultCode::SUCCESS);

    ASSERT_EQ(my_bid(10, 3), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 2U);
    EXPECT_EQ(events[0].event_type, Type::SELF_TRADE_CANCEL);
    EXPECT_EQ(events[0].size, 6);
    EXPECT_EQ(events[1].size, 3);
    EXPECT_EQ(asks(), (std::vector<Level>{{100, 7, 1}}));
}

TEST_F(BookStp, CancelIncomingStopsAtMyOrderAndRestsNothing) {
    book.set_self_trade_prevention(Stp::CANCEL_INCOMING);
    mine_then_theirs();
    const StateHash before = book.state_hash();

    ASSERT_EQ(my_bid(10, 15), CommandResultCode::SUCCESS);

    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, Type::REJECT);
    EXPECT_EQ(events[0].size, 15);
    EXPECT_EQ(events[0].reason, RejectReason::SELF_TRADE);
    EXPECT_EQ(book.state_hash(), before) << "my resting order stays, and nothing new rests";
    EXPECT_FALSE(order(10).has_value());
}

TEST_F(BookStp, CancelIncomingKeepsTheTradesThatCameFirst) {
    book.set_self_trade_prevention(Stp::CANCEL_INCOMING);
    theirs_then_mine();

    ASSERT_EQ(my_bid(10, 15), CommandResultCode::SUCCESS);

    ASSERT_EQ(events.size(), 2U);
    EXPECT_EQ(events[0].event_type, Type::REJECT) << "a rejection is always first";
    EXPECT_EQ(events[0].size, 5);
    EXPECT_EQ(events[1].event_type, Type::TRADE);
    EXPECT_EQ(events[1].matched_order_id, 2);
    EXPECT_TRUE(order(1).has_value());
    EXPECT_FALSE(order(10).has_value());
}

TEST_F(BookStp, CancelIncomingRejectsAnIocRemainderOnce) {
    book.set_self_trade_prevention(Stp::CANCEL_INCOMING);
    mine_then_theirs();

    ASSERT_EQ(my_bid(10, 15, OrderType::IOC), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, Type::REJECT);
    EXPECT_EQ(events[0].size, 15);
}

TEST_F(BookStp, CancelBothRemovesMyOrderAndStops) {
    book.set_self_trade_prevention(Stp::CANCEL_BOTH);
    mine_then_theirs();

    ASSERT_EQ(my_bid(10, 15), CommandResultCode::SUCCESS);

    ASSERT_EQ(events.size(), 2U);
    EXPECT_EQ(events[0].event_type, Type::REJECT);
    EXPECT_EQ(events[0].size, 15);
    EXPECT_EQ(events[1].event_type, Type::SELF_TRADE_CANCEL);
    EXPECT_EQ(events[1].matched_order_id, 1);

    EXPECT_FALSE(order(1).has_value());
    EXPECT_TRUE(order(2).has_value()) << "it stopped: the order behind mine is untouched";
    EXPECT_FALSE(order(10).has_value());
    EXPECT_EQ(asks(), (std::vector<Level>{{100, 10, 1}}));
}

TEST_F(BookStp, ACancelledBidCarriesTheReservePriceItWasHeldAt) {
    book.set_self_trade_prevention(Stp::CANCEL_RESTING);
    ASSERT_EQ(place(1, kMe, OrderAction::BID, 100, 4, OrderType::GTC, 110),
              CommandResultCode::SUCCESS);

    ASSERT_EQ(place(10, kMe, OrderAction::ASK, 100, 4), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, Type::SELF_TRADE_CANCEL);
    EXPECT_EQ(events[0].bidder_hold_price, 110);
    EXPECT_TRUE(bids().empty());
    EXPECT_EQ(asks(), (std::vector<Level>{{100, 4, 1}}));
}

TEST_F(BookStp, AnotherUsersOrdersAreUntouchedInEveryMode) {
    for (const Stp mode : {Stp::CANCEL_RESTING, Stp::CANCEL_INCOMING, Stp::CANCEL_BOTH}) {
        rebuild_book();
        book.set_self_trade_prevention(mode);
        ASSERT_EQ(place(2, kOther, OrderAction::ASK, 100, 10), CommandResultCode::SUCCESS);

        ASSERT_EQ(my_bid(10, 10), CommandResultCode::SUCCESS);
        ASSERT_EQ(events.size(), 1U);
        EXPECT_EQ(events[0].event_type, Type::TRADE);
    }
}

TEST_F(BookStp, FillOrKillIsKilledWhenMyOwnOrderIsInItsWay) {
    for (const Stp mode : {Stp::CANCEL_RESTING, Stp::CANCEL_INCOMING, Stp::CANCEL_BOTH}) {
        rebuild_book();
        book.set_self_trade_prevention(mode);
        theirs_then_mine();
        const StateHash before = book.state_hash();

        ASSERT_EQ(place(10, kMe, OrderAction::BID, 1'500, 15, OrderType::FOK_BUDGET, 1'500),
                  CommandResultCode::SUCCESS);
        ASSERT_EQ(events.size(), 1U);
        EXPECT_EQ(events[0].event_type, Type::REJECT);
        EXPECT_EQ(events[0].size, 15);
        EXPECT_EQ(events[0].reason, RejectReason::SELF_TRADE);
        EXPECT_EQ(book.state_hash(), before);
    }
}

TEST_F(BookStp, FillOrKillFillsWhenMyOrderIsOutOfReach) {
    book.set_self_trade_prevention(Stp::CANCEL_BOTH);
    theirs_then_mine();

    ASSERT_EQ(place(10, kMe, OrderAction::BID, 1'000, 10, OrderType::FOK_BUDGET, 1'000),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, Type::TRADE);
    EXPECT_TRUE(order(1).has_value());
}

TEST_F(BookStp, AFillOrKillDoesNotReachMyOrderPastItsLimit) {
    book.set_self_trade_prevention(Stp::CANCEL_BOTH);
    ASSERT_EQ(place(2, kOther, OrderAction::ASK, 100, 10), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(1, kMe, OrderAction::ASK, 101, 10), CommandResultCode::SUCCESS);
    const StateHash before = book.state_hash();

    ASSERT_EQ(place(10, kMe, OrderAction::BID, 100, 15, OrderType::FOK, 100),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, Type::REJECT);
    EXPECT_EQ(events[0].reason, RejectReason::FILL_CONDITION);
    EXPECT_EQ(book.state_hash(), before);

    ASSERT_EQ(place(11, kMe, OrderAction::BID, 101, 15, OrderType::FOK, 101),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].reason, RejectReason::SELF_TRADE);

    for (const std::int64_t budget : {std::int64_t{1'600}, std::int64_t{100}}) {
        ASSERT_EQ(place(12, kMe, OrderAction::BID, budget, 15, OrderType::FOK_BUDGET, budget),
                  CommandResultCode::SUCCESS);
        ASSERT_EQ(events.size(), 1U);
        EXPECT_EQ(events[0].reason, RejectReason::SELF_TRADE) << budget;
    }
    EXPECT_EQ(book.state_hash(), before);
}

TEST_F(BookStp, AFillOrKillAskDoesNotReachMyBidBelowItsLimit) {
    book.set_self_trade_prevention(Stp::CANCEL_BOTH);
    ASSERT_EQ(place(2, kOther, OrderAction::BID, 100, 10), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(1, kMe, OrderAction::BID, 99, 10), CommandResultCode::SUCCESS);

    ASSERT_EQ(place(10, kMe, OrderAction::ASK, 100, 15, OrderType::FOK, 100),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].reason, RejectReason::FILL_CONDITION);
}

TEST_F(BookStp, AMoveIntoMyOwnOrderIsCancelledWhenTheModeCancelsIncoming) {
    book.set_self_trade_prevention(Stp::CANCEL_INCOMING);
    ASSERT_EQ(place(1, kMe, OrderAction::ASK, 100, 10), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(20, kMe, OrderAction::BID, 90, 5, OrderType::GTC, 105),
              CommandResultCode::SUCCESS);

    ASSERT_EQ(move_to(20, kMe, 100), CommandResultCode::SUCCESS);

    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, Type::REJECT);
    EXPECT_EQ(events[0].size, 5);
    EXPECT_EQ(events[0].bidder_hold_price, 105) << "the order's reserve, not the command's";
    EXPECT_EQ(events[0].reason, RejectReason::SELF_TRADE);
    EXPECT_FALSE(order(20).has_value()) << "taken out to be moved, and not put back";
    EXPECT_TRUE(order(1).has_value());
    EXPECT_TRUE(bids().empty());
}

class BookOwnStp : public BookStp {
protected:
    CommandResultCode my_bid_with(std::int64_t id,
                                  std::int64_t size,
                                  Stp stp,
                                  OrderType type = OrderType::GTC,
                                  std::int64_t price = 100,
                                  std::int64_t reserve = -1) {
        OrderCommand cmd = place_command(id, kMe, OrderAction::BID, price, size, type,
                                         reserve < 0 ? price : reserve);
        cmd.stp = stp;
        return run(cmd);
    }
    CommandResultCode my_ask_with(std::int64_t id, std::int64_t size, Stp stp) {
        OrderCommand cmd = place_command(id, kMe, OrderAction::ASK, 100, size, OrderType::GTC, 0);
        cmd.stp = stp;
        return run(cmd);
    }
};

TEST_F(BookOwnStp, AnOrdersOwnModeDecidesOverTheVenues) {
    book.set_self_trade_prevention(Stp::CANCEL_INCOMING);
    mine_then_theirs();

    ASSERT_EQ(my_bid_with(10, 15, Stp::CANCEL_RESTING), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 2U);
    EXPECT_EQ(events[0].event_type, Type::SELF_TRADE_CANCEL);
    EXPECT_EQ(events[0].matched_order_id, 1);
    EXPECT_EQ(events[1].event_type, Type::TRADE);
    EXPECT_EQ(events[1].matched_order_id, 2);
    ASSERT_TRUE(order(10).has_value());
    EXPECT_EQ(order(10)->remaining(), 5);
    EXPECT_EQ(order(10)->stp, Stp::CANCEL_RESTING) << "and it rests with it";
}

TEST_F(BookOwnStp, AnOrderThatSaysOffTradesWithItselfUnderAVenueMode) {
    book.set_self_trade_prevention(Stp::CANCEL_BOTH);
    mine_then_theirs();

    ASSERT_EQ(my_bid_with(10, 5, Stp::OFF), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, Type::TRADE);
    EXPECT_EQ(events[0].matched_order_uid, kMe);
}

TEST_F(BookOwnStp, AnOrderWithoutOneMatchesUnderTheVenues) {
    for (const Stp venue :
         {Stp::OFF, Stp::CANCEL_RESTING, Stp::CANCEL_INCOMING, Stp::CANCEL_BOTH}) {
        rebuild_book();
        book.set_self_trade_prevention(venue);
        mine_then_theirs();
        ASSERT_EQ(my_bid_with(10, 15, Stp::VENUE), CommandResultCode::SUCCESS);
        ASSERT_FALSE(events.empty());
        EXPECT_EQ(events[0].event_type, cancels_incoming(venue) ? Type::REJECT
                                        : venue == Stp::OFF     ? Type::TRADE
                                                                : Type::SELF_TRADE_CANCEL)
            << to_code(venue);
    }
}

TEST_F(BookOwnStp, EveryModeOfAnOrderIsTheVenueModeOfTheSameName) {
    for (const Stp mode : {Stp::OFF, Stp::CANCEL_RESTING, Stp::CANCEL_INCOMING, Stp::CANCEL_BOTH}) {
        rebuild_book();
        book.set_self_trade_prevention(mode);
        mine_then_theirs();
        ASSERT_EQ(my_bid_with(10, 15, Stp::VENUE), CommandResultCode::SUCCESS);
        const std::vector<MatcherTradeEvent> by_venue = events;
        const StateHash venue_hash = book.state_hash();

        rebuild_book();
        mine_then_theirs();
        ASSERT_EQ(my_bid_with(10, 15, mode), CommandResultCode::SUCCESS);
        ASSERT_EQ(events.size(), by_venue.size()) << to_code(mode);
        for (std::size_t i = 0; i < events.size(); ++i) {
            EXPECT_EQ(events[i].state_hash(), by_venue[i].state_hash())
                << to_code(mode) << " " << i;
        }
        if (mode == Stp::OFF || cancels_incoming(mode)) {
            continue;
        }
        EXPECT_NE(book.state_hash(), venue_hash) << "the order that rests keeps its own mode";
    }
}

TEST_F(BookOwnStp, TheRestingOrdersModeDoesNotDecide) {
    ASSERT_EQ(my_ask_with(1, 10, Stp::CANCEL_BOTH), CommandResultCode::SUCCESS);
    ASSERT_EQ(my_bid_with(10, 5, Stp::VENUE), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, Type::TRADE);
}

TEST_F(BookOwnStp, AMovedOrderMatchesUnderItsOwnMode) {
    ASSERT_EQ(place(1, kMe, OrderAction::ASK, 100, 10), CommandResultCode::SUCCESS);
    ASSERT_EQ(my_bid_with(20, 5, Stp::CANCEL_INCOMING, OrderType::GTC, 90, 105),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(order(20)->stp, Stp::CANCEL_INCOMING);

    ASSERT_EQ(move_to(20, kMe, 100), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, Type::REJECT);
    EXPECT_EQ(events[0].reason, RejectReason::SELF_TRADE);
    EXPECT_FALSE(order(20).has_value());
    EXPECT_TRUE(order(1).has_value());
}

TEST_F(BookOwnStp, AMovedOrderThatSaysOffTradesWithItselfUnderAVenueMode) {
    book.set_self_trade_prevention(Stp::CANCEL_INCOMING);
    ASSERT_EQ(place(1, kMe, OrderAction::ASK, 100, 10), CommandResultCode::SUCCESS);
    ASSERT_EQ(my_bid_with(20, 5, Stp::OFF, OrderType::GTC, 90, 105), CommandResultCode::SUCCESS);

    ASSERT_EQ(move_to(20, kMe, 100), CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, Type::TRADE);
    EXPECT_EQ(events[0].matched_order_id, 1);
}

TEST_F(BookOwnStp, AFillOrKillIsKilledByItsOwnModeAndNotByTheVenuesWhenItSaysOff) {
    for (const OrderType type : {OrderType::FOK, OrderType::FOK_BUDGET}) {
        const std::int64_t price = type == OrderType::FOK ? 100 : 1'500;
        rebuild_book();
        theirs_then_mine();
        ASSERT_EQ(my_bid_with(10, 15, Stp::CANCEL_RESTING, type, price),
                  CommandResultCode::SUCCESS);
        ASSERT_EQ(events.size(), 1U) << to_code(type);
        EXPECT_EQ(events[0].reason, RejectReason::SELF_TRADE) << to_code(type);

        rebuild_book();
        book.set_self_trade_prevention(Stp::CANCEL_BOTH);
        theirs_then_mine();
        ASSERT_EQ(my_bid_with(10, 15, Stp::OFF, type, price), CommandResultCode::SUCCESS);
        ASSERT_EQ(events.size(), 2U) << to_code(type);
        EXPECT_EQ(events[1].event_type, Type::TRADE) << to_code(type);
        EXPECT_EQ(events[1].matched_order_uid, kMe) << to_code(type);
    }
}

TEST_F(BookOwnStp, AnIocMatchesUnderItsOwnMode) {
    mine_then_theirs();
    ASSERT_EQ(my_bid_with(10, 15, Stp::CANCEL_INCOMING, OrderType::IOC),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, Type::REJECT);
    EXPECT_EQ(events[0].reason, RejectReason::SELF_TRADE);
    EXPECT_EQ(events[0].size, 15);
}

TEST_F(BookStp, AMoveIntoMyOwnOrderRemovesItWhenTheModeCancelsResting) {
    book.set_self_trade_prevention(Stp::CANCEL_RESTING);
    ASSERT_EQ(place(1, kMe, OrderAction::ASK, 100, 10), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(20, kMe, OrderAction::BID, 90, 5, OrderType::GTC, 105),
              CommandResultCode::SUCCESS);

    ASSERT_EQ(move_to(20, kMe, 100), CommandResultCode::SUCCESS);

    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].event_type, Type::SELF_TRADE_CANCEL);
    EXPECT_EQ(events[0].matched_order_id, 1);
    EXPECT_TRUE(asks().empty());
    ASSERT_TRUE(order(20).has_value());
    EXPECT_EQ(order(20)->price, 100);
}

} // namespace
} // namespace oeme::core
