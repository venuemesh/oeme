// SPDX-License-Identifier: Apache-2.0

#include "support/spot_core_fixture.hpp"

#include "oeme/core/engine/exchange_core.hpp"

#include <cstdint>
#include <limits>

namespace oeme::core {
namespace {

using C = CommandResultCode;
using testing::kSpotSymbol;
using testing::kUsd;
using testing::kXbt;
using testing::SpotCoreFixture;

constexpr std::int64_t kAlice = 1;
constexpr std::int64_t kBob = 2;
constexpr std::int64_t kMax = std::numeric_limits<std::int64_t>::max();

class Validation : public SpotCoreFixture {
protected:
    void SetUp() override {
        SpotCoreFixture::SetUp();
        ASSERT_EQ(add_user(kAlice), C::SUCCESS);
        ASSERT_EQ(add_user(kBob), C::SUCCESS);
        ASSERT_EQ(deposit(kAlice, kUsd, 1'000'000, 1), C::SUCCESS);
        ASSERT_EQ(deposit(kBob, kXbt, 1'000'000, 1), C::SUCCESS);
    }

    void TearDown() override { expect_no_negative_balance(); }

    void expect_no_negative_balance() const {
        users.for_each_profile([](std::int64_t uid, const UserProfile& profile) {
            profile.for_each_account([uid](std::int32_t currency, std::int64_t amount) {
                EXPECT_GE(amount, 0)
                    << "uid " << uid << " owes " << -amount << " of currency " << currency;
            });
        });
    }

    void expect_untouched() const {
        EXPECT_EQ(balance(kAlice, kUsd), 1'000'000);
        EXPECT_EQ(balance(kBob, kXbt), 1'000'000);
        EXPECT_EQ(book.order_count(), 0U);
    }

    CommandResultCode suspend(std::int64_t uid) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::SUSPEND_USER;
        cmd.uid = uid;
        return submit(cmd);
    }

    CommandResultCode resume(std::int64_t uid) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::RESUME_USER;
        cmd.uid = uid;
        return submit(cmd);
    }
};

TEST_F(Validation, ANegativeSizeIsRefusedOnEitherSide) {
    EXPECT_EQ(place(1, kBob, OrderAction::ASK, 100, -5), C::INVALID_ORDER_SIZE);
    EXPECT_EQ(place(2, kAlice, OrderAction::BID, 100, -5, OrderType::GTC, 100),
              C::INVALID_ORDER_SIZE);
    expect_untouched();
}

TEST_F(Validation, AZeroSizeIsRefused) {
    EXPECT_EQ(place(1, kBob, OrderAction::ASK, 100, 0), C::INVALID_ORDER_SIZE);
    EXPECT_EQ(place(2, kAlice, OrderAction::BID, 100, 0, OrderType::IOC, 100),
              C::INVALID_ORDER_SIZE);
    expect_untouched();
}

TEST_F(Validation, ASizeOfOneIsTheSmallestAccepted) {
    EXPECT_EQ(place(1, kBob, OrderAction::ASK, 100, 1), C::SUCCESS);
    EXPECT_EQ(balance(kBob, kXbt), 1'000'000 - 100);
}

TEST_F(Validation, ANonPositiveLimitPriceIsRefused) {
    // A bid at -1000 would hold 5 * (-10000 + 2): a credit of 49990.
    EXPECT_EQ(place(1, kAlice, OrderAction::BID, -1'000, 5, OrderType::GTC, -1'000),
              C::INVALID_ORDER_PRICE);
    EXPECT_EQ(place(2, kAlice, OrderAction::BID, 0, 5, OrderType::GTC, 0), C::INVALID_ORDER_PRICE);
    EXPECT_EQ(place(3, kBob, OrderAction::ASK, -5, 5), C::INVALID_ORDER_PRICE);
    EXPECT_EQ(place(4, kBob, OrderAction::ASK, 0, 5, OrderType::IOC), C::INVALID_ORDER_PRICE);
    expect_untouched();
}

TEST_F(Validation, ANonPositiveBudgetIsRefused) {
    EXPECT_EQ(place(1, kAlice, OrderAction::BID, 0, 5, OrderType::FOK_BUDGET, 0),
              C::INVALID_ORDER_PRICE);
    EXPECT_EQ(place(2, kAlice, OrderAction::BID, -1, 5, OrderType::FOK_BUDGET, -1),
              C::INVALID_ORDER_PRICE);
    EXPECT_EQ(place(3, kBob, OrderAction::ASK, 0, 5, OrderType::FOK_BUDGET),
              C::INVALID_ORDER_PRICE);
    expect_untouched();
}

TEST_F(Validation, APriceOfOneIsTheSmallestAccepted) {
    EXPECT_EQ(place(1, kAlice, OrderAction::BID, 1, 5, OrderType::GTC, 1), C::SUCCESS);
    EXPECT_EQ(balance(kAlice, kUsd), 1'000'000 - 5 * (1 * 10 + 2));
}

TEST_F(Validation, AnUnknownOrderTypeIsRefusedBeforeAnythingIsHeld) {
    EXPECT_EQ(place(1, kAlice, OrderAction::BID, 100, 5, static_cast<OrderType>(77), 100),
              C::INVALID_ORDER_TYPE);
    expect_untouched();
}

TEST_F(Validation, AnUnknownSideIsRefused) {
    EXPECT_EQ(place(1, kBob, static_cast<OrderAction>(5), 100, 5), C::INVALID_ORDER_TYPE);
    expect_untouched();
}

TEST_F(Validation, ABidWhoseHoldOverflowsIsRefused) {
    // 2^62 * (1 * 10 + 2) is 3 * 2^64, which would wrap to a hold of zero.
    EXPECT_EQ(place(1, kAlice, OrderAction::BID, 1, std::int64_t{1} << 62, OrderType::GTC, 1),
              C::ORDER_AMOUNT_OVERFLOW);
    EXPECT_EQ(place(2, kAlice, OrderAction::BID, 1, 1, OrderType::GTC, kMax / 5),
              C::ORDER_AMOUNT_OVERFLOW)
        << "the reserve price is what is held against, so it is what must fit";
    EXPECT_EQ(place(3, kAlice, OrderAction::BID, 1, kMax / 11, OrderType::GTC, 1),
              C::ORDER_AMOUNT_OVERFLOW)
        << "size * 1 * 10 fits; it is the taker fee on every lot that does not";
    expect_untouched();
}

TEST_F(Validation, AnAskWhoseHoldOverflowsIsRefused) {
    // At price 1 the proceeds, size * 1 * 10, still fit; the base hold, size * 100, does not.
    EXPECT_EQ(place(1, kBob, OrderAction::ASK, 1, kMax / 50), C::ORDER_AMOUNT_OVERFLOW);
    expect_untouched();
}

TEST_F(Validation, AnAskWhoseProceedsWouldOverflowIsRefused) {
    EXPECT_EQ(place(1, kBob, OrderAction::ASK, kMax / 5, 1), C::ORDER_AMOUNT_OVERFLOW);
    expect_untouched();
}

TEST_F(Validation, ABudgetWhoseHoldOverflowsIsRefused) {
    EXPECT_EQ(place(1, kAlice, OrderAction::BID, kMax / 5, 1, OrderType::FOK_BUDGET, kMax / 5),
              C::ORDER_AMOUNT_OVERFLOW);
    expect_untouched();
}

TEST_F(Validation, TheLargestHoldThatFitsIsJudgedOnFunds) {
    const std::int64_t size = kMax / (1 * 10 + 2);
    EXPECT_EQ(place(1, kAlice, OrderAction::BID, 1, size, OrderType::GTC, 1), C::RISK_NSF);
    expect_untouched();
}

TEST_F(Validation, AnAskCannotBeMovedToANonPositivePrice) {
    ASSERT_EQ(place(1, kBob, OrderAction::ASK, 100, 1), C::SUCCESS);

    EXPECT_EQ(move_to(1, kBob, -1'000), C::INVALID_ORDER_PRICE);
    EXPECT_EQ(move_to(1, kBob, 0), C::INVALID_ORDER_PRICE);

    ASSERT_TRUE(book.find_order(1).has_value());
    EXPECT_EQ(book.find_order(1)->price, 100) << "a refused move leaves the order where it was";
}

TEST_F(Validation, ABidCannotBeMovedToANonPositivePrice) {
    ASSERT_EQ(place(1, kAlice, OrderAction::BID, 100, 1, OrderType::GTC, 110), C::SUCCESS);

    EXPECT_EQ(move_to(1, kAlice, 0), C::INVALID_ORDER_PRICE);
    EXPECT_EQ(move_to(1, kAlice, -1), C::INVALID_ORDER_PRICE);
    EXPECT_EQ(book.find_order(1)->price, 100);
}

TEST_F(Validation, TheNegativeMoveNoLongerPaysTheBuyer) {
    ASSERT_EQ(place(1, kBob, OrderAction::ASK, 100, 1), C::SUCCESS);
    EXPECT_EQ(move_to(1, kBob, -1'000), C::INVALID_ORDER_PRICE);

    ASSERT_EQ(place(2, kAlice, OrderAction::BID, 100, 1, OrderType::GTC, 100), C::SUCCESS);
    EXPECT_EQ(balance(kAlice, kUsd), 1'000'000 - (100 * 10 + 2));
    EXPECT_EQ(balance(kAlice, kXbt), 100);
    EXPECT_EQ(balance(kBob, kUsd), 100 * 10 - 1);
}

TEST_F(Validation, AMoveThatWouldOverflowTheProceedsIsRefused) {
    ASSERT_EQ(place(1, kBob, OrderAction::ASK, 100, 10), C::SUCCESS);
    EXPECT_EQ(move_to(1, kBob, kMax / 50), C::ORDER_AMOUNT_OVERFLOW);
    EXPECT_EQ(book.find_order(1)->price, 100);
}

TEST_F(Validation, ASuspendedUserCannotPlaceOrWithdrawUntilResumed) {
    ASSERT_EQ(place(1, kBob, OrderAction::ASK, 100, 5), C::SUCCESS);
    ASSERT_EQ(deposit(kBob, kXbt, -(1'000'000 - 500), 2), C::SUCCESS);
    ASSERT_EQ(suspend(kBob), C::SUCCESS);
    ASSERT_EQ(place(2, kAlice, OrderAction::BID, 100, 5, OrderType::GTC, 100), C::SUCCESS);
    ASSERT_EQ(users.find(kBob)->status(), UserStatus::SUSPENDED);
    ASSERT_EQ(balance(kBob, kUsd), 5 * 100 * 10 - 5 * 1);

    EXPECT_EQ(place(3, kBob, OrderAction::BID, 100, 1, OrderType::GTC, 100),
              C::USER_MGMT_USER_SUSPENDED);
    EXPECT_EQ(deposit(kBob, kUsd, -4'995, 3), C::USER_MGMT_USER_SUSPENDED);
    EXPECT_EQ(balance(kBob, kUsd), 4'995);

    ASSERT_EQ(resume(kBob), C::SUCCESS);
    EXPECT_EQ(deposit(kBob, kUsd, -4'995, 3), C::SUCCESS);
}

TEST_F(Validation, ASuspendedUserCanStillBeCancelledOutOfTheBook) {
    ASSERT_EQ(place(1, kBob, OrderAction::ASK, 100, 5), C::SUCCESS);
    ASSERT_EQ(deposit(kBob, kXbt, -(1'000'000 - 500), 2), C::SUCCESS);
    ASSERT_EQ(suspend(kBob), C::SUCCESS);

    EXPECT_EQ(cancel(1, kBob), C::SUCCESS);
    EXPECT_EQ(balance(kBob, kXbt), 500);
}

TEST_F(Validation, SuspensionDoesNotForgetTheTransactionCounter) {
    ASSERT_EQ(deposit(kAlice, kUsd, -1'000'000, 2), C::SUCCESS);
    ASSERT_EQ(suspend(kAlice), C::SUCCESS);
    ASSERT_EQ(resume(kAlice), C::SUCCESS);

    EXPECT_EQ(deposit(kAlice, kUsd, 1'000'000, 2),
              C::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_SAME);
    EXPECT_EQ(deposit(kAlice, kUsd, 1'000'000, 1),
              C::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_MANY);
    EXPECT_EQ(balance(kAlice, kUsd), 0);
}

TEST_F(Validation, ACommandDeliveredTwiceIsTakenOnceWhereTheCoreCanTell) {
    ASSERT_EQ(place(1, kBob, OrderAction::ASK, 100, 5), C::SUCCESS);
    const std::int64_t held_once = balance(kBob, kXbt);
    ASSERT_EQ(place(1, kBob, OrderAction::ASK, 100, 5), C::SUCCESS);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events[0].reason, RejectReason::DUPLICATE_ORDER_ID);
    EXPECT_EQ(balance(kBob, kXbt), held_once) << "the second hold came back";
    EXPECT_EQ(book.order_count(), 1U);

    ASSERT_EQ(cancel(1, kBob), C::SUCCESS);
    EXPECT_EQ(cancel(1, kBob), C::MATCHING_UNKNOWN_ORDER_ID) << "the second finds nothing";
    EXPECT_EQ(balance(kBob, kXbt), 1'000'000);

    ASSERT_EQ(deposit(kAlice, kUsd, 500, 7), C::SUCCESS);
    EXPECT_EQ(deposit(kAlice, kUsd, 500, 7),
              C::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_SAME);
    EXPECT_EQ(balance(kAlice, kUsd), 1'000'500);

    ASSERT_EQ(place(2, kBob, OrderAction::ASK, 100, 2), C::SUCCESS);
    ASSERT_EQ(place(3, kAlice, OrderAction::BID, 100, 2, OrderType::IOC, 100), C::SUCCESS);
    ASSERT_EQ(place(2, kBob, OrderAction::ASK, 100, 2), C::SUCCESS);
    EXPECT_TRUE(events.empty()) << "taken as new: it rests";
    EXPECT_EQ(book.order_count(), 1U);
    ASSERT_EQ(cancel(2, kBob), C::SUCCESS);
}

TEST_F(Validation, ASuspendedUserCannotBeAddedAgain) {
    ASSERT_EQ(deposit(kAlice, kUsd, -1'000'000, 2), C::SUCCESS);
    ASSERT_EQ(suspend(kAlice), C::SUCCESS);
    EXPECT_EQ(add_user(kAlice), C::USER_MGMT_USER_ALREADY_EXISTS)
        << "adding would be a way round the counter, the same as resuming was";
}

class SelfTrade : public Validation {
protected:
    void SetUp() override {
        Validation::SetUp();
        ASSERT_EQ(deposit(kAlice, kXbt, 1'000'000, 2), C::SUCCESS);
    }
};

TEST_F(SelfTrade, ABidThatCancelsMyAskGivesItsBaseBack) {
    book.set_self_trade_prevention(SelfTradePrevention::CANCEL_RESTING);
    ASSERT_EQ(place(1, kAlice, OrderAction::ASK, 100, 5), C::SUCCESS);
    ASSERT_EQ(balance(kAlice, kXbt), 1'000'000 - 500);

    ASSERT_EQ(place(2, kAlice, OrderAction::BID, 100, 5, OrderType::GTC, 100), C::SUCCESS);
    EXPECT_EQ(balance(kAlice, kXbt), 1'000'000);
    EXPECT_EQ(balance(kAlice, kUsd), 1'000'000 - 5 * (100 * 10 + 2)) << "the bid rests, held";
    EXPECT_EQ(risk.fees(kUsd), 0) << "nothing traded, so nobody paid";
}

TEST_F(SelfTrade, AnAskThatCancelsMyBidGivesItsHoldBackAtTheReservePrice) {
    book.set_self_trade_prevention(SelfTradePrevention::CANCEL_RESTING);
    ASSERT_EQ(place(1, kAlice, OrderAction::BID, 100, 5, OrderType::GTC, 110), C::SUCCESS);
    ASSERT_EQ(balance(kAlice, kUsd), 1'000'000 - 5 * (110 * 10 + 2));

    ASSERT_EQ(place(2, kAlice, OrderAction::ASK, 100, 5), C::SUCCESS);
    EXPECT_EQ(balance(kAlice, kUsd), 1'000'000);
    EXPECT_EQ(balance(kAlice, kXbt), 1'000'000 - 500);
}

TEST_F(SelfTrade, ACancelledTakerGetsItsOwnHoldBackAndTheRestingOrderKeepsIts) {
    book.set_self_trade_prevention(SelfTradePrevention::CANCEL_INCOMING);
    ASSERT_EQ(place(1, kAlice, OrderAction::ASK, 100, 5), C::SUCCESS);

    ASSERT_EQ(place(2, kAlice, OrderAction::BID, 100, 5, OrderType::GTC, 100), C::SUCCESS);
    EXPECT_EQ(balance(kAlice, kUsd), 1'000'000);
    EXPECT_EQ(balance(kAlice, kXbt), 1'000'000 - 500);
    EXPECT_EQ(book.order_count(), 1U);
}

TEST_F(SelfTrade, CancelBothReturnsEverything) {
    book.set_self_trade_prevention(SelfTradePrevention::CANCEL_BOTH);
    ASSERT_EQ(place(1, kAlice, OrderAction::ASK, 100, 5), C::SUCCESS);

    ASSERT_EQ(place(2, kAlice, OrderAction::BID, 100, 5, OrderType::GTC, 100), C::SUCCESS);
    EXPECT_EQ(balance(kAlice, kUsd), 1'000'000);
    EXPECT_EQ(balance(kAlice, kXbt), 1'000'000);
    EXPECT_EQ(book.order_count(), 0U);
}

TEST_F(SelfTrade, TradesBeforeMyOrderSettleAndTheCancelStillReleases) {
    book.set_self_trade_prevention(SelfTradePrevention::CANCEL_RESTING);
    ASSERT_EQ(place(1, kBob, OrderAction::ASK, 100, 3), C::SUCCESS);
    ASSERT_EQ(place(2, kAlice, OrderAction::ASK, 100, 5), C::SUCCESS);

    ASSERT_EQ(place(3, kAlice, OrderAction::BID, 100, 10, OrderType::GTC, 100), C::SUCCESS);
    EXPECT_EQ(balance(kAlice, kXbt), 1'000'000 + 300) << "my ask's 500 back, and 300 bought";
    EXPECT_EQ(balance(kAlice, kUsd), 1'000'000 - 10 * (100 * 10 + 2));
    EXPECT_EQ(balance(kBob, kUsd), 3 * 100 * 10 - 3 * 1);
    ASSERT_TRUE(book.find_order(3).has_value());
    EXPECT_EQ(book.find_order(3)->remaining(), 7);
}

TEST_F(SelfTrade, AMoveCancelledAgainstMyOwnOrderReleasesTheMovedBid) {
    book.set_self_trade_prevention(SelfTradePrevention::CANCEL_INCOMING);
    ASSERT_EQ(place(1, kAlice, OrderAction::ASK, 100, 5), C::SUCCESS);
    ASSERT_EQ(place(2, kAlice, OrderAction::BID, 90, 5, OrderType::GTC, 105), C::SUCCESS);
    ASSERT_EQ(balance(kAlice, kUsd), 1'000'000 - 5 * (105 * 10 + 2));

    ASSERT_EQ(move_to(2, kAlice, 100), C::SUCCESS);
    EXPECT_EQ(balance(kAlice, kUsd), 1'000'000) << "released at the reserve it was held at";
    EXPECT_FALSE(book.find_order(2).has_value());
}

TEST_F(SelfTrade, AMassCancelReturnsTheHoldOfEveryOrderOnBothSides) {
    ASSERT_EQ(place(1, kAlice, OrderAction::ASK, 200, 5), C::SUCCESS);
    ASSERT_EQ(place(2, kAlice, OrderAction::ASK, 210, 7), C::SUCCESS);
    ASSERT_EQ(place(3, kAlice, OrderAction::BID, 100, 3, OrderType::GTC, 110), C::SUCCESS);
    ASSERT_EQ(place(4, kBob, OrderAction::ASK, 220, 9), C::SUCCESS);
    ASSERT_NE(balance(kAlice, kXbt), 1'000'000);
    ASSERT_NE(balance(kAlice, kUsd), 1'000'000);

    OrderCommand cmd{};
    cmd.command = OrderCommandType::CANCEL_ALL_ORDERS;
    cmd.uid = kAlice;
    cmd.symbol = kSpotSymbol;
    ASSERT_EQ(submit(cmd), C::SUCCESS);

    EXPECT_EQ(balance(kAlice, kXbt), 1'000'000);
    EXPECT_EQ(balance(kAlice, kUsd), 1'000'000);
    EXPECT_EQ(balance(kBob, kXbt), 1'000'000 - 900) << "Bob's order still rests, still held";
    EXPECT_EQ(book.order_count(), 1U);
}

TEST_F(SelfTrade, AMassCancelByASuspendedUserStillReleases) {
    ASSERT_EQ(place(1, kBob, OrderAction::ASK, 200, 5), C::SUCCESS);
    ASSERT_EQ(deposit(kBob, kXbt, -(1'000'000 - 500), 2), C::SUCCESS);
    ASSERT_EQ(suspend(kBob), C::SUCCESS);

    OrderCommand cmd{};
    cmd.command = OrderCommandType::CANCEL_ALL_ORDERS;
    cmd.uid = kBob;
    cmd.symbol = kSpotSymbol;
    ASSERT_EQ(submit(cmd), C::SUCCESS);
    EXPECT_EQ(balance(kBob, kXbt), 500);
}

class Iceberg : public Validation {
protected:
    CommandResultCode place_iceberg(std::int64_t id,
                                    std::int64_t uid,
                                    OrderAction action,
                                    std::int64_t price,
                                    std::int64_t size,
                                    std::int64_t display,
                                    OrderType type = OrderType::GTC) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.order_id = id;
        cmd.uid = uid;
        cmd.symbol = kSpotSymbol;
        cmd.action = action;
        cmd.order_type = type;
        cmd.price = price;
        cmd.reserve_bid_price = action == OrderAction::BID ? price : 0;
        cmd.size = size;
        cmd.display_size = display;
        return submit(cmd);
    }
};

TEST_F(Iceberg, ANegativeSliceIsRefused) {
    EXPECT_EQ(place_iceberg(1, kBob, OrderAction::ASK, 100, 50, -1), C::INVALID_ORDER_SIZE);
    expect_untouched();
}

TEST_F(Iceberg, OnlyAnOrderThatRestsCanShowASlice) {
    for (const OrderType type : {OrderType::IOC, OrderType::FOK_BUDGET}) {
        EXPECT_EQ(place_iceberg(1, kBob, OrderAction::ASK, 100, 50, 5, type),
                  C::INVALID_ORDER_TYPE);
    }
    expect_untouched();
}

TEST_F(Iceberg, TheWholeOrderIsHeldAndSettlesSliceBySlice) {
    ASSERT_EQ(place_iceberg(1, kBob, OrderAction::ASK, 100, 50, 5), C::SUCCESS);
    EXPECT_EQ(balance(kBob, kXbt), 1'000'000 - 50 * 100) << "held whole, shown in part";

    ASSERT_EQ(place(2, kAlice, OrderAction::BID, 100, 23, OrderType::IOC, 100), C::SUCCESS);
    EXPECT_EQ(balance(kAlice, kXbt), 23 * 100);
    EXPECT_EQ(balance(kBob, kUsd), 23 * 100 * 10 - 23 * 1) << "proceeds less the maker fee";

    ASSERT_EQ(cancel(1, kBob), C::SUCCESS);
    EXPECT_EQ(balance(kBob, kXbt), 1'000'000 - 23 * 100);
}

constexpr std::int64_t kCarol = 3;

class Stops : public Validation {
protected:
    void SetUp() override {
        Validation::SetUp();
        ASSERT_EQ(add_user(kCarol), C::SUCCESS);
        ASSERT_EQ(deposit(kCarol, kUsd, 1'000'000, 2), C::SUCCESS);
        ASSERT_EQ(deposit(kCarol, kXbt, 1'000'000, 3), C::SUCCESS);
    }

    CommandResultCode place_stop(std::int64_t id,
                                 std::int64_t uid,
                                 OrderAction action,
                                 std::int64_t trigger,
                                 std::int64_t price,
                                 std::int64_t size,
                                 OrderType type = OrderType::STOP_LIMIT,
                                 std::int64_t display = 0) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.order_id = id;
        cmd.uid = uid;
        cmd.symbol = kSpotSymbol;
        cmd.action = action;
        cmd.order_type = type;
        cmd.price = price;
        cmd.reserve_bid_price = action == OrderAction::BID ? price : 0;
        cmd.size = size;
        cmd.stop_price = trigger;
        cmd.display_size = display;
        return submit(cmd);
    }

    void print_at(std::int64_t id, std::int64_t price) {
        ASSERT_EQ(place(id, kCarol, OrderAction::BID, price, 1, OrderType::IOC, price), C::SUCCESS);
    }
};

TEST_F(Stops, AStopNeedsATriggerAndNothingElseMayCarryOne) {
    EXPECT_EQ(place_stop(1, kBob, OrderAction::ASK, 0, 100, 5), C::INVALID_ORDER_PRICE);
    EXPECT_EQ(place_stop(2, kBob, OrderAction::ASK, -3, 100, 5, OrderType::STOP_MARKET),
              C::INVALID_ORDER_PRICE);
    EXPECT_EQ(place_stop(3, kBob, OrderAction::ASK, 90, 100, 5, OrderType::GTC),
              C::INVALID_ORDER_PRICE);
    EXPECT_EQ(place_stop(4, kBob, OrderAction::ASK, 90, 100, 5, OrderType::IOC),
              C::INVALID_ORDER_PRICE);
    EXPECT_EQ(place_stop(5, kBob, OrderAction::ASK, 90, 100, 50, OrderType::STOP_LIMIT, 5),
              C::INVALID_ORDER_TYPE)
        << "a slice is for an order that rests from the start";
    EXPECT_EQ(balance(kBob, kXbt), 1'000'000);
    EXPECT_TRUE(book.stop_orders().empty());
}

TEST_F(Stops, AStopIsHeldWholeWhenPlacedAndReleasedByACancel) {
    ASSERT_EQ(place_stop(1, kBob, OrderAction::ASK, 90, 90, 5), C::SUCCESS);
    EXPECT_EQ(balance(kBob, kXbt), 1'000'000 - 5 * 100);
    expect_balance_identity();

    ASSERT_EQ(cancel(1, kBob), C::SUCCESS);
    EXPECT_EQ(balance(kBob, kXbt), 1'000'000);
    expect_balance_identity();
}

TEST_F(Stops, AReleasedBuyStopSettlesAsItsOwnersTaker) {
    ASSERT_EQ(place(1, kBob, OrderAction::ASK, 100, 5), C::SUCCESS);
    ASSERT_EQ(place_stop(2, kAlice, OrderAction::BID, 100, 101, 4), C::SUCCESS);
    ASSERT_EQ(balance(kAlice, kUsd), 1'000'000 - 4 * (101 * 10 + 2));

    ASSERT_NO_FATAL_FAILURE(print_at(3, 100));

    EXPECT_TRUE(book.stop_orders().empty());
    EXPECT_EQ(balance(kAlice, kXbt), 4 * 100);
    EXPECT_EQ(balance(kAlice, kUsd), 1'000'000 - 4 * (100 * 10 + 2))
        << "held at 101, filled at 100: the difference comes back, the taker fee does not";
    EXPECT_EQ(balance(kBob, kUsd), 5 * (100 * 10 - 1));
    expect_balance_identity();
}

TEST_F(Stops, AReleasedSellStopSettlesAsItsOwnersTaker) {
    ASSERT_EQ(place(1, kAlice, OrderAction::BID, 100, 5, OrderType::GTC, 104), C::SUCCESS);
    ASSERT_EQ(place_stop(2, kBob, OrderAction::ASK, 100, 99, 3), C::SUCCESS);

    ASSERT_EQ(place(3, kCarol, OrderAction::ASK, 100, 1, OrderType::IOC), C::SUCCESS);

    EXPECT_EQ(balance(kBob, kXbt), 1'000'000 - 3 * 100);
    EXPECT_EQ(balance(kBob, kUsd), 3 * (100 * 10 - 2));
    EXPECT_EQ(balance(kAlice, kXbt), 4 * 100);
    expect_balance_identity();
}

TEST_F(Stops, AReleasedBidSettlesAgainstTheReserveItWasHeldAt) {
    OrderCommand cmd{};
    cmd.command = OrderCommandType::PLACE_ORDER;
    cmd.order_id = 2;
    cmd.uid = kAlice;
    cmd.symbol = kSpotSymbol;
    cmd.action = OrderAction::BID;
    cmd.order_type = OrderType::STOP_MARKET;
    cmd.price = 103;
    cmd.reserve_bid_price = 107;
    cmd.size = 6;
    cmd.stop_price = 100;
    ASSERT_EQ(place(1, kBob, OrderAction::ASK, 100, 3), C::SUCCESS);
    ASSERT_EQ(submit(cmd), C::SUCCESS);
    ASSERT_EQ(balance(kAlice, kUsd), 1'000'000 - 6 * (107 * 10 + 2));

    ASSERT_NO_FATAL_FAILURE(print_at(3, 100));
    EXPECT_EQ(balance(kAlice, kUsd), 1'000'000 - 2 * (100 * 10 + 2))
        << "two filled at 100, four rejected: both measured against 107";
    expect_balance_identity();
}

TEST_F(Stops, AStopThatRestsUntouchedKeepsItsHold) {
    ASSERT_EQ(place(1, kBob, OrderAction::ASK, 100, 1), C::SUCCESS);
    ASSERT_NO_FATAL_FAILURE(print_at(2, 100));
    ASSERT_EQ(place_stop(3, kAlice, OrderAction::BID, 100, 95, 4), C::SUCCESS);
    EXPECT_TRUE(book.stop_orders().empty());
    EXPECT_EQ(book.order_count(), 1U) << "released at once, and rested at 95";
    EXPECT_EQ(balance(kAlice, kUsd), 1'000'000 - 4 * (95 * 10 + 2));
    expect_balance_identity();
}

TEST_F(Stops, AStopMarketGivesBackTheHoldOfWhatItCouldNotFill) {
    ASSERT_EQ(place(1, kBob, OrderAction::ASK, 100, 3), C::SUCCESS);
    ASSERT_EQ(place_stop(2, kAlice, OrderAction::BID, 100, 105, 10, OrderType::STOP_MARKET),
              C::SUCCESS);
    ASSERT_NO_FATAL_FAILURE(print_at(3, 100));

    EXPECT_EQ(balance(kAlice, kXbt), 2 * 100);
    EXPECT_EQ(balance(kAlice, kUsd), 1'000'000 - 2 * (100 * 10 + 2));
    EXPECT_TRUE(book.stop_orders().empty());
    EXPECT_EQ(book.order_count(), 0U);
    expect_balance_identity();
}

TEST_F(Stops, AMassCancelGivesBackWhatPendingStopsHold) {
    ASSERT_EQ(place_stop(1, kAlice, OrderAction::BID, 120, 121, 4), C::SUCCESS);
    EXPECT_EQ(place_stop(2, kAlice, OrderAction::ASK, 80, 79, 6), C::RISK_NSF)
        << "a stop is held for like any order, so it needs the funds now";
    ASSERT_EQ(deposit(kAlice, kXbt, 1'000, 4), C::SUCCESS);
    ASSERT_EQ(place_stop(3, kAlice, OrderAction::ASK, 80, 79, 6), C::SUCCESS);

    OrderCommand cmd{};
    cmd.command = OrderCommandType::CANCEL_ALL_ORDERS;
    cmd.uid = kAlice;
    cmd.symbol = kSpotSymbol;
    ASSERT_EQ(submit(cmd), C::SUCCESS);
    EXPECT_EQ(balance(kAlice, kUsd), 1'000'000);
    EXPECT_EQ(balance(kAlice, kXbt), 1'000);
    EXPECT_TRUE(book.stop_orders().empty());
    expect_balance_identity();
}

TEST_F(Stops, ACascadeAcrossThreeUsersKeepsEveryBalanceWhole) {
    ASSERT_EQ(deposit(kAlice, kXbt, 10'000, 4), C::SUCCESS);
    ASSERT_EQ(place(1, kCarol, OrderAction::BID, 100, 2, OrderType::GTC, 100), C::SUCCESS);
    ASSERT_EQ(place(2, kCarol, OrderAction::BID, 98, 3, OrderType::GTC, 100), C::SUCCESS);
    ASSERT_EQ(place(3, kCarol, OrderAction::BID, 95, 10, OrderType::GTC, 100), C::SUCCESS);
    ASSERT_EQ(place_stop(4, kAlice, OrderAction::ASK, 100, 90, 3), C::SUCCESS);
    ASSERT_EQ(place_stop(5, kBob, OrderAction::ASK, 98, 90, 4), C::SUCCESS);

    ASSERT_EQ(place(6, kCarol, OrderAction::ASK, 100, 1, OrderType::IOC), C::SUCCESS);

    EXPECT_TRUE(book.stop_orders().empty());
    EXPECT_EQ(balance(kAlice, kUsd), 1'000'000 + (100 * 10 - 2) + 2 * (98 * 10 - 2));
    EXPECT_EQ(balance(kBob, kUsd), (98 * 10 - 2) + 3 * (95 * 10 - 2));
    expect_balance_identity();
}

class Expiry : public Stops {
protected:
    CommandResultCode gtd(std::int64_t id,
                          std::int64_t uid,
                          OrderAction action,
                          std::int64_t price,
                          std::int64_t size,
                          std::int64_t expire_time,
                          OrderType type = OrderType::GTC,
                          std::int64_t reserve = 0,
                          std::int64_t trigger = 0) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.order_id = id;
        cmd.uid = uid;
        cmd.symbol = kSpotSymbol;
        cmd.action = action;
        cmd.order_type = type;
        cmd.price = price;
        cmd.reserve_bid_price = action == OrderAction::BID ? std::max(price, reserve) : 0;
        cmd.size = size;
        cmd.expire_time = expire_time;
        if (is_stop(type)) {
            cmd.stop_price = trigger != 0 ? trigger : price;
        }
        return submit(cmd);
    }

    CommandResultCode tick(std::int64_t time) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::TIME_TICK;
        cmd.symbol = kSpotSymbol;
        cmd.timestamp = time;
        return submit(cmd);
    }
};

TEST_F(Expiry, OnlyAnOrderThatWaitsCanExpireAndATimeIsNeverNegative) {
    EXPECT_EQ(gtd(1, kBob, OrderAction::ASK, 100, 5, 10, OrderType::IOC), C::INVALID_ORDER_TYPE);
    EXPECT_EQ(gtd(2, kAlice, OrderAction::BID, 500, 5, 10, OrderType::FOK_BUDGET),
              C::INVALID_ORDER_TYPE);
    EXPECT_EQ(gtd(3, kBob, OrderAction::ASK, 100, 5, -1), C::INVALID_ORDER_TYPE);
    EXPECT_EQ(gtd(4, kBob, OrderAction::ASK, 100, 5, -1, OrderType::STOP_LIMIT),
              C::INVALID_ORDER_TYPE);
    EXPECT_EQ(balance(kBob, kXbt), 1'000'000);
    EXPECT_EQ(balance(kAlice, kUsd), 1'000'000);

    EXPECT_EQ(gtd(5, kBob, OrderAction::ASK, 100, 5, 10), C::SUCCESS);
    EXPECT_EQ(gtd(6, kBob, OrderAction::ASK, 90, 5, 10, OrderType::STOP_MARKET), C::SUCCESS);
    EXPECT_EQ(gtd(7, kBob, OrderAction::ASK, 90, 5, 10, OrderType::STOP_LIMIT), C::SUCCESS);
    EXPECT_EQ(book.expiries().size(), 3U);
}

TEST_F(Expiry, ATickGivesEveryOwnerBackWhatTheirOrdersHeld) {
    ASSERT_EQ(gtd(1, kAlice, OrderAction::BID, 100, 4, 50, OrderType::GTC, 105), C::SUCCESS);
    ASSERT_EQ(gtd(2, kBob, OrderAction::ASK, 120, 6, 60), C::SUCCESS);
    ASSERT_EQ(gtd(3, kCarol, OrderAction::BID, 110, 2, 60, OrderType::STOP_LIMIT, 0, 120),
              C::SUCCESS);
    ASSERT_EQ(place(4, kCarol, OrderAction::BID, 120, 2, OrderType::IOC, 120), C::SUCCESS);
    ASSERT_TRUE(book.find_order(3).has_value());
    EXPECT_EQ(book.expire_time(3), 60);
    expect_balance_identity();

    ASSERT_EQ(tick(60), C::SUCCESS);
    EXPECT_EQ(book.order_count(), 0U);
    EXPECT_EQ(balance(kAlice, kUsd), 1'000'000);
    EXPECT_EQ(balance(kBob, kXbt), 1'000'000 - 2 * 100);
    EXPECT_EQ(balance(kBob, kUsd), 2 * (120 * 10 - 1)) << "a maker's fee";
    EXPECT_EQ(balance(kCarol, kUsd), 1'000'000 - 2 * (120 * 10 + 2));
    EXPECT_EQ(balance(kCarol, kXbt), 1'000'000 + 2 * 100);
    expect_balance_identity();
}

TEST_F(Expiry, AnOrderAlreadyDueKeepsNothing) {
    ASSERT_EQ(tick(100), C::SUCCESS);
    ASSERT_EQ(gtd(1, kAlice, OrderAction::BID, 100, 4, 100, OrderType::GTC, 105), C::SUCCESS);
    EXPECT_EQ(balance(kAlice, kUsd), 1'000'000) << "refused whole, so the whole hold comes back";
    EXPECT_EQ(book.order_count(), 0U);
    expect_balance_identity();
}

TEST(ValidationWithoutRisk, ShapeIsCheckedEvenWithRiskProcessingOff) {
    ExchangeCoreConfig config;
    config.risk.risk_processing_enabled = false;
    ExchangeCore core{config};
    ASSERT_EQ(core.add_symbol(testing::simple_spot()), C::SUCCESS);

    OrderCommand user{};
    user.command = OrderCommandType::ADD_USER;
    user.uid = kAlice;
    core.process_service(user);

    OrderCommand cmd{};
    cmd.command = OrderCommandType::PLACE_ORDER;
    cmd.uid = kAlice;
    cmd.order_id = 1;
    cmd.symbol = kSpotSymbol;
    cmd.action = OrderAction::ASK;
    cmd.order_type = OrderType::GTC;
    cmd.price = 100;
    cmd.size = -5;
    core.process_service(cmd);
    EXPECT_EQ(cmd.result_code, C::INVALID_ORDER_SIZE);
}

class CheapLots : public ::testing::Test {
protected:
    static constexpr std::int32_t kSymbol = 77;

    ExchangeCore core;
    std::int64_t transaction = 1;

    static CoreSymbolSpecification spec() {
        return CoreSymbolSpecification{.base_scale_k = 1,
                                       .quote_scale_k = 1,
                                       .taker_fee = 5,
                                       .maker_fee = 1,
                                       .symbol_id = kSymbol,
                                       .base_currency = kXbt,
                                       .quote_currency = kUsd,
                                       .type = SymbolType::CURRENCY_EXCHANGE_PAIR};
    }

    void SetUp() override {
        ASSERT_EQ(core.add_symbol(spec()), C::SUCCESS);
        for (const std::int64_t uid : {kAlice, kBob}) {
            OrderCommand cmd{};
            cmd.command = OrderCommandType::ADD_USER;
            cmd.uid = uid;
            core.process_service(cmd);
        }
        ASSERT_EQ(fund(kAlice, kXbt, 10), C::SUCCESS);
        ASSERT_EQ(fund(kBob, kUsd, 1'000), C::SUCCESS);
    }

    C fund(std::int64_t uid, std::int32_t currency, std::int64_t amount) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::BALANCE_ADJUSTMENT;
        cmd.uid = uid;
        cmd.symbol = currency;
        cmd.price = amount;
        cmd.order_id = transaction++;
        cmd.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::ADJUSTMENT));
        core.process_service(cmd);
        return cmd.result_code;
    }

    C order(OrderCommandType command,
            std::int64_t id,
            std::int64_t uid,
            OrderAction action,
            std::int64_t price,
            std::int64_t size,
            OrderType type = OrderType::GTC) {
        OrderCommand cmd{};
        cmd.command = command;
        cmd.order_id = id;
        cmd.uid = uid;
        cmd.symbol = kSymbol;
        cmd.action = action;
        cmd.order_type = type;
        cmd.price = price;
        cmd.size = size;
        cmd.reserve_bid_price = price;
        core.process_service(cmd);
        return cmd.result_code;
    }

    std::int64_t balance(std::int64_t uid, std::int32_t currency) {
        return core.users().find(uid)->balance(currency);
    }
};

TEST_F(CheapLots, AnAskBelowItsFeeIsRefused) {
    EXPECT_EQ(order(OrderCommandType::PLACE_ORDER, 1, kAlice, OrderAction::ASK, 4, 1),
              C::RISK_ASK_PRICE_LOWER_THAN_FEE);
    EXPECT_EQ(order(OrderCommandType::PLACE_ORDER, 2, kAlice, OrderAction::ASK, 5, 1), C::SUCCESS);
    EXPECT_EQ(balance(kAlice, kXbt), 9);
}

TEST_F(CheapLots, ABudgetSaleThatCannotCoverItsFeesIsRefused) {
    ASSERT_EQ(order(OrderCommandType::PLACE_ORDER, 1, kBob, OrderAction::BID, 1, 10), C::SUCCESS);

    EXPECT_EQ(order(OrderCommandType::PLACE_ORDER, 2, kAlice, OrderAction::ASK, 5, 10,
                    OrderType::FOK_BUDGET),
              C::RISK_ASK_PRICE_LOWER_THAN_FEE);
    EXPECT_EQ(balance(kAlice, kUsd), 0);
    EXPECT_EQ(balance(kAlice, kXbt), 10);
}

TEST_F(CheapLots, ABudgetSaleWhoseTotalCoversItsFeesIsJudgedByTheBook) {
    ASSERT_EQ(order(OrderCommandType::PLACE_ORDER, 1, kBob, OrderAction::BID, 1, 10), C::SUCCESS);

    EXPECT_EQ(order(OrderCommandType::PLACE_ORDER, 2, kAlice, OrderAction::ASK, 50, 10,
                    OrderType::FOK_BUDGET),
              C::SUCCESS);
    EXPECT_EQ(balance(kAlice, kXbt), 10) << "rejected by the book, released by R2";
    EXPECT_EQ(balance(kAlice, kUsd), 0);
}

TEST_F(CheapLots, AnAskCannotBeMovedBelowItsFee) {
    ASSERT_EQ(order(OrderCommandType::PLACE_ORDER, 1, kAlice, OrderAction::ASK, 10, 1), C::SUCCESS);

    EXPECT_EQ(order(OrderCommandType::MOVE_ORDER, 1, kAlice, OrderAction::ASK, 4, 0),
              C::RISK_ASK_PRICE_LOWER_THAN_FEE);
    EXPECT_EQ(order(OrderCommandType::MOVE_ORDER, 1, kAlice, OrderAction::ASK, 5, 0), C::SUCCESS)
        << "exactly the fee is allowed, as it is on placement";
}

class MarginValidation : public ::testing::Test {
protected:
    static constexpr std::int32_t kSymbol = 301;

    ExchangeCore core{[] {
        ExchangeCoreConfig config;
        config.risk.margin_trading_enabled = true;
        return config;
    }()};

    void SetUp() override {
        ASSERT_EQ(core.add_symbol(CoreSymbolSpecification{.base_scale_k = 1,
                                                          .quote_scale_k = 1,
                                                          .taker_fee = 3,
                                                          .maker_fee = 1,
                                                          .margin_buy = 100,
                                                          .margin_sell = 100,
                                                          .symbol_id = kSymbol,
                                                          .base_currency = 11,
                                                          .quote_currency = kUsd,
                                                          .type = SymbolType::FUTURES_CONTRACT}),
                  C::SUCCESS);
        OrderCommand user{};
        user.command = OrderCommandType::ADD_USER;
        user.uid = kAlice;
        core.process_service(user);

        OrderCommand funds{};
        funds.command = OrderCommandType::BALANCE_ADJUSTMENT;
        funds.uid = kAlice;
        funds.symbol = kUsd;
        funds.price = 1'000'000;
        funds.order_id = 1;
        core.process_service(funds);
    }

    C run(OrderCommandType command, OrderAction action, std::int64_t price, std::int64_t size) {
        OrderCommand cmd{};
        cmd.command = command;
        cmd.order_id = 1;
        cmd.uid = kAlice;
        cmd.symbol = kSymbol;
        cmd.action = action;
        cmd.order_type = OrderType::GTC;
        cmd.price = price;
        cmd.size = size;
        core.process_service(cmd);
        return cmd.result_code;
    }
};

TEST(FuturesWithoutMargin, TheOrdersOfASideCannotHoldPastSixtyFourBits) {
    ExchangeCoreConfig config;
    config.risk.margin_trading_enabled = true;
    ExchangeCore core{config};
    constexpr std::int32_t kSymbol = 302;
    ASSERT_EQ(core.add_symbol(CoreSymbolSpecification{.base_scale_k = 1,
                                                      .quote_scale_k = 1,
                                                      .margin_buy = 0,
                                                      .margin_sell = 0,
                                                      .symbol_id = kSymbol,
                                                      .base_currency = 11,
                                                      .quote_currency = kUsd,
                                                      .type = SymbolType::FUTURES_CONTRACT}),
              C::SUCCESS);
    OrderCommand user{};
    user.command = OrderCommandType::ADD_USER;
    user.uid = kAlice;
    core.process_service(user);
    const auto bid = [&](std::int64_t id) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.order_id = id;
        cmd.uid = kAlice;
        cmd.symbol = kSymbol;
        cmd.action = OrderAction::BID;
        cmd.order_type = OrderType::GTC;
        cmd.price = 1;
        cmd.size = std::int64_t{1} << 62;
        core.process_client(cmd);
        return cmd.result_code;
    };
    ASSERT_EQ(bid(1), C::SUCCESS);
    EXPECT_EQ(bid(2), C::ORDER_AMOUNT_OVERFLOW);
    EXPECT_EQ(bid(3), C::ORDER_AMOUNT_OVERFLOW);
    EXPECT_EQ(core.users().find(kAlice)->position(kSymbol)->pending_buy_size,
              std::int64_t{1} << 62);
    EXPECT_TRUE(core.validate_internal_state());
}

TEST_F(MarginValidation, AFuturesOrderNeedsAPositivePriceAndSize) {
    EXPECT_EQ(run(OrderCommandType::PLACE_ORDER, OrderAction::BID, 0, 5), C::INVALID_ORDER_PRICE);
    EXPECT_EQ(run(OrderCommandType::PLACE_ORDER, OrderAction::ASK, -10, 5), C::INVALID_ORDER_PRICE);
    EXPECT_EQ(run(OrderCommandType::PLACE_ORDER, OrderAction::BID, 100, 0), C::INVALID_ORDER_SIZE);
    EXPECT_EQ(core.users().find(kAlice)->position(kSymbol), nullptr);
}

TEST_F(MarginValidation, AFuturesOrderWhoseNotionalOverflowsIsRefused) {
    EXPECT_EQ(run(OrderCommandType::PLACE_ORDER, OrderAction::BID, std::int64_t{1} << 40,
                  std::int64_t{1} << 30),
              C::ORDER_AMOUNT_OVERFLOW);
}

TEST_F(MarginValidation, AFuturesOrderCannotBeMovedToANonPositivePrice) {
    ASSERT_EQ(run(OrderCommandType::PLACE_ORDER, OrderAction::BID, 100, 5), C::SUCCESS);
    EXPECT_EQ(run(OrderCommandType::MOVE_ORDER, OrderAction::BID, 0, 0), C::INVALID_ORDER_PRICE);
}

class VenueRules : public ::testing::Test {
protected:
    static constexpr std::int32_t kSymbol = 78;

    ExchangeCore core;
    std::int64_t transaction = 1;

    static CoreSymbolSpecification spec() {
        CoreSymbolSpecification out{.base_scale_k = 1,
                                    .quote_scale_k = 1,
                                    .taker_fee = 0,
                                    .maker_fee = 0,
                                    .symbol_id = kSymbol,
                                    .base_currency = kXbt,
                                    .quote_currency = kUsd,
                                    .type = SymbolType::CURRENCY_EXCHANGE_PAIR};
        out.max_order_size = 10;
        out.max_order_notional = 500;
        out.min_price = 5;
        out.max_price = 100;
        return out;
    }

    void SetUp() override {
        ASSERT_EQ(core.add_symbol(spec()), C::SUCCESS);
        for (const std::int64_t uid : {kAlice, kBob}) {
            OrderCommand cmd{};
            cmd.command = OrderCommandType::ADD_USER;
            cmd.uid = uid;
            core.process_service(cmd);
        }
        ASSERT_EQ(fund(kAlice, kUsd, 100'000), C::SUCCESS);
        ASSERT_EQ(fund(kBob, kXbt, 1'000), C::SUCCESS);
    }

    C fund(std::int64_t uid, std::int32_t currency, std::int64_t amount) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::BALANCE_ADJUSTMENT;
        cmd.uid = uid;
        cmd.symbol = currency;
        cmd.price = amount;
        cmd.order_id = transaction++;
        cmd.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::ADJUSTMENT));
        core.process_service(cmd);
        return cmd.result_code;
    }

    C place(std::int64_t id,
            std::int64_t uid,
            OrderAction action,
            std::int64_t price,
            std::int64_t size,
            OrderType type = OrderType::GTC) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.order_id = id;
        cmd.uid = uid;
        cmd.symbol = kSymbol;
        cmd.action = action;
        cmd.order_type = type;
        cmd.price = price;
        cmd.size = size;
        cmd.reserve_bid_price = type == OrderType::FOK_BUDGET ? 100 : price;
        core.process_service(cmd);
        return cmd.result_code;
    }

    C move(std::int64_t id, std::int64_t uid, std::int64_t price) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::MOVE_ORDER;
        cmd.order_id = id;
        cmd.uid = uid;
        cmd.symbol = kSymbol;
        cmd.price = price;
        core.process_service(cmd);
        return cmd.result_code;
    }

    C set_status(SymbolStatus status, bool as_client = false) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::SET_SYMBOL_STATUS;
        cmd.symbol = kSymbol;
        cmd.size = to_code(status);
        if (as_client) {
            core.process_client(cmd);
        } else {
            core.process_service(cmd);
        }
        return cmd.result_code;
    }

    std::int64_t balance(std::int64_t uid, std::int32_t currency) {
        return core.users().find(uid)->balance(currency);
    }
};

TEST_F(VenueRules, AnOrderOverTheMostLotsIsRefusedBeforeAnythingIsHeld) {
    EXPECT_EQ(place(1, kAlice, OrderAction::BID, 10, 11), C::INVALID_ORDER_SIZE);
    EXPECT_EQ(balance(kAlice, kUsd), 100'000);
    EXPECT_EQ(place(2, kAlice, OrderAction::BID, 10, 10), C::SUCCESS);
}

TEST_F(VenueRules, APriceOutsideTheStaticBandIsRefused) {
    EXPECT_EQ(place(1, kBob, OrderAction::ASK, 4, 1), C::PRICE_OUTSIDE_BAND);
    EXPECT_EQ(place(2, kAlice, OrderAction::BID, 101, 1), C::PRICE_OUTSIDE_BAND);
    EXPECT_EQ(place(3, kBob, OrderAction::ASK, 5, 1), C::SUCCESS) << "the edges are inside";
    EXPECT_EQ(place(4, kAlice, OrderAction::BID, 100, 1), C::SUCCESS) << "and trades";
    EXPECT_EQ(balance(kBob, kXbt), 999);
}

TEST_F(VenueRules, ANotionalOverTheLimitIsRefusedAndABudgetIsItsOwnNotional) {
    EXPECT_EQ(place(1, kAlice, OrderAction::BID, 51, 10), C::ORDER_NOTIONAL_OVER_LIMIT);
    EXPECT_EQ(place(2, kAlice, OrderAction::BID, 50, 10), C::SUCCESS);
    EXPECT_EQ(place(3, kAlice, OrderAction::BID, 501, 2, OrderType::FOK_BUDGET),
              C::ORDER_NOTIONAL_OVER_LIMIT);
}

TEST_F(VenueRules, AMoveIsHeldToTheSameLimits) {
    ASSERT_EQ(place(1, kBob, OrderAction::ASK, 40, 10), C::SUCCESS);
    EXPECT_EQ(move(1, kBob, 4), C::PRICE_OUTSIDE_BAND);
    EXPECT_EQ(move(1, kBob, 51), C::ORDER_NOTIONAL_OVER_LIMIT);
    EXPECT_EQ(move(1, kBob, 50), C::SUCCESS);
}

TEST_F(VenueRules, AHaltedSymbolGivesBackWhatItRefused) {
    EXPECT_EQ(set_status(SymbolStatus::HALTED, /*as_client=*/true), C::AUTH_COMMAND_NOT_PERMITTED)
        << "the service's to set, not a client's";
    ASSERT_EQ(set_status(SymbolStatus::HALTED), C::SUCCESS);

    EXPECT_EQ(place(1, kAlice, OrderAction::BID, 10, 5), C::SUCCESS)
        << "held by R1, refused by the book";
    EXPECT_EQ(balance(kAlice, kUsd), 100'000) << "and the hold came back";

    ASSERT_EQ(set_status(SymbolStatus::TRADING), C::SUCCESS);
    EXPECT_EQ(place(2, kAlice, OrderAction::BID, 10, 5), C::SUCCESS);
    EXPECT_EQ(balance(kAlice, kUsd), 99'950);
}

TEST(PriceTick, PricesTriggersAndMovesAreOnTheTickAndTheBandsEdgesComeInside) {
    constexpr std::int32_t kTicked = 79;
    ExchangeCore core;
    CoreSymbolSpecification spec{.base_scale_k = 1,
                                 .quote_scale_k = 1,
                                 .taker_fee = 0,
                                 .maker_fee = 0,
                                 .symbol_id = kTicked,
                                 .base_currency = kXbt,
                                 .quote_currency = kUsd,
                                 .type = SymbolType::CURRENCY_EXCHANGE_PAIR};
    spec.price_tick = 5;
    ASSERT_EQ(core.add_symbol(spec), C::SUCCESS);
    std::int64_t transaction = 1;
    for (const std::int64_t uid : {kAlice, kBob}) {
        OrderCommand add{};
        add.command = OrderCommandType::ADD_USER;
        add.uid = uid;
        core.process_service(add);
        OrderCommand fund{};
        fund.command = OrderCommandType::BALANCE_ADJUSTMENT;
        fund.uid = uid;
        fund.symbol = uid == kAlice ? kUsd : kXbt;
        fund.price = 100'000;
        fund.order_id = transaction++;
        fund.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::ADJUSTMENT));
        core.process_service(fund);
    }
    const auto place = [&](std::int64_t id, std::int64_t uid, OrderAction action,
                           std::int64_t price, OrderType type = OrderType::GTC,
                           std::int64_t stop = 0) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.order_id = id;
        cmd.uid = uid;
        cmd.symbol = kTicked;
        cmd.action = action;
        cmd.order_type = type;
        cmd.price = price;
        cmd.size = 1;
        cmd.reserve_bid_price = action == OrderAction::BID ? price : 0;
        cmd.stop_price = stop;
        core.process_service(cmd);
        return cmd.result_code;
    };
    EXPECT_EQ(place(1, kBob, OrderAction::ASK, 102), C::INVALID_PRICE_STEP);
    EXPECT_EQ(core.users().find(kBob)->balance(kXbt), 100'000) << "refused before anything is held";
    EXPECT_EQ(place(2, kBob, OrderAction::ASK, 105), C::SUCCESS);
    EXPECT_EQ(place(3, kAlice, OrderAction::BID, 103, OrderType::IOC), C::INVALID_PRICE_STEP);
    EXPECT_EQ(place(4, kAlice, OrderAction::BID, 110, OrderType::STOP_LIMIT, 107),
              C::INVALID_PRICE_STEP)
        << "a trigger is a price";
    EXPECT_EQ(place(5, kAlice, OrderAction::BID, 110, OrderType::STOP_LIMIT, 110), C::SUCCESS);

    OrderCommand move{};
    move.command = OrderCommandType::MOVE_ORDER;
    move.order_id = 2;
    move.uid = kBob;
    move.symbol = kTicked;
    move.price = 108;
    core.process_service(move);
    EXPECT_EQ(move.result_code, C::INVALID_PRICE_STEP);
    move.price = 115;
    core.process_service(move);
    EXPECT_EQ(move.result_code, C::SUCCESS);

    // The band around 1000 at 1.27% is 988 to 1012, then inward to the tick: 990 and 1010.
    const PriceBand band = dynamic_band(127, 1'000, 5);
    EXPECT_EQ(band.low, 990);
    EXPECT_EQ(band.high, 1'010);
    EXPECT_EQ(band.clamp(OrderAction::BID, 1'200), 1'010) << "a released stop rests on the tick";
    EXPECT_EQ(dynamic_band(127, 1'000).low, 988) << "no tick, no rounding";
}

class MarketOrders : public ::testing::Test {
protected:
    static constexpr std::int32_t kSymbol = 79;

    ExchangeCore core;
    std::int64_t transaction = 1;

    static CoreSymbolSpecification spec(std::int32_t band_bps = 1'000) {
        CoreSymbolSpecification out{.base_scale_k = 1,
                                    .quote_scale_k = 1,
                                    .taker_fee = 5,
                                    .maker_fee = 1,
                                    .symbol_id = kSymbol,
                                    .base_currency = kXbt,
                                    .quote_currency = kUsd,
                                    .type = SymbolType::CURRENCY_EXCHANGE_PAIR};
        out.band_bps = band_bps;
        return out;
    }

    void SetUp() override {
        ASSERT_EQ(core.add_symbol(spec()), C::SUCCESS);
        for (const std::int64_t uid : {kAlice, kBob}) {
            OrderCommand cmd{};
            cmd.command = OrderCommandType::ADD_USER;
            cmd.uid = uid;
            core.process_service(cmd);
        }
        ASSERT_EQ(fund(kAlice, kUsd, 100'000), C::SUCCESS);
        ASSERT_EQ(fund(kBob, kXbt, 1'000), C::SUCCESS);
    }

    C fund(std::int64_t uid, std::int32_t currency, std::int64_t amount) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::BALANCE_ADJUSTMENT;
        cmd.uid = uid;
        cmd.symbol = currency;
        cmd.price = amount;
        cmd.order_id = transaction++;
        cmd.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::ADJUSTMENT));
        core.process_service(cmd);
        return cmd.result_code;
    }

    C place(std::int64_t id,
            std::int64_t uid,
            OrderAction action,
            std::int64_t price,
            std::int64_t size,
            OrderType type = OrderType::GTC,
            std::int64_t reserve = -1,
            bool post_only = false,
            std::int32_t symbol = kSymbol) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.order_id = id;
        cmd.uid = uid;
        cmd.symbol = symbol;
        cmd.action = action;
        cmd.order_type = type;
        cmd.price = price;
        cmd.size = size;
        cmd.reserve_bid_price = reserve < 0 ? price : reserve;
        cmd.post_only = post_only;
        core.process_service(cmd);
        return cmd.result_code;
    }

    std::int64_t balance(std::int64_t uid, std::int32_t currency) {
        return core.users().find(uid)->balance(currency);
    }
};

TEST_F(MarketOrders, AMarketOrderHasNoPriceAndNeedsABand) {
    EXPECT_EQ(place(1, kAlice, OrderAction::BID, 50, 1, OrderType::MARKET, 60),
              C::INVALID_ORDER_PRICE);
    CoreSymbolSpecification unbanded = spec(0);
    unbanded.symbol_id = kSymbol + 1;
    ASSERT_EQ(core.add_symbol(unbanded), C::SUCCESS);
    EXPECT_EQ(place(2, kAlice, OrderAction::BID, 0, 1, OrderType::MARKET, 60, false, kSymbol + 1),
              C::INVALID_ORDER_TYPE);
    EXPECT_EQ(place(3, kAlice, OrderAction::BID, 0, 1, OrderType::MARKET, 0),
              C::RISK_INVALID_RESERVE_BID_PRICE)
        << "a spot bid is held at its reserve, so it must have one";
    EXPECT_EQ(balance(kAlice, kUsd), 100'000);
}

TEST_F(MarketOrders, AMarketBuyIsHeldAtItsReserveAndGivesBackWhatItDidNotSpend) {
    ASSERT_EQ(place(1, kBob, OrderAction::ASK, 100, 1), C::SUCCESS);
    ASSERT_EQ(place(2, kAlice, OrderAction::BID, 100, 1), C::SUCCESS);
    ASSERT_EQ(place(3, kBob, OrderAction::ASK, 104, 2), C::SUCCESS);
    const std::int64_t before = balance(kAlice, kUsd);

    ASSERT_EQ(place(10, kAlice, OrderAction::BID, 0, 5, OrderType::MARKET, 120), C::SUCCESS);
    EXPECT_EQ(balance(kAlice, kUsd), before - 2 * (104 + 5));
    EXPECT_EQ(balance(kAlice, kXbt), 3);
}

TEST_F(MarketOrders, AMarketSaleNeedsNoPriceToCoverItsFee) {
    ASSERT_EQ(place(1, kBob, OrderAction::ASK, 100, 1), C::SUCCESS);
    ASSERT_EQ(place(2, kAlice, OrderAction::BID, 100, 1), C::SUCCESS);
    ASSERT_EQ(place(3, kAlice, OrderAction::BID, 95, 2), C::SUCCESS);
    EXPECT_EQ(place(10, kBob, OrderAction::ASK, 0, 3, OrderType::MARKET), C::SUCCESS)
        << "the book stops it where its fee is covered";
    EXPECT_EQ(balance(kBob, kXbt), 1'000 - 1 - 2) << "the lot it could not sell came back";
}

TEST_F(MarketOrders, AnOrdersOwnStpMustNameAMode) {
    const auto with = [this](std::int64_t id, OrderType type, std::int8_t code) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.order_id = id;
        cmd.uid = kAlice;
        cmd.symbol = kSymbol;
        cmd.action = OrderAction::BID;
        cmd.order_type = type;
        cmd.price = 100;
        cmd.size = 1;
        cmd.reserve_bid_price = 100;
        cmd.stp = static_cast<SelfTradePrevention>(code);
        core.process_service(cmd);
        return cmd.result_code;
    };
    const std::int64_t before = balance(kAlice, kUsd);
    EXPECT_EQ(with(1, OrderType::GTC, 5), C::INVALID_ORDER_TYPE);
    EXPECT_EQ(with(2, OrderType::IOC, -1), C::INVALID_ORDER_TYPE);
    EXPECT_EQ(balance(kAlice, kUsd), before);
    for (std::int8_t code = 0; code <= 4; ++code) {
        EXPECT_EQ(with(10 + code, OrderType::GTC, code), C::SUCCESS) << int{code};
    }
    EXPECT_EQ(with(20, OrderType::IOC, to_code(SelfTradePrevention::CANCEL_BOTH)), C::SUCCESS);
}

TEST_F(MarketOrders, OnlyAGtcCanBePostOnly) {
    EXPECT_EQ(place(1, kAlice, OrderAction::BID, 100, 1, OrderType::IOC, -1, true),
              C::INVALID_ORDER_TYPE);
    EXPECT_EQ(place(2, kAlice, OrderAction::BID, 100, 1, OrderType::GTC, -1, true), C::SUCCESS);
}

TEST_F(MarketOrders, APostOnlyOrderThatWouldTradeGivesItsHoldBack) {
    ASSERT_EQ(place(1, kBob, OrderAction::ASK, 100, 1), C::SUCCESS);
    ASSERT_EQ(place(2, kAlice, OrderAction::BID, 100, 1, OrderType::GTC, -1, true), C::SUCCESS);
    EXPECT_EQ(balance(kAlice, kUsd), 100'000);
    EXPECT_EQ(balance(kBob, kXbt), 999) << "the ask still rests";
}

class OrderChanges : public ::testing::Test {
protected:
    static constexpr std::int32_t kSymbol = 80;

    ExchangeCore core;
    std::int64_t transaction = 1;

    void SetUp() override {
        ASSERT_EQ(
            core.add_symbol(CoreSymbolSpecification{.base_scale_k = 1,
                                                    .quote_scale_k = 1,
                                                    .taker_fee = 2,
                                                    .maker_fee = 1,
                                                    .symbol_id = kSymbol,
                                                    .base_currency = kXbt,
                                                    .quote_currency = kUsd,
                                                    .type = SymbolType::CURRENCY_EXCHANGE_PAIR}),
            C::SUCCESS);
        for (const std::int64_t uid : {kAlice, kBob}) {
            OrderCommand cmd{};
            cmd.command = OrderCommandType::ADD_USER;
            cmd.uid = uid;
            core.process_service(cmd);
        }
        ASSERT_EQ(fund(kAlice, kUsd, 100'000), C::SUCCESS);
        ASSERT_EQ(fund(kBob, kXbt, 1'000), C::SUCCESS);
    }

    C fund(std::int64_t uid, std::int32_t currency, std::int64_t amount) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::BALANCE_ADJUSTMENT;
        cmd.uid = uid;
        cmd.symbol = currency;
        cmd.price = amount;
        cmd.order_id = transaction++;
        cmd.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::ADJUSTMENT));
        core.process_service(cmd);
        return cmd.result_code;
    }

    C send(OrderCommandType type,
           std::int64_t id,
           std::int64_t uid,
           OrderAction action,
           std::int64_t price,
           std::int64_t size,
           std::int64_t reserve) {
        OrderCommand cmd{};
        cmd.command = type;
        cmd.order_id = id;
        cmd.uid = uid;
        cmd.symbol = kSymbol;
        cmd.action = action;
        cmd.order_type = OrderType::GTC;
        cmd.price = price;
        cmd.size = size;
        cmd.reserve_bid_price = reserve;
        core.process_client(cmd);
        return cmd.result_code;
    }

    std::int64_t balance(std::int64_t uid, std::int32_t currency) {
        return core.users().find(uid)->balance(currency);
    }
};

TEST_F(OrderChanges, AnIncreaseIsHeldAsAPlacementOfThatManyAndACancelGivesAllBack) {
    ASSERT_EQ(send(OrderCommandType::PLACE_ORDER, 1, kAlice, OrderAction::BID, 100, 5, 110),
              C::SUCCESS);
    EXPECT_EQ(balance(kAlice, kUsd), 100'000 - 5 * (110 + 2));
    ASSERT_EQ(send(OrderCommandType::INCREASE_ORDER, 1, kAlice, OrderAction::BID, 0, 3, 110),
              C::SUCCESS);
    EXPECT_EQ(balance(kAlice, kUsd), 100'000 - 8 * (110 + 2));
    ASSERT_EQ(send(OrderCommandType::CANCEL_ORDER, 1, kAlice, OrderAction::BID, 0, 0, 0),
              C::SUCCESS);
    EXPECT_EQ(balance(kAlice, kUsd), 100'000);
}

TEST_F(OrderChanges, AnIncreaseTheBookRefusesGivesItsHoldBack) {
    ASSERT_EQ(send(OrderCommandType::PLACE_ORDER, 1, kBob, OrderAction::ASK, 100, 5, 0),
              C::SUCCESS);
    EXPECT_EQ(send(OrderCommandType::INCREASE_ORDER, 9, kBob, OrderAction::ASK, 0, 3, 0),
              C::MATCHING_UNKNOWN_ORDER_ID);
    EXPECT_EQ(balance(kBob, kXbt), 1'000 - 5);
    ASSERT_EQ(fund(kBob, kUsd, 1'000), C::SUCCESS);
    EXPECT_EQ(send(OrderCommandType::INCREASE_ORDER, 1, kBob, OrderAction::BID, 0, 3, 50),
              C::MATCHING_ORDER_MISMATCH);
    EXPECT_EQ(balance(kBob, kUsd), 1'000) << "held on the side sent, given back on it";
    EXPECT_EQ(balance(kBob, kXbt), 1'000 - 5);
}

TEST_F(OrderChanges, AReplaceHoldsWhatItAddsAndReleasesWhatItTakesOff) {
    ASSERT_EQ(send(OrderCommandType::PLACE_ORDER, 1, kBob, OrderAction::ASK, 100, 5, 0),
              C::SUCCESS);
    ASSERT_EQ(send(OrderCommandType::REPLACE_ORDER, 1, kBob, OrderAction::ASK, 101, 2, 0),
              C::SUCCESS);
    EXPECT_EQ(balance(kBob, kXbt), 1'000 - 7);
    ASSERT_EQ(send(OrderCommandType::REPLACE_ORDER, 1, kBob, OrderAction::ASK, 102, -4, 0),
              C::SUCCESS);
    EXPECT_EQ(balance(kBob, kXbt), 1'000 - 3);
}

TEST_F(OrderChanges, ChangesAreCheckedForShapeBeforeAnythingIsHeld) {
    ASSERT_EQ(send(OrderCommandType::PLACE_ORDER, 1, kAlice, OrderAction::BID, 100, 5, 110),
              C::SUCCESS);
    const std::int64_t held = balance(kAlice, kUsd);
    EXPECT_EQ(send(OrderCommandType::INCREASE_ORDER, 1, kAlice, OrderAction::BID, 0, 0, 110),
              C::INVALID_ORDER_SIZE);
    EXPECT_EQ(send(OrderCommandType::REPLACE_ORDER, 1, kAlice, OrderAction::BID, 0, 1, 110),
              C::INVALID_ORDER_PRICE);
    EXPECT_EQ(send(OrderCommandType::INCREASE_ORDER, 1, kAlice, OrderAction::BID, 0, 2, 0),
              C::RISK_INVALID_RESERVE_BID_PRICE);
    EXPECT_EQ(send(OrderCommandType::INCREASE_ORDER, 1, kAlice, OrderAction::BID, 0, 100'000, 110),
              C::RISK_NSF);
    EXPECT_EQ(balance(kAlice, kUsd), held);
}

class Sweeps : public ::testing::Test {
protected:
    static constexpr std::int32_t kFirst = 81;
    static constexpr std::int32_t kSecond = 82;

    ExchangeCore core;
    std::int64_t transaction = 1;

    static CoreSymbolSpecification spec(std::int32_t id) {
        return CoreSymbolSpecification{.base_scale_k = 1,
                                       .quote_scale_k = 1,
                                       .taker_fee = 2,
                                       .maker_fee = 1,
                                       .symbol_id = id,
                                       .base_currency = kXbt,
                                       .quote_currency = kUsd,
                                       .type = SymbolType::CURRENCY_EXCHANGE_PAIR};
    }

    void SetUp() override {
        ASSERT_EQ(core.add_symbol(spec(kFirst)), C::SUCCESS);
        ASSERT_EQ(core.add_symbol(spec(kSecond)), C::SUCCESS);
        for (const std::int64_t uid : {kAlice, kBob}) {
            OrderCommand cmd{};
            cmd.command = OrderCommandType::ADD_USER;
            cmd.uid = uid;
            core.process_service(cmd);
            OrderCommand usd{};
            usd.command = OrderCommandType::BALANCE_ADJUSTMENT;
            usd.uid = uid;
            usd.symbol = kUsd;
            usd.price = 10'000;
            usd.order_id = transaction++;
            core.process_service(usd);
            OrderCommand xbt = usd;
            xbt.symbol = kXbt;
            xbt.order_id = transaction++;
            core.process_service(xbt);
        }
    }

    C place(std::int64_t id,
            std::int64_t uid,
            std::int32_t symbol,
            OrderAction action,
            std::int64_t price) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.order_id = id;
        cmd.uid = uid;
        cmd.symbol = symbol;
        cmd.action = action;
        cmd.price = price;
        cmd.size = 3;
        cmd.reserve_bid_price = price;
        core.process_service(cmd);
        return cmd.result_code;
    }

    std::int64_t balance(std::int64_t uid, std::int32_t currency) {
        return core.users().find(uid)->balance(currency);
    }
};

TEST_F(Sweeps, ACancelByAccountGivesBackEverySymbolsHolds) {
    ASSERT_EQ(place(1, kAlice, kFirst, OrderAction::BID, 50), C::SUCCESS);
    ASSERT_EQ(place(2, kAlice, kSecond, OrderAction::ASK, 70), C::SUCCESS);
    ASSERT_EQ(place(3, kBob, kSecond, OrderAction::ASK, 80), C::SUCCESS);

    OrderCommand cmd{};
    cmd.command = OrderCommandType::CANCEL_ACCOUNT_ORDERS;
    cmd.uid = kAlice;
    core.process_client(cmd);
    EXPECT_EQ(cmd.result_code, C::SUCCESS);
    EXPECT_EQ(balance(kAlice, kUsd), 10'000);
    EXPECT_EQ(balance(kAlice, kXbt), 10'000);
    EXPECT_EQ(balance(kBob, kXbt), 10'000 - 3) << "another user's order stays";
}

TEST_F(Sweeps, ACancelOfASymbolIsTheServicesAndGivesEveryoneBack) {
    ASSERT_EQ(place(1, kAlice, kFirst, OrderAction::BID, 50), C::SUCCESS);
    ASSERT_EQ(place(2, kBob, kFirst, OrderAction::ASK, 70), C::SUCCESS);
    ASSERT_EQ(place(3, kBob, kSecond, OrderAction::ASK, 80), C::SUCCESS);

    OrderCommand cmd{};
    cmd.command = OrderCommandType::CANCEL_SYMBOL_ORDERS;
    cmd.symbol = kFirst;
    core.process_client(cmd);
    EXPECT_EQ(cmd.result_code, C::AUTH_COMMAND_NOT_PERMITTED);
    core.process_service(cmd);
    EXPECT_EQ(cmd.result_code, C::SUCCESS);
    EXPECT_EQ(balance(kAlice, kUsd), 10'000);
    EXPECT_EQ(balance(kBob, kXbt), 10'000 - 3) << "the other symbol's order stays";
}

} // namespace
} // namespace oeme::core
