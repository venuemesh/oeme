// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/marketdata/feed_id_map.hpp"
#include "oeme/core/marketdata/market_data_engine.hpp"
#include "oeme/core/marketdata/market_data_journal.hpp"
#include "oeme/core/book/order_book_naive.hpp"
#include "oeme/core/pipeline/pipelined_exchange_core.hpp"
#include "support/book_fixture.hpp"
#include "workload.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <map>
#include <memory>
#include <set>
#include <vector>

#include <unistd.h>

namespace oeme::core {
namespace {

using testing::kSymbolId;
using testing::spot_symbol;
using T = MarketDataType;

class MarketData : public ::testing::Test {
protected:
    CoreSymbolSpecification spec = spot_symbol();
    MatcherEventPool pool{256};
    OrderBookNaive book{spec, pool};
    std::vector<MarketDataMessage> said;
    MarketDataEngine engine{[this](const MarketDataMessage& m) { said.push_back(m); }};

    void SetUp() override { engine.add_symbol(spec); }

    std::vector<MarketDataMessage> run(OrderCommand cmd) {
        if (cmd.command == OrderCommandType::PLACE_ORDER) {
            cmd.result_code = CommandResultCode::VALID_FOR_MATCHING_ENGINE;
        }
        cmd.symbol = kSymbolId;
        book.process(cmd);
        said.clear();
        engine.on_result(cmd, EventPoolView{pool});
        pool.release_chain(cmd.matcher_event);
        return said;
    }

    static OrderCommand gtc(std::int64_t id,
                            OrderAction side,
                            std::int64_t price,
                            std::int64_t size,
                            std::int64_t display = 0) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.order_type = OrderType::GTC;
        cmd.order_id = id;
        cmd.uid = 100 + id;
        cmd.action = side;
        cmd.price = price;
        cmd.size = size;
        cmd.display_size = display;
        cmd.reserve_bid_price = side == OrderAction::BID ? price : 0;
        return cmd;
    }
};

TEST(FeedIdMap, IdsChosenToShareAHomeAreSpreadByTheDrawnKey) {
    // Ids whose product with a known multiplier is small would all share home 0.
    constexpr std::uint64_t kGolden = 0x9E37'79B9'7F4A'7C15ULL;
    std::uint64_t inverse = kGolden; // Newton's iteration for the inverse mod 2^64
    for (int i = 0; i < 6; ++i) {
        inverse *= 2 - kGolden * inverse;
    }
    ASSERT_EQ(kGolden * inverse, 1U);
    const FeedIdMap fixed{kGolden};
    const FeedIdMap keyed;
    constexpr std::size_t kSlots = std::size_t{1} << 20;
    std::vector<std::int64_t> ids;
    std::set<std::size_t> fixed_homes;
    std::set<std::size_t> keyed_homes;
    for (std::uint64_t k = 1; k <= 4'096; ++k) {
        const auto id = static_cast<std::int64_t>(k * inverse);
        ids.push_back(id);
        fixed_homes.insert(fixed.home_in(id, kSlots));
        keyed_homes.insert(keyed.home_in(id, kSlots));
    }
    EXPECT_EQ(fixed_homes.size(), 1U) << "the ids do not collide as the attack needs";
    EXPECT_GT(keyed_homes.size(), 3'000U) << "the feed's table still lets ids be chosen to collide";

    // One client order number from sessions 2^12 apart: the ids differ only from bit 52 up.
    std::set<std::size_t> session_homes;
    for (std::uint64_t j = 1; j <= 2'048; ++j) {
        session_homes.insert(
            keyed.home_in(static_cast<std::int64_t>((j << 52U) | 12'345U), kSlots));
    }
    EXPECT_GT(session_homes.size(), 1'500U) << "ids that differ only high up share a home";

    FeedIdMap map;
    for (std::size_t i = 0; i < ids.size(); ++i) {
        map.insert(ids[i], static_cast<std::uint32_t>(i));
    }
    for (std::size_t i = 0; i < ids.size(); i += 2) {
        map.erase(ids[i]);
    }
    EXPECT_EQ(map.size(), ids.size() / 2);
    for (std::size_t i = 0; i < ids.size(); ++i) {
        EXPECT_EQ(map.find(ids[i]), i % 2 == 0 ? FeedIdMap::kNil : static_cast<std::uint32_t>(i));
    }
}

TEST_F(MarketData, ARestingOrderIsAddedItsLevelAndTheTopFollow) {
    const auto m = run(gtc(1, OrderAction::ASK, 100, 5));
    ASSERT_EQ(m.size(), 3U);
    EXPECT_EQ(m[0].type, T::ORDER_ADDED);
    EXPECT_EQ(m[0].order_id, 1);
    EXPECT_EQ(m[0].size, 5);
    EXPECT_EQ(m[1].type, T::LEVEL);
    EXPECT_EQ(m[1].price, 100);
    EXPECT_EQ(m[1].size, 5);
    EXPECT_EQ(m[1].orders, 1);
    EXPECT_EQ(m[2].type, T::TOP);
    EXPECT_EQ(m[2].ask_price, 100);
    EXPECT_EQ(m[2].ask_size, 5);
    EXPECT_EQ(m[2].price, 0) << "no bid";
    EXPECT_EQ(m[0].seq, 1);
    EXPECT_EQ(m[2].seq, 3);
    EXPECT_EQ(engine.sequence(kSymbolId), 3);

    const auto n = run(gtc(2, OrderAction::ASK, 100, 2));
    ASSERT_EQ(n.size(), 3U);
    EXPECT_EQ(n[1].size, 7);
    EXPECT_EQ(n[1].orders, 2);
    EXPECT_EQ(n[2].type, T::TOP);
    EXPECT_EQ(n[2].ask_size, 7);

    const auto o = run(gtc(3, OrderAction::ASK, 105, 1));
    ASSERT_EQ(o.size(), 2U);
    EXPECT_EQ(o[1].type, T::LEVEL);
}

TEST_F(MarketData, ATradeNamesBothSidesAndItsNumber) {
    static_cast<void>(run(gtc(1, OrderAction::ASK, 100, 5)));
    const auto m = run(gtc(2, OrderAction::BID, 100, 3));
    ASSERT_EQ(m.size(), 4U);
    EXPECT_EQ(m[0].type, T::TRADE);
    EXPECT_EQ(m[0].order_id, 1) << "the maker";
    EXPECT_EQ(m[0].taker_order_id, 2);
    EXPECT_EQ(m[0].side, OrderAction::BID) << "the aggressor's";
    EXPECT_EQ(m[0].price, 100);
    EXPECT_EQ(m[0].size, 3);
    EXPECT_EQ(m[0].trade_id, 1);
    EXPECT_EQ(m[1].type, T::ORDER_CHANGED);
    EXPECT_EQ(m[1].size, 2);
    EXPECT_EQ(m[2].type, T::LEVEL);
    EXPECT_EQ(m[3].type, T::TOP);

    const auto n = run(gtc(3, OrderAction::BID, 100, 4));
    std::vector<T> types;
    for (const auto& one : n) {
        types.push_back(one.type);
    }
    EXPECT_EQ(types, (std::vector<T>{T::TRADE, T::ORDER_DELETED, T::ORDER_ADDED, T::LEVEL, T::LEVEL,
                                     T::TOP}));
    EXPECT_EQ(n[0].trade_id, 2);
    EXPECT_EQ(n[2].order_id, 3);
    EXPECT_EQ(n[2].size, 2);
    EXPECT_EQ(n[2].side, OrderAction::BID);
    EXPECT_EQ(engine.top(kSymbolId),
              (TopOfBook{.bid_price = 100, .bid_size = 2, .ask_price = 0, .ask_size = 0}));
}

TEST_F(MarketData, AnIcebergShowsItsSliceAndGoesToTheBackForTheNext) {
    static_cast<void>(run(gtc(1, OrderAction::ASK, 100, 10, 3)));
    static_cast<void>(run(gtc(2, OrderAction::ASK, 100, 1)));
    EXPECT_EQ(engine.top(kSymbolId).ask_size, 4) << "the slice and the plain order";

    const auto m = run(gtc(3, OrderAction::BID, 100, 3));
    std::vector<T> types;
    for (const auto& one : m) {
        types.push_back(one.type);
    }
    EXPECT_EQ(types, (std::vector<T>{T::TRADE, T::ORDER_DELETED, T::ORDER_ADDED, T::LEVEL}))
        << "a fresh slice is an order leaving and one arriving at the back; the level shows 4 "
           "again, "
           "so the top has not moved";
    const std::vector<ShownOrder> asks = engine.orders(kSymbolId, OrderAction::ASK);
    ASSERT_EQ(asks.size(), 2U);
    EXPECT_EQ(asks[0].order_id, 2);
    EXPECT_EQ(asks[1].order_id, 1);
    EXPECT_EQ(asks[1].shown, 3);
    EXPECT_EQ(asks[1].remaining, 7);
}

TEST_F(MarketData, AnEngineSeededLateFromTheBookSaysWhatOneThatFollowedItAllSays) {
    static_cast<void>(run(gtc(1, OrderAction::ASK, 100, 5)));
    static_cast<void>(run(gtc(2, OrderAction::ASK, 100, 2)));
    static_cast<void>(run(gtc(3, OrderAction::ASK, 102, 4)));
    static_cast<void>(run(gtc(4, OrderAction::BID, 98, 3)));
    static_cast<void>(run(gtc(5, OrderAction::BID, 100, 1)));

    std::vector<MarketDataMessage> late_said;
    MarketDataEngine late{[&](const MarketDataMessage& m) { late_said.push_back(m); }};
    std::vector<SeedOrder> resting;
    for (const OrderAction side : {OrderAction::ASK, OrderAction::BID}) {
        for (const ShownOrder& o : engine.orders(kSymbolId, side)) {
            resting.push_back(SeedOrder{.order_id = o.order_id,
                                        .price = o.price,
                                        .remaining = o.remaining,
                                        .display = 0,
                                        .visible = o.shown,
                                        .side = side});
        }
    }
    late.seed(spec, resting, {}, SymbolStatus::TRADING, 100);
    EXPECT_TRUE(late_said.empty());
    EXPECT_TRUE(late.follows(kSymbolId));
    EXPECT_EQ(late.sequence(kSymbolId), 0);
    EXPECT_EQ(late.top(kSymbolId), engine.top(kSymbolId));
    L2MarketData mine;
    L2MarketData theirs;
    late.fill_l2(kSymbolId, -1, mine);
    engine.fill_l2(kSymbolId, -1, theirs);
    ASSERT_EQ(mine.ask_count(), 2);
    ASSERT_EQ(mine.ask_count(), theirs.ask_count());
    ASSERT_EQ(mine.bid_count(), theirs.bid_count());
    for (std::int32_t i = 0; i < mine.ask_count(); ++i) {
        const auto at = static_cast<std::size_t>(i);
        EXPECT_EQ(mine.asks()[at].price, theirs.asks()[at].price);
        EXPECT_EQ(mine.asks()[at].volume, theirs.asks()[at].volume);
    }

    OrderCommand sweep = gtc(6, OrderAction::BID, 102, 7);
    sweep.result_code = CommandResultCode::VALID_FOR_MATCHING_ENGINE;
    sweep.symbol = kSymbolId;
    book.process(sweep);
    said.clear();
    engine.on_result(sweep, EventPoolView{pool});
    late.on_result(sweep, EventPoolView{pool});
    pool.release_chain(sweep.matcher_event);
    ASSERT_EQ(late_said.size(), said.size());
    ASSERT_FALSE(said.empty());
    for (std::size_t i = 0; i < said.size(); ++i) {
        EXPECT_EQ(late_said[i].type, said[i].type) << i;
        EXPECT_EQ(late_said[i].order_id, said[i].order_id) << i;
        EXPECT_EQ(late_said[i].price, said[i].price) << i;
        EXPECT_EQ(late_said[i].size, said[i].size) << i;
        EXPECT_EQ(late_said[i].seq, static_cast<std::int64_t>(i) + 1) << i;
    }
    EXPECT_EQ(late.top(kSymbolId), engine.top(kSymbolId));

    late.seed(spec, {}, {}, SymbolStatus::HALTED, 0);
    EXPECT_EQ(late.status(kSymbolId), SymbolStatus::HALTED);
    EXPECT_EQ(late.top(kSymbolId), TopOfBook{});
    EXPECT_EQ(late.sequence(kSymbolId), 0);
}

TEST_F(MarketData, AStatusChangeIsSaidOnce) {
    OrderCommand halt{};
    halt.command = OrderCommandType::SET_SYMBOL_STATUS;
    halt.size = to_code(SymbolStatus::HALTED);
    const auto m = run(halt);
    ASSERT_EQ(m.size(), 1U);
    EXPECT_EQ(m[0].type, T::STATUS);
    EXPECT_EQ(m[0].size, to_code(SymbolStatus::HALTED));
    EXPECT_TRUE(run(halt).empty()) << "halted again is not news";
}

std::size_t count_of(const std::vector<MarketDataMessage>& messages, MarketDataType type) {
    return static_cast<std::size_t>(
        std::count_if(messages.begin(), messages.end(),
                      [type](const MarketDataMessage& m) { return m.type == type; }));
}

TEST_F(MarketData, AnUncrossSaysEachFillAtTheClearingPriceAndThenTheStatus) {
    OrderCommand auction{};
    auction.command = OrderCommandType::SET_SYMBOL_STATUS;
    auction.size = to_code(SymbolStatus::AUCTION);
    ASSERT_EQ(run(auction).size(), 1U);
    EXPECT_EQ(engine.status(kSymbolId), SymbolStatus::AUCTION);
    static_cast<void>(run(gtc(1, OrderAction::ASK, 100, 5)));
    const auto crossed = run(gtc(2, OrderAction::BID, 102, 3));
    EXPECT_EQ(count_of(crossed, T::TRADE), 0U) << "it rests crossed";
    EXPECT_EQ(count_of(crossed, T::ORDER_ADDED), 1U);

    OrderCommand uncross{};
    uncross.command = OrderCommandType::UNCROSS;
    uncross.size = to_code(SymbolStatus::TRADING);
    const auto m = run(uncross);
    ASSERT_EQ(count_of(m, T::TRADE), 1U);
    const auto trade = std::find_if(
        m.begin(), m.end(), [](const MarketDataMessage& one) { return one.type == T::TRADE; });
    EXPECT_EQ(trade->price, 100);
    EXPECT_EQ(trade->size, 3);
    EXPECT_EQ(trade->order_id, 2) << "the maker";
    EXPECT_EQ(trade->taker_order_id, 1);
    EXPECT_EQ(trade->side, OrderAction::ASK);
    ASSERT_EQ(count_of(m, T::STATUS), 1U);
    EXPECT_EQ(engine.status(kSymbolId), SymbolStatus::TRADING);
    EXPECT_EQ(engine.top(kSymbolId),
              (TopOfBook{.bid_price = 0, .bid_size = 0, .ask_price = 100, .ask_size = 2}));
    ASSERT_EQ(engine.orders(kSymbolId, OrderAction::ASK).size(), 1U);
    EXPECT_EQ(engine.orders(kSymbolId, OrderAction::ASK)[0].remaining, 2)
        << "the ask filled in place";
    EXPECT_TRUE(engine.orders(kSymbolId, OrderAction::BID).empty());
}

TEST_F(MarketData, AHaltAndTheTickThatEndsItsAuctionAreSaid) {
    static_cast<void>(run(gtc(90, OrderAction::ASK, 10'000, 1)));
    static_cast<void>(run(gtc(91, OrderAction::BID, 10'000, 1)));
    OrderCommand halt{};
    halt.command = OrderCommandType::SET_VOLATILITY_HALT;
    halt.price = 100;
    halt.size = 50;
    EXPECT_TRUE(run(halt).empty()) << "a setting, not news";

    static_cast<void>(run(gtc(1, OrderAction::ASK, 10'200, 5)));
    const auto tripped = run(gtc(2, OrderAction::BID, 10'300, 5));
    EXPECT_EQ(count_of(tripped, T::TRADE), 0U);
    ASSERT_EQ(count_of(tripped, T::STATUS), 1U);
    EXPECT_EQ(engine.status(kSymbolId), SymbolStatus::AUCTION);
    EXPECT_EQ(engine.orders(kSymbolId, OrderAction::BID).size(), 1U) << "the bid rests crossed";

    OrderCommand tick{};
    tick.command = OrderCommandType::TIME_TICK;
    tick.timestamp = 50;
    const auto ended = run(tick);
    ASSERT_EQ(count_of(ended, T::TRADE), 1U);
    EXPECT_EQ(count_of(ended, T::STATUS), 1U);
    EXPECT_EQ(engine.status(kSymbolId), SymbolStatus::TRADING);
    EXPECT_TRUE(engine.orders(kSymbolId, OrderAction::ASK).empty());
    EXPECT_TRUE(engine.orders(kSymbolId, OrderAction::BID).empty());
}

class MarketDataExpiry : public MarketData {
protected:
    void SetUp() override {
        spec.expiry_time = 1'000;
        book = OrderBookNaive{spec, pool};
        MarketData::SetUp();
    }
};

TEST_F(MarketDataExpiry, TheTickAtAContractsExpiryIsSaidAsAHalt) {
    static_cast<void>(run(gtc(1, OrderAction::ASK, 100, 5)));
    OrderCommand tick{};
    tick.command = OrderCommandType::TIME_TICK;
    tick.timestamp = 999;
    EXPECT_TRUE(run(tick).empty()) << "a nanosecond early, nothing to say";
    EXPECT_EQ(engine.status(kSymbolId), SymbolStatus::TRADING);

    tick.timestamp = 1'000;
    const auto m = run(tick);
    ASSERT_EQ(count_of(m, T::STATUS), 1U);
    const auto said_status = std::find_if(
        m.begin(), m.end(), [](const MarketDataMessage& one) { return one.type == T::STATUS; });
    EXPECT_EQ(said_status->size, to_code(SymbolStatus::HALTED));
    EXPECT_EQ(engine.status(kSymbolId), SymbolStatus::HALTED);
    EXPECT_EQ(engine.orders(kSymbolId, OrderAction::ASK).size(), 1U) << "the order still rests";

    tick.timestamp = 2'000;
    EXPECT_TRUE(run(tick).empty()) << "halted again is not news";
}

TEST_F(MarketData, ASettledDelistedSymbolStaysDelistedOnTheFeed) {
    OrderCommand delist{};
    delist.command = OrderCommandType::SET_SYMBOL_STATUS;
    delist.size = to_code(SymbolStatus::DELISTED);
    ASSERT_EQ(run(delist).size(), 1U);

    OrderCommand settle{};
    settle.command = OrderCommandType::SETTLE_SYMBOL;
    settle.symbol = kSymbolId;
    settle.price = 1'000;
    settle.result_code = CommandResultCode::SUCCESS;
    said.clear();
    engine.on_result(settle, EventPoolView{pool});
    EXPECT_EQ(count_of(said, T::STATUS), 0U);
    EXPECT_EQ(engine.status(kSymbolId), SymbolStatus::DELISTED);
}

TEST_F(MarketData, ASettledHaltedSymbolIsSaidClosed) {
    OrderCommand halt{};
    halt.command = OrderCommandType::SET_SYMBOL_STATUS;
    halt.size = to_code(SymbolStatus::HALTED);
    ASSERT_EQ(run(halt).size(), 1U);

    OrderCommand settle{};
    settle.command = OrderCommandType::SETTLE_SYMBOL;
    settle.symbol = kSymbolId;
    settle.price = 1'000;
    settle.result_code = CommandResultCode::SUCCESS;
    said.clear();
    engine.on_result(settle, EventPoolView{pool});
    ASSERT_EQ(count_of(said, T::STATUS), 1U);
    EXPECT_EQ(said.back().size, to_code(SymbolStatus::CLOSED));
    EXPECT_EQ(engine.status(kSymbolId), SymbolStatus::CLOSED);
}

TEST_F(MarketData, ALiquidationTakesOnItsOwnSide) {
    static_cast<void>(run(gtc(1, OrderAction::ASK, 100, 3)));
    OrderCommand liquidate{};
    liquidate.command = OrderCommandType::LIQUIDATE;
    liquidate.result_code = CommandResultCode::VALID_FOR_MATCHING_ENGINE;
    liquidate.order_id = 77;
    liquidate.uid = 900;
    liquidate.action = OrderAction::BID;
    liquidate.size = 2;
    const auto m = run(liquidate);
    ASSERT_FALSE(m.empty());
    EXPECT_EQ(m[0].type, T::TRADE);
    EXPECT_EQ(m[0].side, OrderAction::BID);
    EXPECT_EQ(m[0].taker_order_id, 77);
    EXPECT_EQ(engine.orders(kSymbolId, OrderAction::BID).size(), 0U) << "nothing of it rests";
}

TEST_F(MarketData, AnIcebergReducedInItsHiddenPartSaysNothing) {
    static_cast<void>(run(gtc(1, OrderAction::ASK, 100, 10, 3)));
    OrderCommand reduce{};
    reduce.command = OrderCommandType::REDUCE_ORDER;
    reduce.order_id = 1;
    reduce.uid = 101;
    reduce.size = 4;
    EXPECT_TRUE(run(reduce).empty());
    EXPECT_EQ(engine.orders(kSymbolId, OrderAction::ASK)[0].remaining, 6);
}

TEST(MarketDataBand, AReleasedStopLimitRestsWhereTheBookClampedIt) {
    MatcherEventPool pool{256};
    CoreSymbolSpecification spec = spot_symbol();
    spec.band_bps = 1'000;
    OrderBookNaive book{spec, pool};
    MarketDataEngine engine;
    engine.add_symbol(spec);
    std::int64_t clock = 0;
    const auto send = [&](OrderCommandType type, std::int64_t id, std::int64_t uid,
                          OrderAction action, std::int64_t price, std::int64_t size,
                          OrderType order_type = OrderType::GTC, std::int64_t stop = 0) {
        OrderCommand cmd{};
        cmd.command = type;
        cmd.result_code = CommandResultCode::VALID_FOR_MATCHING_ENGINE;
        cmd.order_id = id;
        cmd.uid = uid;
        cmd.symbol = kSymbolId;
        cmd.action = action;
        cmd.order_type = order_type;
        cmd.price = price;
        cmd.size = size;
        cmd.stop_price = stop;
        cmd.reserve_bid_price = action == OrderAction::BID ? price : 0;
        cmd.timestamp = ++clock;
        book.process(cmd);
        engine.on_result(cmd, EventPoolView{pool});
        pool.release_chain(cmd.matcher_event);
        return cmd.result_code;
    };
    using C = CommandResultCode;
    ASSERT_EQ(send(OrderCommandType::PLACE_ORDER, 1, 10, OrderAction::ASK, 100, 1), C::SUCCESS);
    ASSERT_EQ(send(OrderCommandType::PLACE_ORDER, 2, 11, OrderAction::BID, 100, 1), C::SUCCESS);
    ASSERT_EQ(send(OrderCommandType::PLACE_ORDER, 3, 12, OrderAction::BID, 150, 5,
                   OrderType::STOP_LIMIT, 101),
              C::SUCCESS);
    ASSERT_EQ(send(OrderCommandType::PLACE_ORDER, 4, 10, OrderAction::ASK, 101, 1), C::SUCCESS);
    ASSERT_EQ(send(OrderCommandType::PLACE_ORDER, 5, 11, OrderAction::BID, 101, 1), C::SUCCESS);

    const std::vector<Order> bids = book.bid_orders();
    ASSERT_EQ(bids.size(), 1U);
    EXPECT_EQ(bids[0].order_id, 3);
    EXPECT_EQ(bids[0].price, 111) << "101 + 10% floored: the band's top";
    const std::vector<ShownOrder> shown = engine.orders(kSymbolId, OrderAction::BID);
    ASSERT_EQ(shown.size(), 1U);
    EXPECT_EQ(shown[0].order_id, 3);
    EXPECT_EQ(shown[0].price, 111);
    EXPECT_EQ(shown[0].shown, 5);
}

TEST(MarketDataBand, AnEngineSeededLateClampsAStopReleasedOnPlacementByTheLastTrade) {
    MatcherEventPool pool{256};
    CoreSymbolSpecification spec = spot_symbol();
    spec.band_bps = 1'000;
    OrderBookNaive book{spec, pool};
    MarketDataEngine engine;
    engine.add_symbol(spec);
    MarketDataEngine late;
    std::int64_t clock = 0;
    const auto send = [&](std::int64_t id, std::int64_t uid, OrderAction action, std::int64_t price,
                          std::int64_t size, OrderType order_type, std::int64_t stop) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.result_code = CommandResultCode::VALID_FOR_MATCHING_ENGINE;
        cmd.order_id = id;
        cmd.uid = uid;
        cmd.symbol = kSymbolId;
        cmd.action = action;
        cmd.order_type = order_type;
        cmd.price = price;
        cmd.size = size;
        cmd.stop_price = stop;
        cmd.reserve_bid_price = action == OrderAction::BID ? price : 0;
        cmd.timestamp = ++clock;
        book.process(cmd);
        engine.on_result(cmd, EventPoolView{pool});
        if (late.follows(kSymbolId)) {
            late.on_result(cmd, EventPoolView{pool});
        }
        pool.release_chain(cmd.matcher_event);
        return cmd.result_code;
    };
    using C = CommandResultCode;
    ASSERT_EQ(send(1, 10, OrderAction::ASK, 100, 1, OrderType::GTC, 0), C::SUCCESS);
    ASSERT_EQ(send(2, 11, OrderAction::BID, 100, 1, OrderType::GTC, 0), C::SUCCESS);
    late.seed(spec, {}, {}, SymbolStatus::TRADING, 100);
    ASSERT_EQ(send(3, 12, OrderAction::BID, 150, 5, OrderType::STOP_LIMIT, 100), C::SUCCESS);

    const std::vector<Order> bids = book.bid_orders();
    ASSERT_EQ(bids.size(), 1U);
    EXPECT_EQ(bids[0].price, 110) << "100 + 10%: the band's top";
    for (const MarketDataEngine* one : {&engine, &late}) {
        const std::vector<ShownOrder> shown = one->orders(kSymbolId, OrderAction::BID);
        ASSERT_EQ(shown.size(), 1U);
        EXPECT_EQ(shown[0].order_id, 3);
        EXPECT_EQ(shown[0].price, 110);
    }
}

TEST(MarketDataIds, AnyIdIsAnId) {
    // The id map's empty slots are marked, not keyed: INT64_MIN and 0 are ids.
    MatcherEventPool pool{64};
    const CoreSymbolSpecification spec = spot_symbol();
    OrderBookNaive book{spec, pool};
    MarketDataEngine engine;
    engine.add_symbol(spec);
    for (const std::int64_t id : {std::int64_t{5}, INT64_MIN, std::int64_t{0}}) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.result_code = CommandResultCode::VALID_FOR_MATCHING_ENGINE;
        cmd.order_type = OrderType::GTC;
        cmd.order_id = id;
        cmd.uid = 1;
        cmd.symbol = kSymbolId;
        cmd.action = OrderAction::ASK;
        cmd.price = 100;
        cmd.size = 1;
        book.process(cmd);
        engine.on_result(cmd, EventPoolView{pool});
        pool.release_chain(cmd.matcher_event);
    }
    OrderCommand cancel{};
    cancel.command = OrderCommandType::CANCEL_ORDER;
    cancel.order_id = INT64_MIN;
    cancel.uid = 1;
    cancel.symbol = kSymbolId;
    book.process(cancel);
    engine.on_result(cancel, EventPoolView{pool});
    pool.release_chain(cancel.matcher_event);
    const std::vector<ShownOrder> asks = engine.orders(kSymbolId, OrderAction::ASK);
    ASSERT_EQ(asks.size(), 2U);
    EXPECT_EQ(asks[0].order_id, 5);
    EXPECT_EQ(asks[1].order_id, 0);
}

TEST_F(MarketData, ASnapshotAndTheUpdatesAfterItAreTheBook) {
    for (std::int64_t id = 1; id <= 6; ++id) {
        static_cast<void>(run(gtc(id, id % 2 == 0 ? OrderAction::BID : OrderAction::ASK,
                                  id % 2 == 0 ? 90 : 110, id)));
    }
    const std::int64_t at = engine.sequence(kSymbolId);
    std::map<std::int64_t, std::int64_t> shown;
    for (const OrderAction side : {OrderAction::ASK, OrderAction::BID}) {
        for (const ShownOrder& order : engine.orders(kSymbolId, side)) {
            shown[order.order_id] = order.shown;
        }
    }
    std::vector<MarketDataMessage> after;
    for (const auto& m : run(gtc(7, OrderAction::BID, 110, 2))) {
        after.push_back(m);
    }
    OrderCommand cancel{};
    cancel.command = OrderCommandType::CANCEL_ORDER;
    cancel.order_id = 4;
    cancel.uid = 104;
    for (const auto& m : run(cancel)) {
        after.push_back(m);
    }
    ASSERT_EQ(after.front().seq, at + 1) << "the first update after the snapshot";
    for (const MarketDataMessage& m : after) {
        if (m.type == T::ORDER_ADDED || m.type == T::ORDER_CHANGED) {
            shown[m.order_id] = m.size;
        } else if (m.type == T::ORDER_DELETED) {
            shown.erase(m.order_id);
        }
    }
    std::map<std::int64_t, std::int64_t> now;
    for (const OrderAction side : {OrderAction::ASK, OrderAction::BID}) {
        for (const ShownOrder& order : engine.orders(kSymbolId, side)) {
            now[order.order_id] = order.shown;
        }
    }
    EXPECT_EQ(shown, now);
}

struct PipelineRun {
    StateHash hash = 0;
    std::map<std::int32_t, std::int64_t> sequences;
    std::size_t symbols_checked = 0;
};

PipelineRun run_pipeline(std::size_t commands) {
    oeme::bench::WorkloadConfig config;
    config.venue = true;
    config.symbol_count = 16;
    config.users = 500;

    PipelinedExchangeCore core{oeme::bench::core_config_for(config),
                               {.ring_buffer_size = 1024, .matching_shards = 2, .risk_shards = 2}};
    MarketDataEngine engine;
    std::map<std::int32_t, L2MarketData> books;
    core.set_results_handler([&](const OrderCommand& cmd, const EventPoolView& events) {
        engine.on_result(cmd, events);
        if (cmd.command == OrderCommandType::ORDER_BOOK_REQUEST && cmd.market_data != nullptr) {
            books[cmd.symbol] = *cmd.market_data;
        }
    });
    for (const auto& spec : oeme::bench::symbols_of(config)) {
        EXPECT_EQ(core.add_symbol(spec), CommandResultCode::SUCCESS);
        engine.add_symbol(spec);
    }
    core.start();
    std::int64_t last = -1;
    for (const OrderCommand& cmd : oeme::bench::accounts(config)) {
        last = core.submit_service(cmd);
    }
    oeme::bench::StreamSource source{config};
    for (const OrderCommand& cmd : source.take(5, commands, 1)) {
        last = core.submit_service(cmd);
    }
    OrderCommand sweep{};
    sweep.command = OrderCommandType::CANCEL_ACCOUNT_ORDERS;
    sweep.uid = config.first_uid;
    last = core.submit_service(sweep);
    for (const auto& spec : oeme::bench::symbols_of(config)) {
        OrderCommand ask{};
        ask.command = OrderCommandType::ORDER_BOOK_REQUEST;
        ask.symbol = spec.symbol_id;
        ask.size = 100'000;
        last = core.submit_service(ask);
    }
    EXPECT_TRUE(core.await(last));
    core.stop();

    PipelineRun out;
    for (const auto& [symbol, l2] : books) {
        L2MarketData mine;
        engine.fill_l2(symbol, -1, mine);
        EXPECT_EQ(mine.ask_count(), l2.ask_count()) << symbol;
        EXPECT_EQ(mine.bid_count(), l2.bid_count()) << symbol;
        for (std::int32_t i = 0; i < std::min(mine.ask_count(), l2.ask_count()); ++i) {
            EXPECT_EQ(mine.asks()[static_cast<std::size_t>(i)].price,
                      l2.asks()[static_cast<std::size_t>(i)].price);
            EXPECT_EQ(mine.asks()[static_cast<std::size_t>(i)].volume,
                      l2.asks()[static_cast<std::size_t>(i)].volume);
            EXPECT_EQ(mine.asks()[static_cast<std::size_t>(i)].orders,
                      l2.asks()[static_cast<std::size_t>(i)].orders);
        }
        for (std::int32_t i = 0; i < std::min(mine.bid_count(), l2.bid_count()); ++i) {
            EXPECT_EQ(mine.bids()[static_cast<std::size_t>(i)].price,
                      l2.bids()[static_cast<std::size_t>(i)].price);
            EXPECT_EQ(mine.bids()[static_cast<std::size_t>(i)].volume,
                      l2.bids()[static_cast<std::size_t>(i)].volume);
            EXPECT_EQ(mine.bids()[static_cast<std::size_t>(i)].orders,
                      l2.bids()[static_cast<std::size_t>(i)].orders);
        }
        out.sequences[symbol] = engine.sequence(symbol);
        ++out.symbols_checked;
    }
    out.hash = engine.state_hash();
    return out;
}

std::vector<std::byte> slurp_bytes(const std::filesystem::path& path) {
    std::ifstream in{path, std::ios::binary};
    const std::vector<char> chars{std::istreambuf_iterator<char>{in},
                                  std::istreambuf_iterator<char>{}};
    std::vector<std::byte> out(chars.size());
    std::memcpy(out.data(), chars.data(), chars.size());
    return out;
}

std::vector<MarketDataMessage> feed_to(const std::filesystem::path& path) {
    oeme::bench::WorkloadConfig config;
    config.venue = true;
    config.symbol_count = 8;
    config.users = 200;
    MatcherEventPool pool{1'024};
    std::map<std::int32_t, std::unique_ptr<OrderBookNaive>> books;
    std::vector<MarketDataMessage> said;
    MarketDataJournal journal{path, 500};
    MarketDataEngine engine{[&](const MarketDataMessage& m) {
        said.push_back(m);
        journal.append(m);
    }};
    for (const auto& spec : oeme::bench::symbols_of(config)) {
        books[spec.symbol_id] = std::make_unique<OrderBookNaive>(spec, pool);
        engine.add_symbol(spec);
    }
    oeme::bench::StreamSource source{config};
    for (OrderCommand cmd : source.take(9, 20'000, 1)) {
        if (cmd.command == OrderCommandType::PLACE_ORDER) {
            cmd.result_code = CommandResultCode::VALID_FOR_MATCHING_ENGINE;
        }
        books.at(cmd.symbol)->process(cmd);
        engine.on_result(cmd, EventPoolView{pool});
        pool.release_chain(cmd.matcher_event);
    }
    EXPECT_TRUE(journal.flush(/*durable=*/true));
    return said;
}

bool same(const MarketDataMessage& a, const MarketDataMessage& b) {
    return a.seq == b.seq && a.order_id == b.order_id && a.price == b.price && a.size == b.size
           && a.orders == b.orders && a.trade_id == b.trade_id
           && a.taker_order_id == b.taker_order_id && a.ask_price == b.ask_price
           && a.ask_size == b.ask_size && a.symbol == b.symbol && a.type == b.type
           && a.side == b.side;
}

TEST(MarketDataJournalTest, WhatWasSaidIsWhatReadsBackAndTwoRunsWriteTheSameBytes) {
    const auto folder =
        std::filesystem::temp_directory_path() / ("oeme_mdj_" + std::to_string(::getpid()));
    std::filesystem::create_directories(folder);
    const std::vector<MarketDataMessage> said = feed_to(folder / "one.mdj");
    ASSERT_GT(said.size(), 20'000U);

    const std::vector<std::byte> bytes = slurp_bytes(folder / "one.mdj");
    bool torn = true;
    const std::vector<MarketDataMessage> read = MarketDataJournal::read(bytes, torn);
    EXPECT_FALSE(torn);
    ASSERT_EQ(read.size(), said.size());
    for (std::size_t i = 0; i < said.size(); ++i) {
        ASSERT_TRUE(same(read[i], said[i])) << "message " << i;
    }

    static_cast<void>(feed_to(folder / "two.mdj"));
    EXPECT_EQ(slurp_bytes(folder / "two.mdj"), bytes);

    const std::vector<std::byte> cut(bytes.begin(), bytes.end() - 40);
    const std::vector<MarketDataMessage> before = MarketDataJournal::read(cut, torn);
    EXPECT_TRUE(torn);
    EXPECT_LT(before.size(), said.size());
    EXPECT_EQ(before.size() % 500, 0U) << "whole blocks of 500";
    std::filesystem::remove_all(folder);
}

TEST(MarketDataJournalTest, AFailedWriteEndsTheJournalAndSaysSo) {
    MarketDataMessage m{};
    m.type = MarketDataType::ORDER_ADDED;
    m.side = OrderAction::BID;
    {
        MarketDataJournal full{"/dev/full", 2};
        ASSERT_FALSE(full.failed());
        full.append(m);
        full.append(m);
        EXPECT_TRUE(full.failed());
        full.append(m);
        EXPECT_EQ(full.waiting(), 0U);
        EXPECT_FALSE(full.flush());
        EXPECT_FALSE(full.flush(/*durable=*/true));
    }
    MarketDataJournal nowhere{"/nonexistent-folder/feed.mdj", 2};
    EXPECT_TRUE(nowhere.failed());
    for (int i = 0; i < 100; ++i) {
        nowhere.append(m);
    }
    EXPECT_EQ(nowhere.waiting(), 0U) << "kept waiting for a file that is not there";
    EXPECT_FALSE(nowhere.flush());
}

TEST(MarketDataPipeline, TheEnginesBooksAreTheCoresAcrossShards) {
    const PipelineRun run = run_pipeline(60'000);
    EXPECT_EQ(run.symbols_checked, 16U);
}

TEST(MarketDataPipeline, TheSameResultsGiveTheSameFeed) {
    const PipelineRun first = run_pipeline(30'000);
    const PipelineRun second = run_pipeline(30'000);
    EXPECT_EQ(first.hash, second.hash);
    EXPECT_EQ(first.sequences, second.sequences);
}

TEST(MarketDataMark, AStopTheMarkReleasesIsToldAsAnOrder) {
    MatcherEventPool pool{256};
    const CoreSymbolSpecification spec = testing::futures_symbol();
    OrderBookNaive book{spec, pool};
    std::vector<MarketDataMessage> said;
    MarketDataEngine engine{[&said](const MarketDataMessage& m) { said.push_back(m); }};
    engine.add_symbol(spec);
    std::int64_t clock = 0;
    const auto send = [&](OrderCommand cmd) {
        cmd.symbol = kSymbolId;
        cmd.timestamp = ++clock;
        book.process(cmd);
        said.clear();
        engine.on_result(cmd, EventPoolView{pool});
        pool.release_chain(cmd.matcher_event);
        return cmd.result_code;
    };
    const auto mark = [&](std::int64_t price) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::SET_MARK_PRICE;
        cmd.result_code = CommandResultCode::SUCCESS;
        cmd.price = price;
        return send(cmd);
    };
    using C = CommandResultCode;

    OrderCommand bid{};
    bid.command = OrderCommandType::PLACE_ORDER;
    bid.result_code = C::VALID_FOR_MATCHING_ENGINE;
    bid.order_type = OrderType::GTC;
    bid.order_id = 1;
    bid.uid = 101;
    bid.action = OrderAction::BID;
    bid.price = 990;
    bid.reserve_bid_price = 990;
    bid.size = 1;
    ASSERT_EQ(send(bid), C::SUCCESS);
    OrderCommand stop{};
    stop.command = OrderCommandType::PLACE_ORDER;
    stop.result_code = C::VALID_FOR_MATCHING_ENGINE;
    stop.order_type = OrderType::STOP_LIMIT;
    stop.order_flags = order_flags::kMarkTrigger;
    stop.order_id = 2;
    stop.uid = 102;
    stop.action = OrderAction::ASK;
    stop.price = 980;
    stop.stop_price = 995;
    stop.size = 3;
    ASSERT_EQ(send(stop), C::SUCCESS);
    EXPECT_TRUE(engine.orders(kSymbolId, OrderAction::ASK).empty()) << "a stop is not shown";

    ASSERT_EQ(mark(996), C::SUCCESS);
    EXPECT_TRUE(said.empty()) << "a mark short of the trigger releases nothing";

    ASSERT_EQ(mark(995), C::SUCCESS);
    bool traded = false;
    bool added = false;
    bool bid_gone = false;
    for (const MarketDataMessage& m : said) {
        EXPECT_EQ(m.symbol, kSymbolId);
        if (m.type == T::TRADE) {
            traded = traded || (m.price == 990 && m.size == 1);
        } else if (m.type == T::ORDER_ADDED) {
            EXPECT_EQ(m.order_id, 2);
            EXPECT_EQ(m.side, OrderAction::ASK);
            EXPECT_EQ(m.price, 980);
            EXPECT_EQ(m.size, 2);
            added = true;
        } else if (m.type == T::ORDER_DELETED && m.order_id == 1) {
            bid_gone = true;
        }
    }
    EXPECT_TRUE(traded) << "one lot sold into the bid at 990";
    EXPECT_TRUE(added) << "the rest of the stop is told as an order";
    EXPECT_TRUE(bid_gone);
    const std::vector<ShownOrder> asks = engine.orders(kSymbolId, OrderAction::ASK);
    ASSERT_EQ(asks.size(), 1U);
    EXPECT_EQ(asks[0].order_id, 2);
    EXPECT_EQ(asks[0].price, 980);
    EXPECT_EQ(asks[0].shown, 2);
    EXPECT_TRUE(engine.orders(kSymbolId, OrderAction::BID).empty());
    const std::vector<Order> resting = book.ask_orders();
    ASSERT_EQ(resting.size(), 1U);
    EXPECT_EQ(resting[0].order_id, 2);
    EXPECT_EQ(resting[0].size - resting[0].filled, 2);
}

} // namespace
} // namespace oeme::core
