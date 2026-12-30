// SPDX-License-Identifier: Apache-2.0

#include "oeme/client/client.hpp"
#include "oeme/gateway/feed.hpp"

#include "oeme/core/book/order_book.hpp"
#include "oeme/core/model/matcher_event_pool.hpp"
#include "oeme/core/model/symbol_specification.hpp"

#include "oeme/wire/feed.hpp"
#include "oeme/wire/order_entry.hpp"

#include <gtest/gtest.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <thread>
#include <vector>

namespace oeme::gateway {
namespace {

using namespace std::chrono_literals;
using core::OrderAction;
using core::OrderCommand;
using core::OrderCommandType;

constexpr std::int32_t kSymbol = 250;
constexpr std::chrono::seconds kWait{30};
constexpr std::int64_t kSession = std::int64_t{3} << 40;

core::CoreSymbolSpecification spec() {
    return core::CoreSymbolSpecification{.base_scale_k = 1,
                                         .quote_scale_k = 1,
                                         .symbol_id = kSymbol,
                                         .base_currency = 11,
                                         .quote_currency = 15};
}

class FeedService : public ::testing::Test {
protected:
    core::MatcherEventPool pool{65'536};
    core::OrderBook book{spec(), pool};
    std::unique_ptr<Feed> feed;
    std::int64_t clock = 0;

    void TearDown() override {
        if (feed != nullptr) {
            feed->stop();
        }
    }

    void begin(FeedConfig config) {
        config.address = "127.0.0.1";
        config.max_depth = 20;
        feed = std::make_unique<Feed>(std::move(config));
        feed->follow({&book});
        std::string error;
        ASSERT_TRUE(feed->start(error)) << error;
    }

    std::unique_ptr<client::Connection> raw() const {
        std::string error;
        auto connection = client::Connection::open("127.0.0.1", feed->port(), error);
        EXPECT_NE(connection, nullptr) << error;
        return connection;
    }

    std::unique_ptr<client::Subscriber> subscriber() const {
        auto connection = raw();
        return connection == nullptr ? nullptr
                                     : std::make_unique<client::Subscriber>(std::move(connection));
    }

    template <class Done>
    static bool until(client::Subscriber& s, Done done) {
        const auto deadline = std::chrono::steady_clock::now() + kWait;
        while (std::chrono::steady_clock::now() < deadline) {
            if (done()) {
                return true;
            }
            s.poll(20ms);
        }
        return done();
    }

    static bool whole(client::Subscriber& s) {
        return until(s, [&s] {
            const client::Book* b = s.book(kSymbol);
            return b != nullptr && b->whole;
        });
    }

    template <class Done>
    bool counted(Done done) const {
        const auto deadline = std::chrono::steady_clock::now() + kWait;
        while (std::chrono::steady_clock::now() < deadline) {
            if (done(feed->counters())) {
                return true;
            }
            std::this_thread::sleep_for(5ms);
        }
        return done(feed->counters());
    }

    void run(OrderCommand cmd) {
        cmd.symbol = kSymbol;
        cmd.timestamp = ++clock;
        cmd.result_code = core::CommandResultCode::VALID_FOR_MATCHING_ENGINE;
        cmd.result_code = book.process(cmd);
        feed->on_result(cmd, core::EventPoolView{pool});
        if (cmd.matcher_event != core::kNoEvent) {
            pool.release_chain(cmd.matcher_event);
        }
    }

    void place(std::int64_t id,
               OrderAction side,
               std::int64_t price,
               std::int64_t size,
               std::int64_t uid = 1) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.order_id = kSession | id;
        cmd.uid = uid;
        cmd.action = side;
        cmd.order_type = core::OrderType::GTC;
        cmd.price = price;
        cmd.reserve_bid_price = price;
        cmd.size = size;
        run(cmd);
    }

    void cancel(std::int64_t id, std::int64_t uid = 1) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::CANCEL_ORDER;
        cmd.order_id = kSession | id;
        cmd.uid = uid;
        run(cmd);
    }

    void move(std::int64_t id, std::int64_t price, std::int64_t uid = 1) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::MOVE_ORDER;
        cmd.order_id = kSession | id;
        cmd.uid = uid;
        cmd.price = price;
        run(cmd);
    }

    template <class Stop>
    static std::vector<std::vector<std::byte>> frames_until(client::Connection& c, Stop stop) {
        std::vector<std::vector<std::byte>> out;
        while (true) {
            const auto frame = c.next(kWait);
            if (!frame) {
                ADD_FAILURE() << "the frame waited for did not come";
                return out;
            }
            if (wire::header_of(frame->data()).type
                == static_cast<std::uint16_t>(wire::Type::HEARTBEAT)) {
                continue;
            }
            out.emplace_back(frame->begin(), frame->end());
            if (stop(*frame)) {
                return out;
            }
        }
    }
};

TEST(FeedWire, TheFramesHaveTheirSizesAndTheFeedsResultsTheirNames) {
    EXPECT_EQ(wire::kFeedVersion, 1);
    EXPECT_EQ(wire::kOldestFeedVersion, 1);
    EXPECT_EQ(sizeof(wire::Subscribe), 16U);
    EXPECT_EQ(wire::kFrameLength<wire::Retransmit>, 32U);
    EXPECT_EQ(wire::kFrameLength<wire::RetransmitDone>, 32U);
    EXPECT_EQ(wire::kFrameLength<wire::Statistics>, 96U);
    EXPECT_EQ(static_cast<int>(wire::ItemKind::ORDER_ADDED), 0);
    EXPECT_EQ(static_cast<int>(wire::ItemKind::ORDER_DELETED), 2);
    const std::set<std::uint16_t> flags{wire::kSentAgain, wire::kMore, wire::kRetransmitted,
                                        wire::kOrderSnapshot, wire::kConflated};
    EXPECT_EQ(flags.size(), 5U);
    EXPECT_EQ(wire::result_name(-7101), "FEED_FULL");
    EXPECT_EQ(wire::result_name(-7102), "FEED_BUFFER_BUDGET");
    EXPECT_EQ(wire::result_name(-7103), "FEED_TOO_OLD");
}

TEST_F(FeedService, AConnectionPastTheMostIsToldFullAndClosed) {
    begin(FeedConfig{.max_subscribers = 2});
    auto one = subscriber();
    auto two = subscriber();
    ASSERT_TRUE(one->subscribe(kSymbol, 5));
    ASSERT_TRUE(two->subscribe(kSymbol, 5));
    ASSERT_TRUE(whole(*one));
    ASSERT_TRUE(whole(*two));

    auto third = raw();
    const auto frame = third->next(kWait);
    ASSERT_TRUE(frame.has_value());
    const auto refused = wire::as<wire::SubscribeRejected>(*frame);
    ASSERT_TRUE(refused.has_value());
    EXPECT_EQ(refused->symbol, 0);
    EXPECT_EQ(refused->result, static_cast<std::int32_t>(wire::FeedResult::FULL));
    EXPECT_FALSE(third->next(2s).has_value());
    EXPECT_TRUE(third->closed());
    EXPECT_EQ(feed->counters().refused_full, 1U);
    EXPECT_NE(feed->metrics_text().find("oeme_feed_connections_refused_full_total 1\n"),
              std::string::npos);

    two.reset();
    ASSERT_TRUE(counted([](const FeedCounters& c) { return c.subscribers == 1; }));
    auto again = subscriber();
    ASSERT_TRUE(again->subscribe(kSymbol, 5));
    EXPECT_TRUE(whole(*again));
    EXPECT_EQ(feed->counters().refused_full, 1U);
}

TEST_F(FeedService, WhileTheBudgetIsSpentNewConnectionsAndSubscriptionsAreRefused) {
    constexpr std::size_t kBudget = 256 << 10;
    begin(FeedConfig{.send_buffer_kb = std::size_t{1} << 20, .buffer_budget_bytes = kBudget});
    auto reader = subscriber();
    ASSERT_TRUE(reader->subscribe(kSymbol, 20));
    ASSERT_TRUE(whole(*reader));
    auto stuck = raw();
    ASSERT_TRUE(stuck->send(wire::Subscribe{.depth = 20, .symbol = kSymbol}));
    ASSERT_TRUE(counted([](const FeedCounters& c) { return c.snapshots == 2; }));
    std::int64_t id = 0;
    while (feed->counters().buffered_bytes < kBudget && id < 2'000'000) {
        for (int i = 0; i < 1'000; ++i) {
            ++id;
            place(id, OrderAction::ASK, 1'000 + id % 20, 1);
            cancel(id);
        }
        reader->poll(0ms);
    }
    ASSERT_TRUE(counted([](const FeedCounters& c) { return c.buffered_bytes >= kBudget; }))
        << "the unsent bytes never reached the budget";

    auto late = raw();
    const auto frame = late->next(kWait);
    ASSERT_TRUE(frame.has_value());
    const auto refused = wire::as<wire::SubscribeRejected>(*frame);
    ASSERT_TRUE(refused.has_value());
    EXPECT_EQ(refused->result, static_cast<std::int32_t>(wire::FeedResult::BUFFER_BUDGET));
    EXPECT_FALSE(late->next(2s).has_value());
    EXPECT_TRUE(late->closed());

    const std::uint64_t before = reader->rejected();
    ASSERT_TRUE(reader->subscribe(kSymbol, 5));
    EXPECT_TRUE(until(*reader, [&] { return reader->rejected() > before; }));
    EXPECT_GE(feed->counters().refused_budget, 2U);
    EXPECT_NE(feed->metrics_text().find("oeme_feed_buffered_bytes "), std::string::npos);
}

TEST_F(FeedService, WithNoRingARetransmissionIsNotServed) {
    begin(FeedConfig{});
    auto sub = subscriber();
    ASSERT_TRUE(sub->subscribe(kSymbol, 5));
    ASSERT_TRUE(whole(*sub));
    place(1, OrderAction::ASK, 101, 1);
    ASSERT_TRUE(sub->retransmit(kSymbol, 1));
    ASSERT_TRUE(until(*sub, [&] { return sub->retransmit_done(kSymbol).has_value(); }));
    EXPECT_EQ(sub->retransmit_done(kSymbol)->result,
              static_cast<std::int32_t>(wire::GatewayResult::NOT_SERVING));
    EXPECT_TRUE(sub->retransmitted(kSymbol).empty());
}

TEST_F(FeedService, TheBatchesHeldAreSentAgainAndOlderOnesAreTooOld) {
    begin(FeedConfig{.retransmit_batches = 4});
    auto sub = subscriber();
    ASSERT_TRUE(sub->subscribe(kSymbol, 10));
    ASSERT_TRUE(whole(*sub));
    for (std::int64_t id = 1; id <= 6; ++id) {
        place(id, OrderAction::ASK, 100 + id, id);
    }
    ASSERT_TRUE(until(*sub, [&] { return sub->book(kSymbol)->asks.size() == 6; }));
    const std::int64_t last = sub->book(kSymbol)->seq;
    const auto done = [&] { return sub->retransmit_done(kSymbol).has_value(); };

    ASSERT_TRUE(sub->retransmit(kSymbol, 1));
    ASSERT_TRUE(until(*sub, done));
    const wire::RetransmitDone too_old = *sub->retransmit_done(kSymbol);
    EXPECT_EQ(too_old.result, static_cast<std::int32_t>(wire::FeedResult::TOO_OLD));
    EXPECT_GT(too_old.first, 1);
    EXPECT_TRUE(sub->retransmitted(kSymbol).empty());

    ASSERT_TRUE(sub->retransmit(kSymbol, too_old.first));
    ASSERT_TRUE(until(*sub, done));
    const wire::RetransmitDone all = *sub->retransmit_done(kSymbol);
    EXPECT_EQ(all.result, 0);
    EXPECT_EQ(all.first, too_old.first);
    EXPECT_EQ(all.last, last);
    const std::vector<wire::Batch> heads = sub->retransmitted(kSymbol);
    ASSERT_EQ(heads.size(), 4U);
    EXPECT_EQ(heads.front().first_seq, too_old.first);
    for (std::size_t i = 1; i < heads.size(); ++i) {
        EXPECT_EQ(heads[i].first_seq, heads[i - 1].last_seq + 1) << i;
        EXPECT_GT(heads[i].time, heads[i - 1].time) << "a batch keeps its command's time";
    }
    EXPECT_EQ(heads.back().last_seq, last);
    EXPECT_EQ(sub->book(kSymbol)->seq, last) << "a batch sent again does not touch the book";

    ASSERT_TRUE(sub->retransmit(kSymbol, heads[0].first_seq + 1, heads[1].first_seq));
    ASSERT_TRUE(until(*sub, done));
    EXPECT_EQ(sub->retransmit_done(kSymbol)->first, heads[0].first_seq);
    EXPECT_EQ(sub->retransmit_done(kSymbol)->last, heads[1].last_seq);
    EXPECT_EQ(sub->retransmitted(kSymbol).size(), 2U);

    ASSERT_TRUE(sub->retransmit(kSymbol, last + 1));
    ASSERT_TRUE(until(*sub, done));
    EXPECT_EQ(sub->retransmit_done(kSymbol)->result, 0);
    EXPECT_TRUE(sub->retransmitted(kSymbol).empty());

    ASSERT_TRUE(sub->retransmit(999, 1));
    ASSERT_TRUE(until(*sub, [&] { return sub->retransmit_done(999).has_value(); }));
    EXPECT_EQ(sub->retransmit_done(999)->result,
              static_cast<std::int32_t>(core::CommandResultCode::INVALID_SYMBOL));
    EXPECT_EQ(sub->gaps(), 0U);
    EXPECT_GE(feed->counters().retransmits, 5U);
}

TEST_F(FeedService, ARetransmissionCountsAgainstTheSubscriptionsOfATick) {
    begin(FeedConfig{.retransmit_batches = 4});
    place(1, OrderAction::ASK, 101, 1);
    auto c = raw();
    constexpr int kAsked = 300;
    constexpr std::size_t kLength = wire::kFrameLength<wire::Retransmit>;
    std::vector<std::byte> asks(kLength * static_cast<std::size_t>(kAsked));
    for (std::size_t at = 0; at < asks.size(); at += kLength) {
        wire::put(asks.data() + at, wire::Retransmit{.symbol = kSymbol, .from = 1'000});
    }
    ASSERT_TRUE(c->send(std::span<const std::byte>{asks}));
    int answered = 0;
    int throttled = 0;
    while (answered < kAsked) {
        const auto frame = c->next(kWait);
        ASSERT_TRUE(frame.has_value()) << answered << " answered";
        if (const auto done = wire::as<wire::RetransmitDone>(*frame)) {
            ++answered;
            if (done->result == static_cast<std::int32_t>(wire::GatewayResult::THROTTLED)) {
                ++throttled;
            }
        }
    }
    EXPECT_GT(throttled, 0);
    EXPECT_LT(throttled, kAsked);
}

TEST_F(FeedService, StatisticsComeWithTheSnapshotAndOnTheTimerAsTradesPrint) {
    begin(FeedConfig{.stats_ms = 50});
    auto sub = subscriber();
    auto plain = subscriber();
    ASSERT_TRUE(sub->subscribe(kSymbol, 5, true, false, false, false, true));
    ASSERT_TRUE(plain->subscribe(kSymbol, 5));
    ASSERT_TRUE(until(*sub, [&] { return sub->statistics(kSymbol).has_value(); }));
    EXPECT_EQ(sub->statistics(kSymbol)->trades, 0);
    EXPECT_EQ(sub->statistics(kSymbol)->open, 0);

    place(1, OrderAction::ASK, 101, 4, 1);
    place(2, OrderAction::ASK, 103, 2, 1);
    place(3, OrderAction::BID, 103, 5, 2);
    place(4, OrderAction::BID, 100, 1, 2);
    place(5, OrderAction::ASK, 100, 1, 1);
    ASSERT_TRUE(until(*sub, [&] { return sub->statistics(kSymbol)->trades == 3; }));
    const wire::Statistics st = *sub->statistics(kSymbol);
    EXPECT_EQ(st.symbol, kSymbol);
    EXPECT_EQ(st.open, 101);
    EXPECT_EQ(st.high, 103);
    EXPECT_EQ(st.low, 100);
    EXPECT_EQ(st.last, 100);
    EXPECT_EQ(st.volume, 6);
    EXPECT_EQ(st.turnover, 4 * 101 + 103 + 100);
    EXPECT_EQ(st.open_interest, 0);
    EXPECT_EQ(st.seq, sub->book(kSymbol)->seq);
    EXPECT_EQ(st.time, clock);

    ASSERT_TRUE(until(*plain, [&] { return plain->book(kSymbol)->trades == 3; }));
    EXPECT_FALSE(plain->statistics(kSymbol).has_value()) << "it did not ask for them";
    EXPECT_GE(feed->counters().statistics, 2U);
}

TEST_F(FeedService, TurnoverPastTheLargestNumberIsHeldThere) {
    begin(FeedConfig{.stats_ms = 50});
    auto sub = subscriber();
    ASSERT_TRUE(sub->subscribe(kSymbol, 5, true, false, false, false, true));
    ASSERT_TRUE(whole(*sub));
    constexpr std::int64_t kPrice = 3'000'000'000;
    constexpr std::int64_t kSize = 4'000'000'000; // price x size is past 9.2e18
    place(1, OrderAction::ASK, kPrice, kSize, 1);
    place(2, OrderAction::BID, kPrice, kSize, 2);
    place(3, OrderAction::ASK, kPrice, 1, 1);
    place(4, OrderAction::BID, kPrice, 1, 2);
    ASSERT_TRUE(until(*sub, [&] {
        return sub->statistics(kSymbol).has_value() && sub->statistics(kSymbol)->trades == 2;
    }));
    EXPECT_EQ(sub->statistics(kSymbol)->turnover, std::numeric_limits<std::int64_t>::max());
    EXPECT_EQ(sub->statistics(kSymbol)->volume, kSize + 1);
}

TEST_F(FeedService, OrdersComeInPriorityUnderFeedIdsAndFollowEveryChange) {
    begin(FeedConfig{});
    place(1, OrderAction::ASK, 101, 4, 1);
    place(2, OrderAction::ASK, 101, 3, 1);
    place(3, OrderAction::ASK, 102, 2, 1);
    place(4, OrderAction::BID, 99, 5, 2);
    auto sub = subscriber();
    ASSERT_TRUE(sub->subscribe(kSymbol, 5, true, false, true));
    ASSERT_TRUE(until(*sub, [&] {
        const client::Book* b = sub->book(kSymbol);
        return b != nullptr && b->whole && b->orders.size() == 4;
    }));
    const auto& orders = sub->book(kSymbol)->orders;
    ASSERT_TRUE(orders.contains(1) && orders.contains(2) && orders.contains(3)
                && orders.contains(4));
    EXPECT_EQ(orders.at(1).side, wire::kBid);
    EXPECT_EQ(orders.at(1).price, 99);
    EXPECT_EQ(orders.at(2).price, 101);
    EXPECT_EQ(orders.at(2).size, 4);
    EXPECT_EQ(orders.at(3).price, 101);
    EXPECT_EQ(orders.at(3).size, 3);
    EXPECT_EQ(orders.at(4).price, 102);
    for (const auto& [id, item] : orders) {
        EXPECT_EQ(item.kind, wire::ItemKind::ORDER_ADDED);
        EXPECT_LT(id, kSession) << "an order id, which names its session, went out";
    }

    place(5, OrderAction::BID, 101, 1, 2);
    ASSERT_TRUE(until(*sub, [&] { return sub->book(kSymbol)->orders.at(2).size == 3; }));
    EXPECT_EQ(sub->book(kSymbol)->orders.at(2).kind, wire::ItemKind::ORDER_CHANGED);
    EXPECT_EQ(sub->book(kSymbol)->orders.size(), 4U) << "a taker filled whole never rests";
    cancel(3);
    ASSERT_TRUE(until(*sub, [&] { return !sub->book(kSymbol)->orders.contains(4); }));
    place(6, OrderAction::ASK, 105, 1, 1);
    move(2, 104);
    ASSERT_TRUE(until(*sub, [&] { return !sub->book(kSymbol)->orders.contains(3); }));
    std::int64_t moved = 0;
    std::int64_t added = 0;
    for (const auto& [id, item] : sub->book(kSymbol)->orders) {
        if (item.price == 104) {
            moved = id;
        } else if (item.price == 105) {
            added = id;
        }
    }
    EXPECT_EQ(added, 5);
    EXPECT_EQ(moved, 6) << "a moved order comes back under a new feed id";
    EXPECT_EQ(sub->book(kSymbol)->orders.size(), 4U);
    EXPECT_EQ(sub->gaps(), 0U);

    ASSERT_TRUE(sub->unsubscribe(kSymbol));
    ASSERT_TRUE(counted([](const FeedCounters& c) { return c.subscriptions == 0; }));
    ASSERT_TRUE(sub->subscribe(kSymbol, 5, true, false, true));
    ASSERT_TRUE(until(*sub, [&] {
        const client::Book* b = sub->book(kSymbol);
        return b != nullptr && b->whole && b->orders.size() == 4;
    }));
    for (const auto& [id, item] : sub->book(kSymbol)->orders) {
        EXPECT_GT(id, 6) << "price " << item.price;
    }
}

TEST_F(FeedService, ASubscriptionWithoutOrdersSeesNoOrderItems) {
    begin(FeedConfig{});
    auto sub = subscriber();
    auto l3 = subscriber();
    ASSERT_TRUE(sub->subscribe(kSymbol, 5));
    ASSERT_TRUE(l3->subscribe(kSymbol, 5, true, false, true));
    ASSERT_TRUE(whole(*sub));
    ASSERT_TRUE(whole(*l3));
    place(1, OrderAction::ASK, 101, 4);
    ASSERT_TRUE(until(*l3, [&] { return l3->book(kSymbol)->orders.size() == 1; }));
    ASSERT_TRUE(until(*sub, [&] { return sub->book(kSymbol)->asks.contains(101); }));
    EXPECT_TRUE(sub->book(kSymbol)->orders.empty());
}

TEST_F(FeedService, OrdersAndConflationTogetherAreRefused) {
    begin(FeedConfig{});
    auto sub = subscriber();
    ASSERT_TRUE(sub->subscribe(kSymbol, 5, true, false, true, true));
    EXPECT_TRUE(until(*sub, [&] { return sub->rejected() == 1; }));
}

TEST_F(FeedService, AConflatingSubscriptionBehindGetsItsBookSummedUpAndEveryTrade) {
    begin(FeedConfig{.conflate_bytes = 1});
    auto plain = subscriber();
    auto summed = subscriber();
    ASSERT_TRUE(plain->subscribe(kSymbol, 10, true, true));
    ASSERT_TRUE(summed->subscribe(kSymbol, 10, true, true, false, true));
    ASSERT_TRUE(whole(*plain));
    ASSERT_TRUE(whole(*summed));
    constexpr std::int64_t kRounds = 2'000;
    for (std::int64_t i = 0; i < kRounds; ++i) {
        const std::int64_t id = 4 * i;
        place(id + 1, OrderAction::ASK, 100 + i % 7, 3, 1);
        place(id + 2, OrderAction::BID, 100 + i % 7, 1, 2);
        place(id + 3, OrderAction::BID, 90 + i % 5, 1, 2);
        cancel(id + 3, 2);
    }
    const auto same = [&] {
        const client::Book* a = plain->book(kSymbol);
        const client::Book* b = summed->book(kSymbol);
        return a->trades == kRounds && b->trades == kRounds && a->seq == b->seq;
    };
    const auto deadline = std::chrono::steady_clock::now() + kWait;
    while (!same() && std::chrono::steady_clock::now() < deadline) {
        plain->poll(10ms);
        summed->poll(10ms);
    }
    ASSERT_TRUE(same()) << plain->book(kSymbol)->trades << " and " << summed->book(kSymbol)->trades
                        << " trades";
    const client::Book& a = *plain->book(kSymbol);
    const client::Book& b = *summed->book(kSymbol);
    EXPECT_EQ(a.bids.size(), b.bids.size());
    EXPECT_EQ(a.asks.size(), b.asks.size());
    for (const auto& [price, level] : a.asks) {
        ASSERT_TRUE(b.asks.contains(price)) << price;
        EXPECT_EQ(b.asks.at(price).size, level.size) << price;
        EXPECT_EQ(b.asks.at(price).orders, level.orders) << price;
    }
    EXPECT_EQ(a.last_trade_price, b.last_trade_price);
    EXPECT_GT(summed->conflated(), 0U) << "never held";
    EXPECT_EQ(plain->conflated(), 0U);
    EXPECT_EQ(summed->gaps(), 0U) << "the numbers run on";
    EXPECT_EQ(plain->gaps(), 0U);
    EXPECT_GT(feed->counters().conflated, 0U);
}

TEST_F(FeedService, AConflatingSubscriberThatNeverReadsIsStillDropped) {
    begin(FeedConfig{.send_buffer_kb = 64, .conflate_bytes = 1});
    auto stuck = raw();
    ASSERT_TRUE(stuck->send(wire::Subscribe{.depth = 5, .symbol = kSymbol, .conflate = 1}));
    ASSERT_TRUE(counted([](const FeedCounters& c) { return c.snapshots == 1; }));
    std::int64_t id = 0;
    while (feed->counters().dropped_slow == 0 && id < 4'000'000) {
        for (int i = 0; i < 1'000; ++i) {
            id += 2;
            place(id, OrderAction::ASK, 100, 1, 1);
            place(id + 1, OrderAction::BID, 100, 1, 2);
        }
    }
    EXPECT_TRUE(counted([](const FeedCounters& c) { return c.dropped_slow == 1; }))
        << "its held trades grew without a bound";
}

TEST_F(FeedService, ASubscribeOfAVersionNotServedIsRefused) {
    begin(FeedConfig{});
    for (const std::uint16_t version :
         {std::uint16_t{0}, static_cast<std::uint16_t>(wire::kOldestFeedVersion - 1),
          static_cast<std::uint16_t>(wire::kFeedVersion + 1)}) {
        SCOPED_TRACE(version);
        auto c = raw();
        ASSERT_TRUE(c->send(wire::Subscribe{.version = version, .depth = 5, .symbol = kSymbol}));
        const auto frame = c->next(kWait);
        ASSERT_TRUE(frame.has_value());
        const auto refused = wire::as<wire::SubscribeRejected>(*frame);
        ASSERT_TRUE(refused.has_value()) << "type " << wire::header_of(frame->data()).type;
        EXPECT_EQ(refused->symbol, kSymbol);
        EXPECT_EQ(refused->result, static_cast<std::int32_t>(wire::GatewayResult::VERSION));
    }
}

TEST_F(FeedService, ZeroMeansNoLimitOnSubscribersAndBudget) {
    constexpr std::uint64_t kSpent = 256 << 10;
    begin(FeedConfig{.send_buffer_kb = std::size_t{1} << 20,
                     .connections_per_address = 1'000,
                     .max_subscribers = 0,
                     .buffer_budget_bytes = 0});
    auto reader = subscriber();
    ASSERT_TRUE(reader->subscribe(kSymbol, 20));
    ASSERT_TRUE(whole(*reader));
    auto stuck = raw();
    ASSERT_TRUE(stuck->send(wire::Subscribe{.depth = 20, .symbol = kSymbol}));
    ASSERT_TRUE(counted([](const FeedCounters& c) { return c.snapshots == 2; }));
    std::int64_t id = 0;
    while (feed->counters().buffered_bytes < kSpent && id < 2'000'000) {
        for (int i = 0; i < 1'000; ++i) {
            ++id;
            place(id, OrderAction::ASK, 1'000 + id % 20, 1);
            cancel(id);
        }
        reader->poll(0ms);
    }
    ASSERT_TRUE(counted([](const FeedCounters& c) { return c.buffered_bytes >= kSpent; }));

    constexpr std::size_t kMany = 80;
    std::vector<std::unique_ptr<client::Subscriber>> many;
    for (std::size_t i = 0; i < kMany; ++i) {
        many.push_back(subscriber());
        ASSERT_NE(many.back(), nullptr) << i;
        ASSERT_TRUE(many.back()->subscribe(kSymbol, 5)) << i;
    }
    for (std::size_t i = 0; i < kMany; ++i) {
        EXPECT_TRUE(whole(*many[i])) << i;
        EXPECT_EQ(many[i]->rejected(), 0U) << i;
    }
    EXPECT_EQ(feed->counters().refused_full, 0U);
    EXPECT_EQ(feed->counters().refused_budget, 0U);
    EXPECT_GE(feed->counters().subscribers, kMany + 2);
}

bool holds(const std::vector<wire::Item>& items,
           wire::ItemKind kind,
           std::int64_t price = -1,
           int side = -1) {
    for (const wire::Item& item : items) {
        if (item.kind == kind && (price < 0 || item.price == price)
            && (side < 0 || item.side == side)) {
            return true;
        }
    }
    return false;
}

std::vector<wire::Item> items_of(const std::vector<std::vector<std::byte>>& frames,
                                 std::uint16_t flag,
                                 std::size_t* batches = nullptr) {
    std::vector<wire::Item> out;
    for (const auto& frame : frames) {
        const auto batch = wire::as_batch(frame);
        if (!batch.has_value()) {
            continue;
        }
        const std::uint16_t flags = wire::header_of(frame.data()).flags;
        const bool chosen = flag == 0 ? (flags & (wire::kRetransmitted | wire::kConflated)) == 0
                                      : (flags & flag) != 0;
        if (!chosen) {
            continue;
        }
        if (batches != nullptr) {
            ++*batches;
        }
        for (std::size_t i = 0; i < batch->head.count; ++i) {
            out.push_back(batch->item(i));
        }
    }
    return out;
}

TEST_F(FeedService, ABatchSentAgainCarriesLevelsToTheFeedsDepthAndOnlyWhatWasAskedFor) {
    begin(FeedConfig{.retransmit_batches = 16});
    auto shallow = raw();
    ASSERT_TRUE(shallow->send(wire::Subscribe{.depth = 1, .symbol = kSymbol, .trades = 0}));
    const auto opening = frames_until(
        *shallow, [](std::span<const std::byte> f) { return wire::as_snapshot(f).has_value(); });
    ASSERT_FALSE(opening.empty());
    const auto snapshot = wire::as_snapshot(opening.back());
    ASSERT_TRUE(snapshot.has_value());
    const std::int64_t from = snapshot->head.seq + 1;

    place(1, OrderAction::ASK, 101, 1, 1);
    place(2, OrderAction::ASK, 102, 1, 1);
    place(3, OrderAction::ASK, 103, 1, 1);
    place(4, OrderAction::BID, 101, 1, 2);
    std::size_t live_batches = 0;
    const auto live = frames_until(*shallow, [&live_batches](std::span<const std::byte> f) {
        return wire::as_batch(f).has_value() && ++live_batches == 4;
    });
    const std::vector<wire::Item> told = items_of(live, 0);
    EXPECT_FALSE(holds(told, wire::ItemKind::LEVEL, 103)) << "one level a side was asked for";
    EXPECT_FALSE(holds(told, wire::ItemKind::TRADE));
    EXPECT_FALSE(holds(told, wire::ItemKind::TOP));

    ASSERT_TRUE(shallow->send(wire::Retransmit{.symbol = kSymbol, .from = from}));
    const auto again = frames_until(*shallow, [](std::span<const std::byte> f) {
        return wire::as<wire::RetransmitDone>(f).has_value();
    });
    const auto done = wire::as<wire::RetransmitDone>(again.back());
    ASSERT_TRUE(done.has_value());
    EXPECT_EQ(done->result, 0);
    std::size_t resent_batches = 0;
    const std::vector<wire::Item> resent = items_of(again, wire::kRetransmitted, &resent_batches);
    EXPECT_EQ(resent_batches, 4U);
    EXPECT_TRUE(holds(resent, wire::ItemKind::LEVEL, 103, wire::kAsk))
        << "the levels are kept to the feed's depth";
    EXPECT_FALSE(holds(resent, wire::ItemKind::TRADE)) << "trades were not asked for";
    EXPECT_FALSE(holds(resent, wire::ItemKind::TOP)) << "the top was not asked for";

    auto bare = raw();
    ASSERT_TRUE(bare->send(wire::Retransmit{.symbol = kSymbol, .from = from}));
    const auto all = frames_until(*bare, [](std::span<const std::byte> f) {
        return wire::as<wire::RetransmitDone>(f).has_value();
    });
    const std::vector<wire::Item> every = items_of(all, wire::kRetransmitted);
    EXPECT_TRUE(holds(every, wire::ItemKind::LEVEL, 103, wire::kAsk));
    EXPECT_TRUE(holds(every, wire::ItemKind::TRADE, 101));
    EXPECT_TRUE(holds(every, wire::ItemKind::TOP));
}

TEST_F(FeedService, WithNoTimerStatisticsComeOnlyWithTheSnapshot) {
    begin(FeedConfig{.stats_ms = 0});
    auto sub = subscriber();
    ASSERT_TRUE(sub->subscribe(kSymbol, 5, true, false, false, false, true));
    ASSERT_TRUE(until(*sub, [&] { return sub->statistics(kSymbol).has_value(); }));
    EXPECT_EQ(sub->statistics(kSymbol)->trades, 0);
    EXPECT_EQ(feed->counters().statistics, 1U);

    place(1, OrderAction::ASK, 101, 2, 1);
    place(2, OrderAction::BID, 101, 1, 2);
    place(3, OrderAction::BID, 101, 1, 2);
    ASSERT_TRUE(until(*sub, [&] { return sub->book(kSymbol)->trades == 2; }));
    const auto quiet = std::chrono::steady_clock::now() + 500ms;
    while (std::chrono::steady_clock::now() < quiet) {
        sub->poll(20ms);
    }
    EXPECT_EQ(sub->statistics(kSymbol)->trades, 0);
    EXPECT_EQ(feed->counters().statistics, 1U);

    auto late = subscriber();
    ASSERT_TRUE(late->subscribe(kSymbol, 5, true, false, false, false, true));
    ASSERT_TRUE(until(*late, [&] { return late->statistics(kSymbol).has_value(); }));
    EXPECT_EQ(late->statistics(kSymbol)->trades, 2);
    EXPECT_EQ(late->statistics(kSymbol)->volume, 2);
    EXPECT_EQ(feed->counters().statistics, 2U);
}

TEST_F(FeedService, TheTimerSendsNoStatisticsWhenNothingChanged) {
    begin(FeedConfig{.stats_ms = 20});
    auto sub = subscriber();
    ASSERT_TRUE(sub->subscribe(kSymbol, 5, true, false, false, false, true));
    ASSERT_TRUE(until(*sub, [&] { return sub->statistics(kSymbol).has_value(); }));
    const auto stay_quiet = [&] {
        const auto quiet = std::chrono::steady_clock::now() + 300ms;
        while (std::chrono::steady_clock::now() < quiet) {
            sub->poll(20ms);
        }
    };
    stay_quiet();
    EXPECT_EQ(feed->counters().statistics, 1U) << "nothing traded: only the snapshot's";

    place(1, OrderAction::ASK, 101, 1, 1);
    place(2, OrderAction::BID, 101, 1, 2);
    ASSERT_TRUE(until(*sub, [&] { return sub->statistics(kSymbol)->trades == 1; }));
    const std::uint64_t told = feed->counters().statistics;
    EXPECT_EQ(told, 2U);

    place(3, OrderAction::ASK, 105, 1, 1);
    ASSERT_TRUE(until(*sub, [&] { return sub->book(kSymbol)->asks.contains(105); }));
    stay_quiet();
    EXPECT_EQ(feed->counters().statistics, told) << "an order that did not trade changes nothing";

    place(4, OrderAction::ASK, 101, 1, 1);
    place(5, OrderAction::BID, 101, 1, 2);
    ASSERT_TRUE(until(*sub, [&] { return sub->statistics(kSymbol)->trades == 2; }));
    stay_quiet();
    EXPECT_EQ(feed->counters().statistics, told + 1);
}

TEST_F(FeedService, ASubscriptionMadeAfterATradeIsNotToldTheSameStatisticsAgain) {
    begin(FeedConfig{.stats_ms = 2'000});
    // The timer's first beat comes at the loop's first timer round; the next, two seconds on.
    std::this_thread::sleep_for(150ms);
    auto early = subscriber();
    ASSERT_TRUE(early->subscribe(kSymbol, 5, true, false, false, false, true));
    ASSERT_TRUE(until(*early, [&] { return early->statistics(kSymbol).has_value(); }));
    EXPECT_EQ(early->statistics(kSymbol)->trades, 0);

    place(1, OrderAction::ASK, 101, 1, 1);
    place(2, OrderAction::BID, 101, 1, 2);
    ASSERT_TRUE(counted([](const FeedCounters& c) { return c.commands == 2; }));
    auto late = subscriber();
    ASSERT_TRUE(late->subscribe(kSymbol, 5, true, false, false, false, true));
    ASSERT_TRUE(until(*late, [&] {
        return late->statistics(kSymbol).has_value() && late->statistics(kSymbol)->trades == 1;
    }));
    EXPECT_EQ(feed->counters().statistics, 2U) << "two snapshots, each with its statistics";

    ASSERT_TRUE(until(*early, [&] { return early->statistics(kSymbol)->trades == 1; }));
    late->poll(50ms);
    EXPECT_EQ(feed->counters().statistics, 3U)
        << "the late subscription was sent again what its snapshot told it";

    place(3, OrderAction::ASK, 102, 1, 1);
    place(4, OrderAction::BID, 102, 1, 2);
    ASSERT_TRUE(until(*early, [&] { return early->statistics(kSymbol)->trades == 2; }));
    ASSERT_TRUE(until(*late, [&] { return late->statistics(kSymbol)->trades == 2; }));
    EXPECT_EQ(late->statistics(kSymbol)->last, 102);
    EXPECT_EQ(feed->counters().statistics, 5U);
}

TEST_F(FeedService, AnOrderSentToTheBackTakesANewFeedId) {
    begin(FeedConfig{});
    auto sub = subscriber();
    ASSERT_TRUE(sub->subscribe(kSymbol, 5, true, false, true));
    ASSERT_TRUE(whole(*sub));
    const auto has = [&](std::int64_t feed_id, std::int64_t size) {
        const auto& orders = sub->book(kSymbol)->orders;
        const auto found = orders.find(feed_id);
        return found != orders.end() && found->second.size == size;
    };
    place(1, OrderAction::ASK, 101, 4, 1);
    place(2, OrderAction::ASK, 101, 3, 1);
    ASSERT_TRUE(until(*sub, [&] { return has(1, 4) && has(2, 3); }));

    OrderCommand reduce{};
    reduce.command = OrderCommandType::REDUCE_ORDER;
    reduce.order_id = kSession | 2;
    reduce.uid = 1;
    reduce.size = 1;
    run(reduce);
    ASSERT_TRUE(until(*sub, [&] { return has(2, 2); })) << "reduced, it keeps its feed id";

    OrderCommand increase{};
    increase.command = OrderCommandType::INCREASE_ORDER;
    increase.order_id = kSession | 1;
    increase.uid = 1;
    increase.action = OrderAction::ASK;
    increase.size = 2;
    run(increase);
    ASSERT_TRUE(until(*sub, [&] { return !sub->book(kSymbol)->orders.contains(1); }));
    ASSERT_TRUE(until(*sub, [&] { return has(3, 6); })) << "increased: a new feed id, at the back";
    EXPECT_EQ(sub->book(kSymbol)->orders.at(3).price, 101);
    EXPECT_EQ(sub->book(kSymbol)->orders.at(3).side, wire::kAsk);

    place(3, OrderAction::BID, 101, 1, 2);
    ASSERT_TRUE(until(*sub, [&] { return has(2, 1); }));
    EXPECT_TRUE(has(3, 6));
    EXPECT_EQ(sub->book(kSymbol)->orders.size(), 2U);
    EXPECT_EQ(sub->gaps(), 0U);
}

struct JoinedBatch {
    std::uint16_t flags = 0;
    std::vector<wire::Item> items;
};
std::optional<JoinedBatch> next_batch(client::Connection& c) {
    JoinedBatch out;
    while (true) {
        const auto frame = c.next(kWait);
        if (!frame) {
            return std::nullopt;
        }
        const auto batch = wire::as_batch(*frame);
        if (!batch.has_value()) {
            continue;
        }
        const std::uint16_t flags = wire::header_of(frame->data()).flags;
        for (std::size_t i = 0; i < batch->head.count; ++i) {
            out.items.push_back(batch->item(i));
        }
        if ((flags & wire::kMore) == 0) {
            out.flags = static_cast<std::uint16_t>(flags & ~wire::kMore);
            return out;
        }
    }
}

TEST_F(FeedService, AConflatedBatchCarriesTheTop) {
    begin(FeedConfig{.conflate_bytes = 1});
    auto view = subscriber();
    ASSERT_TRUE(view->subscribe(kSymbol, 10));
    ASSERT_TRUE(whole(*view));
    auto topped = raw();
    auto bare = raw();
    ASSERT_TRUE(topped->send(
        wire::Subscribe{.depth = 10, .symbol = kSymbol, .trades = 1, .top = 1, .conflate = 1}));
    ASSERT_TRUE(
        bare->send(wire::Subscribe{.depth = 10, .symbol = kSymbol, .trades = 1, .conflate = 1}));
    ASSERT_TRUE(counted([](const FeedCounters& c) { return c.snapshots == 3; }));
    constexpr std::int64_t kRounds = 2'000;
    for (std::int64_t i = 0; i < kRounds; ++i) {
        const std::int64_t id = 4 * i;
        place(id + 1, OrderAction::ASK, 100 + i % 7, 3, 1);
        place(id + 2, OrderAction::BID, 100 + i % 7, 1, 2);
        place(id + 3, OrderAction::BID, 90 + i % 5, 1, 2);
        cancel(id + 3, 2);
    }
    place(4 * kRounds + 1, OrderAction::BID, 1, 7, 2);
    ASSERT_TRUE(until(*view, [&] { return view->book(kSymbol)->bids.contains(1); }));
    ASSERT_FALSE(view->book(kSymbol)->asks.empty());
    const wire::Level best_ask = view->book(kSymbol)->asks.begin()->second;

    std::size_t summed = 0;
    std::optional<wire::Item> last_top;
    while (!(last_top.has_value() && last_top->price == 1 && last_top->size == 7)) {
        const std::optional<JoinedBatch> batch = next_batch(*topped);
        ASSERT_TRUE(batch.has_value()) << "the top with the last bid never came";
        std::size_t tops = 0;
        for (const wire::Item& item : batch->items) {
            if (item.kind == wire::ItemKind::TOP) {
                ++tops;
                last_top = item;
            }
        }
        if ((batch->flags & wire::kConflated) != 0) {
            ++summed;
            EXPECT_EQ(tops, 1U) << "batch " << summed;
            ASSERT_FALSE(batch->items.empty());
            EXPECT_EQ(batch->items.back().kind, wire::ItemKind::TOP) << "batch " << summed;
        }
    }
    EXPECT_GT(summed, 0U) << "never held";
    EXPECT_EQ(last_top->ask_price, best_ask.price);
    EXPECT_EQ(last_top->ask_size, best_ask.size);

    std::size_t bare_summed = 0;
    bool last_bid = false;
    while (!last_bid) {
        const std::optional<JoinedBatch> batch = next_batch(*bare);
        ASSERT_TRUE(batch.has_value()) << "the last bid never came";
        for (const wire::Item& item : batch->items) {
            EXPECT_NE(item.kind, wire::ItemKind::TOP) << "the top was not asked for";
            if (item.kind == wire::ItemKind::LEVEL && item.side == wire::kBid && item.price == 1
                && item.size == 7) {
                last_bid = true;
            }
        }
        if ((batch->flags & wire::kConflated) != 0) {
            ++bare_summed;
        }
    }
    EXPECT_GT(bare_summed, 0U) << "never held";
}

/// Mirrors feed.cpp's kMostReplayTrades.
constexpr std::size_t kMostReplayTrades = 16 * wire::kMaxReplayTrades;

std::shared_ptr<TradeHistory> trades_of(std::size_t count) {
    auto history = std::make_shared<TradeHistory>(count);
    for (std::size_t i = 1; i <= count; ++i) {
        const auto id = static_cast<std::int64_t>(i);
        history->record(kSymbol,
                        wire::TradeRecord{.trade_id = id, .price = 100, .size = 1, .time = id});
    }
    return history;
}

TEST_F(FeedService, AReplayLongerThanARequestMaySendIsPagedAndAskedAgainFromWhereItStopped) {
    constexpr std::size_t kHeld = kMostReplayTrades + 3'000;
    begin(FeedConfig{.trades = trades_of(kHeld)});
    auto sub = subscriber();
    ASSERT_TRUE(sub->subscribe(kSymbol, 5));
    ASSERT_TRUE(whole(*sub));
    const auto done = [&] { return sub->replay_done(kSymbol).has_value(); };

    ASSERT_TRUE(sub->replay_trades(kSymbol, 1));
    ASSERT_TRUE(until(*sub, done));
    const wire::ReplayDone first = *sub->replay_done(kSymbol);
    EXPECT_EQ(first.result, 0);
    EXPECT_EQ(first.first, 1);
    EXPECT_EQ(first.next, static_cast<std::int64_t>(kMostReplayTrades) + 1)
        << "cut at the most a request sends: the first not sent";
    std::vector<wire::TradeRecord> got = sub->replayed(kSymbol);
    ASSERT_EQ(got.size(), kMostReplayTrades);

    ASSERT_TRUE(sub->replay_trades(kSymbol, first.next));
    ASSERT_TRUE(until(*sub, done));
    const wire::ReplayDone second = *sub->replay_done(kSymbol);
    EXPECT_EQ(second.result, 0);
    EXPECT_EQ(second.first, first.next);
    EXPECT_EQ(second.next, static_cast<std::int64_t>(kHeld) + 1) << "the rest, to the newest";
    const std::vector<wire::TradeRecord>& rest = sub->replayed(kSymbol);
    got.insert(got.end(), rest.begin(), rest.end());
    ASSERT_EQ(got.size(), kHeld);
    for (std::size_t i = 0; i < got.size(); ++i) {
        ASSERT_EQ(got[i].trade_id, static_cast<std::int64_t>(i) + 1) << "each trade once, in order";
    }

    ASSERT_TRUE(sub->replay_trades(kSymbol, second.next));
    ASSERT_TRUE(until(*sub, done));
    EXPECT_EQ(sub->replay_done(kSymbol)->result, 0);
    EXPECT_EQ(sub->replay_done(kSymbol)->next, second.next);
    EXPECT_TRUE(sub->replayed(kSymbol).empty());
}

TEST_F(FeedService, AReplayCountsAgainstTheSubscriptionsOfATick) {
    begin(FeedConfig{.trades = trades_of(10)});
    auto c = raw();
    constexpr int kAsked = 300;
    constexpr std::size_t kLength = wire::kFrameLength<wire::ReplayTrades>;
    std::vector<std::byte> asks(kLength * static_cast<std::size_t>(kAsked));
    for (std::size_t at = 0; at < asks.size(); at += kLength) {
        wire::put(asks.data() + at, wire::ReplayTrades{.symbol = kSymbol, .from = 1});
    }
    ASSERT_TRUE(c->send(std::span<const std::byte>{asks}));
    int answered = 0;
    int throttled = 0;
    while (answered < kAsked) {
        const auto frame = c->next(kWait);
        ASSERT_TRUE(frame.has_value()) << answered << " answered";
        if (const auto done = wire::as<wire::ReplayDone>(*frame)) {
            ++answered;
            if (done->result == static_cast<std::int32_t>(wire::GatewayResult::THROTTLED)) {
                ++throttled;
                EXPECT_EQ(done->first, 1);
                EXPECT_EQ(done->next, 1) << "a throttled replay sends nothing";
            } else {
                EXPECT_EQ(done->result, 0);
                EXPECT_EQ(done->next, 11);
            }
        }
    }
    EXPECT_GT(throttled, 0) << "every replay was served in one tick";
    EXPECT_LT(throttled, kAsked) << "the tick's share was not served";
}

// One write of 2,400 bytes, under the feed's 4,096-byte read, so the asks fall in one tick.
TEST_F(FeedService, ATicksSixtyFourSubscriptionsIncludeReplaysAndTheNextIsThrottled) {
    begin(FeedConfig{.trades = trades_of(10)});
    constexpr int kAsked = 100;
    constexpr std::size_t kLength = wire::kFrameLength<wire::ReplayTrades>;
    int first_throttled = -1;
    for (int trial = 0; trial < 3 && first_throttled != 64; ++trial) {
        auto c = raw();
        std::vector<std::byte> asks(kLength * static_cast<std::size_t>(kAsked));
        for (std::size_t at = 0; at < asks.size(); at += kLength) {
            wire::put(asks.data() + at, wire::ReplayTrades{.symbol = kSymbol, .from = 1});
        }
        ASSERT_TRUE(c->send(std::span<const std::byte>{asks}));
        first_throttled = -1;
        for (int answered = 0; answered < kAsked;) {
            const auto frame = c->next(kWait);
            ASSERT_TRUE(frame.has_value()) << answered << " answered";
            const auto done = wire::as<wire::ReplayDone>(*frame);
            if (!done) {
                continue;
            }
            if (first_throttled < 0
                && done->result == static_cast<std::int32_t>(wire::GatewayResult::THROTTLED)) {
                first_throttled = answered;
            }
            ++answered;
        }
    }
    EXPECT_EQ(first_throttled, 64) << "the replays served before the first throttled, in a tick";
}

// At its least, 64 KiB, the send buffer is less than a frame of 1,638 trades and REPLAY_DONE.
TEST_F(FeedService, AReplaySendsNoMoreThanTheSendBufferHasRoomForAndKeepsItsSubscriber) {
    constexpr std::size_t kHeld = 3'000;
    begin(FeedConfig{.send_buffer_kb = 64, .trades = trades_of(kHeld)});
    auto sub = subscriber();
    ASSERT_TRUE(sub->subscribe(kSymbol, 5));
    ASSERT_TRUE(whole(*sub));
    const auto done = [&] { return sub->replay_done(kSymbol).has_value(); };
    std::vector<wire::TradeRecord> got;
    std::int64_t from = 1;
    for (int asked = 0; from <= static_cast<std::int64_t>(kHeld) && asked < 20; ++asked) {
        ASSERT_TRUE(sub->replay_trades(kSymbol, from));
        ASSERT_TRUE(until(*sub, done)) << "no REPLAY_DONE: the subscriber was dropped";
        const wire::ReplayDone answer = *sub->replay_done(kSymbol);
        ASSERT_EQ(answer.result, 0);
        const std::vector<wire::TradeRecord>& part = sub->replayed(kSymbol);
        ASSERT_FALSE(part.empty());
        EXPECT_LT(part.size(), wire::kMaxReplayTrades) << "more than the buffer's room";
        EXPECT_EQ(answer.first, from);
        EXPECT_EQ(answer.next, from + static_cast<std::int64_t>(part.size()));
        got.insert(got.end(), part.begin(), part.end());
        from = answer.next;
    }
    ASSERT_EQ(got.size(), kHeld);
    for (std::size_t i = 0; i < got.size(); ++i) {
        ASSERT_EQ(got[i].trade_id, static_cast<std::int64_t>(i) + 1);
    }
    EXPECT_FALSE(sub->connection().closed());
    EXPECT_EQ(feed->counters().dropped_slow, 0U);
}

TEST_F(FeedService, ARetransmissionFromTheMiddleOfALongRingBeginsAtTheBatchThatReachesIt) {
    begin(FeedConfig{.retransmit_batches = 64});
    auto sub = subscriber();
    ASSERT_TRUE(sub->subscribe(kSymbol, 10));
    ASSERT_TRUE(whole(*sub));
    constexpr std::int64_t kPlaced = 40;
    for (std::int64_t id = 1; id <= kPlaced; ++id) {
        place(id, OrderAction::ASK, 100 + kPlaced + 1 - id, 1);
    }
    ASSERT_TRUE(until(*sub, [&] {
        const client::Book* held = sub->book(kSymbol);
        return held != nullptr && !held->asks.empty() && held->asks.begin()->first == 101;
    }));
    const auto done = [&] { return sub->retransmit_done(kSymbol).has_value(); };
    ASSERT_TRUE(sub->retransmit(kSymbol, 1));
    ASSERT_TRUE(until(*sub, done));
    if (sub->retransmit_done(kSymbol)->result
        == static_cast<std::int32_t>(wire::FeedResult::TOO_OLD)) {
        ASSERT_TRUE(sub->retransmit(kSymbol, sub->retransmit_done(kSymbol)->first));
        ASSERT_TRUE(until(*sub, done));
    }
    ASSERT_EQ(sub->retransmit_done(kSymbol)->result, 0);
    const std::vector<wire::Batch> heads = sub->retransmitted(kSymbol);
    ASSERT_GE(heads.size(), static_cast<std::size_t>(kPlaced));

    for (const std::size_t at : {std::size_t{0}, std::size_t{17}, heads.size() - 1}) {
        ASSERT_TRUE(sub->retransmit(kSymbol, heads[at].last_seq));
        ASSERT_TRUE(until(*sub, done));
        EXPECT_EQ(sub->retransmit_done(kSymbol)->result, 0);
        EXPECT_EQ(sub->retransmit_done(kSymbol)->first, heads[at].first_seq) << at;
        EXPECT_EQ(sub->retransmit_done(kSymbol)->last, heads.back().last_seq) << at;
        EXPECT_EQ(sub->retransmitted(kSymbol).size(), heads.size() - at) << at;
    }
}

TEST_F(FeedService, TheOrderSnapshotsOfATickAreSharedAndOneAskedPastTheShareIsThrottled) {
    // Three ticks' share of resting orders (feed.cpp's kOrderSnapshotItemsPerTick).
    constexpr std::int64_t kResting = 3 * 65'536;
    begin(FeedConfig{.send_buffer_kb = 65'536});
    for (std::int64_t id = 1; id <= kResting; ++id) {
        place(id, OrderAction::ASK, 1'000 + id % 1'000, 1);
    }
    ASSERT_TRUE(counted(
        [](const FeedCounters& c) { return c.commands >= static_cast<std::uint64_t>(kResting); }));
    auto a = subscriber();
    auto b = subscriber();
    ASSERT_TRUE(a->subscribe(kSymbol, 5, true, false, true));
    ASSERT_TRUE(b->subscribe(kSymbol, 5, true, false, true));
    const auto settled = [](client::Subscriber& s) {
        return until(s, [&s] {
            const client::Book* held = s.book(kSymbol);
            return s.refused(kSymbol).has_value() || (held != nullptr && held->whole);
        });
    };
    ASSERT_TRUE(settled(*a));
    ASSERT_TRUE(settled(*b));
    client::Subscriber& served = a->refused(kSymbol).has_value() ? *b : *a;
    client::Subscriber& throttled = a->refused(kSymbol).has_value() ? *a : *b;
    ASSERT_TRUE(throttled.refused(kSymbol).has_value()) << "both order snapshots in one tick";
    EXPECT_EQ(throttled.refused(kSymbol)->result,
              static_cast<std::int32_t>(wire::GatewayResult::THROTTLED));
    EXPECT_FALSE(throttled.refused(kSymbol)->after_gap);
    EXPECT_FALSE(served.refused(kSymbol).has_value());

    const auto deadline = std::chrono::steady_clock::now() + kWait;
    bool again = false;
    while (!again && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(100ms);
        ASSERT_TRUE(throttled.subscribe(kSymbol, 5, true, false, true));
        ASSERT_TRUE(settled(throttled));
        const client::Book* held = throttled.book(kSymbol);
        again = held != nullptr && held->whole;
    }
    ASSERT_TRUE(again) << "never served again";
    auto plain = subscriber();
    ASSERT_TRUE(plain->subscribe(kSymbol, 5));
    EXPECT_TRUE(whole(*plain));
    EXPECT_TRUE(until(served, [&served] {
        return served.book(kSymbol)->orders.size() == static_cast<std::size_t>(kResting);
    }));
    EXPECT_TRUE(until(throttled, [&throttled] {
        return throttled.book(kSymbol)->orders.size() == static_cast<std::size_t>(kResting);
    }));
}

} // namespace
} // namespace oeme::gateway
