// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/engine/exchange_core.hpp"
#include "oeme/core/book/bucket_id_index.hpp"
#include "oeme/core/persistence/snapshot.hpp"
#include "oeme/core/api/binary_transfer.hpp"
#include "oeme/core/model/last_price_cache.hpp"
#include "oeme/core/risk/risk_engine.hpp"
#include "oeme/core/risk/symbol_specification_provider.hpp"
#include "oeme/core/risk/user_profile_service.hpp"

#include "support/stream_feed.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <random>
#include <utility>
#include <tuple>
#include <vector>

namespace oeme::core {
namespace {

constexpr std::int32_t kXbt = 11;
constexpr std::int32_t kUsd = 15;
constexpr std::int32_t kSymbolCount = 4;
constexpr std::int32_t kFirstSymbol = 240;

CoreSymbolSpecification symbol_at(std::int32_t index) {
    return CoreSymbolSpecification{
        .base_scale_k = 100,
        .quote_scale_k = 10,
        .taker_fee = 2,
        .maker_fee = 1,
        .symbol_id = kFirstSymbol + index,
        .base_currency = kXbt,
        .quote_currency = kUsd,
        .type = SymbolType::CURRENCY_EXCHANGE_PAIR,
    };
}

template <typename T>
[[nodiscard]] bool round_trip(const T& value, T& restored) {
    BytesWriter out;
    write_snapshot(out, value);
    BytesReader in{out.bytes()};
    return read_snapshot(in, restored) && in.exhausted();
}

void write_no_mark_no_auction(BytesWriter& out) {
    out.write_i64(0); // no mark
    out.write_i32(0); // no volatility halt
    for (int i = 0; i < 5; ++i) {
        out.write_i64(0); // its lengths, its reference and its time, no auction end
    }
}

TEST(Snapshot, APositionRecordSurvivesTheRoundTrip) {
    SymbolPositionRecord position;
    position.uid = 401;
    position.symbol = 241;
    position.currency = kUsd;
    position.direction = PositionDirection::LONG;
    position.open_volume = 17;
    position.open_price_sum = 17 * 1'003;
    position.profit = -55;
    position.pending_sell_size = 3;
    position.pending_buy_size = 9;
    ASSERT_TRUE(position.validate_internal_state());

    SymbolPositionRecord restored;
    ASSERT_TRUE(round_trip(position, restored));
    EXPECT_EQ(restored.state_hash(), position.state_hash());
    EXPECT_EQ(restored.uid, position.uid);
    EXPECT_EQ(restored.pending_buy_size, position.pending_buy_size);
}

TEST(Snapshot, APositionPartlyClosedAtABetterPriceSurvivesTheRoundTrip) {
    // Long 10 at 100, 9 sold at 112: the trade's price comes off, leaving 1 lot against -8.
    SymbolPositionRecord position;
    position.uid = 401;
    position.symbol = 241;
    position.currency = kUsd;
    position.pending_hold(OrderAction::BID, 10);
    position.update_for_margin_trade(OrderAction::BID, 10, 100);
    position.pending_hold(OrderAction::ASK, 9);
    position.update_for_margin_trade(OrderAction::ASK, 9, 112);
    ASSERT_EQ(position.direction, PositionDirection::LONG);
    ASSERT_EQ(position.open_volume, 1);
    ASSERT_EQ(position.open_price_sum, -8);
    EXPECT_TRUE(position.validate_internal_state());

    SymbolPositionRecord restored;
    ASSERT_TRUE(round_trip(position, restored));
    EXPECT_EQ(restored.state_hash(), position.state_hash());

    restored.pending_hold(OrderAction::ASK, 1);
    restored.update_for_margin_trade(OrderAction::ASK, 1, 112);
    EXPECT_EQ(restored.direction, PositionDirection::EMPTY);
    EXPECT_EQ(restored.profit, 10 * 12);
    EXPECT_TRUE(restored.validate_internal_state());

    SymbolPositionRecord short_position;
    short_position.pending_hold(OrderAction::ASK, 10);
    short_position.update_for_margin_trade(OrderAction::ASK, 10, 100);
    short_position.pending_hold(OrderAction::BID, 9);
    short_position.update_for_margin_trade(OrderAction::BID, 9, 112);
    ASSERT_EQ(short_position.direction, PositionDirection::SHORT);
    ASSERT_EQ(short_position.open_price_sum, -8);
    EXPECT_TRUE(short_position.validate_internal_state());
}

TEST(Snapshot, ASpecificationSurvivesTheRoundTrip) {
    const CoreSymbolSpecification spec = symbol_at(1);
    CoreSymbolSpecification restored;
    ASSERT_TRUE(round_trip(spec, restored));
    EXPECT_EQ(restored.state_hash(), spec.state_hash());
}

TEST(Snapshot, AnOrderSurvivesTheRoundTripIncludingItsFill) {
    Order order;
    order.order_id = 77;
    order.uid = 402;
    order.action = OrderAction::BID;
    order.price = 1'001;
    order.size = 40;
    order.filled = 13;
    order.reserve_bid_price = 1'050;
    order.timestamp = 999;

    Order restored;
    ASSERT_TRUE(round_trip(order, restored));
    EXPECT_EQ(restored.state_hash(), order.state_hash());
    EXPECT_EQ(restored.filled, 13);
}

TEST(Snapshot, AnOrdersOwnStpComesBackAndOneThatNamesNothingIsRefused) {
    Order order;
    order.order_id = 77;
    order.uid = 402;
    order.price = 1'001;
    order.size = 40;
    order.stp = SelfTradePrevention::CANCEL_INCOMING;

    Order restored;
    ASSERT_TRUE(round_trip(order, restored));
    EXPECT_EQ(restored.stp, SelfTradePrevention::CANCEL_INCOMING);
    EXPECT_EQ(restored.state_hash(), order.state_hash());

    Order plain = order;
    plain.stp = SelfTradePrevention::VENUE;
    EXPECT_NE(plain.state_hash(), order.state_hash()) << "the mode is the order's state";
    EXPECT_FALSE(plain == order);

    BytesWriter out;
    write_snapshot(out, order);
    std::vector<std::byte> bytes{out.bytes().begin(), out.bytes().end()};
    bytes.back() = std::byte{5};
    BytesReader in{bytes};
    EXPECT_FALSE(read_snapshot(in, restored));
}

TEST(Snapshot, ABooksOrdersAndStopsKeepTheirOwnStp) {
    MatcherEventPool pool{64};
    CoreSymbolSpecification spec{};
    spec.symbol_id = 7;
    spec.type = SymbolType::CURRENCY_EXCHANGE_PAIR;
    spec.base_currency = 1;
    spec.quote_currency = 2;
    spec.base_scale_k = 1;
    spec.quote_scale_k = 1;

    OrderBook book{spec, pool};
    const auto place = [&book](std::int64_t id, OrderType type, std::int64_t trigger,
                               SelfTradePrevention stp) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.result_code = CommandResultCode::VALID_FOR_MATCHING_ENGINE;
        cmd.symbol = 7;
        cmd.order_id = id;
        cmd.uid = 9;
        cmd.action = OrderAction::BID;
        cmd.order_type = type;
        cmd.price = 100;
        cmd.reserve_bid_price = 100;
        cmd.size = 3;
        cmd.stop_price = trigger;
        cmd.stp = stp;
        return book.process(cmd);
    };
    ASSERT_EQ(place(1, OrderType::GTC, 0, SelfTradePrevention::CANCEL_RESTING),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(place(2, OrderType::GTC, 0, SelfTradePrevention::VENUE), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(3, OrderType::STOP_LIMIT, 120, SelfTradePrevention::OFF),
              CommandResultCode::SUCCESS);

    BytesWriter out;
    write_snapshot(out, book);
    BytesReader in{out.bytes()};
    OrderBook restored{spec, pool};
    ASSERT_TRUE(read_snapshot(in, restored));
    EXPECT_EQ(restored.find_order(1)->stp, SelfTradePrevention::CANCEL_RESTING);
    EXPECT_EQ(restored.find_order(2)->stp, SelfTradePrevention::VENUE);
    ASSERT_EQ(restored.stop_orders().size(), 1U);
    EXPECT_EQ(restored.stop_orders()[0].stp, SelfTradePrevention::OFF);
    EXPECT_EQ(restored.state_hash(), book.state_hash());
}

TEST(Snapshot, ASpecificationKeepsItsFeeMode) {
    CoreSymbolSpecification spec = symbol_at(2);
    spec.fee_mode = FeeMode::BPS;
    spec.taker_fee = 10;
    spec.maker_fee = -2;
    CoreSymbolSpecification restored;
    ASSERT_TRUE(round_trip(spec, restored));
    EXPECT_EQ(restored.fee_mode, FeeMode::BPS);
    EXPECT_EQ(restored, spec);
    EXPECT_NE(restored.state_hash(), symbol_at(2).state_hash());
}

TEST(Snapshot, ABooksFlagsTrailsAndMarkComeBack) {
    MatcherEventPool pool{64};
    CoreSymbolSpecification spec{};
    spec.symbol_id = 7;
    spec.type = SymbolType::FUTURES_CONTRACT;
    spec.base_currency = 1;
    spec.quote_currency = 2;
    spec.base_scale_k = 1;
    spec.quote_scale_k = 1;

    OrderBook book{spec, pool};
    const auto place = [&book](std::int64_t id, std::int64_t uid, OrderAction action,
                               OrderType type, std::int64_t price, std::int64_t trigger,
                               std::uint8_t flags) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.result_code = CommandResultCode::VALID_FOR_MATCHING_ENGINE;
        cmd.symbol = 7;
        cmd.order_id = id;
        cmd.uid = uid;
        cmd.action = action;
        cmd.order_type = type;
        cmd.price = price;
        cmd.reserve_bid_price = action == OrderAction::BID ? price : 0;
        cmd.size = 3;
        cmd.stop_price = trigger;
        cmd.order_flags = flags;
        return book.process(cmd);
    };
    ASSERT_EQ(place(1, 8, OrderAction::ASK, OrderType::GTC, 100, 0, 0), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(2, 9, OrderAction::BID, OrderType::IOC, 100, 0, 0), CommandResultCode::SUCCESS);
    ASSERT_EQ(place(3, 9, OrderAction::BID, OrderType::GTC, 90, 0, order_flags::kReduceOnly),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(place(4, 9, OrderAction::ASK, OrderType::GTC, 110, 0, order_flags::kDay),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(place(5, 9, OrderAction::ASK, OrderType::STOP_MARKET, 1, 5,
                    order_flags::kTrailing | order_flags::kDay),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(place(6, 9, OrderAction::ASK, OrderType::STOP_LIMIT, 80, 85,
                    order_flags::kMarkTrigger | order_flags::kReduceOnly),
              CommandResultCode::SUCCESS);
    OrderCommand mark{};
    mark.command = OrderCommandType::SET_MARK_PRICE;
    mark.result_code = CommandResultCode::SUCCESS;
    mark.symbol = 7;
    mark.price = 97;
    ASSERT_EQ(book.process(mark), CommandResultCode::SUCCESS);
    ASSERT_EQ(book.stop_orders().size(), 2U);

    BytesWriter out;
    write_snapshot(out, book);
    BytesReader in{out.bytes()};
    OrderBook restored{spec, pool};
    ASSERT_TRUE(read_snapshot(in, restored));
    EXPECT_TRUE(restored.find_order(3)->reduce_only());
    EXPECT_TRUE(restored.find_order(4)->day());
    EXPECT_EQ(restored.mark_price(), 97);
    ASSERT_EQ(restored.stop_orders().size(), 2U);
    for (const StopOrder& stop : restored.stop_orders()) {
        if (stop.order_id == 5) {
            EXPECT_TRUE(stop.trailing());
            EXPECT_EQ(stop.trail, 5);
            EXPECT_EQ(stop.stop_price, 95);
            EXPECT_NE(stop.flags & order_flags::kDay, 0);
        } else {
            EXPECT_TRUE(stop.on_mark());
            EXPECT_NE(stop.flags & order_flags::kReduceOnly, 0);
            EXPECT_EQ(stop.trail, 0);
        }
    }
    EXPECT_EQ(restored.state_hash(), book.state_hash());
    EXPECT_TRUE(restored.validate_internal_state());
}

TEST(Snapshot, AProfileSurvivesTheRoundTrip) {
    UserProfile profile{403};
    profile.set_status(UserStatus::SUSPENDED);
    profile.set_adjustments_counter(4);
    profile.set_balance(kXbt, 1'234);
    profile.set_balance(kUsd, -99);

    SymbolPositionRecord& position = profile.open_position(241, kUsd);
    position.uid = 403;
    position.symbol = 241;
    position.currency = kUsd;
    position.direction = PositionDirection::SHORT;
    position.open_volume = 5;
    position.open_price_sum = 5 * 900;
    position.pending_buy_size = 2;

    UserProfile restored{0};
    ASSERT_TRUE(round_trip(profile, restored));
    EXPECT_EQ(restored.state_hash(), profile.state_hash());
    EXPECT_EQ(restored.uid(), 403);
    EXPECT_EQ(restored.status(), UserStatus::SUSPENDED);
    EXPECT_EQ(restored.adjustments_counter(), 4);
}

TEST(Snapshot, TheSameStateReachedInAnotherOrderWritesTheSameBytes) {
    const std::vector<std::int32_t> currencies{kXbt, kUsd, 7, 30, 22, 3, 41};
    const auto users_with = [](const std::vector<std::int32_t>& order) {
        UserProfileService users;
        EXPECT_EQ(users.add_user(9), CommandResultCode::SUCCESS);
        std::int64_t transaction = 0;
        for (const std::int32_t currency : order) {
            EXPECT_EQ(users.adjust_balance(9, currency, 100 + currency, ++transaction,
                                           BalanceAdjustmentType::ADJUSTMENT),
                      CommandResultCode::SUCCESS);
            EXPECT_EQ(users.adjust_balance(9, currency, -currency, ++transaction,
                                           BalanceAdjustmentType::SUSPEND),
                      CommandResultCode::SUCCESS);
        }
        BytesWriter out;
        users.write_snapshot(out);
        return out.bytes();
    };
    std::vector<std::int32_t> reversed{currencies.rbegin(), currencies.rend()};
    EXPECT_EQ(users_with(currencies), users_with(reversed));

    const auto profile_with = [](const std::vector<std::int32_t>& order) {
        UserProfile profile{9};
        for (const std::int32_t symbol : order) {
            SymbolPositionRecord& position = profile.open_position(symbol, kUsd);
            position.uid = 9;
            position.symbol = symbol;
            position.currency = kUsd;
            position.direction = PositionDirection::LONG;
            position.open_volume = symbol;
            position.open_price_sum = symbol * 10;
        }
        BytesWriter out;
        write_snapshot(out, profile);
        return out.bytes();
    };
    EXPECT_EQ(profile_with(currencies), profile_with(reversed));

    const auto risk_with = [](const std::vector<std::int32_t>& order) {
        SymbolSpecificationProvider symbols;
        UserProfileService users;
        for (const std::int32_t symbol : order) {
            CoreSymbolSpecification spec{};
            spec.symbol_id = symbol;
            spec.type = SymbolType::FUTURES_CONTRACT;
            spec.base_scale_k = 1;
            spec.quote_scale_k = 1;
            spec.base_currency = kXbt;
            spec.quote_currency = kUsd;
            spec.margin_buy = 100;
            spec.margin_sell = 100;
            EXPECT_EQ(symbols.add_symbol(spec), CommandResultCode::SUCCESS);
        }
        RiskEngine engine{symbols, users};
        std::int64_t sequence = 0;
        for (const std::int32_t symbol : order) {
            CoreCommand mark{};
            mark.command = OrderCommandType::SET_MARK_PRICE;
            mark.symbol = symbol;
            mark.price = 1'000 + symbol;
            static_cast<void>(engine.pre_process(sequence++, mark));
            EXPECT_EQ(mark.result_code, CommandResultCode::SUCCESS);
        }
        BytesWriter out;
        engine.write_snapshot(out);
        return out.bytes();
    };
    EXPECT_EQ(risk_with(currencies), risk_with(reversed));

    const auto prices_with = [](const std::vector<std::int32_t>& order) {
        LastPriceCache prices;
        for (const std::int32_t symbol : order) {
            prices.update(symbol,
                          LastPrice{.ask_price = 2'000 + symbol, .bid_price = 1'000 + symbol});
        }
        BytesWriter out;
        prices.write_snapshot(out);
        return out.bytes();
    };
    EXPECT_EQ(prices_with(currencies), prices_with(reversed));

    const auto transfers_with = [](const std::vector<std::int32_t>& order) {
        BinaryTransferAssembler transfers;
        for (const std::int32_t id : order) {
            FrameWords words{};
            words.fill(id);
            EXPECT_FALSE(transfers.accept(id, words, false).has_value());
        }
        BytesWriter out;
        transfers.write_snapshot(out);
        return out.bytes();
    };
    EXPECT_EQ(transfers_with(currencies), transfers_with(reversed));
}

TEST(Snapshot, ATruncatedRecordIsRefusedRatherThanHalfRead) {
    SymbolPositionRecord position;
    position.uid = 1;
    position.symbol = 2;
    position.currency = 3;
    position.direction = PositionDirection::LONG;
    position.open_volume = 4;
    position.open_price_sum = 8;

    BytesWriter out;
    write_snapshot(out, position);

    for (std::size_t length = 0; length < out.bytes().size(); ++length) {
        BytesReader in{std::span{out.bytes()}.first(length)};
        SymbolPositionRecord restored;
        EXPECT_FALSE(read_snapshot(in, restored)) << "accepted " << length << " bytes of a record";
    }
}

TEST(Snapshot, AnEnumeratorThatNamesNothingIsRefused) {
    BytesWriter out;
    out.write_i64(1); // uid
    out.write_i32(2); // symbol
    out.write_i32(3); // currency
    out.write_i8(99); // a direction that does not exist
    for (int i = 0; i < 5; ++i) {
        out.write_i64(0);
    }

    BytesReader in{out.bytes()};
    SymbolPositionRecord restored;
    EXPECT_FALSE(read_snapshot(in, restored));
}

TEST(Snapshot, AHeaderFromAnotherVersionOrAnotherShardIsRefused) {
    const SnapshotHeader header{.version = kSnapshotFormatVersion,
                                .module = SnapshotModule::RISK_ENGINE,
                                .shard_id = 1,
                                .shard_mask = 3};
    SnapshotHeader restored;
    ASSERT_TRUE(round_trip(header, restored));
    EXPECT_EQ(restored, header);

    {
        BytesWriter out;
        out.write_i32(kSnapshotMagic);
        out.write_i32(kSnapshotFormatVersion + 1);
        out.write_i8(0);
        out.write_i32(0);
        out.write_i32(0);
        BytesReader in{out.bytes()};
        SnapshotHeader other;
        EXPECT_FALSE(read_snapshot(in, other)) << "a future version was read as this one";
    }

    {
        BytesWriter out;
        out.write_i32(0xDEAD);
        out.write_i32(kSnapshotFormatVersion);
        out.write_i8(0);
        out.write_i32(0);
        out.write_i32(0);
        BytesReader in{out.bytes()};
        SnapshotHeader other;
        EXPECT_FALSE(read_snapshot(in, other));
    }
}

TEST(Snapshot, AnInconsistentSpecificationIsRefused) {
    BytesWriter out;
    CoreSymbolSpecification spec = symbol_at(0);
    spec.maker_fee = spec.taker_fee + 1;
    write_snapshot(out, spec);

    BytesReader in{out.bytes()};
    CoreSymbolSpecification restored;
    EXPECT_FALSE(read_snapshot(in, restored));
}

class LoadedCore : public ::testing::Test {
protected:
    ExchangeCore core;
    testing::SyncFeed feed{core};

    void SetUp() override {
        for (std::int32_t i = 0; i < kSymbolCount; ++i) {
            ASSERT_EQ(core.add_symbol(symbol_at(i)), CommandResultCode::SUCCESS);
        }
        run_workload();
    }

    void submit(const OrderCommand& cmd) { feed.send(cmd); }

    void run_workload() {
        std::mt19937_64 rng{0x5EED};
        const auto pick = [&rng](std::uint64_t n) { return rng() % n; };

        std::int64_t transaction = 1;
        for (std::int64_t uid = 500; uid < 512; ++uid) {
            OrderCommand add{};
            add.command = OrderCommandType::ADD_USER;
            add.uid = uid;
            submit(add);

            for (const std::int32_t currency : {kXbt, kUsd}) {
                OrderCommand deposit{};
                deposit.command = OrderCommandType::BALANCE_ADJUSTMENT;
                deposit.uid = uid;
                deposit.symbol = currency;
                deposit.price = currency == kXbt ? 1'000'000 : 200'000'000;
                deposit.order_id = transaction++;
                deposit.order_type =
                    static_cast<OrderType>(to_code(BalanceAdjustmentType::ADJUSTMENT));
                submit(deposit);
            }
        }

        for (int i = 0; i < 1'500; ++i) {
            const auto action = pick(2) == 0 ? OrderAction::ASK : OrderAction::BID;
            const std::int64_t price = 1'000 + static_cast<std::int64_t>(pick(40));
            OrderCommand cmd{};
            cmd.command = OrderCommandType::PLACE_ORDER;
            cmd.uid = 500 + static_cast<std::int64_t>(pick(12));
            cmd.symbol = kFirstSymbol + static_cast<std::int32_t>(pick(kSymbolCount));
            cmd.action = action;
            cmd.order_type = OrderType::GTC;
            cmd.price = price;
            cmd.size = 1 + static_cast<std::int64_t>(pick(10));
            if (pick(5) == 0) {
                cmd.size += 20;
                cmd.display_size = 1 + static_cast<std::int64_t>(pick(6));
            } else if (pick(6) == 0) {
                cmd.order_type = pick(2) == 0 ? OrderType::STOP_LIMIT : OrderType::STOP_MARKET;
                cmd.stop_price = price + static_cast<std::int64_t>(pick(41)) - 20;
            }
            cmd.reserve_bid_price =
                action == OrderAction::BID ? price + static_cast<std::int64_t>(pick(30)) : 0;
            cmd.order_id = 1'000 + i;
            cmd.timestamp = i + 1;
            if (i % 4 == 0) {
                // Decided by the index, so that the generator's draws stay the same.
                cmd.expire_time = 2'000 + i;
            }
            submit(cmd);
        }

        for (std::int32_t i = 0; i < kSymbolCount; ++i) {
            OrderCommand tick{};
            tick.command = OrderCommandType::TIME_TICK;
            tick.symbol = kFirstSymbol + i;
            tick.timestamp = 2'700;
            submit(tick);
        }

        for (const std::int64_t uid : {std::int64_t{510}, std::int64_t{511}}) {
            OrderCommand withdraw{};
            withdraw.command = OrderCommandType::BALANCE_ADJUSTMENT;
            withdraw.uid = uid;
            withdraw.symbol = kUsd;
            withdraw.price = -3'000;
            withdraw.order_id = 9'000 + uid;
            withdraw.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::SUSPEND));
            submit(withdraw);
        }
    }
};

TEST_F(LoadedCore, TheRiskEngineComesBackWithTheSameStateHash) {
    BytesWriter out;
    core.risk().write_snapshot(out);

    SymbolSpecificationProvider symbols;
    UserProfileService users;
    RiskEngine restored{symbols, users};

    BytesReader in{out.bytes()};
    ASSERT_TRUE(restored.read_snapshot(in));
    EXPECT_TRUE(in.exhausted()) << "the reader stopped short of the end of the file";

    EXPECT_EQ(symbols.state_hash(), core.symbols().state_hash());
    EXPECT_EQ(users.state_hash(), core.users().state_hash());
    EXPECT_EQ(restored.state_hash(), core.risk().state_hash());
    EXPECT_TRUE(users.validate_internal_state());
}

TEST_F(LoadedCore, TheMatchingEngineComesBackWithTheSameStateHash) {
    BytesWriter out;
    core.matching().write_snapshot(out);

    MatcherEventPool pool{4096};
    MatchingEngineRouter restored{pool};

    BytesReader in{out.bytes()};
    ASSERT_TRUE(restored.read_snapshot(in));
    EXPECT_TRUE(in.exhausted());

    EXPECT_EQ(restored.symbol_count(), core.matching().symbol_count());
    EXPECT_EQ(restored.state_hash(), core.matching().state_hash())
        << "the books came back in a different shape";
    EXPECT_TRUE(restored.validate_internal_state());

    for (std::int32_t i = 0; i < kSymbolCount; ++i) {
        const std::int32_t symbol = kFirstSymbol + i;
        const OrderBook* expected = core.matching().book(symbol);
        const OrderBook* actual = restored.book(symbol);
        ASSERT_NE(expected, nullptr);
        ASSERT_NE(actual, nullptr);

        const std::vector<Order> expected_asks = expected->ask_orders();
        const std::vector<Order> actual_asks = actual->ask_orders();
        ASSERT_EQ(actual_asks.size(), expected_asks.size()) << "symbol " << symbol;
        for (std::size_t k = 0; k < expected_asks.size(); ++k) {
            EXPECT_EQ(actual_asks[k].state_hash(), expected_asks[k].state_hash())
                << "symbol " << symbol << ", ask " << k;
        }
    }
}

TEST_F(LoadedCore, TheOrderIdKeyIsNotInTheSnapshotAndCanChangeAtARestart) {
    BytesWriter out;
    core.matching().write_snapshot(out);

    MatcherEventPool pool{4096};
    MatchingEngineConfig keyed;
    keyed.order_id_hash_key = 0x5EED'0F1D'C0FF'EEULL;
    MatchingEngineRouter restored{pool, keyed};
    BytesReader in{out.bytes()};
    ASSERT_TRUE(restored.read_snapshot(in));
    EXPECT_TRUE(restored.validate_internal_state());
    EXPECT_EQ(restored.state_hash(), core.matching().state_hash());
    for (std::int32_t i = 0; i < kSymbolCount; ++i) {
        ASSERT_NE(restored.book(kFirstSymbol + i), nullptr);
        EXPECT_EQ(restored.book(kFirstSymbol + i)->id_hash_multiplier(),
                  BucketIdIndex::multiplier_for(keyed.order_id_hash_key))
            << "a book read from the snapshot is not under the router's key";
    }

    BytesWriter again;
    restored.write_snapshot(again);
    EXPECT_EQ(again.bytes(), out.bytes()) << "the key reached the snapshot";
}

TEST_F(LoadedCore, IcebergSlicesComeBackWithTheirOrders) {
    BytesWriter out;
    core.matching().write_snapshot(out);
    MatcherEventPool pool{4096};
    MatchingEngineRouter restored{pool};
    BytesReader in{out.bytes()};
    ASSERT_TRUE(restored.read_snapshot(in));

    std::size_t icebergs = 0;
    std::size_t refilled = 0;
    for (std::int32_t i = 0; i < kSymbolCount; ++i) {
        const std::int32_t symbol = kFirstSymbol + i;
        const OrderBook* expected = core.matching().book(symbol);
        const OrderBook* actual = restored.book(symbol);
        for (const auto& side : {expected->ask_orders(), expected->bid_orders()}) {
            for (const Order& order : side) {
                const std::optional<IcebergSlice> slice = expected->iceberg(order.order_id);
                EXPECT_EQ(actual->iceberg(order.order_id), slice) << order.order_id;
                if (slice.has_value()) {
                    ++icebergs;
                    refilled += order.filled > 0 ? 1U : 0U;
                }
            }
        }
    }
    EXPECT_GT(icebergs, 10U) << "the workload stopped making icebergs";
    EXPECT_GT(refilled, 0U) << "no iceberg in the snapshot had traded";
}

TEST_F(LoadedCore, PendingStopsAndTheLastPriceComeBackWithTheirBook) {
    BytesWriter out;
    core.matching().write_snapshot(out);
    MatcherEventPool pool{4096};
    MatchingEngineRouter restored{pool};
    BytesReader in{out.bytes()};
    ASSERT_TRUE(restored.read_snapshot(in));

    std::size_t pending = 0;
    for (std::int32_t i = 0; i < kSymbolCount; ++i) {
        const std::int32_t symbol = kFirstSymbol + i;
        const OrderBook* expected = core.matching().book(symbol);
        const OrderBook* actual = restored.book(symbol);
        EXPECT_GT(expected->last_trade_price(), 0) << "symbol " << symbol;
        EXPECT_EQ(actual->last_trade_price(), expected->last_trade_price());
        EXPECT_EQ(actual->stop_orders(), expected->stop_orders()) << "symbol " << symbol;
        pending += expected->stop_orders().size();
    }
    EXPECT_GT(pending, 10U) << "the workload left no stop waiting";
}

TEST_F(LoadedCore, TheTimeAndWhatExpiresComeBackWithTheirBook) {
    BytesWriter out;
    core.matching().write_snapshot(out);
    MatcherEventPool pool{4096};
    MatchingEngineRouter restored{pool};
    BytesReader in{out.bytes()};
    ASSERT_TRUE(restored.read_snapshot(in));

    std::size_t expiring = 0;
    for (std::int32_t i = 0; i < kSymbolCount; ++i) {
        const std::int32_t symbol = kFirstSymbol + i;
        const OrderBook* expected = core.matching().book(symbol);
        const OrderBook* actual = restored.book(symbol);
        EXPECT_EQ(expected->now(), 2'700);
        EXPECT_EQ(actual->now(), 2'700);
        EXPECT_EQ(actual->expiries(), expected->expiries()) << "symbol " << symbol;
        expiring += expected->expiries().size();
    }
    EXPECT_GT(expiring, 10U) << "the workload left nothing waiting to expire";
}

TEST(Snapshot, AnExpiryTheTimeHasPassedOrThatNamesNothingIsRefused) {
    MatcherEventPool pool{64};
    CoreSymbolSpecification spec{};
    spec.symbol_id = 7;
    spec.type = SymbolType::CURRENCY_EXCHANGE_PAIR;
    spec.base_currency = 1;
    spec.quote_currency = 2;
    spec.base_scale_k = 1;
    spec.quote_scale_k = 1;

    Order order{};
    order.order_id = 1;
    order.uid = 9;
    order.action = OrderAction::ASK;
    order.price = 100;
    order.size = 10;

    struct Case {
        std::int64_t now;
        std::int64_t id;
        std::int64_t expire_time;
        bool accepted;
    };
    for (const Case c : {Case{49, 1, 50, true}, Case{50, 1, 50, false}, Case{-1, 1, 50, false},
                         Case{0, 2, 50, false}}) {
        BytesWriter out;
        write_snapshot(out, spec);
        out.write_i8(0); // trading, before the orders
        out.write_i32(1);
        write_snapshot(out, order);
        out.write_i64(0); // a plain order: no slice
        out.write_i64(0);
        out.write_i64(0); // no last trade
        out.write_i32(0); // no stops
        out.write_i64(c.now);
        out.write_i32(1);
        out.write_i64(c.id);
        out.write_i64(c.expire_time);
        out.write_i8(0); // trading
        out.write_i64(0); // nothing traded
        write_no_mark_no_auction(out);

        OrderBook restored{spec, pool};
        BytesReader in{out.bytes()};
        EXPECT_EQ(read_snapshot(in, restored), c.accepted) << c.now << " " << c.id;
        if (c.accepted) {
            EXPECT_EQ(restored.now(), 49);
            EXPECT_EQ(restored.expire_time(1), 50);
        }
    }
}

TEST(Snapshot, AStopTheLastPriceHasAlreadyReachedIsRefused) {
    MatcherEventPool pool{64};
    CoreSymbolSpecification spec{};
    spec.symbol_id = 7;
    spec.type = SymbolType::CURRENCY_EXCHANGE_PAIR;
    spec.base_currency = 1;
    spec.quote_currency = 2;
    spec.base_scale_k = 1;
    spec.quote_scale_k = 1;

    for (const auto& [last, accepted] :
         {std::pair{std::int64_t{99}, true}, std::pair{std::int64_t{100}, false},
          std::pair{std::int64_t{-1}, false}}) {
        BytesWriter out;
        write_snapshot(out, spec);
        out.write_i8(0); // trading, before the orders
        out.write_i32(0); // no resting orders
        out.write_i64(last);
        out.write_i32(1);
        out.write_i64(5); // id
        out.write_i64(9); // uid
        out.write_i8(to_code(OrderAction::BID));
        out.write_i8(to_code(OrderType::STOP_LIMIT));
        out.write_i64(100); // trigger
        out.write_i64(101); // limit
        out.write_i64(3); // size
        out.write_i64(101); // reserve
        out.write_i64(0); // timestamp
        out.write_i8(0); // its own STP: none
        out.write_i8(0); // no flags
        out.write_i64(0); // no trail
        out.write_i64(0); // no tick yet
        out.write_i32(0); // nothing expires
        out.write_i8(0); // trading
        out.write_i64(0); // nothing traded
        write_no_mark_no_auction(out);

        OrderBook restored{spec, pool};
        BytesReader in{out.bytes()};
        EXPECT_EQ(read_snapshot(in, restored), accepted) << last;
        if (accepted) {
            EXPECT_EQ(restored.last_trade_price(), 99);
            ASSERT_EQ(restored.stop_orders().size(), 1U);
            EXPECT_EQ(restored.stop_orders()[0].stop_price, 100);
        }
    }
}

TEST(Snapshot, AMaintenanceMarginComesBackAndIsBounded) {
    CoreSymbolSpecification spec{};
    spec.symbol_id = 7;
    spec.type = SymbolType::FUTURES_CONTRACT;
    spec.base_scale_k = 1;
    spec.quote_scale_k = 1;
    spec.margin_buy = 100;
    spec.margin_sell = 100;
    spec.maintenance_margin_bps = 7'500;
    BytesWriter out;
    write_snapshot(out, spec);
    BytesReader in{out.bytes()};
    CoreSymbolSpecification restored;
    ASSERT_TRUE(read_snapshot(in, restored));
    EXPECT_EQ(restored, spec);

    // 70536 narrows to 5000 in sixteen bits, so the range is checked on the wire value.
    for (const std::int32_t bps : {-1, 10'001, 70'536}) {
        std::vector<std::byte> bytes{out.bytes().begin(), out.bytes().end()};
        // After the rate: seven rules (48 bytes), the group (1), futures fields (16), fee mode (1).
        BytesWriter rate;
        rate.write_i32(bps);
        std::copy(rate.bytes().begin(), rate.bytes().end(), bytes.end() - 70);
        BytesReader bad{bytes};
        CoreSymbolSpecification refused;
        EXPECT_FALSE(read_snapshot(bad, refused)) << bps;
    }
}

TEST(Snapshot, AStopThatCouldNotHaveBeenPlacedIsRefused) {
    MatcherEventPool pool{64};
    CoreSymbolSpecification spec{};
    spec.symbol_id = 7;
    spec.type = SymbolType::CURRENCY_EXCHANGE_PAIR;
    spec.base_currency = 1;
    spec.quote_currency = 2;
    spec.base_scale_k = 1;
    spec.quote_scale_k = 1;

    for (const auto& [type, size, trigger] :
         {std::tuple{OrderType::GTC, std::int64_t{3}, std::int64_t{100}},
          std::tuple{OrderType::STOP_LIMIT, std::int64_t{0}, std::int64_t{100}},
          std::tuple{OrderType::STOP_MARKET, std::int64_t{3}, std::int64_t{0}}}) {
        BytesWriter out;
        write_snapshot(out, spec);
        out.write_i8(0); // trading, before the orders
        out.write_i32(0);
        out.write_i64(0);
        out.write_i32(1);
        out.write_i64(5);
        out.write_i64(9);
        out.write_i8(to_code(OrderAction::BID));
        out.write_i8(to_code(type));
        out.write_i64(trigger);
        out.write_i64(101);
        out.write_i64(size);
        out.write_i64(101);
        out.write_i64(0);
        out.write_i8(0); // its own STP
        out.write_i8(0); // no flags
        out.write_i64(0); // no trail

        OrderBook restored{spec, pool};
        BytesReader in{out.bytes()};
        EXPECT_FALSE(read_snapshot(in, restored)) << name(type) << " " << size << " " << trigger;
    }
}

TEST(Snapshot, AStopListLongerThanItsBytesIsRefusedBeforeAnyIsRestored) {
    MatcherEventPool pool{64};
    CoreSymbolSpecification spec{};
    spec.symbol_id = 7;
    spec.type = SymbolType::CURRENCY_EXCHANGE_PAIR;
    spec.base_currency = 1;
    spec.quote_currency = 2;
    spec.base_scale_k = 1;
    spec.quote_scale_k = 1;

    BytesWriter out;
    write_snapshot(out, spec);
    out.write_i8(0); // trading, before the orders
    out.write_i32(0);
    out.write_i64(0);
    out.write_i32(2);
    out.write_i64(5);
    out.write_i64(9);
    out.write_i8(to_code(OrderAction::BID));
    out.write_i8(to_code(OrderType::STOP_LIMIT));
    out.write_i64(100);
    out.write_i64(101);
    out.write_i64(3);
    out.write_i64(101);
    out.write_i64(0);
    out.write_i8(0); // its own STP
    out.write_i8(0); // no flags
    out.write_i64(0); // no trail
    // Fewer bytes than the least a second record takes with the first: 2 x 59 in all.
    for (int i = 0; i < 2 * 59 - 68 - 1; ++i) {
        out.write_i8(0);
    }

    OrderBook restored{spec, pool};
    BytesReader in{out.bytes()};
    EXPECT_FALSE(read_snapshot(in, restored));
    EXPECT_TRUE(restored.stop_orders().empty());
}

TEST(Snapshot, ABookWithASliceLargerThanWhatIsLeftIsRefused) {
    MatcherEventPool pool{64};
    CoreSymbolSpecification spec{};
    spec.symbol_id = 7;
    spec.type = SymbolType::CURRENCY_EXCHANGE_PAIR;
    spec.base_currency = 1;
    spec.quote_currency = 2;
    spec.base_scale_k = 1;
    spec.quote_scale_k = 1;
    OrderBook book{spec, pool};

    Order order{};
    order.order_id = 1;
    order.uid = 9;
    order.action = OrderAction::ASK;
    order.price = 100;
    order.size = 10;

    for (const auto& [slice, accepted] :
         {std::pair{IcebergSlice{.display_size = 4, .visible = 3}, true},
          std::pair{IcebergSlice{.display_size = 4, .visible = 11}, false},
          std::pair{IcebergSlice{.display_size = 4, .visible = 0}, false},
          std::pair{IcebergSlice{.display_size = 0, .visible = 3}, false}}) {
        BytesWriter out;
        write_snapshot(out, spec);
        out.write_i8(0); // trading, before the orders
        out.write_i32(1);
        write_snapshot(out, order);
        out.write_i64(slice.display_size);
        out.write_i64(slice.visible);
        out.write_i64(0); // no last trade
        out.write_i32(0); // no stops
        out.write_i64(0); // no tick yet
        out.write_i32(0); // nothing expires
        out.write_i8(0); // trading
        out.write_i64(0); // nothing traded
        write_no_mark_no_auction(out);

        OrderBook restored{spec, pool};
        BytesReader in{out.bytes()};
        EXPECT_EQ(read_snapshot(in, restored), accepted) << slice.visible;
        if (accepted) {
            EXPECT_EQ(restored.iceberg(1), slice);
        }
    }
}

TEST(Snapshot, ABookThatClaimsMoreOrdersThanItHoldsIsRefusedBeforeAnyIsPlaced) {
    MatcherEventPool pool{64};
    CoreSymbolSpecification spec{};
    spec.symbol_id = 7;
    spec.type = SymbolType::CURRENCY_EXCHANGE_PAIR;
    spec.base_currency = 1;
    spec.quote_currency = 2;
    spec.base_scale_k = 1;
    spec.quote_scale_k = 1;

    Order order{};
    order.order_id = 1;
    order.uid = 9;
    order.action = OrderAction::ASK;
    order.price = 100;
    order.size = 10;

    BytesWriter out;
    write_snapshot(out, spec);
    out.write_i8(0); // trading, before the orders
    out.write_i32(2);
    write_snapshot(out, order);
    out.write_i64(0);
    out.write_i64(0);
    for (int i = 0; i < 60; ++i) {
        out.write_i8(0);
    }

    OrderBook restored{spec, pool};
    BytesReader in{out.bytes()};
    EXPECT_FALSE(read_snapshot(in, restored));
    EXPECT_EQ(restored.order_count(), 0U);
}

TEST_F(LoadedCore, ASnapshotTakenWithATransferHalfArrivedKeepsIt) {
    AddSymbolsCommand add;
    add.symbols.push_back(symbol_at(0));
    const std::vector<BinaryFrame> frames = split_into_frames(pack_payload(serialize(add)));
    ASSERT_GT(frames.size(), 1U) << "a single-frame transfer would not test anything";

    for (std::size_t i = 0; i + 1 < frames.size(); ++i) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::BINARY_DATA_COMMAND;
        cmd.user_cookie = 4242;
        cmd.symbol = 0;
        cmd.order_id = frames[i].words[0];
        cmd.price = frames[i].words[1];
        cmd.reserve_bid_price = frames[i].words[2];
        cmd.size = frames[i].words[3];
        cmd.uid = frames[i].words[4];
        submit(cmd);
    }

    BytesWriter out;
    core.risk().write_snapshot(out);

    SymbolSpecificationProvider symbols;
    UserProfileService users;
    RiskEngine restored{symbols, users};
    BytesReader in{out.bytes()};
    ASSERT_TRUE(restored.read_snapshot(in));

    EXPECT_EQ(restored.state_hash(), core.risk().state_hash())
        << "the half-arrived transfer did not survive";
}

TEST_F(LoadedCore, ASnapshotFromADifferentlyShapedCoreIsRefused) {
    BytesWriter out;
    core.risk().write_snapshot(out);

    SymbolSpecificationProvider symbols;
    UserProfileService users;
    RiskEngine other_shape{symbols, users, RiskEngineConfig{}, ShardSpec::of(1, 4)};

    BytesReader in{out.bytes()};
    EXPECT_FALSE(other_shape.read_snapshot(in))
        << "a file for one sharding was loaded into another";
}

TEST(Snapshot, AShardsFileGoesBackToThatShardAndNowhereElse) {
    // A non-zero shard: with shard zero, a header that recorded no sharding would still match.
    SymbolSpecificationProvider written_symbols;
    UserProfileService written_users;
    RiskEngine writer{written_symbols, written_users, RiskEngineConfig{}, ShardSpec::of(1, 4)};

    OrderCommand add{};
    add.command = OrderCommandType::ADD_USER;
    add.uid = 401; // 401 & 3 == 1, so this shard owns it
    writer.pre_process(add);
    ASSERT_EQ(add.result_code, CommandResultCode::SUCCESS);

    BytesWriter out;
    writer.write_snapshot(out);

    {
        SymbolSpecificationProvider symbols;
        UserProfileService users;
        RiskEngine same_shard{symbols, users, RiskEngineConfig{}, ShardSpec::of(1, 4)};
        BytesReader in{out.bytes()};
        EXPECT_TRUE(same_shard.read_snapshot(in)) << "a shard refused its own file";
        EXPECT_EQ(users.profile_count(), 1U);
    }
    {
        SymbolSpecificationProvider symbols;
        UserProfileService users;
        RiskEngine another_shard{symbols, users, RiskEngineConfig{}, ShardSpec::of(3, 4)};
        BytesReader in{out.bytes()};
        EXPECT_FALSE(another_shard.read_snapshot(in)) << "shard 3 loaded a file written by shard 1";
    }
    {
        SymbolSpecificationProvider symbols;
        UserProfileService users;
        RiskEngine unsharded{symbols, users};
        BytesReader in{out.bytes()};
        EXPECT_FALSE(unsharded.read_snapshot(in))
            << "an unsharded core loaded one shard's worth of users and called it whole";
    }
}

TEST_F(LoadedCore, ATruncatedEngineSnapshotIsRefused) {
    BytesWriter out;
    core.matching().write_snapshot(out);

    for (const std::size_t divisor : {2U, 3U, 4U, 8U}) {
        MatcherEventPool pool{4096};
        MatchingEngineRouter restored{pool};
        BytesReader in{std::span{out.bytes()}.first(out.bytes().size() / divisor)};
        EXPECT_FALSE(restored.read_snapshot(in)) << "accepted a file cut at 1/" << divisor;
    }
}

TEST(Snapshot, ABooksStatusAndItsSymbolsRulesComeBack) {
    MatcherEventPool pool{64};
    CoreSymbolSpecification spec{};
    spec.symbol_id = 7;
    spec.type = SymbolType::CURRENCY_EXCHANGE_PAIR;
    spec.base_currency = 1;
    spec.quote_currency = 2;
    spec.base_scale_k = 1;
    spec.quote_scale_k = 1;
    spec.max_order_size = 9;
    spec.max_order_notional = 900;
    spec.min_price = 3;
    spec.max_price = 300;
    spec.band_bps = 500;
    spec.max_orders = 40;

    OrderBook book{spec, pool};
    OrderCommand status{};
    status.command = OrderCommandType::SET_SYMBOL_STATUS;
    status.symbol = 7;
    status.size = to_code(SymbolStatus::CLOSED);
    ASSERT_EQ(book.process(status), CommandResultCode::SUCCESS);

    BytesWriter out;
    write_snapshot(out, spec);
    write_snapshot(out, book);
    BytesReader in{out.bytes()};
    CoreSymbolSpecification restored_spec;
    ASSERT_TRUE(read_snapshot(in, restored_spec));
    EXPECT_EQ(restored_spec, spec);
    OrderBook restored{restored_spec, pool};
    ASSERT_TRUE(read_snapshot(in, restored));
    EXPECT_EQ(restored.status(), SymbolStatus::CLOSED);
    EXPECT_EQ(restored.state_hash(), book.state_hash());

    std::vector<std::byte> bytes{out.bytes().begin(), out.bytes().end()};
    constexpr std::ptrdiff_t kAfterStatus = 8 + 8 + 4 + 5 * 8;
    *(bytes.end() - kAfterStatus - 1) = std::byte{7};
    BytesReader bad{bytes};
    CoreSymbolSpecification again;
    ASSERT_TRUE(read_snapshot(bad, again));
    OrderBook refused{again, pool};
    EXPECT_FALSE(read_snapshot(bad, refused));
}

CoreSymbolSpecification plain_symbol() {
    CoreSymbolSpecification spec{};
    spec.symbol_id = 7;
    spec.type = SymbolType::CURRENCY_EXCHANGE_PAIR;
    spec.base_currency = 1;
    spec.quote_currency = 2;
    spec.base_scale_k = 1;
    spec.quote_scale_k = 1;
    return spec;
}

OrderCommand book_command(OrderCommandType type, std::int64_t size = 0, std::int64_t price = 0) {
    OrderCommand cmd{};
    cmd.command = type;
    cmd.symbol = 7;
    cmd.size = size;
    cmd.price = price;
    return cmd;
}

OrderCommand book_order(std::int64_t id,
                        OrderAction action,
                        std::int64_t price,
                        std::int64_t size,
                        std::int64_t display = 0) {
    OrderCommand cmd = book_command(OrderCommandType::PLACE_ORDER, size, price);
    cmd.result_code = CommandResultCode::VALID_FOR_MATCHING_ENGINE;
    cmd.order_type = OrderType::GTC;
    cmd.order_id = id;
    cmd.uid = action == OrderAction::BID ? 20 : 30;
    cmd.action = action;
    cmd.reserve_bid_price = action == OrderAction::BID ? price : 0;
    cmd.display_size = display;
    cmd.timestamp = id;
    return cmd;
}

TEST(Snapshot, ACrossedAuctionBookComesBackCrossedAndUncrossesAlike) {
    MatcherEventPool pool{256};
    const CoreSymbolSpecification spec = plain_symbol();
    OrderBook book{spec, pool};
    OrderCommand halt = book_command(OrderCommandType::SET_VOLATILITY_HALT, 50, 200);
    halt.order_id = 10;
    ASSERT_EQ(book.process(halt), CommandResultCode::SUCCESS);
    for (OrderCommand cmd :
         {book_order(1, OrderAction::ASK, 1'000, 1), book_order(2, OrderAction::BID, 1'000, 1)}) {
        ASSERT_EQ(book.process(cmd), CommandResultCode::SUCCESS);
        pool.release_chain(cmd.matcher_event);
    }
    OrderCommand auction =
        book_command(OrderCommandType::SET_SYMBOL_STATUS, to_code(SymbolStatus::AUCTION));
    ASSERT_EQ(book.process(auction), CommandResultCode::SUCCESS);
    for (OrderCommand cmd :
         {book_order(3, OrderAction::ASK, 990, 20, /*display=*/4),
          book_order(4, OrderAction::ASK, 1'002, 5), book_order(5, OrderAction::BID, 1'010, 8),
          book_order(6, OrderAction::BID, 995, 6)}) {
        ASSERT_EQ(book.process(cmd), CommandResultCode::SUCCESS);
        ASSERT_EQ(cmd.matcher_event, kNoEvent) << "nothing trades in an auction";
    }
    ASSERT_GT(book.clearing_point().volume, 0) << "the book crosses";

    BytesWriter out;
    write_snapshot(out, spec);
    write_snapshot(out, book);
    BytesReader in{out.bytes()};
    CoreSymbolSpecification restored_spec;
    ASSERT_TRUE(read_snapshot(in, restored_spec));
    OrderBook restored{restored_spec, pool};
    ASSERT_TRUE(read_snapshot(in, restored));
    EXPECT_TRUE(in.exhausted());
    EXPECT_EQ(restored.status(), SymbolStatus::AUCTION);
    EXPECT_EQ(restored.auction(), book.auction());
    EXPECT_EQ(restored.iceberg(3), book.iceberg(3));
    EXPECT_EQ(restored.clearing_point().price, book.clearing_point().price);
    EXPECT_EQ(restored.clearing_point().volume, book.clearing_point().volume);
    EXPECT_EQ(restored.state_hash(), book.state_hash());

    OrderCommand a = book_command(OrderCommandType::UNCROSS, to_code(SymbolStatus::TRADING));
    OrderCommand b = a;
    ASSERT_EQ(book.process(a), CommandResultCode::SUCCESS);
    ASSERT_EQ(restored.process(b), CommandResultCode::SUCCESS);
    EXPECT_EQ(book.state_hash(), restored.state_hash());
    EXPECT_EQ(restored.status(), SymbolStatus::TRADING);
}

TEST(Snapshot, AnAuctionStateOutOfItsRangeIsRefused) {
    MatcherEventPool pool{64};
    const CoreSymbolSpecification spec = plain_symbol();
    for (const auto& [bps, auction_ns, accepted] :
         {std::tuple{std::int32_t{100}, std::int64_t{50}, true},
          std::tuple{std::int32_t{10'001}, std::int64_t{50}, false},
          std::tuple{std::int32_t{-1}, std::int64_t{50}, false},
          std::tuple{std::int32_t{100}, std::int64_t{-1}, false}}) {
        BytesWriter out;
        out.write_i8(0); // trading, before the orders
        out.write_i32(0); // no orders
        out.write_i64(0); // no last trade
        out.write_i32(0); // no stops
        out.write_i64(0); // no tick yet
        out.write_i32(0); // nothing expires
        out.write_i8(0); // trading
        out.write_i64(0); // nothing traded
        out.write_i64(0); // no mark
        out.write_i32(bps);
        out.write_i64(auction_ns);
        for (int i = 0; i < 4; ++i) {
            out.write_i64(0);
        }
        OrderBook restored{spec, pool};
        BytesReader in{out.bytes()};
        EXPECT_EQ(read_book_orders(in, restored), accepted) << bps << " " << auction_ns;
        if (accepted) {
            EXPECT_EQ(restored.auction().halt_bps, 100);
            EXPECT_EQ(restored.auction().halt_auction_ns, 50);
        }
    }
}

OrderCommand flagged_order(std::int64_t id,
                           OrderAction action,
                           std::int64_t price,
                           std::int64_t size,
                           std::uint8_t flags) {
    OrderCommand cmd = book_order(id, action, price, size);
    cmd.order_flags = flags;
    return cmd;
}

TEST(Snapshot, ABookInAnAuctionRestoresItsOrdersWithTheirFlags) {
    const std::uint8_t both = order_flags::kReduceOnly | order_flags::kDay;
    for (const SymbolStatus status : {SymbolStatus::AUCTION, SymbolStatus::HALTED}) {
        MatcherEventPool pool{256};
        const CoreSymbolSpecification spec = plain_symbol();
        OrderBook book{spec, pool};
        const auto process = [&book, &pool](OrderCommand cmd) {
            const CommandResultCode code = book.process(cmd);
            pool.release_chain(cmd.matcher_event);
            return code;
        };
        ASSERT_EQ(process(flagged_order(1, OrderAction::ASK, 1'010, 4, order_flags::kDay)),
                  CommandResultCode::SUCCESS);
        ASSERT_EQ(process(flagged_order(2, OrderAction::BID, 990, 5, order_flags::kReduceOnly)),
                  CommandResultCode::SUCCESS);
        ASSERT_EQ(process(book_command(OrderCommandType::SET_SYMBOL_STATUS,
                                       to_code(SymbolStatus::AUCTION))),
                  CommandResultCode::SUCCESS);
        ASSERT_EQ(process(flagged_order(3, OrderAction::BID, 1'020, 6, order_flags::kDay)),
                  CommandResultCode::SUCCESS);
        ASSERT_EQ(process(flagged_order(4, OrderAction::ASK, 980, 2, order_flags::kReduceOnly)),
                  CommandResultCode::SUCCESS);
        ASSERT_EQ(process(flagged_order(5, OrderAction::ASK, 1'000, 3, both)),
                  CommandResultCode::SUCCESS);
        ASSERT_EQ(process(book_order(6, OrderAction::BID, 995, 1)), CommandResultCode::SUCCESS);
        ASSERT_TRUE(book.find_order(3)->day()) << "placed in the auction";
        ASSERT_TRUE(book.find_order(4)->reduce_only()) << "placed in the auction";
        if (status != SymbolStatus::AUCTION) {
            ASSERT_EQ(process(book_command(OrderCommandType::SET_SYMBOL_STATUS, to_code(status))),
                      CommandResultCode::SUCCESS);
        }
        ASSERT_EQ(book.status(), status);

        BytesWriter out;
        write_snapshot(out, book);
        BytesReader in{out.bytes()};
        OrderBook restored{spec, pool};
        ASSERT_TRUE(read_snapshot(in, restored)) << name(status);
        EXPECT_TRUE(in.exhausted()) << name(status);
        EXPECT_EQ(restored.status(), status);
        ASSERT_EQ(restored.order_count(), 6U) << name(status);
        const std::vector<std::pair<std::int64_t, std::uint8_t>> expected{
            {1, order_flags::kDay},
            {2, order_flags::kReduceOnly},
            {3, order_flags::kDay},
            {4, order_flags::kReduceOnly},
            {5, both},
            {6, std::uint8_t{0}}};
        for (const auto& [id, flags] : expected) {
            const std::optional<Order> order = restored.find_order(id);
            ASSERT_TRUE(order.has_value()) << name(status) << " order " << id;
            EXPECT_EQ(order->flags, flags) << name(status) << " order " << id;
        }
        EXPECT_EQ(restored.state_hash(), book.state_hash()) << name(status);
        EXPECT_TRUE(restored.validate_internal_state()) << name(status);

        EventChain chain;
        restored.end_of_day(chain);
        pool.release_chain(chain.head());
        EXPECT_FALSE(restored.find_order(1).has_value()) << name(status);
        EXPECT_FALSE(restored.find_order(3).has_value()) << name(status);
        EXPECT_FALSE(restored.find_order(5).has_value()) << name(status);
        EXPECT_EQ(restored.order_count(), 3U) << name(status);
    }
}

void write_book_as_before(BytesWriter& out, const OrderBook& book) {
    write_snapshot(out, book.symbol_spec());
    out.write_i8(to_code(book.status()));

    const std::vector<Order> asks = book.ask_orders();
    const std::vector<Order> bids = book.bid_orders();
    const auto write_with_slice = [&](const Order& order) {
        write_snapshot(out, order);
        const IcebergSlice slice = book.iceberg(order.order_id).value_or(IcebergSlice{});
        out.write_i64(slice.display_size);
        out.write_i64(slice.visible);
    };
    out.write_i32(static_cast<std::int32_t>(asks.size() + bids.size()));
    for (const Order& order : asks) {
        write_with_slice(order);
    }
    for (const Order& order : bids) {
        write_with_slice(order);
    }

    out.write_i64(book.last_trade_price());
    const std::vector<StopOrder> stops = book.stop_orders();
    out.write_i32(static_cast<std::int32_t>(stops.size()));
    for (const StopOrder& stop : stops) {
        out.write_i64(stop.order_id);
        out.write_i64(stop.uid);
        out.write_i8(to_code(stop.action));
        out.write_i8(to_code(stop.type));
        out.write_i64(stop.stop_price);
        out.write_i64(stop.price);
        out.write_i64(stop.size);
        out.write_i64(stop.reserve_bid_price);
        out.write_i64(stop.timestamp);
        out.write_i8(to_code(stop.stp));
        out.write_i8(static_cast<std::int8_t>(stop.flags));
        out.write_i64(stop.trail);
    }

    out.write_i64(book.now());
    const std::vector<OrderExpiry> expiries = book.expiries();
    out.write_i32(static_cast<std::int32_t>(expiries.size()));
    for (const OrderExpiry& expiry : expiries) {
        out.write_i64(expiry.order_id);
        out.write_i64(expiry.expire_time);
    }

    out.write_i8(to_code(book.status()));
    out.write_i64(book.trade_seq());
    out.write_i64(book.mark_price());

    const AuctionState& auction = book.auction();
    out.write_i32(auction.halt_bps);
    out.write_i64(auction.halt_auction_ns);
    out.write_i64(auction.reference_every_ns);
    out.write_i64(auction.reference_price);
    out.write_i64(auction.reference_time);
    out.write_i64(auction.auction_end);
}

TEST(Snapshot, ABookIsWrittenAsBeforeWithIcebergsOnBothSides) {
    MatcherEventPool pool{256};
    const CoreSymbolSpecification spec = plain_symbol();
    OrderBook book{spec, pool};
    const auto process = [&book, &pool](OrderCommand cmd) {
        const CommandResultCode code = book.process(cmd);
        pool.release_chain(cmd.matcher_event);
        return code;
    };

    BytesWriter empty_before;
    write_book_as_before(empty_before, book);
    BytesWriter empty_now;
    write_snapshot(empty_now, book);
    EXPECT_EQ(empty_now.bytes(), empty_before.bytes()) << "an empty book";

    ASSERT_EQ(process(book_order(1, OrderAction::ASK, 1'000, 1)), CommandResultCode::SUCCESS);
    OrderCommand take = book_order(2, OrderAction::BID, 1'000, 1);
    take.order_type = OrderType::IOC;
    ASSERT_EQ(process(take), CommandResultCode::SUCCESS);
    ASSERT_EQ(book.last_trade_price(), 1'000);
    OrderCommand halt = book_command(OrderCommandType::SET_VOLATILITY_HALT, 50, 500);
    halt.order_id = 10;
    ASSERT_EQ(process(halt), CommandResultCode::SUCCESS);
    OrderCommand mark = book_command(OrderCommandType::SET_MARK_PRICE, 0, 1'001);
    mark.result_code = CommandResultCode::SUCCESS;
    ASSERT_EQ(process(mark), CommandResultCode::SUCCESS);

    ASSERT_EQ(process(book_order(10, OrderAction::ASK, 1'010, 30, /*display=*/5)),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(process(book_order(11, OrderAction::ASK, 1'010, 7)), CommandResultCode::SUCCESS);
    OrderCommand expiring = book_order(12, OrderAction::ASK, 1'020, 12, /*display=*/4);
    expiring.expire_time = 5'000;
    ASSERT_EQ(process(expiring), CommandResultCode::SUCCESS);
    ASSERT_EQ(process(book_order(13, OrderAction::BID, 990, 25, /*display=*/6)),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(process(flagged_order(14, OrderAction::BID, 985, 3, order_flags::kDay)),
              CommandResultCode::SUCCESS);
    ASSERT_EQ(process(flagged_order(15, OrderAction::BID, 990, 9, order_flags::kReduceOnly)),
              CommandResultCode::SUCCESS);
    OrderCommand stop_bid = book_order(16, OrderAction::BID, 1'045, 2);
    stop_bid.order_type = OrderType::STOP_LIMIT;
    stop_bid.stop_price = 1'040;
    ASSERT_EQ(process(stop_bid), CommandResultCode::SUCCESS);
    OrderCommand stop_ask = book_order(17, OrderAction::ASK, 955, 2);
    stop_ask.order_type = OrderType::STOP_LIMIT;
    stop_ask.stop_price = 960;
    ASSERT_EQ(process(stop_ask), CommandResultCode::SUCCESS);
    OrderCommand into_slice = book_order(18, OrderAction::BID, 1'010, 3);
    into_slice.order_type = OrderType::IOC;
    ASSERT_EQ(process(into_slice), CommandResultCode::SUCCESS);
    ASSERT_EQ(book.iceberg(10), (IcebergSlice{.display_size = 5, .visible = 2}));
    ASSERT_EQ(book.stop_orders().size(), 2U);
    ASSERT_EQ(book.order_count(), 6U);

    BytesWriter before;
    write_book_as_before(before, book);
    BytesWriter now;
    write_snapshot(now, book);
    EXPECT_EQ(now.bytes(), before.bytes());

    BytesWriter reused{std::vector<std::byte>(4'096, std::byte{0x5A})};
    write_snapshot(reused, book);
    EXPECT_EQ(reused.bytes(), before.bytes());

    ASSERT_EQ(
        process(book_command(OrderCommandType::SET_SYMBOL_STATUS, to_code(SymbolStatus::AUCTION))),
        CommandResultCode::SUCCESS);
    ASSERT_EQ(process(book_order(19, OrderAction::BID, 1'015, 8, /*display=*/2)),
              CommandResultCode::SUCCESS);
    BytesWriter auction_before;
    write_book_as_before(auction_before, book);
    BytesWriter auction_now;
    write_snapshot(auction_now, book);
    EXPECT_EQ(auction_now.bytes(), auction_before.bytes()) << "in an auction";
}

TEST(Snapshot, AClassDiscountComesBack) {
    ExchangeCore core;
    const auto discount = [&core](std::int32_t account_class, std::int32_t bps) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::SET_ACCOUNT_CLASS_RULES;
        cmd.symbol = account_class;
        cmd.order_id = -1;
        cmd.reserve_bid_price = RiskEngine::pack_class_word(AccountMode::TRADE, bps);
        core.process_service(cmd);
        return cmd.result_code;
    };
    ASSERT_EQ(discount(3, 2'500), CommandResultCode::SUCCESS);
    ASSERT_EQ(discount(5, 10'000), CommandResultCode::SUCCESS);
    BytesWriter out;
    core.risk().write_snapshot(out);

    {
        SymbolSpecificationProvider symbols;
        UserProfileService users;
        RiskEngine restored{symbols, users};
        BytesReader in{out.bytes()};
        ASSERT_TRUE(restored.read_snapshot(in));
        EXPECT_TRUE(in.exhausted());
        EXPECT_EQ(restored.account_class_rules(3).fee_discount_bps, 2'500);
        EXPECT_EQ(restored.account_class_rules(5).fee_discount_bps, 10'000);
        EXPECT_EQ(restored.account_class_rules(4).fee_discount_bps, 0);
        EXPECT_EQ(restored.state_hash(), core.risk().state_hash());
    }

    // The last discount ends just before the trade prices' count.
    constexpr std::ptrdiff_t kTradePricesCount = 4;
    for (const std::int32_t wrong : {10'001, 0, -1}) {
        BytesWriter tail;
        tail.write_i32(wrong);
        std::vector<std::byte> bytes = out.bytes();
        const auto size = static_cast<std::ptrdiff_t>(tail.bytes().size());
        ASSERT_GE(static_cast<std::ptrdiff_t>(bytes.size()), size + kTradePricesCount);
        std::copy(tail.bytes().begin(), tail.bytes().end(), bytes.end() - kTradePricesCount - size);
        SymbolSpecificationProvider symbols;
        UserProfileService users;
        RiskEngine restored{symbols, users};
        BytesReader in{bytes};
        EXPECT_FALSE(restored.read_snapshot(in)) << wrong;
    }
}

struct RiskTail {
    using Entries = std::vector<std::pair<std::int32_t, std::int64_t>>;
    Entries marks{};
    Entries insurance{};
    Entries fees{};
    std::vector<std::int32_t> classes{};
    Entries funding{};
    std::vector<std::pair<std::int32_t, std::int32_t>> discounts{};
    Entries trade_prices{};
};

void write_entries(BytesWriter& out, const RiskTail::Entries& entries) {
    out.write_i32(static_cast<std::int32_t>(entries.size()));
    for (const auto& [key, value] : entries) {
        out.write_i32(key);
        out.write_i64(value);
    }
}

/// An empty core's risk snapshot ends with its last sections all empty: 36 bytes of zeros.
bool risk_snapshot_reads(const RiskTail& tail) {
    ExchangeCore core;
    BytesWriter out;
    core.risk().write_snapshot(out);
    std::vector<std::byte> bytes = out.bytes();
    constexpr std::ptrdiff_t kEmptyTail = 4 + 4 + 8 + 4 + 4 + 4 + 4 + 4;
    EXPECT_GE(static_cast<std::ptrdiff_t>(bytes.size()), kEmptyTail);
    EXPECT_TRUE(std::all_of(bytes.end() - kEmptyTail, bytes.end(), [](std::byte b) {
        return b == std::byte{0};
    })) << "the risk snapshot's last sections are not where this test expects them";
    bytes.erase(bytes.end() - kEmptyTail, bytes.end());

    BytesWriter own;
    write_entries(own, tail.marks);
    write_entries(own, tail.insurance);
    own.write_i64(0); // the insurance transactions
    write_entries(own, tail.fees);
    own.write_i32(static_cast<std::int32_t>(tail.classes.size()));
    for (const std::int32_t index : tail.classes) {
        own.write_i32(index);
        own.write_i64(1); // groups
        own.write_i64(5); // most open orders
        own.write_i64(0); // most position
        own.write_i8(to_code(AccountMode::TRADE));
    }
    write_entries(own, tail.funding);
    own.write_i32(static_cast<std::int32_t>(tail.discounts.size()));
    for (const auto& [index, bps] : tail.discounts) {
        own.write_i32(index);
        own.write_i32(bps);
    }
    write_entries(own, tail.trade_prices);
    bytes.insert(bytes.end(), own.bytes().begin(), own.bytes().end());

    SymbolSpecificationProvider symbols;
    UserProfileService users;
    RiskEngine restored{symbols, users};
    BytesReader in{bytes};
    return restored.read_snapshot(in) && in.exhausted();
}

TEST(Snapshot, ARiskSnapshotWithAClassOrAKeyTwiceOrAPriceThatIsNotPositiveIsRefused) {
    ASSERT_TRUE(risk_snapshot_reads({})) << "the empty sections as written";
    const RiskTail good{.marks = {{241, 100}, {242, 5}},
                        .insurance = {{15, 40}},
                        .fees = {{11, 2}, {15, 9}},
                        .classes = {3, 4},
                        .funding = {{242, 3}},
                        .discounts = {{3, 100}, {4, 200}},
                        .trade_prices = {{241, 7}, {242, 1}}};
    ASSERT_TRUE(risk_snapshot_reads(good)) << "a tail an engine could have written";

    for (const std::int64_t price :
         {std::int64_t{0}, std::int64_t{-1}, std::numeric_limits<std::int64_t>::min()}) {
        RiskTail mark = good;
        mark.marks[1].second = price;
        EXPECT_FALSE(risk_snapshot_reads(mark)) << "mark " << price;
        RiskTail traded = good;
        traded.trade_prices[0].second = price;
        EXPECT_FALSE(risk_snapshot_reads(traded)) << "trade price " << price;
    }

    RiskTail marks = good;
    marks.marks[1].first = 241;
    EXPECT_FALSE(risk_snapshot_reads(marks)) << "a mark twice";
    RiskTail insurance = good;
    insurance.insurance.emplace_back(15, 1);
    EXPECT_FALSE(risk_snapshot_reads(insurance)) << "an insurance fund twice";
    RiskTail fees = good;
    fees.fees[1].first = 11;
    EXPECT_FALSE(risk_snapshot_reads(fees)) << "a currency's fees twice";
    RiskTail funding = good;
    funding.funding.emplace_back(242, 4);
    EXPECT_FALSE(risk_snapshot_reads(funding)) << "a funding number twice";
    RiskTail traded = good;
    traded.trade_prices[1].first = 241;
    EXPECT_FALSE(risk_snapshot_reads(traded)) << "a trade price twice";
    RiskTail classes = good;
    classes.classes = {3, 3};
    EXPECT_FALSE(risk_snapshot_reads(classes)) << "a class's rules twice";
    RiskTail discounts = good;
    discounts.discounts = {{3, 100}, {3, 200}};
    EXPECT_FALSE(risk_snapshot_reads(discounts)) << "a class's discount twice";
}

} // namespace
} // namespace oeme::core
