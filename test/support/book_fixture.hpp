// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/book/order_book_lean.hpp"
#include "oeme/core/book/order_book_naive.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <optional>
#include <vector>

namespace oeme::core {

class KeyedLeanBook : public OrderBookLean {
public:
    static constexpr std::uint64_t kKey = 0x5EED'0F1D'C0FF'EEULL;

    KeyedLeanBook(const CoreSymbolSpecification& spec, MatcherEventPool& pool)
        : OrderBookLean{spec, pool, kExpectedRestingOrders, kKey} {}
};

} // namespace oeme::core

namespace oeme::core::testing {

inline constexpr std::int32_t kSymbolId = 241;

inline CoreSymbolSpecification spot_symbol() {
    return CoreSymbolSpecification{
        .base_scale_k = 1'000'000,
        .quote_scale_k = 10'000,
        .taker_fee = 1'900,
        .maker_fee = 700,
        .symbol_id = kSymbolId,
        .base_currency = 11,
        .quote_currency = 15,
        .type = SymbolType::CURRENCY_EXCHANGE_PAIR,
    };
}

inline CoreSymbolSpecification futures_symbol() {
    CoreSymbolSpecification spec = spot_symbol();
    spec.type = SymbolType::FUTURES_CONTRACT;
    spec.quote_scale_k = 1;
    spec.margin_buy = 10'000;
    spec.margin_sell = 10'000;
    return spec;
}

struct Level {
    std::int64_t price;
    std::int64_t volume;
    std::int64_t orders;

    friend bool operator==(const Level&, const Level&) = default;
};

template <typename Book>
class BookFixture : public ::testing::Test {
protected:
    MatcherEventPool pool{4096};
    CoreSymbolSpecification spec = spot_symbol();
    Book book{spec, pool};

    std::vector<MatcherTradeEvent> events;

    CommandResultCode run(OrderCommand& cmd) {
        const CommandResultCode code = book.process(cmd);
        events.clear();
        for (EventRef ref = cmd.matcher_event; ref != kNoEvent; ref = pool[ref].next) {
            events.push_back(pool[ref]);
        }
        EXPECT_TRUE(book.validate_internal_state()) << "after " << name(cmd.command);
        EXPECT_TRUE(validate_chain(pool, cmd.matcher_event)) << "after " << name(cmd.command);
        return code;
    }

    /// Runs without the per-command validation, which would make a bulk workload quadratic.
    CommandResultCode run_unchecked(OrderCommand& cmd) { return book.process(cmd); }

    CommandResultCode place(std::int64_t id,
                            std::int64_t uid,
                            OrderAction action,
                            std::int64_t price,
                            std::int64_t size,
                            OrderType type = OrderType::GTC,
                            std::int64_t reserve = 0) {
        OrderCommand cmd = place_command(id, uid, action, price, size, type, reserve);
        return run(cmd);
    }

    static OrderCommand place_command(std::int64_t id,
                                      std::int64_t uid,
                                      OrderAction action,
                                      std::int64_t price,
                                      std::int64_t size,
                                      OrderType type = OrderType::GTC,
                                      std::int64_t reserve = 0) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.result_code = CommandResultCode::VALID_FOR_MATCHING_ENGINE;
        cmd.order_id = id;
        cmd.uid = uid;
        cmd.symbol = kSymbolId;
        cmd.action = action;
        cmd.order_type = type;
        cmd.price = price;
        cmd.size = size;
        cmd.reserve_bid_price = reserve;
        return cmd;
    }

    CommandResultCode cancel(std::int64_t id, std::int64_t uid) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::CANCEL_ORDER;
        cmd.order_id = id;
        cmd.uid = uid;
        cmd.symbol = kSymbolId;
        return run(cmd);
    }

    CommandResultCode reduce(std::int64_t id, std::int64_t uid, std::int64_t size) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::REDUCE_ORDER;
        cmd.order_id = id;
        cmd.uid = uid;
        cmd.symbol = kSymbolId;
        cmd.size = size;
        return run(cmd);
    }

    void rebuild_book() { book = Book{spec, pool}; }

    [[nodiscard]] std::optional<Order> order(std::int64_t id) const { return book.find_order(id); }

    CommandResultCode move_to(std::int64_t id, std::int64_t uid, std::int64_t price) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::MOVE_ORDER;
        cmd.order_id = id;
        cmd.uid = uid;
        cmd.symbol = kSymbolId;
        cmd.price = price;
        return run(cmd);
    }

    [[nodiscard]] std::vector<Level> asks(std::int32_t depth = 25) const {
        return levels(depth, /*ask_side=*/true);
    }

    [[nodiscard]] std::vector<Level> bids(std::int32_t depth = 25) const {
        return levels(depth, /*ask_side=*/false);
    }

    void build_canonical_fixture() {
        ASSERT_EQ(place(0, 413, OrderAction::ASK, 81'600, 13), CommandResultCode::SUCCESS);
        ASSERT_EQ(cancel(0, 413), CommandResultCode::SUCCESS);

        ASSERT_EQ(place(1, 412, OrderAction::ASK, 81'600, 100), CommandResultCode::SUCCESS);
        ASSERT_EQ(place(2, 412, OrderAction::ASK, 81'599, 50), CommandResultCode::SUCCESS);
        ASSERT_EQ(place(3, 412, OrderAction::ASK, 81'599, 25), CommandResultCode::SUCCESS);
        ASSERT_EQ(place(8, 412, OrderAction::ASK, 201'000, 28), CommandResultCode::SUCCESS);
        ASSERT_EQ(place(9, 412, OrderAction::ASK, 201'000, 32), CommandResultCode::SUCCESS);
        ASSERT_EQ(place(10, 412, OrderAction::ASK, 200'954, 10), CommandResultCode::SUCCESS);

        ASSERT_EQ(place(4, 412, OrderAction::BID, 81'593, 40, OrderType::GTC, 82'000),
                  CommandResultCode::SUCCESS);
        ASSERT_EQ(place(5, 412, OrderAction::BID, 81'590, 20, OrderType::GTC, 82'000),
                  CommandResultCode::SUCCESS);
        ASSERT_EQ(place(6, 412, OrderAction::BID, 81'590, 1, OrderType::GTC, 82'000),
                  CommandResultCode::SUCCESS);
        ASSERT_EQ(place(7, 412, OrderAction::BID, 81'200, 20, OrderType::GTC, 82'000),
                  CommandResultCode::SUCCESS);
        ASSERT_EQ(place(11, 412, OrderAction::BID, 10'000, 12, OrderType::GTC, 12'000),
                  CommandResultCode::SUCCESS);
        ASSERT_EQ(place(12, 412, OrderAction::BID, 10'000, 1, OrderType::GTC, 12'000),
                  CommandResultCode::SUCCESS);
        ASSERT_EQ(place(13, 412, OrderAction::BID, 9'136, 2, OrderType::GTC, 12'000),
                  CommandResultCode::SUCCESS);
    }

private:
    [[nodiscard]] std::vector<Level> levels(std::int32_t depth, bool ask_side) const {
        L2MarketData l2;
        book.fill_l2(depth, l2);
        std::vector<Level> out;
        for (const L2Level& level : ask_side ? l2.asks() : l2.bids()) {
            out.push_back({level.price, level.volume, level.orders});
        }
        return out;
    }
};

} // namespace oeme::core::testing
