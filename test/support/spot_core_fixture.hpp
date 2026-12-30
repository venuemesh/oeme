// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/book/order_book.hpp"
#include "oeme/core/risk/risk_engine.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <map>
#include <set>

namespace oeme::core::testing {

inline constexpr std::int32_t kSpotSymbol = 241;
inline constexpr std::int32_t kXbt = 11;
inline constexpr std::int32_t kUsd = 15;

inline CoreSymbolSpecification simple_spot() {
    return CoreSymbolSpecification{
        .base_scale_k = 100,
        .quote_scale_k = 10,
        .taker_fee = 2,
        .maker_fee = 1,
        .symbol_id = kSpotSymbol,
        .base_currency = kXbt,
        .quote_currency = kUsd,
        .type = SymbolType::CURRENCY_EXCHANGE_PAIR,
    };
}

class SpotCoreFixture : public ::testing::Test {
protected:
    SymbolSpecificationProvider symbols;
    UserProfileService users;
    RiskEngine risk{symbols, users};
    MatcherEventPool pool{4096};
    CoreSymbolSpecification spec = simple_spot();
    OrderBook book{spec, pool};

    std::vector<MatcherTradeEvent> events;

    void SetUp() override { ASSERT_EQ(symbols.add_symbol(spec), CommandResultCode::SUCCESS); }

    CommandResultCode submit(OrderCommand& cmd) {
        risk.pre_process(cmd);
        if (cmd.command == OrderCommandType::PLACE_ORDER
            || cmd.command == OrderCommandType::CANCEL_ORDER
            || cmd.command == OrderCommandType::MOVE_ORDER
            || cmd.command == OrderCommandType::REDUCE_ORDER
            || cmd.command == OrderCommandType::CANCEL_ALL_ORDERS
            || cmd.command == OrderCommandType::TIME_TICK
            || cmd.command == OrderCommandType::ORDER_BOOK_REQUEST
            || cmd.command == OrderCommandType::SET_SYMBOL_STATUS
            || cmd.command == OrderCommandType::UNCROSS) {
            book.process(cmd);
        }
        risk.post_process(cmd, pool);

        events.clear();
        for (EventRef ref = cmd.matcher_event; ref != kNoEvent; ref = pool[ref].next) {
            events.push_back(pool[ref]);
        }

        EXPECT_TRUE(book.validate_internal_state());
        EXPECT_TRUE(users.validate_internal_state());
        expect_balance_identity();
        return cmd.result_code;
    }

    CommandResultCode add_user(std::int64_t uid) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::ADD_USER;
        cmd.uid = uid;
        return submit(cmd);
    }

    CommandResultCode deposit(std::int64_t uid,
                              std::int32_t currency,
                              std::int64_t amount,
                              std::int64_t transaction_id) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::BALANCE_ADJUSTMENT;
        cmd.uid = uid;
        cmd.symbol = currency; // the currency rides in `symbol`
        cmd.price = amount; // the signed amount rides in `price`
        cmd.order_id = transaction_id;
        cmd.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::ADJUSTMENT));
        return submit(cmd);
    }

    CommandResultCode place(std::int64_t id,
                            std::int64_t uid,
                            OrderAction action,
                            std::int64_t price,
                            std::int64_t size,
                            OrderType type = OrderType::GTC,
                            std::int64_t reserve = 0) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.order_id = id;
        cmd.uid = uid;
        cmd.symbol = kSpotSymbol;
        cmd.action = action;
        cmd.order_type = type;
        cmd.price = price;
        cmd.size = size;
        cmd.reserve_bid_price = reserve;
        return submit(cmd);
    }

    CommandResultCode cancel(std::int64_t id, std::int64_t uid) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::CANCEL_ORDER;
        cmd.order_id = id;
        cmd.uid = uid;
        cmd.symbol = kSpotSymbol;
        return submit(cmd);
    }

    CommandResultCode move_to(std::int64_t id, std::int64_t uid, std::int64_t price) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::MOVE_ORDER;
        cmd.order_id = id;
        cmd.uid = uid;
        cmd.symbol = kSpotSymbol;
        cmd.price = price;
        return submit(cmd);
    }

    [[nodiscard]] std::int64_t balance(std::int64_t uid, std::int32_t currency) const {
        const UserProfile* profile = users.find(uid);
        return profile == nullptr ? 0 : profile->balance(currency);
    }

    [[nodiscard]] std::map<std::int32_t, std::int64_t> orders_balances() const {
        std::map<std::int32_t, std::int64_t> out;
        for (const Order& order : book.ask_orders()) {
            out[spec.base_currency] += order.remaining() * spec.base_scale_k;
        }
        for (const Order& order : book.bid_orders()) {
            out[spec.quote_currency] +=
                order.remaining() * (order.reserve_bid_price * spec.quote_scale_k + spec.taker_fee);
        }
        for (const StopOrder& stop : book.stop_orders()) {
            if (stop.action == OrderAction::ASK) {
                out[spec.base_currency] += stop.size * spec.base_scale_k;
            } else {
                out[spec.quote_currency] +=
                    stop.size * (stop.reserve_bid_price * spec.quote_scale_k + spec.taker_fee);
            }
        }
        return out;
    }

    [[nodiscard]] std::map<std::int32_t, std::int64_t> withdrawal_holds() const {
        std::map<std::int32_t, std::int64_t> out;
        users.for_each_withdrawal([&](std::int64_t, const PendingWithdrawal& hold) {
            out[hold.currency] += hold.amount;
        });
        return out;
    }

    /// accountBalances + ordersBalances + fees + adjustments + suspends + withdrawalHolds == 0.
    void expect_balance_identity() const {
        std::set<std::int32_t> currencies;
        std::map<std::int32_t, std::int64_t> accounts;

        users.for_each_profile([&](std::int64_t, const UserProfile& profile) {
            profile.for_each_account([&](std::int32_t currency, std::int64_t amount) {
                accounts[currency] += amount;
                currencies.insert(currency);
            });
        });

        const auto locked = orders_balances();
        for (const auto& [currency, amount] : locked) {
            currencies.insert(currency);
        }
        users.for_each_adjustment(
            [&](std::int32_t currency, std::int64_t) { currencies.insert(currency); });
        users.for_each_suspend(
            [&](std::int32_t currency, std::int64_t) { currencies.insert(currency); });
        risk.for_each_fee(
            [&](std::int32_t currency, std::int64_t) { currencies.insert(currency); });
        const auto held = withdrawal_holds();
        for (const auto& [currency, amount] : held) {
            currencies.insert(currency);
        }

        for (const std::int32_t currency : currencies) {
            const std::int64_t locked_here = locked.contains(currency) ? locked.at(currency) : 0;
            const std::int64_t held_here = held.contains(currency) ? held.at(currency) : 0;
            const std::int64_t total = accounts[currency] + locked_here + risk.fees(currency)
                                       + users.adjustments(currency) + users.suspends(currency)
                                       + held_here;
            EXPECT_EQ(total, 0) << "balance identity broken for currency " << currency
                                << ": accounts=" << accounts[currency] << " orders=" << locked_here
                                << " fees=" << risk.fees(currency)
                                << " adjustments=" << users.adjustments(currency)
                                << " suspends=" << users.suspends(currency)
                                << " withdrawals=" << held_here;
        }
    }
};

} // namespace oeme::core::testing
