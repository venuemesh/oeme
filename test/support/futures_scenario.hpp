// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "oeme/core/api/reports.hpp"
#include "oeme/core/pipeline/pipelined_exchange_core.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <map>
#include <string>
#include <utility>
#include <vector>

namespace oeme::test::futures {

constexpr std::int32_t kSymbol = 900;
constexpr std::int32_t kBase = 11;
constexpr std::int32_t kQuote = 15;
constexpr std::int64_t kDebtor = 700;
constexpr std::int64_t kFund = 1'000;
/// Past any wall clock these tests meet, so that no book has seen a later time.
constexpr std::int64_t kStart = 1'900'000'000'000'000'000;

inline const std::vector<std::int64_t>& uids() {
    static const std::vector<std::int64_t> all{700, 701, 702, 703};
    return all;
}

inline core::CoreSymbolSpecification spec() {
    return core::CoreSymbolSpecification{
        .base_scale_k = 1,
        .quote_scale_k = 1,
        .taker_fee = 0,
        .maker_fee = 0,
        .margin_buy = 0,
        .margin_sell = 0,
        .symbol_id = kSymbol,
        .base_currency = kBase,
        .quote_currency = kQuote,
        .type = core::SymbolType::FUTURES_CONTRACT,
        .maintenance_margin_bps = 5'000,
        .initial_margin_bps = 1'000,
        .liquidation_fee_bps = 100,
    };
}

/// A refresh with every command: timer-driven ones would make two runs hash differently.
inline core::ExchangeCoreConfig core_config() {
    core::ExchangeCoreConfig config;
    config.risk.margin_trading_enabled = true;
    config.matching.send_l2_for_every_command = true;
    return config;
}

class Stream {
public:
    explicit Stream(std::int64_t first) : time_{first} {}

    core::OrderCommand& add(core::OrderCommandType type) {
        core::OrderCommand& cmd = commands_.emplace_back();
        cmd.command = type;
        cmd.timestamp = time_++;
        return cmd;
    }
    void order(std::int64_t id,
               std::int64_t uid,
               core::OrderAction action,
               std::int64_t price,
               std::int64_t size) {
        core::OrderCommand& cmd = add(core::OrderCommandType::PLACE_ORDER);
        cmd.symbol = kSymbol;
        cmd.order_id = id;
        cmd.uid = uid;
        cmd.action = action;
        cmd.price = price;
        cmd.size = size;
        cmd.order_type = core::OrderType::GTC;
    }
    void mark(std::int64_t price) {
        core::OrderCommand& cmd = add(core::OrderCommandType::SET_MARK_PRICE);
        cmd.symbol = kSymbol;
        cmd.price = price;
    }
    [[nodiscard]] std::vector<core::OrderCommand> take() { return std::move(commands_); }

private:
    std::int64_t time_;
    std::vector<core::OrderCommand> commands_;
};

inline std::vector<core::OrderCommand> setup() {
    Stream s{kStart};
    std::int64_t transaction = 1;
    for (const auto& [uid, amount] : {std::pair{std::int64_t{700}, std::int64_t{1'100}},
                                      std::pair{std::int64_t{701}, std::int64_t{1'000'000}},
                                      std::pair{std::int64_t{702}, std::int64_t{1'000'000}},
                                      std::pair{std::int64_t{703}, std::int64_t{1'100}}}) {
        s.add(core::OrderCommandType::ADD_USER).uid = uid;
        core::OrderCommand& deposit = s.add(core::OrderCommandType::BALANCE_ADJUSTMENT);
        deposit.uid = uid;
        deposit.symbol = kQuote;
        deposit.price = amount;
        deposit.order_id = transaction++;
        deposit.order_type =
            static_cast<core::OrderType>(core::to_code(core::BalanceAdjustmentType::ADJUSTMENT));
    }
    core::OrderCommand& fund = s.add(core::OrderCommandType::BALANCE_ADJUSTMENT);
    fund.symbol = kQuote;
    fund.price = kFund;
    fund.order_id = 1;
    fund.order_type =
        static_cast<core::OrderType>(core::to_code(core::BalanceAdjustmentType::INSURANCE));
    return s.take();
}

inline std::vector<core::OrderCommand> before_liquidation() {
    Stream s{kStart + 1'000};
    s.mark(1'000);
    s.order(1, 701, core::OrderAction::ASK, 1'000, 10);
    s.order(2, 700, core::OrderAction::BID, 1'000, 10);
    s.order(3, 702, core::OrderAction::BID, 940, 100);
    s.mark(930);
    return s.take();
}

inline core::OrderCommand liquidation() {
    core::OrderCommand cmd{};
    cmd.command = core::OrderCommandType::LIQUIDATE;
    cmd.symbol = kSymbol;
    cmd.uid = kDebtor;
    cmd.timestamp = kStart + 2'000;
    return cmd;
}

inline std::vector<core::OrderCommand> after_liquidation() {
    Stream s{kStart + 3'000};
    s.mark(935);
    core::OrderCommand& funding = s.add(core::OrderCommandType::FUNDING);
    funding.symbol = kSymbol;
    funding.price = 1'000'000;
    funding.order_id = 1;
    s.order(4, 703, core::OrderAction::BID, 935, 2);
    s.order(5, 701, core::OrderAction::ASK, 935, 2);
    s.mark(940);
    return s.take();
}

/// Each awaited before the next, so that grouping cannot change what a command is judged on.
[[nodiscard]] inline bool run(core::PipelinedExchangeCore& pipeline,
                              const std::vector<core::OrderCommand>& commands) {
    for (const core::OrderCommand& cmd : commands) {
        if (!pipeline.await(pipeline.submit_service(cmd))) {
            return false;
        }
    }
    return true;
}

struct Position {
    std::int32_t symbol = 0;
    core::PositionDirection direction = core::PositionDirection::EMPTY;
    std::int64_t open_volume = 0;
    std::int64_t open_price_sum = 0;
    std::int64_t profit = 0;
    std::int64_t pending_sell_size = 0;
    std::int64_t pending_buy_size = 0;

    friend bool operator==(const Position&, const Position&) = default;
};

struct MarginState {
    bool read = false;
    std::map<std::int64_t, std::map<std::int32_t, std::int64_t>> balances;
    std::map<std::int64_t, std::vector<Position>> positions;
    std::map<std::int32_t, std::int64_t> insurance;
    bool identity_holds = false;
    std::vector<core::FuturesRiskReport::Candidate> candidates;
    std::vector<core::FuturesRiskReport::Ranked> ranked;
    std::map<std::int32_t, std::int64_t> risk_insurance;
    std::map<std::pair<std::int32_t, std::int32_t>, core::StateHash> hashes;

    [[nodiscard]] std::int64_t open_volume(std::int64_t uid) const {
        const auto found = positions.find(uid);
        if (found == positions.end()) {
            return 0;
        }
        for (const Position& position : found->second) {
            if (position.symbol == kSymbol) {
                return position.open_volume;
            }
        }
        return 0;
    }
    [[nodiscard]] std::int64_t fund() const {
        const auto found = insurance.find(kQuote);
        return found == insurance.end() ? 0 : found->second;
    }
    [[nodiscard]] bool candidate(std::int64_t uid) const {
        return std::any_of(
            candidates.begin(), candidates.end(),
            [uid](const core::FuturesRiskReport::Candidate& c) { return c.uid == uid; });
    }
};

inline MarginState margin_state(core::PipelinedExchangeCore& pipeline) {
    MarginState state;
    const auto total = pipeline.total_balance_report();
    const auto risk = pipeline.futures_risk_report();
    const auto hashes = pipeline.state_hash_report();
    if (!total || !risk || !hashes) {
        return state;
    }
    for (const std::int64_t uid : uids()) {
        const auto user = pipeline.single_user_report(uid);
        if (!user) {
            return state;
        }
        state.balances[uid] = user->balances;
        std::vector<Position>& kept = state.positions[uid];
        for (const core::SymbolPositionRecord& record : user->positions) {
            kept.push_back(Position{.symbol = record.symbol,
                                    .direction = record.direction,
                                    .open_volume = record.open_volume,
                                    .open_price_sum = record.open_price_sum,
                                    .profit = record.profit,
                                    .pending_sell_size = record.pending_sell_size,
                                    .pending_buy_size = record.pending_buy_size});
        }
        std::sort(kept.begin(), kept.end(),
                  [](const Position& a, const Position& b) { return a.symbol < b.symbol; });
    }
    state.insurance = total->insurance;
    state.identity_holds = total->identity_holds();
    state.candidates = risk->candidates;
    state.ranked = risk->ranked;
    state.risk_insurance = risk->insurance;
    state.hashes = hashes->hashes;
    state.read = true;
    return state;
}

inline void expect_same(const MarginState& expected,
                        const MarginState& actual,
                        const std::string& where) {
    ASSERT_TRUE(expected.read) << where << ": the expected state was not read";
    ASSERT_TRUE(actual.read) << where << ": the state was not read";
    for (const std::int64_t uid : uids()) {
        EXPECT_EQ(actual.balances.at(uid), expected.balances.at(uid))
            << where << ": the balances of " << uid;
        EXPECT_TRUE(actual.positions.at(uid) == expected.positions.at(uid))
            << where << ": the positions of " << uid << " (open volume " << actual.open_volume(uid)
            << ", expected " << expected.open_volume(uid) << ")";
    }
    EXPECT_EQ(actual.insurance, expected.insurance) << where << ": the insurance fund";
    EXPECT_TRUE(actual.identity_holds) << where << ": the money identity";
    EXPECT_TRUE(actual.candidates == expected.candidates)
        << where << ": the liquidation candidates (" << actual.candidates.size() << ", expected "
        << expected.candidates.size() << ")";
    EXPECT_TRUE(actual.ranked == expected.ranked) << where << ": the deleveraging ranking";
    EXPECT_EQ(actual.risk_insurance, expected.risk_insurance) << where << ": the fund, by risk";
    EXPECT_EQ(actual.hashes, expected.hashes) << where << ": the state hashes";
}

} // namespace oeme::test::futures
