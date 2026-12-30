// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/engine/exchange_core.hpp"
#include "oeme/core/pipeline/pipelined_exchange_core.hpp"

#include "support/stream_feed.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <future>
#include <map>
#include <memory>
#include <thread>
#include <random>
#include <set>
#include <string>
#include <vector>

#include <gtest/gtest.h>
#include "pipeline/pipelined_core_support.hpp"

namespace oeme::core {
namespace {
using namespace pipelined_testing;

namespace margin {

constexpr std::int32_t kFutures = 900;
constexpr std::int32_t kQuote = 15;
constexpr std::int64_t kFirstUid = 700;
constexpr std::int64_t kUsers = 8;

CoreSymbolSpecification futures_symbol() {
    return CoreSymbolSpecification{
        .base_scale_k = 1,
        .quote_scale_k = 1,
        .taker_fee = 2,
        .maker_fee = 1,
        .margin_buy = 100,
        .margin_sell = 100,
        .symbol_id = kFutures,
        .base_currency = 11,
        .quote_currency = kQuote,
        .type = SymbolType::FUTURES_CONTRACT,
    };
}

ExchangeCoreConfig margin_config() {
    ExchangeCoreConfig config;
    config.risk.margin_trading_enabled = true;
    return config;
}

std::vector<OrderCommand> margin_stream() {
    std::vector<OrderCommand> stream;
    std::int64_t transaction = 1;

    for (std::int64_t uid = kFirstUid; uid < kFirstUid + kUsers; ++uid) {
        OrderCommand add{};
        add.command = OrderCommandType::ADD_USER;
        add.uid = uid;
        add.timestamp = transaction;
        stream.push_back(add);

        OrderCommand deposit{};
        deposit.command = OrderCommandType::BALANCE_ADJUSTMENT;
        deposit.uid = uid;
        deposit.symbol = kQuote;
        deposit.price = 1'000'000;
        deposit.order_id = transaction++;
        deposit.order_type =
            static_cast<OrderType>(oeme::core::to_code(BalanceAdjustmentType::ADJUSTMENT));
        deposit.timestamp = transaction;
        stream.push_back(deposit);
    }

    std::mt19937_64 rng{0x9A2C1};
    const auto pick = [&rng](std::uint64_t n) { return rng() % n; };
    std::vector<std::int64_t> live;
    std::int64_t next_id = 5'000;

    for (int i = 0; i < 1'200; ++i) {
        OrderCommand cmd{};
        cmd.symbol = kFutures;
        cmd.timestamp = 10'000 + i;

        const std::uint64_t roll = pick(100);
        if (live.size() < 40 || roll < 55) {
            cmd.command = OrderCommandType::PLACE_ORDER;
            cmd.uid = kFirstUid + static_cast<std::int64_t>(pick(kUsers));
            cmd.action = pick(2) == 0 ? OrderAction::ASK : OrderAction::BID;
            cmd.order_type = pick(12) == 0 ? OrderType::IOC : OrderType::GTC;
            cmd.price = 1'000 + static_cast<std::int64_t>(pick(40));
            cmd.size = 1 + static_cast<std::int64_t>(pick(3));
            cmd.order_id = next_id++;
            if (cmd.order_type == OrderType::GTC) {
                live.push_back(cmd.order_id);
            }
        } else {
            const std::size_t index = pick(live.size());
            cmd.order_id = live[index];
            cmd.uid = kFirstUid + static_cast<std::int64_t>(pick(kUsers));
            if (roll < 78) {
                cmd.command = OrderCommandType::CANCEL_ORDER;
                live.erase(live.begin() + static_cast<std::ptrdiff_t>(index));
            } else {
                cmd.command = OrderCommandType::MOVE_ORDER;
                cmd.price = 1'000 + static_cast<std::int64_t>(pick(40));
            }
        }
        stream.push_back(cmd);
    }
    return stream;
}

struct Answer {
    std::vector<CommandResultCode> codes;
    StateHash book{};
    std::map<std::int32_t, std::int64_t> fees;
};

} // namespace margin

TEST(PipelinedCore, LiquidatesAcrossRiskShardsTheWaySingleThreadedCoreDoes) {
    // Grouping off: inside one group R1 would judge a liquidation on trades R2 has not settled.
    using namespace margin;
    CoreSymbolSpecification spec = futures_symbol();
    spec.maintenance_margin_bps = 5'000;

    std::vector<OrderCommand> stream;
    std::int64_t transaction = 1;
    const auto push = [&stream](OrderCommand cmd) { stream.push_back(cmd); };
    for (const auto& [uid, amount] : {std::pair{std::int64_t{700}, std::int64_t{1'000}},
                                      std::pair{std::int64_t{701}, std::int64_t{1'000'000}},
                                      std::pair{std::int64_t{702}, std::int64_t{1'000'000}}}) {
        OrderCommand add{};
        add.command = OrderCommandType::ADD_USER;
        add.uid = uid;
        push(add);
        OrderCommand deposit{};
        deposit.command = OrderCommandType::BALANCE_ADJUSTMENT;
        deposit.uid = uid;
        deposit.symbol = kQuote;
        deposit.price = amount;
        deposit.order_id = transaction++;
        push(deposit);
    }
    OrderCommand fund{};
    fund.command = OrderCommandType::BALANCE_ADJUSTMENT;
    fund.uid = 701;
    fund.symbol = kQuote;
    fund.price = 500;
    fund.order_id = 1;
    fund.order_type = static_cast<OrderType>(oeme::core::to_code(BalanceAdjustmentType::INSURANCE));
    push(fund);
    const auto order = [&push](std::int64_t id, std::int64_t uid, OrderAction action,
                               std::int64_t price, std::int64_t size, OrderType type,
                               std::int64_t trigger) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.symbol = kFutures;
        cmd.order_id = id;
        cmd.uid = uid;
        cmd.action = action;
        cmd.price = price;
        cmd.size = size;
        cmd.order_type = type;
        cmd.stop_price = trigger;
        push(cmd);
    };
    order(1, 701, OrderAction::ASK, 1'000, 5, OrderType::GTC, 0);
    order(2, 700, OrderAction::BID, 1'000, 5, OrderType::GTC, 0);
    order(3, 701, OrderAction::BID, 800, 10, OrderType::GTC, 0);
    order(4, 702, OrderAction::ASK, 700, 2, OrderType::STOP_LIMIT, 800);
    OrderCommand mark{};
    mark.command = OrderCommandType::SET_MARK_PRICE;
    mark.symbol = kFutures;
    mark.price = 800;
    push(mark);
    OrderCommand liquidate{};
    liquidate.command = OrderCommandType::LIQUIDATE;
    liquidate.uid = 700;
    liquidate.symbol = kFutures;
    liquidate.order_id = 99;
    push(liquidate);

    std::vector<CommandResultCode> expected;
    std::optional<TotalCurrencyBalanceReport> expected_total;
    std::map<std::int64_t, std::map<std::int32_t, std::int64_t>> expected_balances;
    {
        ExchangeCore core{margin_config()};
        ASSERT_EQ(core.add_symbol(spec), CommandResultCode::SUCCESS);
        for (OrderCommand cmd : stream) {
            core.process_service(cmd);
            expected.push_back(cmd.result_code);
        }
        expected_total = core.total_balance_report();
        for (const std::int64_t uid : {700, 701, 702}) {
            expected_balances[uid] = core.single_user_report(uid)->balances;
        }
    }
    ASSERT_EQ(expected.back(), CommandResultCode::SUCCESS) << "the scenario must liquidate";
    ASSERT_TRUE(expected_total.has_value());
    ASSERT_EQ(expected_total->insurance.at(kQuote), 500 - 10);

    PipelinedExchangeCore core{margin_config(), {.matching_shards = 2, .risk_shards = 2}};
    ASSERT_EQ(core.add_symbol(spec), CommandResultCode::SUCCESS);
    std::vector<CommandResultCode> codes;
    core.set_results_handler([&codes](const OrderCommand& cmd, const EventPoolView&) {
        if (cmd.command != OrderCommandType::SHUTDOWN_SIGNAL
            && cmd.command != OrderCommandType::BINARY_DATA_QUERY) {
            codes.push_back(cmd.result_code);
        }
    });
    core.start();
    OrderCommand off{};
    off.command = OrderCommandType::GROUPING_CONTROL;
    off.order_id = 0;
    ASSERT_TRUE(core.await(core.submit_service(off)));
    codes.clear();
    for (const OrderCommand& cmd : stream) {
        ASSERT_TRUE(core.await(core.submit_service(cmd)));
    }
    EXPECT_EQ(codes, expected);

    const auto total = core.total_balance_report();
    ASSERT_TRUE(total.has_value());
    EXPECT_TRUE(total->identity_holds());
    EXPECT_EQ(total->insurance, expected_total->insurance) << "the fund, merged over the shards";
    for (const std::int64_t uid : {700, 701, 702}) {
        EXPECT_EQ(core.single_user_report(uid)->balances, expected_balances[uid]) << uid;
    }
    core.stop();
    EXPECT_FALSE(core.failed());
}

TEST(PipelinedCore, DeleveragesFundsAndSettlesAcrossRiskShardsTheWaySingleThreadedCoreDoes) {
    using namespace margin;
    CoreSymbolSpecification spec = futures_symbol();
    spec.margin_buy = 0;
    spec.margin_sell = 0;
    spec.taker_fee = 0;
    spec.maker_fee = 0;
    spec.maintenance_margin_bps = 5'000;
    spec.initial_margin_bps = 1'000;
    spec.liquidation_fee_bps = 100;
    CoreSymbolSpecification second = spec;
    second.symbol_id = kFutures + 1;

    std::vector<OrderCommand> stream;
    std::int64_t transaction = 1;
    const auto push = [&stream](OrderCommand cmd) { stream.push_back(cmd); };
    for (const auto& [uid, amount] : {std::pair{std::int64_t{700}, std::int64_t{1'100}},
                                      std::pair{std::int64_t{701}, std::int64_t{1'000'000}},
                                      std::pair{std::int64_t{702}, std::int64_t{1'000'000}},
                                      std::pair{std::int64_t{703}, std::int64_t{1'100}}}) {
        OrderCommand add{};
        add.command = OrderCommandType::ADD_USER;
        add.uid = uid;
        push(add);
        OrderCommand deposit{};
        deposit.command = OrderCommandType::BALANCE_ADJUSTMENT;
        deposit.uid = uid;
        deposit.symbol = kQuote;
        deposit.price = amount;
        deposit.order_id = transaction++;
        push(deposit);
    }
    OrderCommand fund{};
    fund.command = OrderCommandType::BALANCE_ADJUSTMENT;
    fund.symbol = kQuote;
    fund.price = 1'000;
    fund.order_id = 1;
    fund.order_type = static_cast<OrderType>(oeme::core::to_code(BalanceAdjustmentType::INSURANCE));
    push(fund);
    const auto mark = [&push](std::int32_t symbol, std::int64_t price) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::SET_MARK_PRICE;
        cmd.symbol = symbol;
        cmd.price = price;
        push(cmd);
    };
    std::int64_t next_id = 1;
    const auto order = [&push, &next_id](std::int32_t symbol, std::int64_t uid, OrderAction action,
                                         std::int64_t price, std::int64_t size) {
        OrderCommand cmd{};
        cmd.command = OrderCommandType::PLACE_ORDER;
        cmd.symbol = symbol;
        cmd.order_id = next_id++;
        cmd.uid = uid;
        cmd.action = action;
        cmd.price = price;
        cmd.size = size;
        cmd.order_type = OrderType::GTC;
        push(cmd);
    };
    const auto service = [&push](OrderCommandType type, std::int32_t symbol, std::int64_t uid,
                                 std::int64_t price, std::int64_t order_id) {
        OrderCommand cmd{};
        cmd.command = type;
        cmd.symbol = symbol;
        cmd.uid = uid;
        cmd.price = price;
        cmd.order_id = order_id;
        push(cmd);
    };
    mark(kFutures, 1'000);
    mark(second.symbol_id, 1'000);
    order(kFutures, 701, OrderAction::ASK, 1'000, 10);
    order(kFutures, 700, OrderAction::BID, 1'000, 10);
    order(second.symbol_id, 702, OrderAction::ASK, 1'000, 10);
    order(second.symbol_id, 703, OrderAction::BID, 1'000, 10);
    service(OrderCommandType::FUNDING, kFutures, 0, 1'000'000, 1);
    service(OrderCommandType::FUNDING, kFutures, 0, 1'000'000, 1);
    service(OrderCommandType::FUNDING, second.symbol_id, 0, 333, 1);
    order(second.symbol_id, 702, OrderAction::BID, 940, 100);
    mark(second.symbol_id, 930);
    service(OrderCommandType::LIQUIDATE, second.symbol_id, 703, 0, 0);
    mark(kFutures, 850);
    service(OrderCommandType::DELEVERAGE, kFutures, 700, 0, 700);
    service(OrderCommandType::DELEVERAGE, kFutures, 700, 0, 701);
    service(OrderCommandType::SETTLE_SYMBOL, second.symbol_id, 0, 1'050, 0);
    order(second.symbol_id, 702, OrderAction::BID, 900, 1);

    const std::vector<std::int64_t> uids{700, 701, 702, 703};
    std::vector<CommandResultCode> expected;
    std::optional<TotalCurrencyBalanceReport> expected_total;
    std::map<std::int64_t, std::map<std::int32_t, std::int64_t>> expected_balances;
    std::optional<FuturesRiskReport> expected_risk;
    {
        ExchangeCore core{margin_config()};
        ASSERT_EQ(core.add_symbol(spec), CommandResultCode::SUCCESS);
        ASSERT_EQ(core.add_symbol(second), CommandResultCode::SUCCESS);
        for (OrderCommand cmd : stream) {
            core.process_service(cmd);
            expected.push_back(cmd.result_code);
        }
        expected_total = core.total_balance_report();
        for (const std::int64_t uid : uids) {
            expected_balances[uid] = core.single_user_report(uid)->balances;
        }
        expected_risk = core.futures_risk_report();
    }
    const std::vector<CommandResultCode> refused{
        CommandResultCode::USER_MGMT_ACCOUNT_BALANCE_ADJUSTMENT_ALREADY_APPLIED_SAME,
        CommandResultCode::RISK_NO_COUNTERPARTY};
    ASSERT_EQ(std::count(expected.begin(), expected.end(), refused[0]), 1);
    ASSERT_EQ(std::count(expected.begin(), expected.end(), refused[1]), 1);
    ASSERT_EQ(std::count_if(expected.begin(), expected.end(),
                            [&refused](CommandResultCode code) {
                                return code != CommandResultCode::SUCCESS && code != refused[0]
                                       && code != refused[1];
                            }),
              0)
        << "the scenario must reach every step";
    ASSERT_TRUE(expected_total.has_value());
    ASSERT_TRUE(expected_risk.has_value());

    PipelinedExchangeCore core{margin_config(), {.matching_shards = 2, .risk_shards = 2}};
    ASSERT_EQ(core.add_symbol(spec), CommandResultCode::SUCCESS);
    ASSERT_EQ(core.add_symbol(second), CommandResultCode::SUCCESS);
    std::vector<CommandResultCode> codes;
    core.set_results_handler([&codes](const OrderCommand& cmd, const EventPoolView&) {
        if (cmd.command != OrderCommandType::SHUTDOWN_SIGNAL
            && cmd.command != OrderCommandType::BINARY_DATA_QUERY) {
            codes.push_back(cmd.result_code);
        }
    });
    core.start();
    OrderCommand off{};
    off.command = OrderCommandType::GROUPING_CONTROL;
    off.order_id = 0;
    ASSERT_TRUE(core.await(core.submit_service(off)));
    codes.clear();
    for (const OrderCommand& cmd : stream) {
        ASSERT_TRUE(core.await(core.submit_service(cmd)));
    }
    EXPECT_EQ(codes, expected);

    const auto total = core.total_balance_report();
    ASSERT_TRUE(total.has_value());
    EXPECT_TRUE(total->identity_holds());
    EXPECT_EQ(total->insurance, expected_total->insurance) << "the fund, merged over the shards";
    for (const std::int64_t uid : uids) {
        EXPECT_EQ(core.single_user_report(uid)->balances, expected_balances[uid]) << uid;
    }
    const auto risk = core.futures_risk_report();
    ASSERT_TRUE(risk.has_value());
    EXPECT_EQ(risk->candidates, expected_risk->candidates);
    EXPECT_EQ(risk->ranked, expected_risk->ranked);
    EXPECT_EQ(risk->insurance, expected_risk->insurance);
    core.stop();
    EXPECT_FALSE(core.failed());
}

TEST(PipelinedCore, TradesAFuturesSymbolTheWayTheSingleThreadedCoreDoes) {
    using namespace margin;
    const std::vector<OrderCommand> stream = margin_stream();

    Answer synchronous;
    std::map<std::int64_t, UserProfile> oracle_profiles;
    {
        ExchangeCore core{margin_config()};
        ASSERT_EQ(core.add_symbol(futures_symbol()), CommandResultCode::SUCCESS)
            << "the single-threaded core refused a futures symbol with margin trading on";
        core.set_results_handler([&synchronous](const OrderCommand& cmd, const EventPoolView&) {
            synchronous.codes.push_back(cmd.result_code);
        });

        for (const OrderCommand& cmd : stream) {
            core.publish_service(cmd);
            static_cast<void>(core.drain());
        }
        for (std::int64_t uid = kFirstUid; uid < kFirstUid + kUsers; ++uid) {
            if (const UserProfile* profile = core.users().find(uid)) {
                oracle_profiles.emplace(uid, *profile);
            }
        }
        if (const OrderBook* book = core.matching().book(kFutures)) {
            synchronous.book = book->state_hash();
        }
        core.risk().for_each_fee([&synchronous](std::int32_t currency, std::int64_t amount) {
            synchronous.fees[currency] = amount;
        });
    }

    ASSERT_EQ(synchronous.codes.size(), stream.size());
    ASSERT_EQ(oracle_profiles.size(), static_cast<std::size_t>(kUsers));

    for (const PipelineShape shape : {PipelineShape{.risk_shards = 1, .matching_shards = 1},
                                      PipelineShape{.risk_shards = 2, .matching_shards = 2}}) {
        const std::string where = std::to_string(shape.risk_shards) + " risk x "
                                  + std::to_string(shape.matching_shards) + " matching";

        std::vector<CommandResultCode> codes;
        PipelinedExchangeCore core{
            margin_config(),
            {.ring_buffer_size = shape.ring_size,
             .wait_strategy = shape.strategy,
             .matching_shards = shape.matching_shards,
             .risk_shards = shape.risk_shards,
             .msgs_in_group_limit = static_cast<std::int64_t>(shape.ring_size / 4)}};

        ASSERT_EQ(core.add_symbol(futures_symbol()), CommandResultCode::SUCCESS)
            << where
            << ": the pipeline refused a futures symbol the single-threaded core "
               "accepted, with the same configuration";

        core.set_results_handler([&codes](const OrderCommand& cmd, const EventPoolView&) {
            if (cmd.command != OrderCommandType::SHUTDOWN_SIGNAL) {
                codes.push_back(cmd.result_code);
            }
        });
        core.start();

        std::int64_t last = -1;
        for (const OrderCommand& cmd : stream) {
            last = core.submit_service(cmd);
        }
        ASSERT_TRUE(core.await(last)) << where;
        core.stop();
        ASSERT_FALSE(core.failed()) << where << ": " << core.failure().what;
        EXPECT_TRUE(core.validate_internal_state()) << where;

        ASSERT_EQ(codes.size(), synchronous.codes.size()) << where;
        for (std::size_t i = 0; i < synchronous.codes.size(); ++i) {
            if (codes[i] != synchronous.codes[i]) {
                const OrderCommand& cmd = stream[i];
                FAIL() << where << ": command " << i << " (" << oeme::core::name(cmd.command)
                       << ", uid " << cmd.uid << ", order " << cmd.order_id << ", price "
                       << cmd.price << ") gave " << oeme::core::name(codes[i])
                       << " through the pipeline and " << oeme::core::name(synchronous.codes[i])
                       << " on one thread";
            }
        }

        if (const OrderBook* book = core.book(kFutures)) {
            EXPECT_EQ(book->state_hash(), synchronous.book) << where << ": the book";
        } else {
            FAIL() << where << ": the pipeline has no book for the futures symbol";
        }
        EXPECT_EQ(core.merged_fees(), synchronous.fees) << where << ": fee income";

        std::size_t split_differs = 0;
        for (const auto& [uid, oracle] : oracle_profiles) {
            const UserProfile* actual = core.profile(uid);
            ASSERT_NE(actual, nullptr) << where << ": uid " << uid << " is missing";

            const auto* expected_position = oracle.position(kFutures);
            const auto* actual_position = actual->position(kFutures);
            ASSERT_EQ(expected_position == nullptr, actual_position == nullptr)
                << where << ": uid " << uid << " has a position in one core and not the other";

            std::int64_t expected_profit = 0;
            std::int64_t actual_profit = 0;
            if (expected_position != nullptr) {
                expected_profit = expected_position->profit;
                actual_profit = actual_position->profit;

                EXPECT_EQ(actual_position->open_volume, expected_position->open_volume)
                    << where << ": uid " << uid << " open volume";
                EXPECT_EQ(actual_position->open_price_sum, expected_position->open_price_sum)
                    << where << ": uid " << uid << " open price sum";
                EXPECT_EQ(actual_position->pending_buy_size, expected_position->pending_buy_size)
                    << where << ": uid " << uid << " pending buys";
                EXPECT_EQ(actual_position->pending_sell_size, expected_position->pending_sell_size)
                    << where << ": uid " << uid << " pending sells";
                EXPECT_EQ(actual_position->direction, expected_position->direction)
                    << where << ": uid " << uid << " direction";
            }

            EXPECT_EQ(actual->balance(kQuote) + actual_profit,
                      oracle.balance(kQuote) + expected_profit)
                << where << ": uid " << uid << " holds a different amount in total";

            if (actual->balance(kQuote) != oracle.balance(kQuote)) {
                ++split_differs;
            }
        }

        if (split_differs != 0) {
            std::cout << "  [split] " << where << ": " << split_differs << " of "
                      << oracle_profiles.size()
                      << " users hold the same total split differently between balance and "
                         "realised profit\n";
        }

        bool any_position = false;
        for (const auto& [uid, oracle] : oracle_profiles) {
            static_cast<void>(oracle);
            if (const UserProfile* each = core.profile(uid); each != nullptr) {
                each->for_each_position(
                    [&any_position](std::int32_t, const SymbolPositionRecord& position) {
                        if (position.open_volume != 0) {
                            any_position = true;
                        }
                    });
            }
        }
        EXPECT_TRUE(any_position) << where << ": nothing ever opened a position";
    }
}

TEST(PipelinedCore, ACommandThatLeftNoEventsButASnapshotStillMovesTheMark) {
    using namespace margin;
    const auto risk_states = [](bool snapshots, std::int32_t shards) {
        std::map<std::pair<std::int32_t, std::int32_t>, StateHash> engines;
        ExchangeCoreConfig config = margin_config();
        config.matching.send_l2_for_every_command = snapshots;
        PipelinedExchangeCore core{config, {.matching_shards = shards, .risk_shards = shards}};
        EXPECT_EQ(core.add_symbol(futures_symbol()), CommandResultCode::SUCCESS);
        core.start();

        std::int64_t last = -1;
        std::int64_t transaction = 1;
        for (const std::int64_t uid : {kFirstUid, kFirstUid + 1}) {
            OrderCommand add{};
            add.command = OrderCommandType::ADD_USER;
            add.uid = uid;
            last = core.submit_service(add);
            OrderCommand deposit{};
            deposit.command = OrderCommandType::BALANCE_ADJUSTMENT;
            deposit.uid = uid;
            deposit.symbol = kQuote;
            deposit.price = 1'000'000;
            deposit.order_id = transaction++;
            deposit.order_type =
                static_cast<OrderType>(oeme::core::to_code(BalanceAdjustmentType::ADJUSTMENT));
            last = core.submit_service(deposit);
        }
        const auto place = [&core, &last](std::int64_t id, std::int64_t uid, OrderAction action,
                                          std::int64_t price) {
            OrderCommand cmd{};
            cmd.command = OrderCommandType::PLACE_ORDER;
            cmd.order_id = id;
            cmd.uid = uid;
            cmd.symbol = kFutures;
            cmd.action = action;
            cmd.order_type = OrderType::GTC;
            cmd.price = price;
            cmd.size = 1;
            last = core.submit_service(cmd);
        };
        place(1, kFirstUid + 1, OrderAction::ASK, 1'400);
        place(2, kFirstUid, OrderAction::BID, 1'200);
        EXPECT_TRUE(core.await(last));

        const std::optional<StateHashReport> report = core.state_hash_report();
        core.stop();
        EXPECT_FALSE(core.failed()) << core.failure().what;
        EXPECT_TRUE(report.has_value());
        if (report.has_value()) {
            for (const auto& [key, hash] : report->hashes) {
                if (key.second == 2) {
                    engines.emplace(key, hash);
                }
            }
        }
        return engines;
    };

    for (const std::int32_t shards : {1, 2}) {
        const auto quiet = risk_states(false, shards);
        const auto marked = risk_states(true, shards);
        ASSERT_EQ(quiet.size(), static_cast<std::size_t>(shards));
        ASSERT_EQ(marked.size(), quiet.size());
        for (const auto& [key, hash] : quiet) {
            EXPECT_NE(marked.at(key), hash)
                << shards << " shards: risk shard " << key.first << " did not take the mark";
        }
        EXPECT_EQ(risk_states(false, shards), quiet)
            << shards << " shards: the run is not repeatable";
    }
}

TEST(PipelinedCore, TheSnapshotACommandCarriesIsTheBookThatCommandLeft) {
    // The handler holds the first command, so the matching shard runs far ahead of its L2 readers.
    constexpr std::int32_t kSymbol = kFirstSymbol;
    constexpr std::int64_t kSeller = 100;
    constexpr int kOrders = 300;
    constexpr std::int32_t kRequestDepth = 3;

    ExchangeCoreConfig config;
    config.matching.send_l2_for_every_command = true;
    PipelinedExchangeCore core{config, {.ring_buffer_size = 1'024}};
    ASSERT_EQ(core.add_symbol(symbol_at(0)), CommandResultCode::SUCCESS);

    struct Seen {
        OrderCommandType command = OrderCommandType::NOP;
        std::int64_t price = 0;
        std::int64_t best_ask = 0;
        std::int32_t ask_count = 0;
    };
    std::vector<Seen> seen;
    bool held = false;
    core.set_results_handler([&](const OrderCommand& cmd, const EventPoolView&) {
        if (cmd.command != OrderCommandType::PLACE_ORDER
            && cmd.command != OrderCommandType::ORDER_BOOK_REQUEST) {
            return;
        }
        if (!held) {
            held = true;
            std::this_thread::sleep_for(std::chrono::milliseconds{100});
        }
        Seen each{.command = cmd.command, .price = cmd.price};
        if (cmd.market_data != nullptr) {
            each.best_ask = cmd.market_data->best_ask_price().value_or(-1);
            each.ask_count = cmd.market_data->ask_count();
        }
        seen.push_back(each);
    });

    core.start();
    OrderCommand add{};
    add.command = OrderCommandType::ADD_USER;
    add.uid = kSeller;
    ASSERT_TRUE(core.await(core.submit_service(add)));
    OrderCommand fund{};
    fund.command = OrderCommandType::BALANCE_ADJUSTMENT;
    fund.uid = kSeller;
    fund.symbol = kXbt;
    fund.price = 100'000'000;
    fund.order_id = 1;
    fund.order_type =
        static_cast<OrderType>(oeme::core::to_code(BalanceAdjustmentType::ADJUSTMENT));
    ASSERT_TRUE(core.await(core.submit_service(fund)));

    std::int64_t last = -1;
    for (int i = 0; i < kOrders; ++i) {
        OrderCommand place{};
        place.command = OrderCommandType::PLACE_ORDER;
        place.uid = kSeller;
        place.symbol = kSymbol;
        place.order_id = 1'000 + i;
        place.action = OrderAction::ASK;
        place.order_type = OrderType::GTC;
        place.price = 50'000 - i;
        place.size = 1;
        static_cast<void>(core.submit_service(place));

        OrderCommand request{};
        request.command = OrderCommandType::ORDER_BOOK_REQUEST;
        request.symbol = kSymbol;
        request.size = kRequestDepth;
        request.price = place.price;
        last = core.submit_service(request);
    }
    ASSERT_TRUE(core.await(last));
    core.stop();
    ASSERT_FALSE(core.failed()) << core.failure().what;

    ASSERT_EQ(seen.size(), static_cast<std::size_t>(2 * kOrders));
    int wrong = 0;
    for (std::size_t i = 0; i < seen.size(); ++i) {
        const Seen& each = seen[i];
        const auto resting = static_cast<std::int32_t>(i / 2 + 1);
        const std::int32_t depth = each.command == OrderCommandType::ORDER_BOOK_REQUEST
                                       ? kRequestDepth
                                       : L2MarketData::kDefaultDepth;
        if (each.best_ask != each.price || each.ask_count != std::min(resting, depth)) {
            if (++wrong <= 3) {
                ADD_FAILURE() << "result " << i << " (" << name(each.command) << " at "
                              << each.price << ") carried a book with best ask " << each.best_ask
                              << " over " << each.ask_count << " levels";
            }
        }
    }
    EXPECT_EQ(wrong, 0) << "snapshots that showed a book other than the one their command left";
}

TEST(PipelinedCore, TheHandlerIsShownTheCommandAsItWasSent) {
    constexpr std::int32_t kSymbol = kFirstSymbol;
    constexpr std::int64_t kSeller = 100;
    ExchangeCoreConfig config;
    config.matching.send_l2_for_every_command = true;
    PipelinedExchangeCore core{config, {.ring_buffer_size = 64, .msgs_in_group_limit = 4}};
    ASSERT_EQ(core.add_symbol(symbol_at(0)), CommandResultCode::SUCCESS);

    std::vector<OrderCommand> seen;
    core.set_results_handler([&](const OrderCommand& cmd, const EventPoolView&) {
        if (cmd.command == OrderCommandType::PLACE_ORDER) {
            seen.push_back(cmd);
            EXPECT_EQ(cmd.l2_buffer, cmd.market_data)
                << "the handler's copy has no slot of its own";
        }
    });

    core.start();
    OrderCommand add{};
    add.command = OrderCommandType::ADD_USER;
    add.uid = kSeller;
    ASSERT_TRUE(core.await(core.submit_service(add)));
    OrderCommand fund{};
    fund.command = OrderCommandType::BALANCE_ADJUSTMENT;
    fund.uid = kSeller;
    fund.symbol = kXbt;
    fund.price = 100'000'000;
    fund.order_id = 1;
    fund.order_type =
        static_cast<OrderType>(oeme::core::to_code(BalanceAdjustmentType::ADJUSTMENT));
    ASSERT_TRUE(core.await(core.submit_service(fund)));

    constexpr int kOrders = 40;
    std::int64_t last = -1;
    for (int i = 0; i < kOrders; ++i) {
        OrderCommand place{};
        place.command = OrderCommandType::PLACE_ORDER;
        place.uid = kSeller;
        place.symbol = kSymbol;
        place.order_id = 1'000 + i;
        place.action = OrderAction::ASK;
        place.order_type = OrderType::GTC;
        place.price = 50'000 + i;
        place.size = 10;
        if (i % 2 == 0) {
            place.display_size = 2 + i;
            place.expire_time = 1'000'000 + i;
            place.user_cookie = 7 + i;
            place.post_only = true;
            place.stp = static_cast<SelfTradePrevention>(1 + (i / 2) % 4);
        } else if (i % 4 == 1) {
            place.stp = SelfTradePrevention::CANCEL_BOTH;
        }
        last = core.submit_service(place);
    }
    ASSERT_TRUE(core.await(last));
    core.stop();
    ASSERT_FALSE(core.failed()) << core.failure().what;

    ASSERT_EQ(seen.size(), static_cast<std::size_t>(kOrders));
    std::int64_t group = -1;
    for (int i = 0; i < kOrders; ++i) {
        const OrderCommand& cmd = seen[static_cast<std::size_t>(i)];
        EXPECT_EQ(cmd.order_id, 1'000 + i);
        EXPECT_EQ(cmd.display_size, i % 2 == 0 ? 2 + i : 0) << i;
        EXPECT_EQ(cmd.expire_time, i % 2 == 0 ? 1'000'000 + i : 0) << i;
        EXPECT_EQ(cmd.user_cookie, i % 2 == 0 ? 7 + i : 0) << i;
        EXPECT_EQ(cmd.stop_price, 0) << i;
        EXPECT_EQ(cmd.post_only, i % 2 == 0) << i;
        EXPECT_EQ(cmd.stp, i % 2 == 0   ? static_cast<SelfTradePrevention>(1 + (i / 2) % 4)
                           : i % 4 == 1 ? SelfTradePrevention::CANCEL_BOTH
                                        : SelfTradePrevention::VENUE)
            << i;
        EXPECT_NE(cmd.market_data, nullptr) << i << ": every command asked for a snapshot";
        EXPECT_GE(cmd.events_group, group) << i << ": groups never go back";
        group = cmd.events_group;
    }
    EXPECT_GE(seen.back().events_group, seen.front().events_group + kOrders / 4 - 1)
        << "groups of four: the group numbers move on";
}

TEST(PipelinedCore, StageTracesCoverAWindowInTheOrderACommandMeetsTheStages) {
    constexpr std::int32_t kSymbol = kFirstSymbol;
    constexpr std::int64_t kSeller = 100;
    PipelinedExchangeCore core{
        {},
        {.ring_buffer_size = 64, .matching_shards = 2, .risk_shards = 2, .msgs_in_group_limit = 4}};
    ASSERT_EQ(core.add_symbol(symbol_at(0)), CommandResultCode::SUCCESS);
    core.start();
    OrderCommand add{};
    add.command = OrderCommandType::ADD_USER;
    add.uid = kSeller;
    ASSERT_TRUE(core.await(core.submit_service(add)));
    OrderCommand fund{};
    fund.command = OrderCommandType::BALANCE_ADJUSTMENT;
    fund.uid = kSeller;
    fund.symbol = kXbt;
    fund.price = 100'000'000;
    fund.order_id = 1;
    fund.order_type =
        static_cast<OrderType>(oeme::core::to_code(BalanceAdjustmentType::ADJUSTMENT));
    ASSERT_TRUE(core.await(core.submit_service(fund)));

    constexpr std::int64_t kOrders = 40;
    const std::int64_t lo = core.claimed() + 1;
    core.trace_stages(lo, lo + kOrders);
    std::int64_t last = -1;
    for (std::int64_t i = 0; i < kOrders; ++i) {
        OrderCommand place{};
        place.command = OrderCommandType::PLACE_ORDER;
        place.uid = kSeller;
        place.symbol = kSymbol;
        place.order_id = 1'000 + i;
        place.action = OrderAction::ASK;
        place.order_type = OrderType::GTC;
        place.price = 50'000 + i;
        place.size = 1;
        last = core.submit_service(place);
    }
    ASSERT_EQ(last, lo + kOrders - 1);
    ASSERT_TRUE(core.await(last));
    core.stop_tracing();

    const auto& stages = core.stage_traces();
    std::vector<std::string> names;
    for (const auto& stage : stages) {
        names.push_back(stage.name);
    }
    ASSERT_EQ(names, (std::vector<std::string>{"grouping", "R1 holds", "matching", "results",
                                               "R2 settles"}));
    EXPECT_EQ(stages[1].shards.size(), 2U);
    EXPECT_EQ(stages[2].shards.size(), 2U);
    EXPECT_FALSE(stages[4].on_path);

    const auto ready = [](const PipelinedExchangeCore::TracedStage& stage, std::int64_t c) {
        std::uint64_t latest = 0;
        for (const auto& shard : stage.shards) {
            for (const StageTrace::Mark& mark : shard->releases()) {
                if (mark.sequence >= c) {
                    latest = std::max(latest, mark.ticks);
                    break;
                }
            }
        }
        return latest;
    };
    for (const auto& stage : stages) {
        for (const auto& shard : stage.shards) {
            SCOPED_TRACE(shard->name());
            if (stage.on_path) {
                EXPECT_TRUE(shard->complete());
                EXPECT_FALSE(shard->pickups().empty());
            }
            const auto releases = shard->releases();
            for (std::size_t i = 1; i < releases.size(); ++i) {
                EXPECT_GE(releases[i].sequence, releases[i - 1].sequence);
                EXPECT_GE(releases[i].ticks, releases[i - 1].ticks);
            }
        }
    }
    for (std::int64_t c = lo; c < lo + kOrders; ++c) {
        const std::uint64_t g = ready(stages[0], c);
        const std::uint64_t r1 = ready(stages[1], c);
        const std::uint64_t m = ready(stages[2], c);
        const std::uint64_t res = ready(stages[3], c);
        EXPECT_LE(g, r1) << c;
        EXPECT_LE(r1, m) << c;
        EXPECT_LE(m, res) << c;
    }
    core.stop();
    ASSERT_FALSE(core.failed()) << core.failure().what;
}

} // namespace
} // namespace oeme::core
