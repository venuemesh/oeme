// SPDX-License-Identifier: Apache-2.0

#include "oeme/core/engine/config_fingerprint.hpp"
#include "oeme/core/engine/exchange_core.hpp"
#include "oeme/core/node/jitter_monitor.hpp"
#include "oeme/core/node/metrics.hpp"
#include "oeme/core/persistence/storage.hpp"
#include "oeme/core/pipeline/pipelined_exchange_core.hpp"

#include "support/exposition.hpp"

#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <memory>
#include <span>
#include <string>
#include <thread>
#include <vector>

namespace oeme::core {
namespace {

using testing::Exposition;

constexpr std::int32_t kXbt = 11;
constexpr std::int32_t kUsd = 15;
constexpr std::int32_t kSymbol = 240;

CoreSymbolSpecification spot() {
    return CoreSymbolSpecification{.base_scale_k = 1,
                                   .quote_scale_k = 1,
                                   .taker_fee = 0,
                                   .maker_fee = 0,
                                   .symbol_id = kSymbol,
                                   .base_currency = kXbt,
                                   .quote_currency = kUsd,
                                   .type = SymbolType::CURRENCY_EXCHANGE_PAIR};
}

OrderCommand add_user(std::int64_t uid) {
    OrderCommand cmd{};
    cmd.command = OrderCommandType::ADD_USER;
    cmd.uid = uid;
    return cmd;
}

OrderCommand deposit(std::int64_t uid,
                     std::int32_t currency,
                     std::int64_t amount,
                     std::int64_t transaction) {
    OrderCommand cmd{};
    cmd.command = OrderCommandType::BALANCE_ADJUSTMENT;
    cmd.uid = uid;
    cmd.symbol = currency;
    cmd.price = amount;
    cmd.order_id = transaction;
    cmd.order_type = static_cast<OrderType>(to_code(BalanceAdjustmentType::ADJUSTMENT));
    return cmd;
}

OrderCommand order(OrderCommandType type,
                   std::int64_t uid,
                   std::int64_t id,
                   OrderAction action,
                   std::int64_t price,
                   std::int64_t size) {
    OrderCommand cmd{};
    cmd.command = type;
    cmd.uid = uid;
    cmd.symbol = kSymbol;
    cmd.order_id = id;
    cmd.action = action;
    cmd.price = price;
    cmd.reserve_bid_price = price;
    cmd.size = size;
    cmd.order_type = OrderType::GTC;
    return cmd;
}

std::vector<OrderCommand> stream() {
    OrderCommand ioc = order(OrderCommandType::PLACE_ORDER, 2, 103, OrderAction::BID, 100, 10);
    ioc.order_type = OrderType::IOC;
    return {add_user(1),
            add_user(2),
            deposit(1, kXbt, 1'000, 1),
            deposit(2, kUsd, 1'000'000, 2),
            order(OrderCommandType::PLACE_ORDER, 1, 101, OrderAction::ASK, 100, 5),
            order(OrderCommandType::PLACE_ORDER, 2, 102, OrderAction::BID, 100, 3),
            order(OrderCommandType::CANCEL_ORDER, 1, 999, OrderAction::ASK, 0, 0),
            ioc};
}

constexpr double kCommands = 8;

enum class Submit { ONE_AT_A_TIME, ALL_BEFORE_START };

std::unique_ptr<PipelinedExchangeCore> run(PipelineConfig config,
                                           Submit how,
                                           SnapshotStorage* storage = nullptr) {
    auto core = std::make_unique<PipelinedExchangeCore>(ExchangeCoreConfig{}, config);
    if (storage != nullptr) {
        core->set_storage(*storage);
    }
    EXPECT_EQ(core->add_symbol(spot()), CommandResultCode::SUCCESS);
    const std::vector<OrderCommand> commands = stream();
    std::int64_t last = -1;
    if (how == Submit::ALL_BEFORE_START) {
        last = core->submit_service(std::span<const OrderCommand>{commands});
        core->start();
    } else {
        core->start();
        for (const OrderCommand& cmd : commands) {
            last = core->submit_service(cmd);
        }
    }
    EXPECT_TRUE(core->await(last));
    return core;
}

TEST(CoreMetrics, SayWhatTheStreamCameTo) {
    auto core = run(PipelineConfig{.ring_buffer_size = 1'024,
                                   .matching_shards = 2,
                                   .risk_shards = 2,
                                   .measure_stage_busy = true,
                                   .latency_sample_shift = 0},
                    Submit::ALL_BEFORE_START);
    const Exposition out{primary_metrics(*core)};
    EXPECT_TRUE(out.well_formed);

    EXPECT_EQ(out.at("oeme_core_running"), 1);
    EXPECT_EQ(out.at("oeme_core_failed"), 0);
    EXPECT_EQ(out.at("oeme_backlog_commands{stage=\"results\"}"), 0);
    EXPECT_EQ(out.at("oeme_sequence{stage=\"grouping\"}"), kCommands - 1);
    EXPECT_EQ(out.at("oeme_shard_sequence{stage=\"matching\",shard=\"1\"}"), kCommands - 1);
    EXPECT_EQ(out.at("oeme_shard_sequence{stage=\"risk\",shard=\"1\"}"), kCommands - 1);
    EXPECT_LE(out.at("oeme_shard_sequence{stage=\"settle\",shard=\"1\"}"), kCommands - 1)
        << "R2 settles behind";
    EXPECT_FALSE(out.samples.contains("oeme_backlog_commands{stage=\"journal\"}")) << "no journal";

    for (const char* stage : {"grouping", "results"}) {
        const std::string labels = std::string{"{stage=\""} + stage + "\",shard=\"0\"}";
        EXPECT_EQ(out.at("oeme_stage_commands_total" + labels), kCommands) << stage;
        EXPECT_GE(out.at("oeme_stage_batches_total" + labels), 1) << stage;
        EXPECT_GT(out.at("oeme_stage_busy_seconds_total" + labels), 0) << stage;
    }
    EXPECT_EQ(out.at("oeme_stage_batches_total{stage=\"grouping\",shard=\"0\"}"), 1);
    EXPECT_EQ(out.at("oeme_stage_commands_total{stage=\"matching\",shard=\"1\"}"), kCommands);
    EXPECT_EQ(out.at("oeme_stage_commands_total{stage=\"risk\",shard=\"1\"}"), kCommands);

    EXPECT_EQ(out.at("oeme_answers_total{command=\"ADD_USER\",result=\"SUCCESS\"}"), 2);
    EXPECT_EQ(out.at("oeme_answers_total{command=\"BALANCE_ADJUSTMENT\",result=\"SUCCESS\"}"), 2);
    EXPECT_EQ(out.at("oeme_answers_total{command=\"PLACE_ORDER\",result=\"SUCCESS\"}"), 3);
    EXPECT_EQ(out.at("oeme_answers_total{command=\"CANCEL_ORDER\",result=\"MATCHING_UNKNOWN_"
                     "ORDER_ID\"}"),
              1);
    EXPECT_FALSE(
        out.samples.contains("oeme_answers_total{command=\"CANCEL_ORDER\",result=\"SUCCESS\"}"))
        << "a cell never counted is not exported";

    EXPECT_EQ(out.at("oeme_trades_total{shard=\"0\"}") + out.at("oeme_trades_total{shard=\"1\"}"),
              2);
    EXPECT_EQ(out.at("oeme_traded_size_total{shard=\"0\"}")
                  + out.at("oeme_traded_size_total{shard=\"1\"}"),
              5);

    EXPECT_EQ(out.at("oeme_answer_latency_seconds_count"), kCommands);
    EXPECT_EQ(out.at("oeme_answer_latency_seconds_bucket{le=\"+Inf\"}"), kCommands);
    EXPECT_GT(out.at("oeme_answer_latency_seconds_sum"), 0);
    EXPECT_LT(out.at("oeme_answer_latency_seconds_sum"), 10) << "a time from a stamp never written";
    double before = 0;
    for (const char* le :
         {"2.5e-07", "1e-06", "1e-05", "0.0001", "0.00025", "0.001", "0.01", "0.1", "1", "10"}) {
        const double here =
            out.at(std::string{"oeme_answer_latency_seconds_bucket{le=\""} + le + "\"}");
        EXPECT_GE(here, before) << le;
        before = here;
    }

    EXPECT_FALSE(out.typed.contains("oeme_journal_sync_duration_seconds"));
    core->stop();
    EXPECT_EQ(Exposition{primary_metrics(*core)}.at("oeme_core_running"), 0);
}

TEST(CoreMetrics, WhatIsNotMeasuredIsNotExported) {
    auto core = run(PipelineConfig{.ring_buffer_size = 1'024, .latency_sample_shift = -1},
                    Submit::ONE_AT_A_TIME);
    const Exposition out{primary_metrics(*core)};
    EXPECT_TRUE(out.well_formed);
    EXPECT_FALSE(out.typed.contains("oeme_stage_busy_seconds_total"))
        << "measure_stage_busy is off";
    EXPECT_FALSE(out.typed.contains("oeme_answer_latency_seconds")) << "nothing sampled";
    EXPECT_EQ(out.at("oeme_stage_commands_total{stage=\"results\",shard=\"0\"}"), kCommands)
        << "counted all the same";
}

TEST(CoreMetrics, TheDefaultSamplesOneCommandInSixtyFour) {
    auto core = run(PipelineConfig{.ring_buffer_size = 1'024}, Submit::ONE_AT_A_TIME);
    const Exposition out{primary_metrics(*core)};
    EXPECT_EQ(out.at("oeme_answer_latency_seconds_count"), 1) << "of sequences 0 to 7, 0";
    EXPECT_GT(out.at("oeme_answer_latency_seconds_sum"), 0);
    EXPECT_LT(out.at("oeme_answer_latency_seconds_sum"), 10) << "a time from a stamp never written";
}

TEST(CoreMetrics, TheJournalsSyncsAreAHistogram) {
    MemorySnapshotStorage storage;
    ASSERT_TRUE(storage.start_journal(0));
    auto core = run(PipelineConfig{.ring_buffer_size = 1'024, .journaling_enabled = true},
                    Submit::ONE_AT_A_TIME, &storage);
    core->stop();
    const Exposition out{primary_metrics(*core)};
    EXPECT_TRUE(out.well_formed);
    EXPECT_GE(out.at("oeme_journal_sync_duration_seconds_count"), 1);
    EXPECT_EQ(out.at("oeme_journal_sync_duration_seconds_count"),
              out.at("oeme_journal_sync_seconds_count"));
    EXPECT_EQ(out.at("oeme_backlog_commands{stage=\"durable\"}"), 0);
    EXPECT_EQ(out.at("oeme_stage_commands_total{stage=\"journal\",shard=\"0\"}"), kCommands + 1)
        << "and the stop's SHUTDOWN_SIGNAL";
}

std::string only_labels(const Exposition& out, const std::string& family) {
    std::string found;
    int seen = 0;
    for (const auto& [name, value] : out.samples) {
        if (name.starts_with(family + "{")) {
            found = name.substr(family.size());
            ++seen;
            EXPECT_EQ(value, 1) << name;
        }
    }
    EXPECT_EQ(seen, 1) << family;
    return found;
}

TEST(CoreMetrics, SayWhichBuildAndWhichConfiguration) {
    ExchangeCoreConfig rules;
    rules.matching.self_trade_prevention = SelfTradePrevention::CANCEL_RESTING;
    rules.matching.l2_refresh_depth = 7;
    PipelinedExchangeCore core{rules, PipelineConfig{.ring_buffer_size = 1'024,
                                                     .matching_shards = 2,
                                                     .risk_shards = 1,
                                                     .latency_sample_shift = 3}};
    const Exposition out{primary_metrics(core)};
    EXPECT_TRUE(out.well_formed);

    const std::string build = only_labels(out, "oeme_build_info");
    for (const char* key : {"version=\"", "commit=\"", "compiler=\"", "build_type=\"", "pgo=\""}) {
        EXPECT_NE(build.find(key), std::string::npos) << key << " in " << build;
    }
    EXPECT_EQ(build.find("version=\"\""), std::string::npos) << "a version, not nothing";

    const std::string config = only_labels(out, "oeme_config_info");
    for (const char* pair :
         {"risk_shards=\"1\"", "matching_shards=\"2\"", "ring_size=\"1024\"",
          "wait_strategy=\"BLOCKING\"", "journaling=\"false\"", "replication=\"false\"",
          "latency_sample_shift=\"3\"", "self_trade_prevention=\"CANCEL_RESTING\"",
          "size_increase=\"LOSE_PRIORITY\"", "l2_depth=\"7\"", "risk_processing=\"true\""}) {
        EXPECT_NE(config.find(pair), std::string::npos) << pair << " in " << config;
    }

    std::array<char, 24> hex{};
    std::snprintf(hex.data(), hex.size(), "%016llx",
                  static_cast<unsigned long long>(config_fingerprint(rules)));
    EXPECT_EQ(only_labels(out, "oeme_config_fingerprint_info"),
              std::string{"{fingerprint=\""} + hex.data() + "\"}");
}

TEST(CoreMetrics, TheFingerprintIsAlwaysSixteenDigits) {
    ExchangeCoreConfig rules;
    while ((config_fingerprint(rules) >> 60U) != 0) {
        ++rules.matching.l2_refresh_depth;
    }
    PipelinedExchangeCore core{rules, PipelineConfig{.ring_buffer_size = 1'024}};
    std::array<char, 24> hex{};
    std::snprintf(hex.data(), hex.size(), "%016llx",
                  static_cast<unsigned long long>(config_fingerprint(rules)));
    ASSERT_EQ(hex[0], '0');
    EXPECT_EQ(only_labels(Exposition{primary_metrics(core)}, "oeme_config_fingerprint_info"),
              std::string{"{fingerprint=\""} + hex.data() + "\"}");
}

std::unique_ptr<PipelinedExchangeCore> run_resting(PipelineConfig config,
                                                   SnapshotStorage* storage = nullptr) {
    auto core = run(config, Submit::ONE_AT_A_TIME, storage);
    static_cast<void>(core->submit_service(
        order(OrderCommandType::PLACE_ORDER, 2, 104, OrderAction::BID, 90, 1)));
    EXPECT_TRUE(core->await(core->submit_service(
        order(OrderCommandType::PLACE_ORDER, 1, 105, OrderAction::ASK, 110, 1))));
    return core;
}

std::int64_t sum(const std::vector<PipelinedExchangeCore::ShardCapacity>& shards,
                 std::int64_t PipelinedExchangeCore::ShardCapacity::* field) {
    std::int64_t total = 0;
    for (const auto& shard : shards) {
        total += shard.*field;
    }
    return total;
}

TEST(CoreCapacity, AStoppedCoreIsReadWhereItStands) {
    auto core = run_resting(
        PipelineConfig{.ring_buffer_size = 1'024, .matching_shards = 2, .risk_shards = 2});
    core->stop();
    const PipelinedExchangeCore::Capacity held = core->capacity();
    ASSERT_EQ(held.matching.size(), 2U);
    ASSERT_EQ(held.risk.size(), 2U);
    using C = PipelinedExchangeCore::ShardCapacity;
    EXPECT_EQ(sum(held.matching, &C::books), 1);
    EXPECT_EQ(sum(held.matching, &C::resting_orders), 2);
    EXPECT_EQ(sum(held.risk, &C::profiles), 2);
    EXPECT_GT(sum(held.matching, &C::events_allocated), 0);
    for (const auto& shard : held.matching) {
        EXPECT_TRUE(shard.fresh);
    }
}

TEST(CoreCapacity, AShardsRestingOrdersAreAllItsBooks) {
    auto core = std::make_unique<PipelinedExchangeCore>(
        ExchangeCoreConfig{}, PipelineConfig{.ring_buffer_size = 1'024, .matching_shards = 1});
    CoreSymbolSpecification other = spot();
    other.symbol_id = kSymbol + 1;
    ASSERT_EQ(core->add_symbol(spot()), CommandResultCode::SUCCESS);
    ASSERT_EQ(core->add_symbol(other), CommandResultCode::SUCCESS);
    core->start();
    OrderCommand ask = order(OrderCommandType::PLACE_ORDER, 1, 106, OrderAction::ASK, 120, 1);
    ask.symbol = other.symbol_id;
    for (const OrderCommand& cmd :
         {add_user(1), add_user(2), deposit(1, kXbt, 1'000, 1), deposit(2, kUsd, 1'000'000, 2),
          order(OrderCommandType::PLACE_ORDER, 2, 104, OrderAction::BID, 90, 1),
          order(OrderCommandType::PLACE_ORDER, 1, 105, OrderAction::ASK, 110, 1), ask}) {
        static_cast<void>(core->submit_service(cmd));
    }
    ASSERT_TRUE(core->await(core->submit_service(
        order(OrderCommandType::CANCEL_ORDER, 1, 999, OrderAction::ASK, 0, 0))));
    core->stop();
    const PipelinedExchangeCore::Capacity held = core->capacity();
    ASSERT_EQ(held.matching.size(), 1U);
    EXPECT_EQ(held.matching[0].books, 2);
    EXPECT_EQ(held.matching[0].resting_orders, 3) << "the first book's two and the second's one";
}

TEST(CoreCapacity, ARunningShardReadsItsOwnAndAnIdleOneIsStale) {
    auto core = run_resting(
        PipelineConfig{.ring_buffer_size = 1'024, .matching_shards = 2, .risk_shards = 2});
    PipelinedExchangeCore::Capacity held = core->capacity(std::chrono::milliseconds{5});
    for (const auto& shard : held.matching) {
        EXPECT_FALSE(shard.fresh);
        EXPECT_EQ(shard.resting_orders, 0);
    }

    std::atomic<bool> stop{false};
    std::thread traffic{[&] {
        OrderCommand nop{};
        nop.command = OrderCommandType::NOP;
        while (!stop.load()) {
            static_cast<void>(core->submit_service(nop));
            std::this_thread::sleep_for(std::chrono::microseconds{200});
        }
    }};
    held = core->capacity(std::chrono::seconds{5});
    stop.store(true);
    traffic.join();
    using C = PipelinedExchangeCore::ShardCapacity;
    for (const auto& shard : held.matching) {
        EXPECT_TRUE(shard.fresh);
    }
    for (const auto& shard : held.risk) {
        EXPECT_TRUE(shard.fresh);
    }
    EXPECT_EQ(sum(held.matching, &C::books), 1);
    EXPECT_EQ(sum(held.matching, &C::resting_orders), 2);
    EXPECT_EQ(sum(held.risk, &C::profiles), 2);

    OrderCommand last{};
    last.command = OrderCommandType::NOP;
    ASSERT_TRUE(core->await(core->submit_service(last)));
    held = core->capacity(std::chrono::milliseconds{5});
    EXPECT_EQ(sum(held.matching, &C::resting_orders), 2);
    EXPECT_FALSE(held.matching[0].fresh);
    core->stop();
}

using Counts = std::vector<std::pair<std::int32_t, std::uint32_t>>;

TEST(BusiestSymbols, AreTheMostCommandsSinceTheLastReadMostFirst) {
    const Counts before{{1, 100}, {2, 50}, {3, 7}, {5, 40}};
    const Counts now{{1, 130}, {2, 90}, {3, 7}, {4, 25}, {5, 30}};
    const auto busiest = PipelinedExchangeCore::busiest_symbols(now, before, 2.0);
    ASSERT_EQ(busiest.size(), 4U);
    EXPECT_EQ(busiest[0].symbol, 2);
    EXPECT_EQ(busiest[0].commands, 40);
    EXPECT_DOUBLE_EQ(busiest[0].per_second, 20.0);
    EXPECT_EQ(busiest[1].symbol, 1) << "a tie goes to the lower symbol";
    EXPECT_EQ(busiest[1].commands, 30);
    EXPECT_EQ(busiest[2].symbol, 5);
    EXPECT_EQ(busiest[2].commands, 30);
    EXPECT_EQ(busiest[3].symbol, 4);
    EXPECT_EQ(busiest[3].commands, 25);
}

TEST(BusiestSymbols, AreAtMostEightAndAnEmptyIntervalHasNoRate) {
    Counts now;
    for (std::int32_t s = 1; s <= 20; ++s) {
        now.emplace_back(s, static_cast<std::uint32_t>(s));
    }
    const auto busiest = PipelinedExchangeCore::busiest_symbols(now, {}, 0.0);
    ASSERT_EQ(busiest.size(), PipelinedExchangeCore::kBusiestSymbols);
    for (std::size_t i = 0; i < busiest.size(); ++i) {
        EXPECT_EQ(busiest[i].symbol, 20 - static_cast<std::int32_t>(i));
        EXPECT_EQ(busiest[i].per_second, 0.0);
    }
    EXPECT_TRUE(PipelinedExchangeCore::busiest_symbols(now, now, 1.0).empty()) << "nothing since";
}

TEST(BusiestSymbols, AreWhatTheBooksWereGivenBetweenReads) {
    auto core = run_resting(PipelineConfig{.ring_buffer_size = 1'024, .matching_shards = 2});
    core->stop();
    const auto before_reads = std::chrono::steady_clock::now();
    PipelinedExchangeCore::Capacity held = core->capacity();
    std::vector<PipelinedExchangeCore::SymbolLoad> all;
    for (const auto& shard : held.matching) {
        EXPECT_GT(shard.interval_seconds, 0.0);
        all.insert(all.end(), shard.busiest.begin(), shard.busiest.end());
    }
    ASSERT_EQ(all.size(), 1U);
    EXPECT_EQ(all[0].symbol, kSymbol);
    EXPECT_EQ(all[0].commands, 6);
    EXPECT_GT(all[0].per_second, 0.0);
    held = core->capacity();
    const double between =
        std::chrono::duration<double>(std::chrono::steady_clock::now() - before_reads).count();
    for (const auto& shard : held.matching) {
        EXPECT_TRUE(shard.busiest.empty());
    }
    EXPECT_LE(held.matching[0].interval_seconds, between) << "a read, not the stream's run";
}

TEST(BusiestSymbols, ABookThatMovesStartsItsCountAgainOnItsNewShard) {
    auto core = run_resting(PipelineConfig{.ring_buffer_size = 1'024, .matching_shards = 2});
    core->stop();
    PipelinedExchangeCore::Capacity held = core->capacity();
    const std::size_t from = held.matching[0].books == 1 ? 0 : 1;
    const std::size_t to = 1 - from;

    core->start();
    OrderCommand move{};
    move.command = OrderCommandType::MOVE_SYMBOL;
    move.symbol = kSymbol;
    move.size = static_cast<std::int64_t>(to);
    static_cast<void>(core->submit_service(move));
    ASSERT_TRUE(core->await(core->submit_service(
        order(OrderCommandType::CANCEL_ORDER, 1, 999, OrderAction::ASK, 0, 0))));
    core->stop();

    held = core->capacity();
    ASSERT_EQ(held.matching[to].books, 1);
    ASSERT_EQ(held.matching[to].busiest.size(), 1U);
    EXPECT_EQ(held.matching[to].busiest[0].commands, 1)
        << "the cancel, not the six before the move";
    EXPECT_TRUE(held.matching[from].busiest.empty());
}

TEST(BusiestSymbols, ARunningShardNamesItsOwnAndAnIdleOneNone) {
    auto core = run_resting(PipelineConfig{.ring_buffer_size = 1'024, .matching_shards = 1});
    std::atomic<bool> stop{false};
    std::thread traffic{[&] {
        std::int64_t id = 1'000;
        while (!stop.load()) {
            static_cast<void>(core->submit_service(
                order(OrderCommandType::CANCEL_ORDER, 1, ++id, OrderAction::ASK, 0, 0)));
            std::this_thread::sleep_for(std::chrono::microseconds{200});
        }
    }};
    // Answered at the shard's next batch, at most 200 us away; the wait is for a loaded host.
    PipelinedExchangeCore::Capacity held = core->capacity(std::chrono::seconds{30});
    stop.store(true);
    traffic.join();
    OrderCommand drain{};
    drain.command = OrderCommandType::NOP;
    ASSERT_TRUE(core->await(core->submit_service(drain)));
    ASSERT_TRUE(held.matching[0].fresh);
    ASSERT_EQ(held.matching[0].busiest.size(), 1U);
    EXPECT_EQ(held.matching[0].busiest[0].symbol, kSymbol);
    EXPECT_GE(held.matching[0].busiest[0].commands, 6)
        << "the stream's, the resting two's and some cancels";

    held = core->capacity(std::chrono::milliseconds{5});
    EXPECT_FALSE(held.matching[0].fresh);
    EXPECT_TRUE(held.matching[0].busiest.empty());
    core->stop();
}

TEST(CoreMetrics, SayWhatTheShardsHoldAndTheMemory) {
    auto core = run_resting(PipelineConfig{.ring_buffer_size = 1'024, .matching_shards = 2});
    core->stop();
    const Exposition out{primary_metrics(*core)};
    EXPECT_TRUE(out.well_formed);
    EXPECT_EQ(out.at("oeme_books{shard=\"0\"}") + out.at("oeme_books{shard=\"1\"}"), 1);
    EXPECT_EQ(
        out.at("oeme_resting_orders{shard=\"0\"}") + out.at("oeme_resting_orders{shard=\"1\"}"), 2);
    EXPECT_EQ(out.at("oeme_profiles{shard=\"0\"}"), 2);
    EXPECT_GT(out.at("oeme_event_nodes_allocated{shard=\"0\"}"), 0);
    EXPECT_EQ(out.at("oeme_shard_read_fresh{stage=\"matching\",shard=\"1\"}"), 1);
    EXPECT_GT(out.at("process_resident_memory_bytes"), 1'000'000);
    const std::string symbol = std::to_string(kSymbol);
    const std::string on0 =
        "oeme_symbol_commands_per_second{shard=\"0\",symbol=\"" + symbol + "\"}";
    const std::string on1 =
        "oeme_symbol_commands_per_second{shard=\"1\",symbol=\"" + symbol + "\"}";
    EXPECT_NE(out.samples.contains(on0), out.samples.contains(on1)) << "one shard holds it";
    EXPECT_GT(out.samples.contains(on0) ? out.at(on0) : out.at(on1), 0.0);
}

TEST(CoreMetrics, SayWhatTheSnapshotsCameTo) {
    MemorySnapshotStorage storage;
    auto core = run_resting(PipelineConfig{.ring_buffer_size = 1'024}, &storage);
    Exposition out{primary_metrics(*core)};
    EXPECT_EQ(out.at("oeme_snapshots_total"), 0);
    EXPECT_FALSE(out.samples.contains("oeme_snapshot_age_seconds")) << "none taken";

    ASSERT_EQ(core->snapshot(7, 1), CommandResultCode::SUCCESS);
    const PipelinedExchangeCore::SnapshotStats stats = core->snapshot_stats();
    EXPECT_EQ(stats.taken, 1U);
    EXPECT_EQ(stats.last_id, 7);
    EXPECT_EQ(stats.last_sequence, kCommands + 2 + 1) << "the risk half, after the matching half";
    ASSERT_TRUE(stats.last_bytes.has_value());
    EXPECT_EQ(*stats.last_bytes, *storage.snapshot_bytes(7));
    EXPECT_GT(*stats.last_bytes, 0U);

    EXPECT_NE(core->snapshot(7, 2), CommandResultCode::SUCCESS);
    out = Exposition{primary_metrics(*core)};
    EXPECT_EQ(out.at("oeme_snapshots_total"), 1);
    EXPECT_EQ(out.at("oeme_snapshot_failures_total"), 1);
    EXPECT_EQ(out.at("oeme_snapshot_last_sequence"), kCommands + 3);
    EXPECT_EQ(out.at("oeme_snapshot_last_bytes"), static_cast<double>(*stats.last_bytes));
    EXPECT_GE(out.at("oeme_snapshot_age_seconds"), 0);
    EXPECT_LT(out.at("oeme_snapshot_age_seconds"), 60);
    EXPECT_GT(out.at("oeme_snapshot_last_duration_seconds"), 0);
    core->stop();
}

TEST(CoreMetrics, SayWhatTheLastSnapshotsPauseCaptureAndStoreTook) {
    MemorySnapshotStorage storage;
    auto core = run_resting(PipelineConfig{.ring_buffer_size = 1'024}, &storage);
    Exposition out{primary_metrics(*core)};
    for (const char* family :
         {"oeme_snapshot_last_pause_seconds", "oeme_snapshot_last_capture_seconds",
          "oeme_snapshot_last_write_seconds"}) {
        EXPECT_FALSE(out.samples.contains(family)) << family << ": none taken yet";
    }

    ASSERT_EQ(core->snapshot(7, 1), CommandResultCode::SUCCESS);
    const PipelinedExchangeCore::SnapshotStats stats = core->snapshot_stats();
    out = Exposition{primary_metrics(*core)};
    EXPECT_TRUE(out.well_formed);
    EXPECT_DOUBLE_EQ(out.at("oeme_snapshot_last_pause_seconds"),
                     static_cast<double>(stats.last_pause_nanos) / 1e9);
    EXPECT_DOUBLE_EQ(out.at("oeme_snapshot_last_capture_seconds"),
                     static_cast<double>(stats.last_capture_nanos) / 1e9);
    EXPECT_DOUBLE_EQ(out.at("oeme_snapshot_last_write_seconds"),
                     static_cast<double>(stats.last_write_nanos) / 1e9);
    EXPECT_GT(out.at("oeme_snapshot_last_pause_seconds"), 0) << "the pair took some time";
    EXPECT_GT(out.at("oeme_snapshot_last_write_seconds"), 0) << "five parts were stored";
    EXPECT_LE(out.at("oeme_snapshot_last_pause_seconds"),
              out.at("oeme_snapshot_last_duration_seconds"));
    EXPECT_LE(out.at("oeme_snapshot_last_write_seconds"),
              out.at("oeme_snapshot_last_duration_seconds"));
    core->stop();
}

// A 1 GHz clock that moves 100 ns a reading and pauses 20 us at every 10000th.
std::atomic<std::uint64_t> g_readings{0};
std::uint64_t paused_clock() {
    const std::uint64_t n = g_readings.fetch_add(1, std::memory_order_relaxed) + 1;
    return n * 100 + (n / 10'000) * 20'000;
}

TEST(JitterMonitor, RecordsEachGapOverTheThreshold) {
    g_readings.store(0);
    JitterMonitor jitter{JitterMonitor::Config{.cpu = -1,
                                               .threshold = std::chrono::microseconds{10},
                                               .interval = std::chrono::milliseconds{1},
                                               .clock = &paused_clock,
                                               .clock_ticks_per_second = 1e9}};
    ASSERT_TRUE(jitter.start());
    const auto until = std::chrono::steady_clock::now() + std::chrono::seconds{10};
    while (jitter.pauses().count() < 5 && std::chrono::steady_clock::now() < until) {
        std::this_thread::sleep_for(std::chrono::milliseconds{1});
    }
    jitter.stop();
    const std::uint64_t pauses = jitter.pauses().count();
    ASSERT_GE(pauses, 5U);
    EXPECT_EQ(jitter.pauses().sum(), pauses * 20'100);
    EXPECT_EQ(jitter.max_ns(), 20'100);
    EXPECT_EQ(jitter.interval_max_ns(), 20'100) << "every 1 ms interval has one";
    const JitterMonitor::Window window = jitter.take_window();
    EXPECT_EQ(window.pauses, pauses);
    EXPECT_EQ(window.max_ns, 20'100);
    const JitterMonitor::Window next = jitter.take_window();
    EXPECT_EQ(next.pauses, 0U);
    EXPECT_EQ(next.max_ns, 0);

    const Exposition out{jitter_metrics(jitter)};
    EXPECT_TRUE(out.well_formed);
    EXPECT_EQ(out.at("oeme_pause_duration_seconds_count"), static_cast<double>(pauses));
    EXPECT_EQ(out.at("oeme_pause_duration_seconds_bucket{le=\"1e-05\"}"), 0);
    EXPECT_EQ(out.at("oeme_pause_duration_seconds_bucket{le=\"2.5e-05\"}"),
              static_cast<double>(pauses));
    EXPECT_DOUBLE_EQ(out.at("oeme_pause_max_seconds"), 20.1e-6);
    EXPECT_DOUBLE_EQ(out.at("oeme_pause_threshold_seconds"), 10e-6);
}

TEST(JitterMonitor, AThreadPinnedWhereItCannotBeIsRefused) {
    for (const int cpu : {1'000, 4'000}) {
        JitterMonitor jitter{JitterMonitor::Config{.cpu = cpu}};
        EXPECT_FALSE(jitter.start());
        EXPECT_NE(
            jitter.failure().find("could not pin the jitter thread to CPU " + std::to_string(cpu)),
            std::string::npos)
            << jitter.failure();
        EXPECT_FALSE(jitter.running());
    }
}

} // namespace
} // namespace oeme::core
